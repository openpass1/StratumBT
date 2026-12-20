use std::{
    collections::{HashMap, VecDeque},
    net::SocketAddr,
    num::NonZeroU32,
    path::{Path, PathBuf},
    sync::Arc,
    time::SystemTime,
};

use anyhow::{Context, Result, ensure};
use librqbit::{
    AddTorrent, AddTorrentOptions, AddTorrentResponse, ManagedTorrent, Session,
    TorrentStatsState as State,
};
use stratum_core::{Effect, Input, Queue, Report, RunId, Settings, Status, Torrent, Transfer};

use crate::metainfo::{Meta, Preview};

pub fn now() -> u64 {
    SystemTime::now()
        .duration_since(SystemTime::UNIX_EPOCH)
        .unwrap_or_default()
        .as_secs()
}

fn bps(rate: Option<NonZeroU32>) -> Option<NonZeroU32> {
    rate.and_then(|n| NonZeroU32::new(n.get().saturating_mul(1024)))
}

pub struct Engine {
    pub queue: Queue,
    pub session: Arc<Session>,
    pub meta: HashMap<String, Arc<Meta>>,
    pub active: HashMap<RunId, Arc<ManagedTorrent>>,
    pub log: VecDeque<String>,
    peers: HashMap<String, Vec<SocketAddr>>,
    cache: PathBuf,
    pending: VecDeque<Input>,
}

impl Engine {
    pub fn new(queue: Queue, session: Arc<Session>, cache: PathBuf) -> Self {
        let meta = queue
            .entries()
            .iter()
            .filter_map(|e| {
                let (m, _) = Meta::load(e.torrent()).ok()?;
                Some((m.key.clone(), Arc::new(m)))
            })
            .collect();
        let engine = Self {
            queue,
            session,
            cache,
            meta,
            active: HashMap::new(),
            peers: HashMap::new(),
            pending: VecDeque::new(),
            log: VecDeque::new(),
        };
        engine.limits(engine.queue.settings());
        engine
    }

    fn limits(&self, s: &Settings) {
        self.session
            .ratelimits
            .set_download_bps(bps(s.download_kib_per_sec));
        self.session
            .ratelimits
            .set_upload_bps(bps(s.upload_kib_per_sec));
    }

    pub fn record(&mut self, message: String) {
        self.log.push_front(message);
        self.log.truncate(100);
    }

    pub async fn add(&mut self, preview: &Preview, parent: &Path, files: Vec<u32>) -> Result<()> {
        let key = &preview.meta.key;
        ensure!(
            !self.queue.entries().iter().any(|e| e.torrent().key == *key),
            "Торрент уже в списке"
        );
        let torrent = preview.prepare(&self.cache, parent, files)?;
        self.meta.insert(key.clone(), preview.meta.clone());
        self.peers.insert(key.clone(), preview.peers.clone());
        self.apply(Input::Add(torrent)).await
    }

    async fn start(&mut self, t: &Torrent) -> Result<Arc<ManagedTorrent>> {
        let (meta, bytes) = Meta::load(t)?;
        let folder = t.directory.as_deref().context("Не указана папка")?;
        meta.check_paths(Path::new(folder), false)?;
        self.meta.insert(t.key.clone(), Arc::new(meta));
        let options = AddTorrentOptions {
            // Gate network activity on the result of the local recheck.
            paused: true,
            overwrite: true,
            output_folder: Some(folder.to_owned()),
            only_files: (!t.files.is_empty())
                .then(|| t.files.iter().map(|&id| id as usize).collect()),
            initial_peers: self.peers.get(&t.key).cloned(),
            ..Default::default()
        };
        match self
            .session
            .add_torrent(AddTorrent::from_bytes(bytes), Some(options))
            .await?
        {
            AddTorrentResponse::Added(_, handle) => Ok(handle),
            _ => anyhow::bail!("Движок уже обслуживает этот торрент"),
        }
    }

    async fn release(&mut self, run: RunId) -> Result<()> {
        if let Some(handle) = self.active.get(&run) {
            self.session.delete(handle.id().into(), false).await?;
            self.active.remove(&run);
        }
        Ok(())
    }

    /// Keep terminal acknowledgements across transient SQLite failures. A new
    /// command may only run once every prior side effect has been consumed.
    pub async fn apply(&mut self, input: Input) -> Result<()> {
        self.drain().await?;
        let configure = matches!(input, Input::Configure(_));
        let forgotten = if let Input::Forget(key) = &input {
            Some(key.clone())
        } else {
            None
        };
        let effects = self.queue.apply(now(), input)?;
        if configure {
            self.limits(self.queue.settings());
        }
        if let Some(key) = forgotten {
            self.meta.remove(&key);
            self.peers.remove(&key);
            if key.len() == 40 && key.bytes().all(|b| b.is_ascii_hexdigit()) {
                let _ = std::fs::remove_file(self.cache.join(format!("{key}.torrent")));
            }
        }
        self.effects(effects).await?;
        self.drain().await
    }

    async fn drain(&mut self) -> Result<()> {
        while let Some(input) = self.pending.front() {
            let effects = self.queue.apply(now(), input.clone())?;
            self.pending.pop_front();
            self.effects(effects).await?;
        }
        Ok(())
    }

    async fn effects(&mut self, effects: Vec<Effect>) -> Result<()> {
        for effect in effects {
            match effect {
                Effect::Start {
                    run,
                    torrent,
                    transfer,
                } => {
                    let name = self
                        .meta
                        .get(&torrent.key)
                        .map(|m| m.name.clone())
                        .unwrap_or_else(|| torrent.key.clone());
                    match self.start(&torrent).await {
                        Ok(handle) => {
                            self.active.insert(run, handle);
                            let action = if transfer == Transfer::Seed {
                                "Раздача"
                            } else {
                                "Загрузка"
                            };
                            self.record(format!("{action} · {name}"));
                        }
                        Err(e) => {
                            self.record(format!("{name} · {e:#}"));
                            self.pending
                                .push_back(Input::Report(run, Report::Failed(format!("{e:#}"))));
                        }
                    }
                }
                Effect::Stop { run } => {
                    self.release(run).await?;
                    self.pending.push_back(Input::Report(run, Report::Stopped));
                }
            }
        }
        Ok(())
    }

    pub async fn tick(&mut self) -> Result<()> {
        self.drain().await?;
        let runs: Vec<_> = self.active.keys().copied().collect();
        for run in runs {
            let Some(handle) = self.active.get(&run) else {
                continue;
            };
            let Some(entry) = self
                .queue
                .entries()
                .iter()
                .find(|e| e.run_id() == Some(run))
            else {
                continue;
            };
            let stats = handle.stats();
            let downloaded = stats.progress_bytes;
            let report = match stats.state {
                _ if entry.status() == Status::Stopping => Report::Stopped,
                State::Initializing { .. } => Report::Checking,
                State::Error => {
                    Report::Failed(stats.error.unwrap_or_else(|| "Ошибка движка".into()))
                }
                State::Paused if entry.complete() && !stats.finished => {
                    Report::VerifiedIncomplete { downloaded }
                }
                State::Paused
                    if stats.finished
                        && !entry.complete()
                        && !self.queue.settings().seed_after_completion =>
                {
                    Report::Completed { downloaded }
                }
                State::Paused => match self.session.unpause(handle).await {
                    Err(e) => Report::Failed(format!("{e:#}")),
                    Ok(()) if !stats.finished => Report::VerifiedIncomplete { downloaded },
                    Ok(()) if !entry.complete() => Report::Completed { downloaded },
                    Ok(()) => continue,
                },
                State::Live if stats.finished && !entry.complete() => {
                    Report::Completed { downloaded }
                }
                State::Live if !entry.complete() => Report::Progress { downloaded },
                State::Live => continue,
            };
            if matches!(report, Report::Failed(_) | Report::Stopped) {
                self.release(run).await?;
            }
            self.pending.push_back(Input::Report(run, report));
            self.drain().await?;
        }
        self.apply(Input::Tick).await
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::metainfo::{Source, inspect};
    use librqbit::{CreateTorrentOptions, ListenerOptions, SessionOptions};
    use std::{fs, time::Duration};

    async fn local(path: &Path) -> Result<Arc<Session>> {
        Session::new_with_opts(
            path.into(),
            SessionOptions {
                dht: None,
                disable_trackers: true,
                disable_local_service_discovery: true,
                ipv4_only: true,
                listen: Some(ListenerOptions {
                    listen_addr: ([127, 0, 0, 1], 0).into(),
                    ipv4_only: true,
                    ..Default::default()
                }),
                ..Default::default()
            },
        )
        .await
    }

    #[tokio::test(flavor = "multi_thread", worker_threads = 3)]
    async fn local_swarm() -> Result<()> {
        tokio::time::timeout(Duration::from_secs(45), transfer()).await?
    }

    async fn transfer() -> Result<()> {
        let home = tempfile::tempdir()?;
        let seed = home.path().join("seed");
        let target = home.path().join("downloads");
        let db = home.path().join("queue.db");
        let cache = home.path().join("metadata");
        fs::create_dir(&seed)?;
        fs::create_dir(&target)?;
        let data = vec![71u8; 512 * 1024];
        fs::write(seed.join("test.bin"), &data)?;
        fs::write(seed.join("other.bin"), vec![1; 128 * 1024])?;
        let seeder = local(&seed).await?;
        let (torrent, handle) = seeder
            .create_and_serve_torrent(
                &seed,
                CreateTorrentOptions {
                    piece_length: Some(32768),
                    ..Default::default()
                },
            )
            .await?;
        handle.wait_until_completed().await?;
        let peer = seeder.listen_addr().unwrap();
        let receiver = local(&target).await?;
        let path = home.path().join("test.torrent");
        fs::write(&path, torrent.as_bytes()?)?;
        let preview = inspect(receiver.clone(), Source::File(path.clone()), vec![peer]).await?;
        let magnet = inspect(
            receiver.clone(),
            Source::Magnet(torrent.as_magnet().to_string()),
            vec![peer],
        )
        .await?;
        assert_eq!(preview.meta.key, magnet.meta.key);
        assert_eq!(preview.meta.files.len(), 2);
        let id = preview
            .meta
            .files
            .iter()
            .find(|f| f.name == "test.bin")
            .unwrap()
            .id;
        let key = preview.meta.key.clone();
        let mut engine = Engine::new(Queue::open(&db)?, receiver.clone(), cache.clone());
        engine.add(&preview, &target, vec![id]).await?;
        assert!(engine.add(&magnet, &target, vec![id]).await.is_err());
        fs::remove_file(path)?;
        engine.apply(Input::Stop(key.clone())).await?;
        assert!(engine.active.is_empty());
        engine.apply(Input::Resume(key.clone())).await?;
        loop {
            engine.tick().await?;
            match engine.queue.entries()[0].status() {
                Status::Failed(e) => anyhow::bail!("transfer failed: {e}"),
                Status::Seeding => break,
                _ => tokio::time::sleep(Duration::from_millis(80)).await,
            }
        }
        let dest = target.join("seed").join("test.bin");
        assert_eq!(fs::read(&dest)?, data);
        assert_eq!(engine.queue.entries()[0].downloaded(), data.len() as u64);
        engine.apply(Input::Stop(key.clone())).await?;
        drop(engine);
        let mut restored = Engine::new(Queue::open(&db)?, receiver.clone(), cache);
        restored.tick().await?;
        assert_eq!(restored.queue.entries()[0].status(), Status::Stopped);
        assert_eq!(restored.queue.entries()[0].torrent().files, vec![id]);
        // The persisted counter still says "complete". A changed file must
        // get a new download slot, then return to seeding after repair.
        fs::write(&dest, [])?;
        restored.peers.insert(key.clone(), vec![peer]);
        restored.apply(Input::Resume(key.clone())).await?;
        let mut redownloaded = false;
        loop {
            restored.tick().await?;
            match restored.queue.entries()[0].status() {
                Status::Failed(e) => anyhow::bail!("repair failed: {e}"),
                Status::Downloading => redownloaded = true,
                Status::Seeding if redownloaded => break,
                _ => (),
            }
            tokio::time::sleep(Duration::from_millis(80)).await;
        }
        assert_eq!(fs::read(&dest)?, data);
        restored.apply(Input::Stop(key.clone())).await?;
        restored.apply(Input::Forget(key)).await?;
        assert!(restored.add(&preview, &target, vec![id]).await.is_err());
        assert_eq!(fs::read(dest)?, data);
        receiver.stop().await;
        seeder.stop().await;
        Ok(())
    }
}
