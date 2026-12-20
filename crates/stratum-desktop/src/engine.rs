use std::{
    collections::{HashMap, HashSet, VecDeque},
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

use crate::{
    files::{self, Plan},
    metainfo::{Meta, Preview},
};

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
                files::check_source(e.torrent(), &cache).ok()?;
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

    fn occupied(&self, except: &str) -> Result<HashSet<String>> {
        let mut names = HashSet::new();
        for entry in self.queue.entries() {
            let t = entry.torrent();
            if t.key != except
                && let Some(meta) = self.meta.get(&t.key)
            {
                names.extend(files::names(t, meta)?);
            }
        }
        Ok(names)
    }

    pub fn plan(&self, preview: &Preview, parent: &Path, ids: Vec<u32>) -> Result<Plan> {
        ensure!(
            !self
                .queue
                .entries()
                .iter()
                .any(|e| e.torrent().key == preview.meta.key),
            "Торрент уже в списке"
        );
        Plan::new(preview, &self.cache, parent, ids, &self.occupied("")?)
    }

    pub async fn commit(&mut self, preview: &Preview, plan: Plan) -> Result<()> {
        self.drain().await?;
        let key = &preview.meta.key;
        ensure!(
            &plan.torrent.key == key
                && !self.queue.entries().iter().any(|e| &e.torrent().key == key),
            "Список изменился, повторите добавление"
        );
        let mut reserved = plan.reserve(preview, &self.cache)?;
        let effects = self.queue.apply(now(), Input::Add(plan.torrent))?;
        reserved.committed = true;
        self.meta.insert(key.clone(), preview.meta.clone());
        self.peers.insert(key.clone(), preview.peers.clone());
        self.effects(effects).await?;
        self.drain().await
    }

    #[cfg(test)]
    async fn add(&mut self, preview: &Preview, parent: &Path, ids: Vec<u32>) -> Result<()> {
        let plan = self.plan(preview, parent, ids)?;
        ensure!(
            plan.conflicts(&preview.meta).is_empty(),
            "Требуется подтверждение"
        );
        self.commit(preview, plan).await
    }

    pub async fn remove(&mut self, key: String, with_files: bool) -> Result<()> {
        // Acknowledge the stop and drop all open handles before touching data.
        self.apply(Input::Stop(key.clone())).await?;
        let entry = self
            .queue
            .entries()
            .iter()
            .find(|e| e.torrent().key == key)
            .context("Торрент уже удалён")?;
        ensure!(entry.run_id().is_none(), "Сначала дождитесь остановки");
        if with_files {
            let t = entry.torrent();
            files::check_source(t, &self.cache)?;
            let (meta, _) =
                Meta::load(t).context("Не удалось проверить список файлов. Данные сохранены")?;
            files::remove_selected(t, &meta, &self.occupied(&key)?)?;
        }
        self.apply(Input::Forget(key)).await
    }

    async fn start(&mut self, t: &Torrent) -> Result<Arc<ManagedTorrent>> {
        files::check_source(t, &self.cache)?;
        let (meta, bytes) = Meta::load(t)?;
        let folder = t.directory.as_deref().context("Не указана папка")?;
        let storage_factory = files::before_start(t, &meta)?;
        self.meta.insert(t.key.clone(), Arc::new(meta));
        let options = AddTorrentOptions {
            // Gate network activity on the result of the local recheck.
            paused: true,
            overwrite: true,
            storage_factory,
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
            self.queue
                .entries()
                .iter()
                .map(|e| e.torrent())
                .find(|t| &t.key == key)
                .cloned()
        } else {
            None
        };
        let effects = self.queue.apply(now(), input)?;
        if configure {
            self.limits(self.queue.settings());
        }
        if let Some(t) = forgotten {
            let meta = self.meta.remove(&t.key);
            self.peers.remove(&t.key);
            files::forget(&self.cache, &t, meta.as_deref());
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
            // Piece totals can include bytes from adjacent, skipped files.
            let ids = &entry.torrent().files;
            let downloaded = if ids.is_empty() || stats.file_progress.is_empty() {
                stats.progress_bytes
            } else {
                ids.iter()
                    .filter_map(|&id| stats.file_progress.get(id as usize))
                    .sum()
            };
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
        let cache = home.path().join("profile").join("metadata");
        fs::create_dir(&seed)?;
        fs::create_dir(&target)?;
        let data = vec![71u8; 512 * 1024 + 777];
        fs::write(seed.join("test.bin"), &data)?;
        fs::write(seed.join("other.bin"), vec![1; 128 * 1024 + 511])?;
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
        let folder = target.join("seed");
        fs::create_dir(&folder)?;
        let skipped = folder.join("other.bin");
        let extra = folder.join("unrelated.txt");
        fs::write(&skipped, b"do not touch")?;
        fs::write(&extra, b"keep me")?;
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
        // Del on an active seed keeps everything, including skipped neighbours.
        restored.remove(key.clone(), false).await?;
        assert!(restored.active.is_empty() && restored.queue.entries().is_empty());
        assert_eq!(fs::read(&dest)?, data);
        assert_eq!(fs::read(&skipped)?, b"do not touch");
        // A dismissed overwrite and a stale confirmation must be harmless.
        let plan = restored.plan(&preview, &target, vec![id])?;
        assert_eq!(plan.conflicts(&preview.meta), ["test.bin"]);
        drop(plan);
        assert!(restored.add(&preview, &target, vec![id]).await.is_err());
        assert_eq!(fs::read(&dest)?, data);
        let stale = restored.plan(&preview, &target, vec![id])?;
        fs::write(&dest, b"another version")?;
        assert!(restored.commit(&preview, stale).await.is_err());
        assert!(restored.queue.entries().is_empty());
        assert_eq!(fs::read(&dest)?, b"another version");
        // Rechecking a file already on disk must not claim it as a new download.
        fs::write(&dest, &data)?;
        let matching = restored.plan(&preview, &target, vec![id])?;
        restored.commit(&preview, matching).await?;
        loop {
            restored.tick().await?;
            match restored.queue.entries()[0].status() {
                Status::Failed(e) => anyhow::bail!("recheck failed: {e}"),
                Status::Seeding => break,
                _ => tokio::time::sleep(Duration::from_millis(80)).await,
            }
        }
        restored.remove(key.clone(), true).await?;
        assert_eq!(fs::read(&dest)?, data);
        fs::write(&dest, b"another version")?;
        // Explicit overwrite repairs the data. Shift+Del only removes that file.
        let confirmed = restored.plan(&preview, &target, vec![id])?;
        restored.commit(&preview, confirmed).await?;
        loop {
            restored.tick().await?;
            match restored.queue.entries()[0].status() {
                Status::Failed(e) => anyhow::bail!("overwrite failed: {e}"),
                Status::Seeding => break,
                _ => tokio::time::sleep(Duration::from_millis(80)).await,
            }
        }
        assert_eq!(fs::read(&dest)?, data);
        restored.remove(key, true).await?;
        assert!(restored.active.is_empty() && restored.queue.entries().is_empty());
        assert!(!dest.exists());
        assert_eq!(fs::read(skipped)?, b"do not touch");
        assert_eq!(fs::read(extra)?, b"keep me");
        receiver.stop().await;
        seeder.stop().await;
        Ok(())
    }
}
