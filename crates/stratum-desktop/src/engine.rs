mod integrity;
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

struct Active {
    handle: Arc<ManagedTorrent>,
    handles: crate::handles::Handles,
}

pub struct Engine {
    pub queue: Queue,
    pub session: Arc<Session>,
    pub meta: HashMap<String, Arc<Meta>>,
    active: HashMap<RunId, Active>,
    integrity: integrity::Integrity,
    pub log: VecDeque<String>,
    swarms: crate::swarm::Swarms,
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
            integrity: integrity::Integrity::default(),
            swarms: crate::swarm::Swarms::new(),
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

    pub fn plan(
        &self,
        preview: &Preview,
        parent: &Path,
        ids: Vec<u32>,
        subfolder: bool,
    ) -> Result<Plan> {
        ensure!(
            !self
                .queue
                .entries()
                .iter()
                .any(|e| e.torrent().key == preview.meta.key),
            "Торрент уже в списке"
        );
        Plan::new(
            preview,
            &self.cache,
            parent,
            ids,
            subfolder,
            &self.occupied("")?,
        )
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
        let effects = self.queue.apply(
            now(),
            Input::AddAt {
                torrent: plan.torrent,
                parent: plan.parent,
                subfolder: plan.subfolder,
            },
        )?;
        reserved.committed = true;
        self.meta.insert(key.clone(), preview.meta.clone());
        self.peers.insert(key.clone(), preview.peers.clone());
        self.effects(effects).await?;
        self.drain().await
    }

    #[cfg(test)]
    async fn add(&mut self, preview: &Preview, parent: &Path, ids: Vec<u32>) -> Result<()> {
        let plan = self.plan(preview, parent, ids, preview.meta.multi)?;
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

    pub fn handle(&self, run: RunId) -> Option<&Arc<ManagedTorrent>> {
        self.active.get(&run).map(|a| &a.handle)
    }

    async fn start(&mut self, t: &Torrent, repair: Option<u32>) -> Result<Active> {
        files::check_source(t, &self.cache)?;
        let (meta, bytes) = Meta::load(t)?;
        let mut scope;
        let t = if let Some(id) = repair {
            ensure!(
                files::selected(&t.files, id) && meta.files.iter().any(|f| f.id == id),
                "Неверный файл для восстановления"
            );
            scope = t.clone();
            scope.files = vec![id];
            &scope
        } else {
            t
        };
        let folder = t.directory.as_deref().context("Не указана папка")?;
        let (storage_factory, handles) = files::before_start(t, &meta)?;
        self.meta.insert(t.key.clone(), Arc::new(meta));
        let options = AddTorrentOptions {
            // Gate network activity on the result of the local recheck.
            paused: true,
            overwrite: true,
            storage_factory: Some(storage_factory),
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
            AddTorrentResponse::Added(_, handle) => Ok(Active { handle, handles }),
            _ => anyhow::bail!("Движок уже обслуживает этот торрент"),
        }
    }

    async fn release(&mut self, run: RunId) -> Result<()> {
        if let Some(active) = self.active.get(&run) {
            self.session
                .delete(active.handle.id().into(), false)
                .await?;
            active.handles.close();
            self.active.remove(&run);
        }
        Ok(())
    }

    /// Keep terminal acknowledgements across transient SQLite failures. A new
    /// command may only run once every prior side effect has been consumed.
    pub async fn apply(&mut self, input: Input) -> Result<()> {
        self.drain().await?;
        self.integrity.before_command(&input).await?;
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
            self.integrity.clear(&t.key);
            self.peers.remove(&t.key);
            self.swarms.forget(&t.key);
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
                    let repair = self
                        .queue
                        .entries()
                        .iter()
                        .find(|e| e.run_id() == Some(run))
                        .and_then(|e| e.repair_file());
                    match self.start(&torrent, repair).await {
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

    pub fn totals(&self, key: &str) -> crate::swarm::Totals {
        self.swarms.totals(key)
    }

    pub async fn tick(&mut self) -> Result<()> {
        self.swarms.refresh(|key| self.meta.contains_key(key));
        self.drain().await?;
        self.poll_integrity().await?;
        let runs: Vec<_> = self.active.keys().copied().collect();
        for run in runs {
            let Some(active) = self.active.get(&run) else {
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
            let handle = &active.handle;
            let stats = handle.stats();
            active
                .handles
                .finish_verified(stats.finished, &stats.file_progress);
            // Piece totals can include bytes from adjacent, skipped files.
            let repair = entry.repair_file();
            if repair.is_some()
                && stats.finished
                && matches!(stats.state, State::Paused | State::Live)
            {
                let key = entry.torrent().key.clone();
                self.begin_check(key, self.queue.settings().seed_after_completion)
                    .await?;
                continue;
            }
            let ids = repair.as_slice();
            let ids = if ids.is_empty() {
                &entry.torrent().files[..]
            } else {
                ids
            };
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

    fn assert_available(path: &Path) -> Result<()> {
        #[cfg(windows)]
        {
            use std::os::windows::fs::OpenOptionsExt;
            fs::OpenOptions::new()
                .read(true)
                .write(true)
                .share_mode(0)
                .open(path)
                .context("Windows refused exclusive access to completed file")?;
        }
        #[cfg(target_os = "linux")]
        {
            let path = path.canonicalize()?;
            for fd in fs::read_dir("/proc/self/fd")? {
                assert_ne!(
                    fs::read_link(fd?.path()).ok().as_ref(),
                    Some(&path),
                    "a file handle survived"
                );
            }
        }
        Ok(())
    }

    // Build the fixture ourselves, verify it byte-for-byte, then ask Windows
    // to run and delete it without stopping the torrent.
    #[cfg(windows)]
    #[tokio::test(flavor = "multi_thread", worker_threads = 3)]
    async fn launch_and_delete_during_seeding() -> Result<()> {
        let home = tempfile::tempdir()?;
        let source = home.path().join("seed");
        let target = home.path().join("downloads");
        fs::create_dir(&source)?;
        fs::create_dir(&target)?;
        fs::write(
            source.join("fixture.rs"),
            r#"fn main(){println!("test fixture");}"#,
        )?;
        let compiled = std::process::Command::new("rustc")
            .current_dir(&source)
            .args(["fixture.rs", "-o", "fixture.exe"])
            .status()?;
        ensure!(compiled.success(), "test fixture did not compile");
        let exe = source.join("fixture.exe");
        let bytes = fs::read(&exe)?;
        let seed = local(&source).await?;
        let (torrent, handle) = seed
            .create_and_serve_torrent(&exe, CreateTorrentOptions::default())
            .await?;
        handle.wait_until_completed().await?;
        let path = home.path().join("fixture.torrent");
        fs::write(&path, torrent.as_bytes()?)?;
        let session = local(&target).await?;
        let preview = inspect(
            session.clone(),
            Source::File(path),
            vec![seed.listen_addr().unwrap()],
        )
        .await?;
        let mut engine = Engine::new(
            Queue::open(home.path().join("queue.db"))?,
            session.clone(),
            home.path().join("profile/metadata"),
        );
        engine.add(&preview, &target, vec![0]).await?;
        tokio::time::timeout(Duration::from_secs(40), async {
            loop {
                engine.tick().await?;
                match engine.queue.entries()[0].status() {
                    Status::Failed(e) => anyhow::bail!("transfer failed: {e}"),
                    Status::Seeding => break,
                    _ => tokio::time::sleep(Duration::from_millis(80)).await,
                }
            }
            Ok::<_, anyhow::Error>(())
        })
        .await??;
        let copy = target.join("fixture.exe");
        assert_available(&copy)?;
        assert_eq!(fs::read(&copy)?, bytes);
        let output = std::process::Command::new(&copy)
            .current_dir(&target)
            .output()?;
        assert!(output.status.success());
        assert_eq!(
            String::from_utf8_lossy(&output.stdout).trim(),
            "test fixture"
        );
        assert_eq!(engine.queue.entries()[0].status(), Status::Seeding);
        fs::remove_file(&copy)?;
        engine.tick().await?;
        assert!(!copy.exists());
        engine.remove(preview.meta.key.clone(), false).await?;
        session.stop().await;
        seed.stop().await;
        Ok(())
    }

    #[tokio::test(flavor = "multi_thread", worker_threads = 3)]
    async fn local_swarm() -> Result<()> {
        tokio::time::timeout(Duration::from_secs(45), transfer()).await?
    }

    async fn wait_for_seed(engine: &mut Engine) -> Result<()> {
        loop {
            engine.tick().await?;
            match engine.queue.entries()[0].status() {
                Status::Failed(e) => anyhow::bail!("download failed: {e}"),
                Status::Seeding => return Ok(()),
                _ => tokio::time::sleep(Duration::from_millis(80)).await,
            }
        }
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
        assert_available(&dest)?;

        // A third client can still get the file from us (including a boundary
        // piece) after we have dropped all write handles.
        let third_dir = home.path().join("third");
        fs::create_dir(&third_dir)?;
        let third = local(&third_dir).await?;
        let mut downstream = Engine::new(
            Queue::open(home.path().join("third.db"))?,
            third.clone(),
            home.path().join("third-profile/metadata"),
        );
        let mut downstream_preview = magnet;
        downstream_preview.peers = vec![receiver.listen_addr().unwrap()];
        downstream
            .add(&downstream_preview, &third_dir, vec![id])
            .await?;
        loop {
            downstream.tick().await?;
            match downstream.queue.entries()[0].status() {
                Status::Failed(e) => anyhow::bail!("on-demand seeding failed: {e}"),
                Status::Seeding => break,
                _ => tokio::time::sleep(Duration::from_millis(80)).await,
            }
        }
        assert_eq!(fs::read(third_dir.join("seed/test.bin"))?, data);
        assert!(
            engine
                .active
                .values()
                .any(|a| a.handle.stats().uploaded_bytes > 0)
        );
        downstream.remove(key.clone(), true).await?;
        third.stop().await;
        assert_available(&dest)?;
        engine.apply(Input::Stop(key.clone())).await?;
        assert_available(&dest)?;
        drop(engine);
        let mut restored = Engine::new(Queue::open(&db)?, receiver.clone(), cache.clone());
        restored.tick().await?;
        assert_eq!(restored.queue.entries()[0].status(), Status::Stopped);
        assert_eq!(
            restored.queue.settings().default_directory.as_deref(),
            target.to_str()
        );
        assert_eq!(restored.queue.settings().create_subfolder, Some(true));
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
        // A manual check reads boundary data from scratch, never the skipped neighbour.
        restored.verify(key.clone()).await?;
        while restored.checking(&key) {
            tokio::time::sleep(Duration::from_millis(30)).await;
            restored.tick().await?;
        }
        assert!(
            restored.queue.entries()[0].complete(),
            "{:?}",
            restored.audit(&key)
        );
        restored.apply(Input::Stop(key.clone())).await?;
        let mut corrupt = data.clone();
        corrupt[70_000] ^= 1;
        fs::write(&dest, &corrupt)?;
        restored.verify(key.clone()).await?;
        while restored.checking(&key) {
            tokio::time::sleep(Duration::from_millis(30)).await;
            restored.tick().await?;
        }
        assert!(restored.audit(&key).unwrap().mismatched.contains(&id));
        assert_eq!(fs::read(&dest)?, corrupt);
        assert!(restored.active.is_empty());
        fs::remove_file(&dest)?;
        loop {
            restored.tick().await?;
            if restored
                .audit(&key)
                .is_some_and(|a| a.missing.contains(&id))
            {
                break;
            }
            tokio::time::sleep(Duration::from_millis(50)).await;
        }
        assert!(restored.apply(Input::Resume(key.clone())).await.is_err());
        assert!(!dest.exists() && !restored.queue.entries()[0].complete());
        assert!(restored.repair(key.clone(), Some(1 - id)).await.is_err());
        drop(restored);
        let mut restored = Engine::new(Queue::open(&db)?, receiver.clone(), cache);
        restored.peers.insert(key.clone(), vec![peer]);
        restored.tick().await?;
        assert!(!dest.exists());
        restored.apply(Input::Resume(key.clone())).await?;
        assert!(matches!(
            restored.queue.entries()[0].status(),
            Status::Failed(_)
        ));
        assert!(!dest.exists());
        restored.repair(key.clone(), Some(id)).await?;
        loop {
            restored.tick().await?;
            match restored.queue.entries()[0].status() {
                Status::Failed(e) => anyhow::bail!("single recovery failed: {e}"),
                Status::Seeding => break,
                _ => tokio::time::sleep(Duration::from_millis(80)).await,
            }
        }
        assert_eq!(fs::read(&dest)?, data);
        // Del on an active seed keeps everything, including skipped neighbours.
        restored.remove(key.clone(), false).await?;
        assert!(restored.active.is_empty() && restored.queue.entries().is_empty());
        assert_eq!(fs::read(&dest)?, data);
        assert_eq!(fs::read(&skipped)?, b"do not touch");
        // A dismissed overwrite and a stale confirmation must be harmless.
        let plan = restored.plan(&preview, &target, vec![id], true)?;
        assert_eq!(plan.conflicts(&preview.meta), ["test.bin"]);
        drop(plan);
        assert!(restored.add(&preview, &target, vec![id]).await.is_err());
        assert_eq!(fs::read(&dest)?, data);
        let stale = restored.plan(&preview, &target, vec![id], true)?;
        fs::write(&dest, b"another version")?;
        assert!(restored.commit(&preview, stale).await.is_err());
        assert!(restored.queue.entries().is_empty());
        assert_eq!(fs::read(&dest)?, b"another version");
        // Rechecking a file already on disk must not claim it as a new download.
        fs::write(&dest, &data)?;
        let matching = restored.plan(&preview, &target, vec![id], true)?;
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
        let confirmed = restored.plan(&preview, &target, vec![id], true)?;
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
        restored.remove(key.clone(), true).await?;
        assert!(restored.active.is_empty() && restored.queue.entries().is_empty());
        assert!(!dest.exists());
        assert_eq!(fs::read(&skipped)?, b"do not touch");
        // Recover exactly one of two deleted files. No recreation of its neighbour.
        let both = home.path().join("both");
        fs::create_dir(&both)?;
        let plan = restored.plan(&preview, &both, preview.selected.clone(), false)?;
        restored.commit(&preview, plan).await?;
        wait_for_seed(&mut restored).await?;
        let one = both.join("test.bin");
        let two = both.join("other.bin");
        fs::remove_file(&one)?;
        fs::remove_file(&two)?;
        while !restored
            .audit(&key)
            .is_some_and(|report| report.missing.len() == 2)
        {
            restored.tick().await?;
            tokio::time::sleep(Duration::from_millis(50)).await;
        }
        assert!(restored.active.is_empty());
        restored.repair(key.clone(), Some(id)).await?;
        loop {
            restored.tick().await?;
            if let Status::Failed(reason) = restored.queue.entries()[0].status() {
                ensure!(
                    restored
                        .audit(&key)
                        .is_some_and(|a| a.missing.contains(&(1 - id))),
                    "{reason}"
                );
                break;
            }
            tokio::time::sleep(Duration::from_millis(50)).await;
        }
        assert!(!two.exists());
        assert_eq!(fs::read(&one)?, data);
        restored.repair(key.clone(), None).await?;
        wait_for_seed(&mut restored).await?;
        assert_eq!(fs::read(&one)?, data);
        assert_eq!(fs::read(&two)?, fs::read(seed.join("other.bin"))?);
        restored.remove(key, true).await?;
        assert!(both.is_dir());
        assert_eq!(fs::read(extra)?, b"keep me");
        receiver.stop().await;
        seeder.stop().await;
        Ok(())
    }
}
