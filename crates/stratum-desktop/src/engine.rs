mod backend;
mod checkpoint;
use backend::{Backend, Running};
pub use backend::{Peer, Phase, Snapshot, Sources};
mod integrity;
mod shardis;
use std::{
    collections::{HashMap, HashSet, VecDeque},
    net::SocketAddr,
    num::NonZeroU32,
    path::{Path, PathBuf},
    sync::Arc,
    time::SystemTime,
};

use anyhow::{Context, Result, ensure};
use librqbit::{ManagedTorrent, Session};
use stratum_core::{Effect, EngineKind, Input, Queue, Report, RunId, Status, Torrent, Transfer};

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

#[derive(PartialEq, Eq, Clone, Copy)]
struct Limits {
    download: Option<NonZeroU32>,
    upload: Option<NonZeroU32>,
}

struct Active {
    handle: Running,
    // Retain an invalidation across an interrupted stop/join.
    invalidated: Option<String>,
    latest: Option<Snapshot>,
    ssd: bool,
    handles: crate::handles::Handles,
}

#[derive(Clone)]
enum Failure {
    Transfer(String),
    Invalidated(String),
}

impl Failure {
    fn message(&self) -> &str {
        match self {
            Self::Transfer(message) | Self::Invalidated(message) => message,
        }
    }
}

#[derive(Default)]
struct FinalState {
    verified: Option<u64>,
    failure: Option<Failure>,
}

fn terminal(verified: Option<u64>, failure: Option<String>) -> Report {
    match verified {
        Some(downloaded) => Report::Interrupted {
            downloaded,
            failure,
        },
        None => failure.map_or(Report::Stopped, Report::Failed),
    }
}

pub struct Engine {
    pub queue: Queue,
    backend: Backend,
    limits: Option<Limits>,
    default_ssd: bool,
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
    /// Choose a single owner at startup. A preference edit only takes effect
    /// after closing the previous session and rechecking the files on disk.
    pub async fn open(queue: Queue, profile: &Path) -> Result<Self> {
        let backend = Backend::open(queue.settings().engine, profile, false).await?;
        Self::with_backend(queue, backend, profile.join("torrents"))
    }

    /// Inject an existing librqbit session for local test swarms.
    pub fn new(queue: Queue, session: Arc<Session>, cache: PathBuf) -> Self {
        Self::with_backend(queue, Backend::Rqbit(session), cache)
            .expect("librqbit rate setters are infallible")
    }

    fn with_backend(queue: Queue, backend: Backend, cache: PathBuf) -> Result<Self> {
        let meta = queue
            .entries()
            .iter()
            .filter_map(|e| {
                files::check_source(e.torrent(), &cache).ok()?;
                let (m, _) = Meta::load(e.torrent()).ok()?;
                Some((m.key.clone(), Arc::new(m)))
            })
            .collect();
        let mut engine = Self {
            default_ssd: Self::default_ssd(&queue),
            queue,
            backend,
            limits: None,
            cache,
            meta,
            active: HashMap::new(),
            integrity: integrity::Integrity::default(),
            swarms: crate::swarm::Swarms::new(),
            peers: HashMap::new(),
            pending: VecDeque::new(),
            log: VecDeque::new(),
        };
        engine.sync_limits()?;
        Ok(engine)
    }

    pub fn running_engine(&self) -> EngineKind {
        match self.backend {
            Backend::Shardis(_) => EngineKind::Shardis,
            Backend::Rqbit(_) => EngineKind::Rqbit,
            Backend::Libtorrent(_) => EngineKind::Libtorrent,
        }
    }

    fn default_ssd(queue: &Queue) -> bool {
        queue
            .settings()
            .default_directory
            .as_deref()
            .is_some_and(|path| crate::drive::is_ssd(Path::new(path)))
    }

    pub fn upload_limit_bps(&self) -> Option<NonZeroU32> {
        self.limits.and_then(|l| l.upload)
    }

    fn sync_limits(&mut self) -> Result<()> {
        // Both uploads from incomplete files and seeds consume the same
        // session budget. Prefer the slowest active volume in automatic mode.
        let all_ssd = crate::drive::all_ssd(self.default_ssd, self.active.values().map(|a| a.ssd));
        let settings = self.queue.settings();
        let limits = Limits {
            download: bps(settings.download_kib_per_sec),
            upload: settings.upload.bytes_per_second(all_ssd),
        };
        if self.limits != Some(limits) {
            self.backend.limits(limits.download, limits.upload)?;
            self.limits = Some(limits);
        }
        Ok(())
    }

    pub fn preview(
        &self,
        source: crate::metainfo::Source,
    ) -> impl Future<Output = Result<Preview>> + Send + 'static + use<> {
        let (session, own) = match &self.backend {
            Backend::Rqbit(s) => (Some(s.clone()), None),
            Backend::Libtorrent(_) => (None, None),
            Backend::Shardis(s) => (None, Some(s.scope)),
        };
        let cache = self.cache.clone();
        async move {
            use crate::metainfo::{Source, inspect, inspect_file};
            if let Some(scope) = own {
                return shardis::preview(scope, source).await;
            }
            let native = session.is_none();
            let preview = match source {
                Source::File(path) => inspect_file(&path)?,
                Source::Magnet(_) => {
                    if let Some(session) = session {
                        return inspect(session, source, vec![]).await;
                    }
                    // Only metadata discovery for BTIH magnets uses list_only.
                    // No rqbit transfer is started in libtorrent mode.
                    let resolver = backend::rqbit_session(&cache, true).await?;
                    let result = inspect(resolver.clone(), source, vec![]).await;
                    resolver.stop().await;
                    result?
                }
            };
            if native {
                // Require agreement before any path can be reserved. The
                // backend repeats the check on every start from saved data.
                shardis_libtorrent::validate(
                    &preview.bytes,
                    &preview.meta.key,
                    preview.meta.files.iter().map(|f| (f.id, f.size)).collect(),
                )
                .context("Для libtorrent нужен публичный торрент v1 без гибридной разметки")?;
            }
            Ok(preview)
        }
    }

    pub async fn shutdown(&mut self) -> Result<()> {
        // Notify every worker before waiting for any joins. Distinguish
        // pre-existing failures from interruption caused by shutdown.
        let mut runs = Vec::with_capacity(self.active.len());
        for (&run, active) in &self.active {
            let terminating = if let Running::Shardis(task) = &active.handle {
                let failed = task.failure().is_some();
                task.cancel() || failed
            } else {
                false
            };
            runs.push((run, terminating));
        }
        self.integrity.shutdown().await;
        for (run, terminating) in runs {
            let last = self.release(run).await?;
            if let Some(Failure::Invalidated(reason)) = last.failure {
                self.pending
                    .push_back(Input::Report(run, Report::Invalidated(reason)));
            } else if terminating && let Some(Failure::Transfer(reason)) = last.failure {
                let report = terminal(last.verified, Some(reason));
                self.pending.push_back(Input::Report(run, report));
            } else if let Some(downloaded) = last.verified
                && let Some(entry) = self
                    .queue
                    .entries()
                    .iter()
                    .find(|e| e.run_id() == Some(run))
                && entry.status() == Status::Downloading
                && (entry.transfer_downloaded() != downloaded || !self.pending.is_empty())
            {
                // A recheck may have found less than the saved byte count.
                // A pending recheck can also lower it before this report
                // is applied, even if it still looks current here.
                let report = if downloaded < entry.transfer_downloaded() {
                    Report::VerifiedIncomplete { downloaded }
                } else {
                    Report::Progress { downloaded }
                };
                self.pending.push_back(Input::Report(run, report));
            }
        }
        if let Backend::Rqbit(s) = &self.backend {
            s.stop().await;
        }
        // All files are closed. Retry uncommitted reports in order, but
        // never execute new start effects on exit. Run IDs are transient.
        while let Some(input) = self.pending.front() {
            self.queue.apply(now(), input.clone())?;
            self.pending.pop_front();
        }
        Ok(())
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
        if matches!(self.backend, Backend::Shardis(_)) {
            shardis::validated(&preview.meta, &preview.bytes)?;
        }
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
        self.default_ssd = Self::default_ssd(&self.queue);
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
        match &self.active.get(&run)?.handle {
            Running::Rqbit(_, h) => Some(h),
            Running::Libtorrent(_) | Running::Shardis(_) => None,
        }
    }

    pub fn snapshot(&self, run: RunId) -> Option<&Snapshot> {
        self.active.get(&run)?.latest.as_ref()
    }

    pub fn pieces(&self, run: RunId) -> Result<Vec<bool>> {
        self.active
            .get(&run)
            .context("Передача остановлена")?
            .handle
            .pieces()
    }

    pub fn connected_peers(&self, run: RunId) -> Result<Vec<Peer>> {
        self.active
            .get(&run)
            .context("Передача остановлена")?
            .handle
            .peers()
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
        let ssd = crate::drive::is_ssd(files::output(t)?);
        let peers = self
            .peers
            .get(&t.key)
            .map(Vec::as_slice)
            .unwrap_or_default();
        let (handle, handles) = self.backend.start(t, &meta, bytes, peers).await?;
        self.meta.insert(t.key.clone(), Arc::new(meta));
        Ok(Active {
            handle,
            invalidated: None,
            handles,
            latest: None,
            ssd,
        })
    }

    async fn release(&mut self, run: RunId) -> Result<FinalState> {
        let Some(active) = self.active.get(&run) else {
            return Ok(FinalState::default());
        };
        // The integrated backends remove the torrent on stop. Their last
        // available verified counters must be sampled before that boundary.
        let verified = match &active.handle {
            Running::Shardis(_) => None,
            handle => self.integrated_checkpoint(run, handle),
        };
        active.handle.stop().await?;
        if let (Backend::Shardis(session), Running::Shardis(task)) =
            (&mut self.backend, &active.handle)
        {
            session.remember_quarantine(task);
        }
        // The disk worker may already have finished the last piece before
        // the next tick. Do not checkpoint bytes from a changed release.
        let changed = active
            .latest
            .as_ref()
            .filter(|s| s.phase != Phase::Checking && !s.finished)
            .and_then(|_| active.handles.validate_released().err());
        active.handles.close();
        let mut last = match &active.handle {
            Running::Shardis(task) => FinalState {
                verified: task.last_verified(),
                failure: task.failure(),
            },
            _ => FinalState {
                verified,
                failure: None,
            },
        };
        if let Some(reason) = self
            .active
            .remove(&run)
            .and_then(|a| a.invalidated)
            .or_else(|| changed.map(|error| format!("{error:#}")))
        {
            last.failure = Some(Failure::Invalidated(reason));
        }
        Ok(last)
    }

    async fn end_run(&mut self, run: RunId, failure: Option<String>) -> Result<()> {
        let last = self.release(run).await?;
        let report = match last.failure {
            Some(Failure::Invalidated(reason)) => Report::Invalidated(reason),
            _ => terminal(last.verified, failure),
        };
        self.pending.push_back(Input::Report(run, report));
        Ok(())
    }

    /// Keep terminal acknowledgements across transient SQLite failures. A new
    /// command may only run once every prior side effect has been consumed.
    pub async fn apply(&mut self, input: Input) -> Result<()> {
        // A check awaiting a SQLite retry still owns its verified count, but
        // a newer Stop must supersede its request to resume seeding.
        if let Input::Stop(target) | Input::Forget(target) = &input {
            for pending in &mut self.pending {
                if let Input::Checked { key, seed, .. } = pending
                    && key == target
                {
                    *seed = false;
                }
            }
        }
        self.drain().await?;
        self.integrity.before_command(&input).await?;
        let changed_folder = matches!(&input, Input::Configure(s)
            if s.default_directory != self.queue.settings().default_directory)
            || matches!(&input, Input::AddAt { .. });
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
        let at = now();
        if matches!(input, Input::Tick) {
            // Collect after potentially slow stops or file checks. Use the same
            // second for all observations and the idle decision that follows.
            for (&run, active) in &self.active {
                if let Running::Shardis(t) = &active.handle {
                    t.report_activity(&mut self.queue, at, run);
                }
            }
        }
        let effects = self.queue.apply(at, input)?;
        if changed_folder {
            self.default_ssd = Self::default_ssd(&self.queue);
        }
        if let Some(t) = forgotten {
            let meta = self.meta.remove(&t.key);
            self.integrity.clear(&t.key);
            self.peers.remove(&t.key);
            self.swarms.forget(&t.key);
            if let Backend::Shardis(session) = &mut self.backend {
                session.forget(&t.key);
            }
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
                Effect::Stop { run } => self.end_run(run, None).await?,
            }
        }
        self.sync_limits()
    }

    pub fn totals(&self, key: &str) -> crate::swarm::Totals {
        self.swarms.totals(key)
    }

    pub async fn tick(&mut self) -> Result<()> {
        if let Backend::Shardis(session) = &mut self.backend {
            session.expire_quarantines(std::time::Instant::now());
        }
        self.swarms.refresh(|key| self.meta.contains_key(key));
        self.drain().await?;
        self.poll_integrity().await?;
        let runs: Vec<_> = self.active.keys().copied().collect();
        for run in runs {
            let Some(active) = self.active.get_mut(&run) else {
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
            let stats = active.handle.snapshot().and_then(|s| {
                if s.phase == Phase::Checking {
                    return Ok((s, 0)); // No byte report during the scan.
                }
                let downloaded = if matches!(active.handle, Running::Shardis(_)) {
                    // The Shardis disk worker counts only selected spans.
                    s.progress_bytes
                } else {
                    let meta = self
                        .meta
                        .get(&entry.torrent().key)
                        .context("Нет списка файлов")?;
                    checkpoint::selected_bytes(meta, entry, &s)
                        .context("Движок вернул неполные сведения о файлах")?
                };
                // Recheck earlier releases once at completion. Reopening
                // a whole directory on every seeding tick would hold up
                // every other job and interfere with access to ready files.
                let already_finished = active
                    .latest
                    .as_ref()
                    .is_some_and(|old| old.phase != Phase::Checking && old.finished);
                if (!s.finished || !already_finished)
                    && let Err(error) = active.handles.finish_verified(s.finished, &s.file_progress)
                {
                    active.invalidated = Some(format!("{error:#}"));
                    return Err(error);
                }
                Ok((s, downloaded))
            });
            let (stats, downloaded) = match stats {
                Ok((stats, downloaded)) => (active.latest.insert(stats), downloaded),
                Err(err) => {
                    self.end_run(run, Some(format!("{err:#}"))).await?;
                    self.drain().await?;
                    continue;
                }
            };
            if entry.repair_file().is_some() && stats.finished && stats.phase != Phase::Checking {
                let key = entry.torrent().key.clone();
                self.begin_check(key, self.queue.settings().seed_after_completion)
                    .await?;
                continue;
            }
            let report = match stats.phase {
                _ if entry.status() == Status::Stopping => Report::Stopped,
                Phase::Checking => Report::Checking,
                Phase::Ready if entry.complete() && !stats.finished => {
                    Report::VerifiedIncomplete { downloaded }
                }
                Phase::Ready
                    if stats.finished
                        && !entry.complete()
                        && !self.queue.settings().seed_after_completion =>
                {
                    Report::Completed { downloaded }
                }
                Phase::Ready => match active.handle.resume().await {
                    Err(e) => Report::Failed(format!("{e:#}")),
                    Ok(()) if !stats.finished => Report::VerifiedIncomplete { downloaded },
                    Ok(()) if !entry.complete() => Report::Completed { downloaded },
                    Ok(()) => continue,
                },
                Phase::Live if stats.finished && !entry.complete() => {
                    Report::Completed { downloaded }
                }
                Phase::Live if !entry.complete() => Report::Progress { downloaded },
                Phase::Live => continue,
            };
            match report {
                Report::Stopped => self.end_run(run, None).await?,
                Report::Failed(error) => self.end_run(run, Some(error)).await?,
                other => self.pending.push_back(Input::Report(run, other)),
            }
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

    pub(super) async fn local(path: &Path) -> Result<Arc<Session>> {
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

    fn client(db: &Path, rq: &Arc<Session>, cache: PathBuf, choice: EngineKind) -> Result<Engine> {
        let mut queue = Queue::open(db)?;
        if queue.settings().engine != choice {
            let mut settings = queue.settings().clone();
            settings.engine = choice;
            queue.apply(now(), Input::Configure(settings))?;
        }
        let backend = match choice {
            EngineKind::Libtorrent => Backend::Libtorrent(shardis_libtorrent::Session::new(true)?),
            EngineKind::Shardis => Backend::Shardis(shardis::Session::new(true)),
            EngineKind::Rqbit => Backend::Rqbit(rq.clone()),
        };
        Engine::with_backend(queue, backend, cache)
    }

    fn listen_addr(engine: &Engine) -> SocketAddr {
        match &engine.backend {
            Backend::Shardis(_) => engine
                .active
                .values()
                .find_map(|active| match &active.handle {
                    Running::Shardis(t) => Some(t.address),
                    _ => None,
                })
                .unwrap(),
            Backend::Rqbit(s) => s.listen_addr().unwrap(),
            Backend::Libtorrent(s) => ([127, 0, 0, 1], s.listen_port()).into(),
        }
    }

    #[tokio::test(flavor = "multi_thread", worker_threads = 2)]
    async fn preference_waits_for_restart_but_upload_limit_is_live() -> Result<()> {
        use stratum_core::UploadLimit;
        let home = tempfile::tempdir()?;
        let db = home.path().join("queue.sqlite");
        let cache = home.path().join("torrents");
        let rq = local(home.path()).await?;
        let queue = Queue::open(&db)?;
        assert_eq!(queue.settings().engine, EngineKind::Libtorrent);
        let backend = Backend::open(queue.settings().engine, home.path(), true).await?;
        let mut engine = Engine::with_backend(queue, backend, cache.clone())?;
        let assert_rate = |engine: &Engine, expected: u32| -> Result<()> {
            let actual = match &engine.backend {
                Backend::Shardis(_) => unreachable!(),
                Backend::Libtorrent(s) => s.limits()?.1,
                Backend::Rqbit(s) => s.ratelimits.get_upload_bps().map_or(0, NonZeroU32::get),
            };
            assert_eq!(actual, expected);
            assert_eq!(
                engine.upload_limit_bps().map_or(0, NonZeroU32::get),
                expected
            );
            Ok(())
        };
        assert_rate(&engine, 1_250_000)?;
        let mut pref = engine.queue.settings().clone();
        pref.engine = EngineKind::Rqbit;
        pref.upload = UploadLimit::Mbps(NonZeroU32::new(100).unwrap());
        engine.apply(Input::Configure(pref.clone())).await?;
        assert_eq!(engine.running_engine(), EngineKind::Libtorrent);
        assert_rate(&engine, 12_500_000)?;
        pref.upload = UploadLimit::Unlimited;
        engine.apply(Input::Configure(pref)).await?;
        assert_rate(&engine, 0)?;
        engine.shutdown().await?;
        drop(engine);
        let queue = Queue::open(&db)?;
        assert_eq!(queue.settings().engine, EngineKind::Rqbit);
        let mut engine = Engine::new(queue, rq, cache);
        assert_eq!(engine.running_engine(), EngineKind::Rqbit);
        assert_rate(&engine, 0)?;
        for (limit, expected) in [
            (UploadLimit::Auto, 1_250_000),
            (UploadLimit::Mbps(NonZeroU32::new(50).unwrap()), 6_250_000),
            (
                UploadLimit::LegacyKib(NonZeroU32::new(119).unwrap()),
                121_856,
            ),
            (UploadLimit::Unlimited, 0),
        ] {
            let mut pref = engine.queue.settings().clone();
            pref.upload = limit;
            engine.apply(Input::Configure(pref)).await?;
            assert_rate(&engine, expected)?;
        }
        engine.shutdown().await
    }

    pub(super) fn assert_available(path: &Path) -> Result<()> {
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
        launch(EngineKind::Shardis).await?;
        launch(EngineKind::Libtorrent).await?;
        launch(EngineKind::Rqbit).await
    }

    #[cfg(windows)]
    async fn launch(choice: EngineKind) -> Result<()> {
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
        let mut engine = client(
            &home.path().join("queue.db"),
            &session,
            home.path().join("profile/metadata"),
            choice,
        )?;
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
        tokio::time::timeout(Duration::from_secs(60), transfer(EngineKind::Rqbit)).await?
    }

    #[tokio::test(flavor = "multi_thread", worker_threads = 2)]
    async fn shardis_two_torrents_share_a_live_upload_limit() -> Result<()> {
        use librqbit_sha1_wrapper::{ISha1, Sha1};
        use shardis_engine::metainfo::TorrentFile;
        use std::{
            io::{Read, Seek},
            time::Instant,
        };

        let home = tempfile::tempdir()?;
        let root = home.path().join("files");
        fs::create_dir(&root)?;
        let mut engine = Engine::with_backend(
            Queue::open(home.path().join("queue.sqlite"))?,
            Backend::Shardis(shardis::Session::new(true)),
            home.path().join("profile/torrents"),
        )?;
        let mut jobs = Vec::new();
        for name in ["one", "two"] {
            let data = vec![name.as_bytes()[0]; 131072];
            fs::write(root.join(name), &data)?;
            let mut bytes =
                format!("d4:infod6:lengthi131072e4:name3:{name}12:piece lengthi131072e6:pieces20:")
                    .into_bytes();
            let mut digest = Sha1::new();
            digest.update(&data);
            bytes.extend_from_slice(&digest.finish());
            bytes.extend_from_slice(b"ee");
            let torrent = TorrentFile::parse(&bytes)?;
            let preview = crate::metainfo::preview(bytes, vec![], None)?;
            let plan = engine.plan(&preview, &root, vec![0], false)?;
            engine.commit(&preview, plan).await?;
            let deadline = Instant::now() + Duration::from_secs(8);
            loop {
                engine.tick().await?;
                let entry = engine
                    .queue
                    .entries()
                    .iter()
                    .find(|e| e.torrent().key == preview.meta.key)
                    .unwrap();
                if let Status::Failed(message) = entry.status() {
                    anyhow::bail!("{message}");
                }
                if entry.status() == Status::Seeding {
                    let run = entry.run_id().unwrap();
                    let Running::Shardis(task) = &engine.active[&run].handle else {
                        unreachable!()
                    };
                    jobs.push((task.address, torrent, data));
                    break;
                }
                ensure!(Instant::now() < deadline, "seed did not start");
                tokio::time::sleep(Duration::from_millis(25)).await;
            }
        }
        let mut settings = engine.queue.settings().clone();
        settings.upload = stratum_core::UploadLimit::Mbps(NonZeroU32::new(1).unwrap());
        engine.apply(Input::Configure(settings)).await?;
        let transfer = |(addr, torrent, data): (SocketAddr, TorrentFile, Vec<u8>)| {
            tokio::task::spawn_blocking(move || -> Result<()> {
                let mut file = tempfile::tempfile()?;
                torrent.info.torrent()?.download(addr, &mut file)?;
                file.rewind()?;
                let mut saved = Vec::new();
                file.read_to_end(&mut saved)?;
                ensure!(data == saved, "corrupt file");
                Ok(())
            })
        };
        let start = Instant::now();
        let a = transfer(jobs.pop().unwrap());
        let b = transfer(jobs.pop().unwrap());
        let (first, second) = tokio::join!(a, b);
        first??;
        second??;
        // The first of sixteen blocks can start immediately. At 125,000
        // bytes/s the other fifteen must take at least 1.966 seconds.
        assert!(start.elapsed() >= Duration::from_millis(1900));
        // A receiving thread can finish between write_all and the seeder's
        // accounting callback. Let the next UI tick observe both completions.
        let deadline = Instant::now() + Duration::from_secs(3);
        loop {
            engine.tick().await?;
            let sent = engine
                .active
                .values()
                .map(|a| a.latest.as_ref().unwrap().uploaded_bytes)
                .sum::<u64>();
            if sent == 262144 {
                break;
            }
            ensure!(
                sent < 262144 && Instant::now() < deadline,
                "unexpected upload count {sent}"
            );
            tokio::time::sleep(Duration::from_millis(25)).await;
        }
        engine.shutdown().await
    }

    #[tokio::test(flavor = "multi_thread", worker_threads = 2)]
    async fn shardis_rejects_mismatched_paths_and_stops_serving_changed_bytes() -> Result<()> {
        use librqbit_sha1_wrapper::{ISha1, Sha1};
        use std::{io::Write, net::TcpStream};
        let home = tempfile::tempdir()?;
        let cache = home.path().join("profile/torrents");
        let target = home.path().join("downloads");
        fs::create_dir(&target)?;
        let mut engine = Engine::with_backend(
            Queue::open(home.path().join("queue.sqlite"))?,
            Backend::Shardis(shardis::Session::new(true)),
            cache.clone(),
        )?;
        let mut bytes = b"d4:infod6:lengthi3e4:name3:abc12:piece lengthi16384e6:pieces20:".to_vec();
        let mut piece = Sha1::new();
        piece.update(b"abc");
        bytes.extend_from_slice(&piece.finish());
        bytes.extend_from_slice(b"ee");
        let hash = shardis_engine::metainfo::TorrentFile::parse(&bytes)?.hash;
        let mut wrong = crate::metainfo::preview(bytes.clone(), vec![], None)?;
        Arc::get_mut(&mut wrong.meta).unwrap().files[0].name = "xyz".into();
        let plan = engine.plan(&wrong, &target, vec![0], false)?;
        assert!(engine.commit(&wrong, plan).await.is_err());
        assert!(!cache.exists() && !target.join("xyz").exists());

        let path = target.join("abc");
        fs::write(&path, b"abc")?;
        let preview = crate::metainfo::preview(bytes, vec![], None)?;
        let plan = engine.plan(&preview, &target, vec![0], false)?;
        engine.commit(&preview, plan).await?;
        tokio::time::timeout(Duration::from_secs(8), wait_for_seed(&mut engine))
            .await
            .context("offline verification timed out")??;
        assert_available(&path)?;
        let addr = listen_addr(&engine);
        // Keep a second connection in a partial handshake. It must not be
        // counted as a peer, and cannot keep the seeder alive after failure.
        let _quiet = TcpStream::connect_timeout(&addr, Duration::from_secs(2))?;
        tokio::time::sleep(Duration::from_millis(100)).await;
        let run = engine.queue.entries()[0].run_id().unwrap();
        assert!(engine.connected_peers(run)?.is_empty());
        fs::write(&path, b"bad")?;
        let mut peer = TcpStream::connect_timeout(&addr, Duration::from_secs(2))?;
        peer.set_write_timeout(Some(Duration::from_secs(2)))?;
        peer.write_all(b"\x13BitTorrent protocol\0\0\0\0\0\0\0\0")?;
        peer.write_all(&hash)?;
        peer.write_all(&[42; 20])?;
        peer.write_all(&[
            0, 0, 0, 1, 2, 0, 0, 0, 13, 6, 0, 0, 0, 0, 0, 0, 0, 0, 0, 0, 0, 3,
        ])?;
        tokio::time::timeout(Duration::from_secs(5), async {
            loop {
                engine.tick().await?;
                if let Status::Failed(message) = engine.queue.entries()[0].status() {
                    ensure!(message.contains("проверить файлы"), "{message}");
                    break;
                }
                tokio::time::sleep(Duration::from_millis(30)).await;
            }
            Ok::<_, anyhow::Error>(())
        })
        .await
        .context("seeder did not finish shutting down after local read failure")??;
        assert!(engine.active.is_empty());
        assert_available(&path)?;
        assert_eq!(fs::read(path)?, b"bad");
        Ok(())
    }

    #[tokio::test(flavor = "multi_thread", worker_threads = 3)]
    async fn shardis_swarm() -> Result<()> {
        tokio::time::timeout(Duration::from_secs(90), transfer(EngineKind::Shardis)).await?
    }

    #[tokio::test(flavor = "multi_thread", worker_threads = 3)]
    async fn libtorrent_swarm() -> Result<()> {
        tokio::time::timeout(Duration::from_secs(90), transfer(EngineKind::Libtorrent)).await?
    }

    #[tokio::test(flavor = "multi_thread", worker_threads = 3)]
    async fn switch_backends_keeps_the_saved_queue_and_rechecks_data() -> Result<()> {
        tokio::time::timeout(Duration::from_secs(60), switch_backends()).await?
    }

    async fn switch_backends() -> Result<()> {
        use stratum_core::UploadLimit;
        let home = tempfile::tempdir()?;
        let profile = home.path().join("profile");
        fs::create_dir(&profile)?;
        let db = profile.join("queue.sqlite");
        let cache = profile.join("torrents");
        let origin = home.path().join("origin");
        let output = home.path().join("выбрано");
        fs::create_dir(&origin)?;
        fs::create_dir(&output)?;
        let bytes = vec![71u8; 32768 + 811];
        let path = origin.join("clip.bin");
        fs::write(&path, &bytes)?;
        let seed = local(&origin).await?;
        let (meta, h) = seed
            .create_and_serve_torrent(
                &path,
                CreateTorrentOptions {
                    piece_length: Some(32768),
                    ..Default::default()
                },
            )
            .await?;
        h.wait_until_completed().await?;
        let source = home.path().join("clip.torrent");
        fs::write(&source, meta.as_bytes()?)?;
        let rq = local(&output).await?;
        let mut engine = client(&db, &rq, cache.clone(), EngineKind::Libtorrent)?;
        let mut preview = engine.preview(Source::File(source)).await?;
        preview.peers.push(seed.listen_addr().unwrap());
        let key = preview.meta.key.clone();
        engine.add(&preview, &output, vec![0]).await?;
        wait_for_seed(&mut engine).await?;
        let dest = output.join("clip.bin");
        assert_eq!(fs::read(&dest)?, bytes);
        seed.stop().await;
        let mut settings = engine.queue.settings().clone();
        settings.engine = EngineKind::Rqbit;
        settings.upload = UploadLimit::Mbps(NonZeroU32::new(27).unwrap());
        engine.apply(Input::Configure(settings)).await?;
        assert_eq!(engine.running_engine(), EngineKind::Libtorrent);
        assert_eq!(engine.queue.entries()[0].status(), Status::Seeding);
        engine.shutdown().await?;
        drop(engine);
        assert_available(&dest)?;

        // No peer is available to refill a discarded or truncated download.
        let queue = Queue::open(&db)?;
        assert_eq!(queue.settings().engine, EngineKind::Rqbit);
        let mut engine = Engine::new(queue, rq, cache.clone());
        assert_eq!(engine.upload_limit_bps().unwrap().get(), 3_375_000);
        engine.tick().await?;
        loop {
            engine.tick().await?;
            let entry = &engine.queue.entries()[0];
            assert_eq!(entry.torrent().key, key);
            if let Status::Failed(reason) = entry.status() {
                anyhow::bail!("handoff failed: {reason}");
            }
            if entry
                .run_id()
                .and_then(|id| engine.snapshot(id))
                .is_some_and(|s| s.phase == Phase::Live && s.finished)
            {
                break;
            }
            tokio::time::sleep(Duration::from_millis(40)).await;
        }
        let mut settings = engine.queue.settings().clone();
        settings.engine = EngineKind::Shardis;
        engine.apply(Input::Configure(settings)).await?;
        engine.shutdown().await?;
        drop(engine);
        let queue = Queue::open(&db)?;
        assert_eq!(queue.settings().engine, EngineKind::Shardis);
        let backend = Backend::open(queue.settings().engine, &profile, true).await?;
        let mut engine = Engine::with_backend(queue, backend, cache.clone())?;
        loop {
            engine.tick().await?;
            let e = &engine.queue.entries()[0];
            if let Status::Failed(reason) = e.status() {
                anyhow::bail!("Shardis handoff failed: {reason}");
            }
            if e.run_id()
                .and_then(|id| engine.snapshot(id))
                .is_some_and(|s| s.phase == Phase::Live && s.finished)
            {
                break;
            }
            tokio::time::sleep(Duration::from_millis(40)).await;
        }
        assert_available(&dest)?;
        let mut settings = engine.queue.settings().clone();
        settings.engine = EngineKind::Libtorrent;
        engine.apply(Input::Configure(settings)).await?;
        engine.shutdown().await?;
        drop(engine);
        assert_available(&dest)?;
        let mut edited = bytes.clone();
        edited[32768] ^= 1;
        fs::write(&dest, &edited)?;

        // The new engine may not keep the old completion bit after an edit.
        let queue = Queue::open(&db)?;
        assert_eq!(queue.settings().engine, EngineKind::Libtorrent);
        let backend = Backend::open(queue.settings().engine, &profile, true).await?;
        let mut engine = Engine::with_backend(queue, backend, cache)?;
        loop {
            engine.tick().await?;
            let e = &engine.queue.entries()[0];
            if let Status::Failed(reason) = e.status() {
                anyhow::bail!("reverse handoff failed: {reason}");
            }
            if e.status() == Status::Downloading && !e.complete() {
                assert_eq!(e.downloaded(), 32768);
                break;
            }
            tokio::time::sleep(Duration::from_millis(40)).await;
        }
        engine.remove(key, false).await?;
        assert_eq!(fs::read(dest)?, edited);
        Ok(())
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

    async fn transfer(choice: EngineKind) -> Result<()> {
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
        let mut engine = client(&db, &receiver, cache.clone(), choice)?;
        if choice == EngineKind::Shardis {
            let from_file = engine.preview(Source::File(path.clone())).await?;
            let from_magnet = engine
                .preview(Source::Magnet(format!(
                    "{}&x.pe={peer}",
                    torrent.as_magnet()
                )))
                .await?;
            assert_eq!(from_file.meta.key, from_magnet.meta.key);
            assert!(from_magnet.peers.contains(&peer));
        }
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
        downstream_preview.peers = vec![listen_addr(&engine)];
        let run = engine.queue.entries()[0].run_id().unwrap();
        assert_eq!(
            engine.snapshot(run).unwrap().file_progress[id as usize],
            data.len() as u64
        );
        assert!(engine.pieces(run)?.into_iter().any(|bit| bit));
        engine.connected_peers(run)?;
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
                .any(|a| a.handle.snapshot().is_ok_and(|s| s.uploaded_bytes > 0))
        );
        downstream.remove(key.clone(), true).await?;
        third.stop().await;
        assert_available(&dest)?;
        engine.apply(Input::Stop(key.clone())).await?;
        assert_available(&dest)?;
        drop(engine);
        let mut restored = client(&db, &receiver, cache.clone(), choice)?;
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
        let mut restored = client(&db, &receiver, cache, choice)?;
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
