//! Experimental engine. The scheduler owns the transitions between a local
//! check, downloading and serving. No network activity during a local check.
#[cfg(test)]
mod concurrent;
mod discovery;
mod disk;
#[cfg(test)]
mod inbound;
#[cfg(test)]
mod live_upload;
#[cfg(test)]
mod reconnect;
mod seed;
mod state;
#[cfg(test)]
mod sustained;

use std::{
    collections::HashMap,
    io,
    net::{Ipv4Addr, SocketAddr, TcpListener},
    num::NonZeroU32,
    sync::{
        Arc, Mutex,
        atomic::{AtomicBool, Ordering},
        mpsc,
    },
    thread,
    time::{Duration, Instant},
};

use anyhow::{Context, Result, ensure};
use shardis_engine::{
    magnet::Magnet,
    metainfo::TorrentFile,
    network::{Network, Scope},
    storage::Layout,
    tracker::Announce,
    wire::{LiveStorage, SwarmOptions},
};
use stratum_core::Torrent;

use super::{Peer, Phase, Snapshot};
use crate::{
    files,
    handles::Handles,
    metainfo::{self, Meta, Preview, Source},
};
use disk::Disk;
use state::{Limits, State};

pub(super) struct Session {
    pub scope: Scope,
    limits: Arc<Limits>,
    // Only stopped torrents need a snapshot, keyed by the torrent, not
    // the short-lived RunId. Never persist peer addresses in SQLite.
    quarantines: HashMap<String, state::Quarantine>,
    cleanup_at: Instant,
}

fn listen(scope: Scope) -> io::Result<TcpListener> {
    let bind = match scope {
        Scope::Loopback => Ipv4Addr::LOCALHOST,
        Scope::Public => Ipv4Addr::UNSPECIFIED,
    };
    let listener = TcpListener::bind((bind, 0))?;
    listener.set_nonblocking(true)?;
    Ok(listener)
}

struct Cancel(Arc<AtomicBool>);
impl Drop for Cancel {
    fn drop(&mut self) {
        self.0.store(true, Ordering::Release);
    }
}

pub(super) async fn preview(scope: Scope, source: Source) -> Result<Preview> {
    // Dropping a Tokio blocking task only detaches the thread. Signal the
    // resolver explicitly when the add dialog or the application closes.
    let stop = Arc::new(AtomicBool::new(false));
    let _guard = Cancel(stop.clone());
    tokio::task::spawn_blocking(move || {
        let preview = match source {
            Source::File(path) => metainfo::inspect_file(&path)?,
            Source::Magnet(uri) => {
                let magnet = Magnet::parse_in(scope, &uri)
                    .context("Shardis поддерживает magnet v1 с трекером или адресом пира")?;
                ensure!(magnet.has_sources(), "Для magnet в Shardis нужен трекер (tr) или адрес пира (x.pe). Можно открыть файл .torrent");
                let listener = listen(scope)?;
                let resolved = magnet
                    .resolve_with_stop(
                        listener.local_addr()?.port(),
                        Duration::from_secs(60),
                        &stop,
                    )
                    .context("Не удалось получить метаданные от пиров")?;
                let bytes = TorrentFile::from_magnet(&resolved)?;
                metainfo::preview(bytes, resolved.peers, None)?
            }
        };
        validated(&preview.meta, &preview.bytes)?;
        Ok(preview)
    })
    .await?
}

/// The native storage journal and the wire engine must agree on every file
/// and on its original index, including gaps occupied by padding.
pub(super) fn validated(meta: &Meta, bytes: &[u8]) -> Result<TorrentFile> {
    let torrent = TorrentFile::parse(bytes)
        .context("Для Shardis нужен публичный торрент v1 без гибридной разметки")?;
    let paths = torrent
        .info
        .files()
        .iter()
        .enumerate()
        .filter(|(_, f)| !f.padding);
    ensure!(
        data_encoding::HEXLOWER
            .encode(&torrent.hash)
            .eq_ignore_ascii_case(&meta.key)
            && torrent.info.name() == meta.name
            && paths
                .map(|(i, f)| (i, f.path.join("/"), f.len))
                .eq(meta
                    .files
                    .iter()
                    .map(|f| (f.id as usize, f.name.clone(), f.size))),
        "Хеш или состав файлов не совпадает с метаданными Shardis"
    );
    torrent.info.torrent()?;
    Ok(torrent)
}

impl Session {
    pub fn new(local: bool) -> Self {
        Self {
            scope: if local {
                Scope::Loopback
            } else {
                Scope::Public
            },
            limits: Arc::default(),
            quarantines: HashMap::new(),
            cleanup_at: Instant::now(),
        }
    }
    pub(super) fn remember_quarantine(&mut self, task: &Task) {
        // The worker has joined. Preserve the original Instant deadlines,
        // even if a queue retry or interrupted start happens immediately.
        let blocked = task.state.quarantine();
        if blocked.is_empty() {
            self.forget(&task.key);
        } else {
            self.quarantines.insert(task.key.clone(), blocked);
        }
    }
    pub(super) fn expire_quarantines(&mut self, now: Instant) {
        if self.quarantines.is_empty() || now < self.cleanup_at {
            return;
        }
        self.cleanup_at = now + Duration::from_secs(30);
        self.quarantines.retain(|_, blocked| {
            blocked.retain(|_, until| *until > now);
            !blocked.is_empty()
        });
    }
    pub(super) fn forget(&mut self, key: &str) {
        self.quarantines.remove(key);
    }
    pub fn limits(&self, down: Option<NonZeroU32>, up: Option<NonZeroU32>) {
        self.limits.set(down, up);
    }
    pub fn start(
        &mut self,
        t: &Torrent,
        meta: &Meta,
        bytes: &[u8],
        peers: &[SocketAddr],
    ) -> Result<(Task, Handles)> {
        let torrent = validated(meta, bytes)?;
        let scope = self.scope;
        let listener = listen(scope)?;
        #[cfg(test)]
        let address = listener.local_addr()?;
        let (storage, handles) = files::before_native_start(t, meta)?;
        let layout = Layout::new(&torrent.info, &storage.layout(), &t.files)?;
        let state = Arc::new(State::new(
            scope,
            self.limits.clone(),
            torrent.info.length(),
        ));
        if let Some(blocked) = self.quarantines.get(&t.key) {
            state.restore_quarantine(blocked);
        }
        state.extend(peers);
        let shared = state.clone();
        let (tx, rx) = mpsc::channel();
        let join = thread::Builder::new()
            .name("shardis-transfer".into())
            .spawn(move || {
                let result = run(
                    scope,
                    &torrent,
                    listener,
                    &layout,
                    &Disk(storage, shared.stop.clone()),
                    &shared,
                    rx,
                );
                if let Err(e) = result {
                    shared.fail(format!("Shardis · {e}"));
                }
            })?;
        // A failed spawn leaves the saved deadlines in the session.
        self.forget(&t.key);
        Ok((
            Task {
                key: t.key.clone(),
                state,
                tx,
                join: Mutex::new(Some(join)),
                #[cfg(test)]
                address,
            },
            handles,
        ))
    }
}

pub(super) struct Task {
    key: String,
    state: Arc<State>,
    tx: mpsc::Sender<()>,
    join: Mutex<Option<thread::JoinHandle<()>>>,
    #[cfg(test)]
    pub address: SocketAddr,
}

impl Task {
    pub(super) fn failure(&self) -> Option<super::Failure> {
        self.state.failure()
    }

    pub(super) fn last_verified(&self) -> Option<u64> {
        self.state.last_verified()
    }

    pub fn snapshot(&self) -> Result<Snapshot> {
        // A terminated worker has already published its specific error.
        let finished = self
            .join
            .lock()
            .unwrap()
            .as_ref()
            .is_some_and(|j| j.is_finished());
        let snapshot = self.state.snapshot()?;
        ensure!(!finished, "Передача Shardis прервана");
        Ok(snapshot)
    }
    pub fn pieces(&self) -> Vec<bool> {
        self.state.pieces()
    }
    pub fn peers(&self) -> Vec<Peer> {
        self.state.connected()
    }
    pub fn report_activity(
        &self,
        queue: &mut stratum_core::Queue,
        now: u64,
        run: stratum_core::RunId,
    ) {
        let activity = self.state.take_activity();
        if activity.new_block {
            queue.note_activity(now, run);
        } else if !activity.rate_wait.is_zero() {
            queue.discount_rate_wait(now, run, activity.rate_wait);
        }
    }
    pub fn resume(&self) -> Result<()> {
        self.state.resume();
        if self.tx.send(()).is_err() {
            self.state.snapshot()?;
            anyhow::bail!("Передача уже остановлена");
        }
        Ok(())
    }
    // A disk failure sets stop before joining the discovery and upload
    // workers. Its error may only be available once the join completes.
    pub(super) fn cancel(&self) -> bool {
        let already_stopping = self.state.stop.swap(true, Ordering::AcqRel);
        let _ = self.tx.send(());
        already_stopping
    }
    pub async fn stop(&self) -> Result<()> {
        self.cancel();
        // Keep ownership across await. Cancelling stop must never detach
        // a worker that can still read or write the task's files.
        while self
            .join
            .lock()
            .unwrap()
            .as_ref()
            .is_some_and(|t| !t.is_finished())
        {
            tokio::time::sleep(Duration::from_millis(10)).await;
        }
        if let Some(join) = self.join.lock().unwrap().take() {
            join.join()
                .map_err(|_| anyhow::anyhow!("Поток Shardis аварийно завершился"))?;
        }
        Ok(())
    }
}
impl Drop for Task {
    fn drop(&mut self) {
        self.cancel();
        if let Some(join) = self.join.get_mut().unwrap().take() {
            let _ = join.join();
        }
    }
}

// An upload worker can stop the task while this thread awaits the
// scheduler's acknowledgement. A socket failure is not a scheduler message.
fn wait_for_resume(rx: &mpsc::Receiver<()>, state: &State) -> bool {
    while !state.stopped() {
        match rx.recv_timeout(Duration::from_millis(50)) {
            Ok(()) => return !state.stopped(),
            Err(mpsc::RecvTimeoutError::Timeout) => continue,
            Err(mpsc::RecvTimeoutError::Disconnected) => {
                state.stop.store(true, Ordering::Release);
                break;
            }
        }
    }
    false
}

fn run(
    scope: Scope,
    torrent: &TorrentFile,
    listener: TcpListener,
    layout: &Layout,
    disk: &Disk,
    state: &Arc<State>,
    rx: mpsc::Receiver<()>,
) -> io::Result<()> {
    let length = torrent.info.length();
    let v1 = torrent.info.torrent()?;
    let request = Announce::new(torrent.hash, listener.local_addr()?.port(), length)?;
    let options = SwarmOptions {
        timeout: Duration::from_secs(7 * 86400),
        request_timeout: Duration::from_secs(25),
        stop: state.stop.clone(),
        network: Network {
            scope,
            pex: true,
            peer_id: Some(request.peer_id),
            monitor: Some(state.clone()),
        },
    };

    let transfer = LiveStorage::new(v1, layout, disk, &options, Duration::from_secs(86400))?;
    thread::scope(|threads| {
        // This guard is dropped before scope joins the discovery worker,
        // including on storage errors and panic paths.
        let _cancel = Cancel(state.stop.clone());
        thread::Builder::new()
            .name("shardis-discovery".into())
            .spawn_scoped(threads, move || {
                while !state.stopped() {
                    if state.started.load(Ordering::Acquire) {
                        discovery::discover(scope, torrent, request, state);
                        break;
                    }
                    thread::sleep(Duration::from_millis(25));
                }
            })?;
        let uploads = thread::Builder::new()
            .name("shardis-listener".into())
            .spawn_scoped(threads, || {
                // Initial checks (including an already complete torrent) must
                // acquire the appropriate queue slot before any network I/O.
                while !state.stopped() {
                    if state.started.load(Ordering::Acquire) {
                        if let Err(e) = seed::serve(&listener, scope, &transfer, state) {
                            state.fail(format!("Shardis · Ошибка раздачи. {e}"));
                            state.stop.store(true, Ordering::Release);
                        }
                        return;
                    }
                    thread::sleep(Duration::from_millis(20));
                }
            })?;
        let mut checking = true;
        let mut scan_update = None::<Instant>;
        transfer.download(&[], |p| {
            let checked = checking && !p.checking;
            let done = p.selected_bytes == p.verified_bytes;
            if p.checking {
                if scan_update.is_none_or(|t| t.elapsed() >= Duration::from_millis(150)) {
                    state.progress(p);
                    scan_update = Some(Instant::now());
                }
            } else {
                // Pause payload reservations before the final HAVE becomes
                // visible. Existing connections survive the phase change.
                if done {
                    state.await_seed_permission();
                }
                // Commit every verified piece before announcing it. Only
                // the initial scan has a guaranteed final snapshot to flush.
                state.progress(p);
                state
                    .left
                    .store(length - p.verified_piece_bytes, Ordering::Release);
            }
            if checked && !done {
                // Hold the checked state on the same thread, acquiring
                // the scheduler's slot before any tracker or peer request.
                if !state.started.load(Ordering::Acquire) {
                    state.phase(Phase::Ready, false);
                    if !wait_for_resume(&rx, state) {
                        return;
                    }
                }
                state.wait_candidates();
            }
            checking = p.checking;
        })?;
        if state.stopped() {
            return Ok(());
        }
        state.phase(Phase::Ready, true);
        if !wait_for_resume(&rx, state) {
            return Ok(());
        }
        // Keep the same listener, verified map and upload budget when
        // the queue switches from downloading to seeding.
        uploads
            .join()
            .map_err(|_| io::Error::other("Ошибка потока раздачи"))
    })
}

#[cfg(test)]
#[test]
fn a_source_error_during_transition_stops_the_scheduler_wait() {
    let state = State::new(Scope::Loopback, Arc::default(), 64);
    let (_tx, rx) = mpsc::channel();
    state.fail("original disk error".into());
    state.stop.store(true, Ordering::Release);
    state.fail("cancelled".into());
    assert!(!wait_for_resume(&rx, &state));
    assert_eq!(
        state.snapshot().err().unwrap().to_string(),
        "original disk error"
    );
}
