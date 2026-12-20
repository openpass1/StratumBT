//! Experimental engine. The scheduler owns the transitions between a local
//! check, downloading and serving. No network activity during a local check.
mod discovery;
mod disk;
mod seed;
mod state;

use std::{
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
    wire::SwarmOptions,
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
        }
    }
    pub fn limits(&self, down: Option<NonZeroU32>, up: Option<NonZeroU32>) {
        self.limits.set(down, up);
    }
    pub fn start(
        &self,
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
                    &Disk(storage),
                    &shared,
                    rx,
                );
                if let Err(e) = result {
                    shared.fail(format!("Shardis · {e}"));
                }
            })?;
        Ok((
            Task {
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
    state: Arc<State>,
    tx: mpsc::Sender<()>,
    join: Mutex<Option<thread::JoinHandle<()>>>,
    #[cfg(test)]
    pub address: SocketAddr,
}

impl Task {
    pub fn snapshot(&self) -> Result<Snapshot> {
        let snapshot = self.state.snapshot()?;
        ensure!(
            !self
                .join
                .lock()
                .unwrap()
                .as_ref()
                .is_some_and(|j| j.is_finished()),
            "Передача Shardis прервана"
        );
        Ok(snapshot)
    }
    pub fn pieces(&self) -> Vec<bool> {
        self.state.pieces()
    }
    pub fn peers(&self) -> Vec<Peer> {
        self.state.connected()
    }
    pub fn take_activity(&self) -> bool {
        self.state.activity.swap(false, Ordering::AcqRel)
    }
    pub fn resume(&self) -> Result<()> {
        self.state.resume();
        self.tx.send(()).context("Передача уже остановлена")
    }
    pub(super) fn cancel(&self) {
        self.state.stop.store(true, Ordering::Release);
        let _ = self.tx.send(());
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
        let mut backoff = Duration::from_secs(1);
        let result = loop {
            if state.stopped() {
                return Ok(());
            }
            let mut checking = true;
            let mut published = None::<Instant>;
            let before = state.verified.load(Ordering::Relaxed);
            state.exhausted.store(false, Ordering::Release);
            let result = v1.download_storage(&[], layout, disk, &options, |p| {
                let checked = checking && !p.checking;
                let done = p.selected_bytes == p.verified_bytes;
                if !p.checking {
                    state
                        .left
                        .store(length - p.verified_piece_bytes, Ordering::Release);
                }
                if checked
                    || done
                    || published.is_none_or(|t| t.elapsed() >= Duration::from_millis(150))
                {
                    state.progress(p);
                    published = Some(Instant::now());
                }
                if checked && !done {
                    // Hold the checked state on the same thread, acquiring
                    // the scheduler's slot before any tracker or peer request.
                    if !state.started.load(Ordering::Acquire) {
                        state.phase(Phase::Ready, false);
                        if rx.recv().is_err() {
                            state.stop.store(true, Ordering::Release);
                        }
                    }
                    state.wait_candidates();
                }
                checking = p.checking;
            });
            if state.stopped() {
                return Ok(());
            }
            if !state.exhausted.load(Ordering::Acquire) {
                break result?;
            }
            // Only a drained swarm can retry. A disk/permission error must
            // fail the task. Recheck all partial data before the next attempt.
            if state.verified.load(Ordering::Relaxed) > before {
                backoff = Duration::from_secs(1);
            }
            if rx.recv_timeout(backoff).is_ok() {
                return Ok(());
            }
            backoff = (backoff * 2).min(Duration::from_secs(60));
        };
        // Finish write handles in the scheduler before permitting reads
        // from incoming peers. A completed check may have had no download.
        state.phase(Phase::Ready, true);
        if rx.recv().is_err() || state.stopped() {
            return Ok(());
        }
        let verified = result
            .verified
            .with_upload_timeout(Duration::from_secs(86400))?
            .with_upload_stop(state.stop.clone());
        seed::serve(&listener, scope, verified, layout, disk, state)
    })
}
