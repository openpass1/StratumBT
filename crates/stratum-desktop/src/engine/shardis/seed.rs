//! Bounded incoming uploads. The controller owns a shutdown handle for
//! every worker, including peers that have not completed their handshake.
use std::{
    io::{self, ErrorKind},
    net::{Shutdown, SocketAddr, TcpListener, TcpStream},
    sync::atomic::Ordering,
    thread::{self, ScopedJoinHandle},
    time::Duration,
};

use shardis_engine::{
    network::Scope,
    wire::{DiskVerified, LiveStorage, UploadEvent},
};

use super::State;

const MAX_UPLOADS: usize = 8;
const POLL: Duration = Duration::from_millis(20);

struct Upload<'scope> {
    addr: SocketAddr,
    socket: TcpStream,
    worker: ScopedJoinHandle<'scope, bool>,
}

impl Upload<'_> {
    fn finish(self, state: &State) -> io::Result<()> {
        let connected = self
            .worker
            .join()
            .map_err(|_| io::Error::other("Ошибка потока раздачи"))?;
        if connected {
            state.disconnect(self.addr);
        }
        Ok(())
    }
}

pub(super) fn serve(
    listener: &TcpListener,
    scope: Scope,
    transfer: &LiveStorage<'_, '_>,
    state: &State,
) -> io::Result<()> {
    thread::scope(|workers| {
        let mut active: Vec<Upload<'_>> = Vec::with_capacity(MAX_UPLOADS);
        let mut result = (|| {
            while !state.stop.load(Ordering::Acquire) {
                for i in (0..active.len()).rev() {
                    if active[i].worker.is_finished() {
                        active.swap_remove(i).finish(state)?;
                    }
                }

                // Bound each accept batch even if the listen queue never
                // empties. Excess connections get no worker or waiting slot.
                for _ in 0..MAX_UPLOADS {
                    if state.stop.load(Ordering::Acquire) {
                        break;
                    }
                    let (stream, addr) = match listener.accept() {
                        Ok(pair) => pair,
                        Err(e) if e.kind() == ErrorKind::WouldBlock => break,
                        Err(e)
                            if matches!(
                                e.kind(),
                                ErrorKind::ConnectionAborted
                                    | ErrorKind::ConnectionReset
                                    | ErrorKind::Interrupted
                            ) =>
                        {
                            continue;
                        }
                        Err(e) => return Err(e),
                    };
                    if active.len() == MAX_UPLOADS || !scope.allows(addr) {
                        continue;
                    }
                    stream.set_nonblocking(false)?;
                    let socket = stream.try_clone()?;
                    let worker = thread::Builder::new()
                        .name("shardis-upload".into())
                        .spawn_scoped(workers, move || {
                            let mut connected = false;
                            let result = transfer.serve(
                                stream,
                                |bytes| state.reserve(bytes),
                                |event| match event {
                                    UploadEvent::Connected => {
                                        state.connect(addr);
                                        connected = true;
                                    }
                                    UploadEvent::Sent(bytes) => state.sent(addr, bytes),
                                },
                            );
                            // Never let a peer's malformed request or socket
                            // failure stop other uploads of valid data.
                            if let Err(error) = result
                                && DiskVerified::is_source_error(&error)
                            {
                                source_failed(state, error);
                            }
                            connected
                        })?;
                    active.push(Upload {
                        addr,
                        socket,
                        worker,
                    });
                }
                thread::sleep(POLL);
            }
            Ok(())
        })();

        state.stop.store(true, Ordering::Release);
        // Interrupt *all* socket waits before joining the first worker, also
        // on listener or thread creation errors. No callback outlives serve.
        for upload in &active {
            let _ = upload.socket.shutdown(Shutdown::Both);
        }
        for upload in active {
            if let Err(e) = upload.finish(state)
                && result.is_ok()
            {
                result = Err(e);
            }
        }
        result
    })
}

// A concurrent Stop interrupts the disk adapter between reads. It must
// neither manufacture a source failure nor mask an actual checksum error.
fn source_failed(state: &State, error: io::Error) {
    if error.kind() == ErrorKind::Interrupted && state.stop.load(Ordering::Acquire) {
        return;
    }
    state.invalidate_source(format!(
        "Shardis · Не удалось проверить файлы раздачи. {error}"
    ));
    state.stop.store(true, Ordering::Release);
}

#[test]
fn a_concurrent_stop_masks_only_interrupted_reads() {
    let state = State::new(Scope::Loopback, Default::default(), 1);
    state.stop.store(true, Ordering::Release);
    source_failed(&state, ErrorKind::Interrupted.into());
    assert!(state.failure().is_none());
    source_failed(&state, ErrorKind::InvalidData.into());
    state.fail("cancelled".into());
    assert!(matches!(
        state.failure(),
        Some(crate::engine::Failure::Invalidated(_))
    ));
}
