//! The caller's thread is the sole disk executor. A scoped network thread
//! cannot outlive this run, even on a write failure or cancellation.

use std::{
    io,
    net::SocketAddr,
    sync::mpsc::{self as sync, SyncSender},
    thread,
};

use tokio::{runtime::Builder, sync::mpsc};

use super::{Buffer, Clock, Progress, V1, session::Session};
use crate::{
    pieces::{Check, Request},
    storage::{FileIo, Layout, Storage},
};

// One credit covers a queued operation, the running operation or a completion
// still waiting to be processed. The network stops reading events at this cap.
pub(super) const CAPACITY: usize = 16;

// Host callbacks run exclusively on the caller's disk thread. Neither the
// network runtime nor its pending messages can retain the host's storage.
pub(super) enum Target<'a> {
    Files(Storage),
    Host {
        live: Option<&'a crate::wire::PieceLog>,
        layout: &'a Layout,
        io: &'a dyn FileIo,
        progress: Progress,
        report: &'a mut dyn FnMut(&Progress),
    },
}

impl Target<'_> {
    pub(super) fn selected(&self, offset: u64, len: u32) -> io::Result<u32> {
        match self {
            Self::Files(storage) => Ok(storage.selected(offset, len)),
            Self::Host { layout, .. } => layout.selected(offset, len, |_, _| {}),
        }
    }

    pub(super) fn read(&mut self, offset: u64, buf: &mut [u8]) -> io::Result<()> {
        match self {
            Self::Files(storage) => storage.read(offset, buf),
            Self::Host { layout, io, .. } => layout.read(*io, offset, buf),
        }
    }

    fn write(&mut self, offset: u64, data: &[u8]) -> io::Result<()> {
        match self {
            Self::Files(storage) => storage.write(offset, data),
            Self::Host { layout, io, .. } => layout.write(*io, offset, data),
        }
    }

    pub(super) fn checked(&mut self, meta: V1<'_>, index: u32, valid: bool) -> io::Result<()> {
        let Self::Host {
            live,
            layout,
            progress,
            report,
            ..
        } = self
        else {
            return Ok(());
        };
        let present = &mut progress.have[index as usize];
        if *present {
            return Ok(());
        }
        // The layout visits selected spans in increasing file order.
        let mut files = 0..0;
        let bytes = layout.selected(
            meta.piece_offset(index),
            meta.piece_len(index)?,
            |id, size| {
                if valid {
                    progress.file_progress[id] += size;
                    if files.is_empty() {
                        files.start = id;
                    }
                    files.end = id + 1;
                }
            },
        )?;
        if progress.checking {
            progress.checked_bytes += u64::from(bytes);
        }
        if valid {
            *present = true;
            progress.verified_bytes += u64::from(bytes);
            progress.verified_piece_bytes += u64::from(meta.piece_len(index)?);
        }
        progress.change = (valid && !progress.checking).then_some((index, files));
        report(progress);
        // Only a successful full-piece hash may publish availability.
        // The !present guard above keeps this append-only log bounded by
        // the torrent's piece count, including across peer group changes.
        if valid && let Some(live) = live {
            live.push(index);
        }
        Ok(())
    }

    pub(super) fn checked_all(&mut self) {
        if let Self::Host {
            progress, report, ..
        } = self
        {
            progress.checking = false;
            progress.change = None;
            report(progress);
        }
    }

    pub(super) fn finish(&mut self, read_only: bool) -> io::Result<()> {
        match self {
            Self::Files(storage) if read_only => storage.validate_complete(),
            Self::Files(storage) => storage.finish(),
            // The desktop finalizes each file under its own close barrier.
            Self::Host { .. } => Ok(()),
        }
    }
}

enum Job {
    Revalidate,
    Write(Request, Vec<u8>),
    Check(Check),
}

pub(super) enum Done {
    Revalidated,
    Written(Request),
    Checked(Check, bool),
}

pub(super) struct Queue {
    jobs: SyncSender<Job>,
    reports: mpsc::Receiver<io::Result<Done>>,
    pending: usize,
}

// Returning an operation to this mailbox does not return its credit. The
// coordinator releases it only when the corresponding report is consumed.
struct Worker {
    jobs: sync::Receiver<Job>,
    reports: mpsc::Sender<io::Result<Done>>,
}

fn channel() -> (Queue, Worker) {
    let (writer, jobs) = sync::sync_channel(CAPACITY);
    let (reports, reader) = mpsc::channel(CAPACITY);
    let queue = Queue {
        jobs: writer,
        reports: reader,
        pending: 0,
    };
    (queue, Worker { jobs, reports })
}

impl Queue {
    pub fn pending(&self) -> usize {
        self.pending
    }

    fn send(&mut self, job: Job) -> io::Result<()> {
        self.jobs
            .try_send(job)
            .map_err(|_| io::Error::other("disk queue unavailable"))?;
        self.pending += 1;
        Ok(())
    }

    pub fn write(&mut self, req: Request, data: Vec<u8>) -> io::Result<()> {
        self.send(Job::Write(req, data))
    }

    pub fn check(&mut self, check: Check) -> io::Result<()> {
        self.send(Job::Check(check))
    }

    pub async fn revalidate(&mut self) -> io::Result<()> {
        if self.pending != 0 {
            return Err(io::Error::other("pending disk jobs before reconnect"));
        }
        self.send(Job::Revalidate)?;
        match self.next().await? {
            Done::Revalidated => Ok(()),
            _ => Err(io::Error::other(
                "stale disk acknowledgement during reconnect",
            )),
        }
    }

    pub async fn next(&mut self) -> io::Result<Done> {
        let result = self
            .reports
            .recv()
            .await
            .ok_or_else(|| io::Error::other("disk worker stopped"))?;
        self.pending -= 1;
        result
    }
}

fn execute(
    meta: V1<'_>,
    job: Job,
    storage: &mut Target<'_>,
    buffer: &mut Buffer<'_>,
) -> io::Result<Done> {
    match job {
        Job::Revalidate => {
            if let Target::Host { layout, io, .. } = storage {
                layout.validate(meta.info_hash, meta.length, *io)?;
                io.validate_cached()?;
            }
            Ok(Done::Revalidated)
        }
        Job::Write(req, data) => {
            storage.write(meta.offset(req.block), &data)?;
            Ok(Done::Written(req))
        }
        Job::Check(check) => {
            let index = check.index();
            let piece = buffer.piece(meta, index)?;
            storage.read(meta.piece_offset(index), piece)?;
            Ok(Done::Checked(check, meta.matches(index, piece)))
        }
    }
}

pub(super) fn run(
    meta: V1<'_>,
    clock: &Clock<'_>,
    peers: &[SocketAddr],
    session: &mut Session<'_>,
    storage: &mut Target<'_>,
    buffer: &mut Buffer<'_>,
) -> io::Result<()> {
    let (queue, Worker { jobs, reports }) = channel();
    thread::scope(|scope| {
        let network = thread::Builder::new()
            .name("shardis-swarm".into())
            .spawn_scoped(scope, move || {
                Builder::new_current_thread()
                    .enable_all()
                    .build()?
                    .block_on(session.run(&meta, clock, peers, queue))
            })?;
        while let Ok(job) = jobs.recv() {
            if reports.is_closed() {
                break;
            }
            let result = clock
                .check()
                .and_then(|_| execute(meta, job, storage, buffer))
                .and_then(|done| {
                    clock.check()?;
                    if let Done::Checked(check, true) = &done
                        && !reports.is_closed()
                    {
                        storage.checked(meta, check.index(), true)?;
                    }
                    Ok(done)
                });
            let failed = result.is_err();
            if reports.try_send(result).is_err() || failed {
                break;
            }
        }
        drop(reports);
        network
            .join()
            .map_err(|_| io::Error::other("network thread failed"))?
    })
}

#[cfg(test)]
#[path = "pressure.rs"]
mod pressure;
