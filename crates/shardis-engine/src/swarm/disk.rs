//! The caller's thread is the sole disk executor. A scoped network thread
//! cannot outlive this run, even on a write failure or cancellation.

use std::{
    io,
    net::SocketAddr,
    sync::mpsc::{self as sync, SyncSender},
    thread,
};

use tokio::{runtime::Builder, sync::mpsc};

use super::{Clock, V1, session::Session};
use crate::{
    pieces::{Check, Request},
    storage::Storage,
};

// One credit covers a queued operation, the running operation or a completion
// still waiting to be processed. The network stops reading events at this cap.
pub(super) const CAPACITY: usize = 16;

enum Job {
    Write(Request, Vec<u8>),
    Check(Check),
}

pub(super) enum Done {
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

fn execute(meta: V1<'_>, job: Job, storage: &mut Storage, bytes: &mut [u8]) -> io::Result<Done> {
    match job {
        Job::Write(req, data) => {
            storage.write(meta.offset(req.block) as u64, &data)?;
            Ok(Done::Written(req))
        }
        Job::Check(check) => {
            let index = check.index();
            let start = index as usize * meta.piece_size as usize;
            let snapshot = &mut bytes[start..start + meta.piece_len(index)? as usize];
            storage.read(start as u64, snapshot)?;
            Ok(Done::Checked(check, meta.matches(index, snapshot)))
        }
    }
}

pub(super) fn run(
    meta: V1<'_>,
    clock: &Clock<'_>,
    peers: &[SocketAddr],
    session: &mut Session<'_>,
    storage: &mut Storage,
    bytes: &mut [u8],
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
                .and_then(|_| execute(meta, job, storage, bytes));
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
