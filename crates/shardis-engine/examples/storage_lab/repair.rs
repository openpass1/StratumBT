//! The second check is followed by two one-byte changes, one in a full
//! piece and one in the short tail. Only those two pieces should cross TCP.
use super::{Disk, Job, PIECE, TAIL, TIMEOUT, options, parallel, require};
use shardis_engine::storage::FileIo;
use std::{
    io::{self, ErrorKind},
    net::{Ipv4Addr, TcpListener},
    sync::{
        Mutex,
        atomic::{AtomicBool, Ordering},
    },
    thread,
    time::{Duration, Instant},
};

const UPLOAD_BPS: u64 = 10_000_000 / 8;
const EXPECTED: u64 = (PIECE + TAIL) as u64;

// The source independently meters every block, including the final short one.
struct Link(Mutex<(Instant, u64)>);

impl Link {
    fn reserve(&self, bytes: u32) -> io::Result<()> {
        let mut link = self.0.lock().map_err(|_| io::Error::other("link"))?;
        thread::sleep(link.0.saturating_duration_since(Instant::now()));
        let nanos = (u64::from(bytes) * 1_000_000_000).div_ceil(UPLOAD_BPS);
        link.0 = Instant::now() + Duration::from_nanos(nanos);
        link.1 += u64::from(bytes);
        Ok(())
    }
}

fn repair(job: &Job, link: &Link) -> io::Result<()> {
    let f = &job.fixture;
    let torrent = f.info.torrent()?;
    let disk = Disk(&job.file);
    let len = f.info.length();
    let last = len / PIECE as u64;
    let middle = last / 2;
    for at in [middle * PIECE as u64 + 17, len - 1] {
        let mut original = [0];
        disk.read(0, at, &mut original)?;
        disk.write(0, at, &[original[0] ^ 1])?;
    }
    let opts = options();
    let source = torrent.check_storage(&f.layout, f, &opts, |_| {})?;
    require(source.stats.reused_bytes == len, "неполный источник")?;
    let listener = TcpListener::bind((Ipv4Addr::LOCALHOST, 0))?;
    let addr = listener.local_addr()?;
    listener.set_nonblocking(true)?;
    let stopped = AtomicBool::new(false);
    thread::scope(|scope| {
        let server = thread::Builder::new().spawn_scoped(scope, || {
            let start = Instant::now();
            while !stopped.load(Ordering::Acquire) && start.elapsed() < TIMEOUT {
                match listener.accept() {
                    Ok((socket, remote)) if remote.ip().is_loopback() => {
                        socket.set_nonblocking(false)?;
                        return source
                            .verified
                            .serve_storage(socket, &f.layout, f, |n| link.reserve(n));
                    }
                    Ok(_) => continue,
                    Err(e) if e.kind() == ErrorKind::WouldBlock => {
                        thread::sleep(Duration::from_millis(2))
                    }
                    Err(e) => return Err(e),
                }
            }
            Err(ErrorKind::TimedOut.into())
        })?;
        let mut repaired = Vec::new();
        let result = torrent.download_storage(&[addr], &f.layout, &disk, &opts, |p| {
            if let Some((piece, _)) = &p.change {
                repaired.push(u64::from(*piece));
            }
        });
        stopped.store(true, Ordering::Release);
        let sent = server
            .join()
            .map_err(|_| io::Error::other("источник остановлен"))?;
        let stats = result?.stats;
        repaired.sort_unstable();
        require(
            repaired == [middle, last]
                && stats.network_bytes == EXPECTED
                && stats.reused_bytes == len - EXPECTED
                && sent? == EXPECTED
                && stats.hash_failures == 0,
            "лишние или неверные части",
        )
    })?;
    job.file.sync_all()
}

pub(super) fn batch(jobs: &[Job]) -> io::Result<()> {
    let link = Link(Mutex::new((Instant::now(), 0)));
    parallel(jobs.iter().collect(), |job| repair(job, &link))?;
    let sent = link.0.into_inner().map_err(|_| io::Error::other("link"))?.1;
    require(sent == EXPECTED * jobs.len() as u64, "счётчик отдачи")?;
    println!(
        "repair jobs={} cap_bytes_s={UPLOAD_BPS} pieces_per_job=2 total_received={sent}",
        jobs.len()
    );
    Ok(())
}
