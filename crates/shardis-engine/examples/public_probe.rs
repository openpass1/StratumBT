//! Manual interoperability check for an official Debian netinst v1 torrent.
//! Pass a local .torrent path. This contacts real tracker and peer endpoints.
//! No payload files, inbound peer service, PEX or DHT announcements.
use std::{
    cell::{Cell, RefCell},
    collections::BTreeMap,
    env,
    fs::File,
    io::{self, ErrorKind, Read},
    net::{Ipv4Addr, SocketAddr, TcpListener},
    process::ExitCode,
    sync::atomic::{AtomicBool, Ordering},
    time::{Duration, Instant},
};

use shardis_engine::{
    dht,
    metainfo::{Info, TorrentFile},
    network::{Network, Scope},
    storage::{FileIo, Layout},
    tracker::{self, Announce, Event},
    wire::SwarmOptions,
};

const SCOPE: Scope = Scope::Public;
const MAX_PAYLOAD: usize = 8 * 1024 * 1024;
const MAX_PEERS: usize = 32;

// One single-file torrent. Keep the original offsets, even for blocks
// received out of order near the end of the ISO. Count retries in the cap.
#[derive(Default)]
struct Sample {
    blocks: RefCell<BTreeMap<u64, Box<[u8]>>>,
    received: Cell<usize>,
}

impl FileIo for Sample {
    fn read(&self, id: u32, mut offset: u64, mut buf: &mut [u8]) -> io::Result<()> {
        if id != 0 {
            return Err(ErrorKind::InvalidInput.into());
        }
        let blocks = self.blocks.borrow();
        while !buf.is_empty() {
            let (&start, block) = blocks
                .range(..=offset)
                .next_back()
                .ok_or(ErrorKind::UnexpectedEof)?;
            let within = usize::try_from(offset - start).map_err(|_| ErrorKind::UnexpectedEof)?;
            let source = block
                .get(within..)
                .filter(|b| !b.is_empty())
                .ok_or(ErrorKind::UnexpectedEof)?;
            let n = buf.len().min(source.len());
            buf[..n].copy_from_slice(&source[..n]);
            offset += n as u64;
            buf = &mut buf[n..];
        }
        Ok(())
    }

    fn write(&self, id: u32, offset: u64, data: &[u8]) -> io::Result<()> {
        if id != 0 || data.is_empty() {
            return Err(ErrorKind::InvalidInput.into());
        }
        let used = self.received.get();
        if data.len() > MAX_PAYLOAD - used {
            return Err(ErrorKind::StorageFull.into());
        }
        self.blocks.borrow_mut().insert(offset, data.into());
        self.received.set(used + data.len());
        Ok(())
    }
}

fn first_verified(
    info: &Info,
    peers: &[SocketAddr],
    sample: &Sample,
    options: &SwarmOptions,
) -> io::Result<(usize, u64)> {
    let layout = Layout::new(info, &[(0, info.length())], &[0])?;
    let before = sample.received.get();
    let mut verified = None;
    let result = info
        .torrent()?
        .download_storage(peers, &layout, sample, options, |progress| {
            if verified.is_none()
                && !progress.checking
                && progress.verified_bytes > 0
                && progress.verified_bytes <= (sample.received.get() - before) as u64
                && let Some(index) = progress.have.iter().position(|&have| have)
            {
                verified = Some((index, progress.verified_bytes));
                options.stop.store(true, Ordering::Release);
            }
        });
    if let Err(e) = result
        && e.kind() != ErrorKind::Interrupted
    {
        return Err(e);
    }
    verified.ok_or_else(|| ErrorKind::UnexpectedEof.into())
}

fn add(peers: &mut Vec<SocketAddr>, candidates: Vec<SocketAddr>) {
    for peer in candidates {
        if peers.len() == MAX_PEERS {
            break;
        }
        if SCOPE.allows(peer) && !peers.contains(&peer) {
            peers.push(peer);
        }
    }
}

fn left(deadline: Instant) -> Duration {
    deadline.saturating_duration_since(Instant::now())
}

fn run() -> io::Result<()> {
    let start = Instant::now();
    let deadline = start + Duration::from_secs(58);
    let path = env::args_os().nth(1).ok_or(ErrorKind::InvalidInput)?;
    let mut bytes = Vec::new();
    File::open(path)?
        .take(2 * 1024 * 1024 + 1)
        .read_to_end(&mut bytes)?;
    // Parse and reject private, unsupported or multi-file torrents before
    // disclosing any hash to trackers or DHT routers.
    let torrent = TorrentFile::parse(&bytes)?;
    drop(bytes);
    if torrent.info.files().len() != 1
        || !torrent.info.name().starts_with("debian-")
        || !torrent.info.name().ends_with("-netinst.iso")
    {
        return Err(ErrorKind::InvalidInput.into());
    }

    // Reserve an ephemeral port locally. No inbound service is exposed.
    let port = TcpListener::bind((Ipv4Addr::LOCALHOST, 0))?;
    let mut request = Announce::new(
        torrent.hash,
        port.local_addr()?.port(),
        torrent.info.length(),
    )?;
    let mut active = Vec::new();
    let mut peers = Vec::new();
    for tracker in &torrent.trackers {
        let budget = left(start + Duration::from_secs(12)).min(Duration::from_secs(5));
        if budget.is_zero() || peers.len() >= 8 {
            break;
        }
        if let Ok(reply) = tracker::announce_in(SCOPE, tracker, &request, budget) {
            active.push(tracker);
            add(&mut peers, reply.peers);
        }
    }
    let from_tracker = peers.len();
    let transfer_until = deadline - Duration::from_secs(2);
    if from_tracker < 8
        && let Ok(found) = dht::lookup(
            SCOPE,
            torrent.hash,
            &[],
            None,
            left(transfer_until).min(Duration::from_secs(8)),
            &AtomicBool::new(false),
        )
    {
        add(&mut peers, found);
    }
    println!(
        "Tracker peers {from_tracker}, additional DHT peers {}",
        peers.len() - from_tracker
    );
    let sample = Sample::default();
    let options = SwarmOptions {
        timeout: left(transfer_until),
        network: Network {
            scope: SCOPE,
            peer_id: Some(request.peer_id),
            ..Default::default()
        },
        ..Default::default()
    };
    let result = first_verified(&torrent.info, &peers, &sample, &options);

    request.event = Event::Stopped;
    request.num_want = 0;
    request.downloaded = sample.received.get() as u64;
    if let Ok((_, bytes)) = result {
        request.left -= bytes;
    }
    for tracker in active {
        let budget = left(deadline).min(Duration::from_millis(700));
        if budget.is_zero() {
            break;
        }
        let _ = tracker::announce_in(SCOPE, tracker, &request, budget);
    }
    let (index, verified) = result?;
    println!(
        "Verified piece {index} ({verified} bytes), received {} bytes",
        sample.received.get()
    );
    Ok(())
}

fn main() -> ExitCode {
    match run() {
        Ok(()) => ExitCode::SUCCESS,
        Err(error) => {
            eprintln!("No verified Debian netinst piece ({:?})", error.kind());
            ExitCode::FAILURE
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use ring::digest::{SHA1_FOR_LEGACY_USE_ONLY, digest};
    use std::{io::Write, thread};

    #[test]
    fn loopback_stops_on_a_whole_verified_piece() -> io::Result<()> {
        let data = (0..131072).map(|i| (i % 251) as u8).collect::<Vec<_>>();
        let mut metainfo =
            b"d4:infod6:lengthi131072e4:name1:x12:piece lengthi32768e6:pieces80:".to_vec();
        for piece in data.chunks(32768) {
            metainfo.extend_from_slice(digest(&SHA1_FOR_LEGACY_USE_ONLY, piece).as_ref());
        }
        metainfo.extend_from_slice(b"ee");
        let torrent = TorrentFile::parse(&metainfo)?;
        let mut file = tempfile::tempfile()?;
        file.write_all(&data)?;
        let seed = torrent.info.torrent()?.verify(&mut file)?;
        let listener = TcpListener::bind((Ipv4Addr::LOCALHOST, 0))?;
        listener.set_nonblocking(true)?;
        let peer = listener.local_addr()?;
        let options = SwarmOptions {
            timeout: Duration::from_secs(5),
            ..Default::default()
        };
        let empty = Sample::default();
        assert!(first_verified(&torrent.info, &[], &empty, &options).is_err());
        let sample = Sample::default();
        thread::scope(|scope| {
            let server = scope.spawn(|| {
                let deadline = Instant::now() + options.timeout;
                loop {
                    match listener.accept() {
                        Ok((socket, _)) => {
                            socket.set_nonblocking(false)?;
                            return seed.serve_one(socket);
                        }
                        Err(e)
                            if e.kind() == ErrorKind::WouldBlock && Instant::now() < deadline =>
                        {
                            thread::sleep(Duration::from_millis(2));
                        }
                        Err(e) => return Err(e),
                    }
                }
            });
            let (index, bytes) = first_verified(&torrent.info, &[peer], &sample, &options)?;
            assert_eq!(bytes, 32768);
            assert!(options.stop.load(Ordering::Acquire));
            let mut verified = vec![0; bytes as usize];
            let start = index * verified.len();
            sample.read(0, start as u64, &mut verified)?;
            assert_eq!(verified, data[start..start + bytes as usize]);
            // Cancellation may close the socket while later requests are in flight.
            match server.join().unwrap() {
                Ok(sent) => assert!(sent >= bytes),
                Err(e)
                    if matches!(e.kind(), ErrorKind::BrokenPipe | ErrorKind::ConnectionReset) => {}
                Err(e) => return Err(e),
            }
            Ok(())
        })
    }

    #[test]
    fn missing_blocks_and_retries_cannot_bypass_the_limit() -> io::Result<()> {
        let sample = Sample::default();
        sample.write(0, 4_000_000_000, b"test")?;
        assert_eq!(
            sample.read(0, 0, &mut [0; 4]).unwrap_err().kind(),
            ErrorKind::UnexpectedEof
        );
        sample.received.set(MAX_PAYLOAD);
        assert_eq!(
            sample.write(0, 4_000_000_000, b"test").unwrap_err().kind(),
            ErrorKind::StorageFull
        );
        Ok(())
    }
}
