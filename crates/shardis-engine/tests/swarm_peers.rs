//! Scripted BEP 3 peers on loopback. Gate on wire traffic, never on a guess
//! about which connection will finish its handshake first.
#[path = "swarm_peers/isolation.rs"]
mod isolation;

use std::{
    fs,
    io::{self, ErrorKind, Read, Write},
    net::{Ipv4Addr, SocketAddr, TcpListener, TcpStream},
    sync::{atomic::Ordering, mpsc},
    thread,
    time::{Duration, Instant},
};

use ring::digest::{SHA1_FOR_LEGACY_USE_ONLY, digest};
use shardis_engine::{
    storage::Part,
    wire::{SwarmOptions, SwarmStats, V1},
};
use tempfile::NamedTempFile;

const HASH: [u8; 20] = [41; 20];
const SIZE: usize = 16 * 1024;
const LIMIT: Duration = Duration::from_secs(8);
const UNCHOKE: &[u8] = &[0, 0, 0, 1, 1];

fn options() -> SwarmOptions {
    SwarmOptions {
        timeout: Duration::from_secs(6),
        request_timeout: Duration::from_secs(3),
        ..Default::default()
    }
}

#[test]
fn offline_disk_check_never_asks_the_monitor_for_peers() -> io::Result<()> {
    struct Offline;
    impl shardis_engine::network::Monitor for Offline {
        fn candidates(&self) -> Vec<SocketAddr> {
            panic!("empty file-API peer list must stay offline");
        }
    }

    let mut opts = options();
    opts.network.monitor = Some(std::sync::Arc::new(Offline));
    let target = NamedTempFile::new()?;
    let part = Part {
        file: fs::File::open(target.path())?,
        len: SIZE as u64,
        selected: true,
    };
    let hashes = [[0; 20]];
    let spec = V1::new(HASH, part.len, SIZE as u32, &hashes)?;
    let error = spec.download_to_disk(&[], vec![part], &opts).err().unwrap();
    assert_eq!(error.kind(), ErrorKind::UnexpectedEof);
    Ok(())
}

fn download(
    peers: &[SocketAddr],
    expected: &[u8],
    target: &NamedTempFile,
    options: &SwarmOptions,
) -> io::Result<SwarmStats> {
    download_with_piece_size(peers, expected, target, options, SIZE)
}

fn download_with_piece_size(
    peers: &[SocketAddr],
    expected: &[u8],
    target: &NamedTempFile,
    options: &SwarmOptions,
    piece_size: usize,
) -> io::Result<SwarmStats> {
    let hashes: Vec<[u8; 20]> = expected
        .chunks(piece_size)
        .map(|p| {
            digest(&SHA1_FOR_LEGACY_USE_ONLY, p)
                .as_ref()
                .try_into()
                .unwrap()
        })
        .collect();
    let len = expected.len() as u64;
    let spec = V1::new(HASH, len, piece_size as u32, &hashes)?;
    let part = Part {
        file: target.reopen()?,
        len,
        selected: true,
    };
    let result = spec.download_swarm(peers, vec![part], options)?;
    assert_eq!(fs::read(target.path())?, expected);
    for index in 0..hashes.len() {
        assert!(result.verified.has_piece(index as u32));
    }
    assert_eq!(result.stats.selected_bytes, len);
    assert_eq!(result.stats.by_peer.len(), peers.len());
    Ok(result.stats)
}

struct Peer {
    socket: TcpStream,
    hello: [u8; 68],
}

impl Peer {
    // Read the client's hello even when the script will never send a reply.
    fn accept(listener: TcpListener, id: u8) -> io::Result<Self> {
        listener.set_nonblocking(true)?;
        let deadline = Instant::now() + LIMIT;
        let mut socket = loop {
            match listener.accept() {
                Ok((s, _)) => break s,
                Err(e) if e.kind() == ErrorKind::WouldBlock && Instant::now() < deadline => {
                    thread::sleep(Duration::from_millis(2));
                }
                Err(e) => return Err(e),
            }
        };
        socket.set_nonblocking(false)?;
        socket.set_nodelay(true)?;
        socket.set_read_timeout(Some(LIMIT))?;
        socket.set_write_timeout(Some(LIMIT))?;
        let mut hello = [0; 68];
        socket.read_exact(&mut hello)?;
        assert_eq!(&hello[..20], b"\x13BitTorrent protocol");
        assert_eq!(hello[28..48], HASH);
        hello[48..].fill(id);
        Ok(Self { socket, hello })
    }

    fn advertise(&mut self, mask: u8) -> io::Result<()> {
        self.socket.write_all(&self.hello)?;
        let mut interested = [0; 5];
        self.socket.read_exact(&mut interested)?;
        assert_eq!(interested, [0, 0, 0, 1, 2]);
        self.socket.write_all(&[0, 0, 0, 2, 5, mask])
    }

    fn request(&mut self, index: u32, len: usize) -> io::Result<()> {
        self.socket.write_all(UNCHOKE)?;
        self.expect_range(6, index, 0, len)
    }

    fn expect_range(&mut self, id: u8, index: u32, begin: usize, len: usize) -> io::Result<()> {
        // A HAVE for a different piece may already be queued. Never accept
        // an announcement for the very piece that still needs a download.
        for _ in 0..4 {
            let mut prefix = [0; 5];
            self.socket.read_exact(&mut prefix)?;
            if prefix == [0, 0, 0, 5, 4] {
                let mut piece = [0; 4];
                self.socket.read_exact(&mut piece)?;
                assert!(id == 8 || u32::from_be_bytes(piece) != index);
                continue;
            }
            assert_eq!(prefix, [0, 0, 0, 13, id]);
            let mut fields = [0; 12];
            self.socket.read_exact(&mut fields)?;
            assert_eq!(fields[..4], index.to_be_bytes());
            assert_eq!(fields[4..8], (begin as u32).to_be_bytes());
            assert_eq!(fields[8..], (len as u32).to_be_bytes());
            return Ok(());
        }
        Err(io::Error::other("expected a request or cancellation"))
    }

    fn block(&mut self, index: u32, data: &[u8]) -> io::Result<()> {
        self.block_at(index, 0, data)
    }

    fn block_at(&mut self, index: u32, begin: usize, data: &[u8]) -> io::Result<()> {
        let mut msg = (9 + data.len() as u32).to_be_bytes().to_vec();
        msg.push(7);
        msg.extend_from_slice(&index.to_be_bytes());
        msg.extend_from_slice(&(begin as u32).to_be_bytes());
        msg.extend_from_slice(data);
        self.socket.write_all(&msg)
    }

    fn wait_closed(&mut self) -> io::Result<()> {
        // A stray request could time out and make a broken retry strategy
        // look successful. Only HAVE frames are allowed before EOF.
        for _ in 0..4 {
            let mut prefix = [0; 5];
            match self.socket.read_exact(&mut prefix) {
                Err(e) if disconnected(e.kind()) || e.kind() == ErrorKind::UnexpectedEof => {
                    return Ok(());
                }
                Err(e) => return Err(e),
                Ok(()) => (),
            }
            assert_eq!(prefix, [0, 0, 0, 5, 4]);
            self.socket.read_exact(&mut [0; 4])?;
        }
        Err(io::Error::other("peer connection stayed open"))
    }
}

fn disconnected(kind: ErrorKind) -> bool {
    matches!(
        kind,
        ErrorKind::ConnectionReset
            | ErrorKind::ConnectionAborted
            | ErrorKind::BrokenPipe
            | ErrorKind::NotConnected
    )
}

type Script<'a> = Box<dyn FnOnce(Peer) -> io::Result<()> + Send + 'a>;

fn run<T>(
    scripts: Vec<Script<'_>>,
    client: impl FnOnce(&[SocketAddr]) -> io::Result<T>,
) -> io::Result<T> {
    thread::scope(|scope| {
        let mut addresses = Vec::new();
        let mut workers = Vec::new();
        for (i, script) in scripts.into_iter().enumerate() {
            let listener = TcpListener::bind((Ipv4Addr::LOCALHOST, 0))?;
            addresses.push(listener.local_addr()?);
            workers.push(scope.spawn(move || script(Peer::accept(listener, i as u8 + 1)?)));
        }
        let result = client(&addresses);
        for worker in workers {
            worker.join().unwrap()?;
        }
        result
    })
}

#[test]
fn disjoint_peers_must_both_receive_requests_before_either_replies() -> io::Result<()> {
    let mut output = NamedTempFile::new()?;
    let data: Vec<_> = (0..2 * SIZE + 23).map(|i| (i % 251) as u8).collect();
    output.write_all(&data[..SIZE])?;
    let (a, got_a) = mpsc::channel();
    let (b, got_b) = mpsc::channel();
    let full = &data[SIZE..2 * SIZE];
    let tail = &data[2 * SIZE..];
    let stats = run(
        vec![
            Box::new(move |mut peer| {
                peer.advertise(0x20)?;
                peer.request(2, tail.len())?;
                a.send(()).unwrap();
                got_b.recv_timeout(LIMIT).unwrap();
                peer.block(2, tail)
            }),
            Box::new(move |mut peer| {
                peer.advertise(0x40)?;
                peer.request(1, full.len())?;
                b.send(()).unwrap();
                got_a.recv_timeout(LIMIT).unwrap();
                peer.block(1, full)
            }),
        ],
        |peers| download(peers, &data, &output, &options()),
    )?;
    assert_eq!(stats.reused_bytes, SIZE as u64);
    assert_eq!(stats.network_bytes, (SIZE + 23) as u64);
    assert_eq!(stats.by_peer, [23, SIZE as u64]);
    assert_eq!(stats.hash_failures, 0);
    Ok(())
}

#[test]
fn invalid_swarm_is_rejected_before_opening_any_connection() -> io::Result<()> {
    let output = NamedTempFile::new()?;
    let listener = TcpListener::bind((Ipv4Addr::LOCALHOST, 0))?;
    let valid = listener.local_addr()?;
    let outside = SocketAddr::from(([192, 0, 2, 1], 1234));
    let many: Vec<_> = (1..=33)
        .map(|p| SocketAddr::from((Ipv4Addr::LOCALHOST, p)))
        .collect();
    let invalid = ErrorKind::InvalidInput;
    for (peers, kind) in [
        (vec![valid, outside], ErrorKind::PermissionDenied),
        (vec![valid, valid], invalid),
        (
            vec![valid, SocketAddr::from((Ipv4Addr::LOCALHOST, 0))],
            invalid,
        ),
        (many, invalid),
    ] {
        assert_eq!(
            download(&peers, b"data", &output, &options())
                .unwrap_err()
                .kind(),
            kind
        );
    }
    let mut config = options();
    config.request_timeout = Duration::ZERO;
    assert_eq!(
        download(&[valid], b"data", &output, &config)
            .unwrap_err()
            .kind(),
        invalid
    );
    config = options();
    config.stop.store(true, Ordering::Release);
    assert_eq!(
        download(&[valid], b"data", &output, &config)
            .unwrap_err()
            .kind(),
        ErrorKind::Interrupted
    );
    listener.set_nonblocking(true)?;
    assert_eq!(listener.accept().unwrap_err().kind(), ErrorKind::WouldBlock);
    assert_eq!(output.as_file().metadata()?.len(), 0);
    Ok(())
}

enum Fault {
    Disconnect,
    Silent,
    Corrupt,
}

fn failover(fault: Fault) -> io::Result<()> {
    #[derive(Default)]
    struct Reports {
        failed: std::sync::Mutex<Vec<u32>>,
        blamed: std::sync::Mutex<Vec<SocketAddr>>,
    }
    impl shardis_engine::network::Monitor for Reports {
        fn hash_failed(&self, index: u32) {
            self.failed.lock().unwrap().push(index);
        }
        fn corrupt(&self, source: SocketAddr) {
            self.blamed.lock().unwrap().push(source);
        }
    }
    let reports = std::sync::Arc::new(Reports::default());
    let output = NamedTempFile::new()?;
    let (attempt, attempted) = mpsc::channel();
    let (ready, backup_ready) = mpsc::channel();
    let corrupt = matches!(fault, Fault::Corrupt);
    let mut config = options();
    config.network.monitor = Some(reports.clone());
    if matches!(fault, Fault::Silent) {
        config.request_timeout = Duration::from_millis(350);
    }
    let stats = run(
        vec![
            Box::new(move |mut peer| {
                peer.advertise(0x80)?;
                backup_ready.recv_timeout(LIMIT).unwrap();
                peer.request(0, 4)?;
                if corrupt {
                    peer.block(0, b"oops")?;
                }
                if !matches!(fault, Fault::Disconnect) {
                    // Keep the backup choked until the expired request
                    // or bad hash forces disconnection, bypassing endgame.
                    peer.wait_closed()?;
                }
                attempt.send(()).unwrap();
                Ok(())
            }),
            Box::new(move |mut peer| {
                // Stay choked until the other peer has actually been tried.
                peer.advertise(0x80)?;
                ready.send(()).unwrap();
                attempted.recv_timeout(LIMIT).unwrap();
                peer.request(0, 4)?;
                peer.block(0, b"data")
            }),
        ],
        |peers| download(peers, b"data", &output, &config),
    )?;
    let wasted = if corrupt { 4 } else { 0 };
    assert_eq!(stats.network_bytes, 4 + wasted);
    assert_eq!(stats.by_peer, [wasted, 4]);
    assert_eq!(stats.hash_failures, u32::from(corrupt));
    assert_eq!(
        &*reports.failed.lock().unwrap(),
        &vec![0; usize::from(corrupt)]
    );
    assert_eq!(
        &*reports.blamed.lock().unwrap(),
        &vec![stats.addresses[0]; usize::from(corrupt)]
    );
    Ok(())
}

#[test]
fn reassigns_on_disconnect() -> io::Result<()> {
    failover(Fault::Disconnect)
}

#[test]
fn reassigns_when_peer_stays_connected_but_silent() -> io::Result<()> {
    failover(Fault::Silent)
}

#[test]
fn corrupt_bytes_count_as_traffic_only() -> io::Result<()> {
    failover(Fault::Corrupt)
}

#[test]
fn mixed_failure_isolates_the_faulty_peer_without_losing_the_good_one() -> io::Result<()> {
    mixed_failure(false)
}

#[test]
fn mixed_failure_keeps_the_replacement_peer_after_choke_and_unchoke() -> io::Result<()> {
    mixed_failure(true)
}

fn mixed_failure(choke_during_retry: bool) -> io::Result<()> {
    let mixed_attempts = if choke_during_retry { 2 } else { 1 };
    let output = NamedTempFile::new()?;
    let data = vec![3; 2 * SIZE + 1];
    let (release, choked) = mpsc::channel();
    let (next, assigned) = mpsc::channel();
    let (ready, unchoked) = mpsc::channel();
    let stats = run(
        vec![
            Box::new(move |mut bad| {
                // Peer 0 gets the entire two-block piece, returns only a
                // corrupt prefix and releases the other request by choking.
                bad.advertise(0x80)?;
                bad.request(0, SIZE)?;
                for attempt in 0..mixed_attempts {
                    if attempt > 0 {
                        bad.expect_range(6, 0, 0, SIZE)?;
                    }
                    bad.expect_range(6, 0, SIZE, SIZE)?;
                    bad.block(0, &[9; SIZE])?;
                    bad.socket.write_all(&[0, 0, 0, 1, 0])?;
                    release.send(()).unwrap();
                    assigned.recv_timeout(LIMIT).unwrap();

                    // A request for a separate one-byte piece proves that
                    // UNCHOKE has been processed before the mixed check.
                    // Withholding that byte lets a second CHOKE release it.
                    if attempt == 0 {
                        bad.socket.write_all(&[0, 0, 0, 5, 4, 0, 0, 0, 1])?;
                    }
                    bad.request(1, 1)?;
                    if attempt + 1 == mixed_attempts {
                        bad.block(1, &[3])?;
                    }
                    ready.send(()).unwrap();
                }
                if !choke_during_retry {
                    // Peer 0 fails the isolated retry on its own.
                    bad.expect_range(6, 0, 0, SIZE)?;
                    bad.expect_range(6, 0, SIZE, SIZE)?;
                    bad.block(0, &[9; SIZE])?;
                    bad.block_at(0, SIZE, &[3; SIZE])?;
                }
                bad.wait_closed()
            }),
            Box::new(move |mut good| {
                good.advertise(0x80)?;
                for attempt in 0..mixed_attempts {
                    choked.recv_timeout(LIMIT).unwrap();
                    if attempt == 0 {
                        good.socket.write_all(UNCHOKE)?;
                    }
                    good.expect_range(6, 0, SIZE, SIZE)?;
                    next.send(()).unwrap();
                    unchoked.recv_timeout(LIMIT).unwrap();
                    good.block_at(0, SIZE, &[3; SIZE])?;
                }

                // The honest replacement must keep the next retry even if
                // the original source has already unchoked again.
                good.expect_range(6, 0, 0, SIZE)?;
                good.expect_range(6, 0, SIZE, SIZE)?;
                good.block(0, &[3; SIZE])?;
                good.block_at(0, SIZE, &[3; SIZE])
            }),
        ],
        |peers| download_with_piece_size(peers, &data, &output, &options(), 2 * SIZE),
    )?;
    assert_eq!(stats.hash_failures, 2);
    let good_bytes = ((2 + mixed_attempts) * SIZE) as u64;
    assert_eq!(
        stats.by_peer,
        [(6 * SIZE + 1) as u64 - good_bytes, good_bytes]
    );
    assert_eq!(stats.network_bytes, (6 * SIZE + 1) as u64);
    Ok(())
}

#[test]
fn endgame_cancels_the_loser_and_ignores_its_late_reply() -> io::Result<()> {
    let output = NamedTempFile::new()?;
    let data = vec![3; SIZE + 1];
    let (sent, requested) = mpsc::channel();
    let stats = run(
        vec![
            Box::new(move |mut peer| {
                peer.advertise(0x80)?;
                peer.request(0, SIZE)?;
                sent.send(()).unwrap();
                peer.expect_range(8, 0, 0, SIZE)?;
                // The only source of the final byte advertises it *after*
                // a late block. TCP order forces the client to see both.
                peer.block(0, &[9; SIZE])?;
                peer.socket.write_all(&[0, 0, 0, 5, 4, 0, 0, 0, 1])?;
                peer.expect_range(6, 1, 0, 1)?;
                peer.block(1, &[3])
            }),
            Box::new(move |mut peer| {
                peer.advertise(0x80)?;
                requested.recv_timeout(LIMIT).unwrap();
                peer.request(0, SIZE)?;
                peer.block(0, &[3; SIZE])
            }),
        ],
        |peers| download(peers, &data, &output, &options()),
    )?;
    assert_eq!(stats.network_bytes, (2 * SIZE + 1) as u64);
    assert_eq!(stats.by_peer, [(SIZE + 1) as u64, SIZE as u64]);
    assert_eq!(stats.hash_failures, 0);
    Ok(())
}

#[test]
fn last_source_leaves_while_another_peer_remains_connected() -> io::Result<()> {
    let output = NamedTempFile::new()?;
    let data = vec![5; SIZE + 1];
    let mut config = options();
    config.timeout = Duration::from_millis(1500);
    config.request_timeout = Duration::from_secs(1);
    let (ready, tail_ready) = mpsc::channel();
    run(
        vec![
            Box::new(move |mut peer| {
                peer.advertise(0x80)?;
                tail_ready.recv_timeout(LIMIT).unwrap();
                peer.request(0, SIZE)?;
                peer.block(0, &[5; SIZE])?;
                peer.wait_closed()
            }),
            Box::new(move |mut peer| {
                peer.advertise(0x40)?;
                ready.send(()).unwrap();
                let mut have = [0; 9];
                peer.socket.read_exact(&mut have)?;
                assert_eq!(have, [0, 0, 0, 5, 4, 0, 0, 0, 0]);
                peer.request(1, 1)?;
                Ok(()) // Leave with the only copy of the tail.
            }),
        ],
        |peers| {
            let start = Instant::now();
            let error = download(peers, &data, &output, &config).unwrap_err();
            assert_eq!(error.kind(), ErrorKind::TimedOut);
            assert!(start.elapsed() >= config.timeout);
            assert!(start.elapsed() < config.timeout + Duration::from_secs(2));
            Ok(())
        },
    )?;
    assert_eq!(&fs::read(output.path())?[..SIZE], &data[..SIZE]);
    // A replacement seed offers the entire file. Do not fetch the prefix again.
    let stats = run(
        vec![Box::new(|mut peer| {
            peer.advertise(0xc0)?;
            peer.request(1, 1)?;
            peer.block(1, &[5])
        })],
        |peers| download(peers, &data, &output, &options()),
    )?;
    assert_eq!(stats.reused_bytes, SIZE as u64);
    assert_eq!(stats.network_bytes, 1);
    Ok(())
}

#[test]
fn stop_interrupts_handshake_or_pending_block_and_prevents_late_writes() -> io::Result<()> {
    for pending in [false, true] {
        let output = NamedTempFile::new()?;
        let config = options();
        let stop = config.stop.clone();
        let (done, returned) = mpsc::channel();
        run(
            vec![Box::new(move |mut peer| {
                if pending {
                    peer.advertise(0x80)?;
                    peer.request(0, 4)?;
                }
                stop.store(true, Ordering::SeqCst);
                // Return before the transfer/request deadlines with the
                // socket still open and the requested reply withheld.
                returned.recv_timeout(Duration::from_secs(2)).unwrap();
                if pending && let Err(e) = peer.block(0, b"late") {
                    assert!(disconnected(e.kind()), "{e}");
                }
                peer.wait_closed()
            })],
            |peers| {
                let error = download(peers, b"late", &output, &config).unwrap_err();
                assert_eq!(error.kind(), ErrorKind::Interrupted);
                output.reopen()?.write_all(b"mine")?;
                done.send(()).unwrap();
                Ok(())
            },
        )?;
        assert_eq!(fs::read(output.path())?, b"mine");
    }
    Ok(())
}
