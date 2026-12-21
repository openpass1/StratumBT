//! A single desktop-style transfer. Peer B is undiscoverable until all
//! sockets from A's batch are gone and its pending disk work has settled.

#[path = "reconnect/full_stale.rs"]
mod full_stale;

use std::{
    fs::File,
    io::{self, ErrorKind, Read, Seek, SeekFrom, Write},
    net::{Ipv4Addr, SocketAddr, TcpListener, TcpStream},
    sync::{Arc, Mutex},
    thread,
    time::{Duration, Instant},
};

use ring::digest::{SHA1_FOR_LEGACY_USE_ONLY, digest};
use shardis_engine::{
    metainfo::Info,
    network::{Monitor, Network, Peer},
    storage::{FileIo, Layout},
    wire::{SwarmOptions, V1},
};

const BLOCK: usize = 16_384;
const LIMIT: Duration = Duration::from_secs(15);

#[derive(Default)]
struct Trace {
    events: Vec<&'static str>,
    reads: Vec<usize>,  // piece indices
    writes: Vec<usize>, // block indices
    checks: Vec<usize>, // read count when the host revalidates the storage binding
    revalidated: Vec<(usize, usize)>,
    discovery: [Option<usize>; 2],
    exhausted: Vec<(usize, usize)>,
    lost_with_payload: bool,
    delays: Vec<u32>,
    corrupt: Vec<SocketAddr>,
    rejected: Vec<u32>,
}

struct Host {
    file: Mutex<File>,
    trace: Mutex<Trace>,
    peers: [SocketAddr; 2],
    piece_size: usize,
    hash: String,
}

impl FileIo for Host {
    fn check_torrent(&self, hash: &str) -> io::Result<()> {
        assert_eq!(hash, self.hash);
        let mut trace = self.trace.lock().unwrap();
        let count = trace.reads.len();
        trace.checks.push(count);
        Ok(())
    }

    fn validate_cached(&self) -> io::Result<()> {
        let mut trace = self.trace.lock().unwrap();
        trace.events.push("revalidated");
        let settled = (trace.reads.len(), trace.writes.len());
        trace.revalidated.push(settled);
        Ok(())
    }

    fn read(&self, id: u32, at: u64, buf: &mut [u8]) -> io::Result<()> {
        assert_eq!(
            (id, at as usize % self.piece_size, buf.len()),
            (0, 0, self.piece_size)
        );
        let mut file = self.file.lock().unwrap();
        file.seek(SeekFrom::Start(at))?;
        file.read_exact(buf)?;
        self.trace
            .lock()
            .unwrap()
            .reads
            .push(at as usize / self.piece_size);
        Ok(())
    }

    fn write(&self, id: u32, at: u64, data: &[u8]) -> io::Result<()> {
        assert_eq!((id, at as usize % BLOCK, data.len()), (0, 0, BLOCK));
        let mut file = self.file.lock().unwrap();
        file.seek(SeekFrom::Start(at))?;
        file.write_all(data)?;
        self.trace.lock().unwrap().writes.push(at as usize / BLOCK);
        Ok(())
    }
}

impl Monitor for Host {
    fn group_started(&self) {
        self.trace.lock().unwrap().events.push("started");
    }

    fn peer_connected(&self, _: SocketAddr) {
        self.trace.lock().unwrap().events.push("connected");
    }

    fn peers(&self, peers: &[Peer]) {
        let mut trace = self.trace.lock().unwrap();
        if peers.iter().any(|p| p.received > 0)
            && peers.iter().all(|p| !p.connected && !p.connecting)
        {
            trace.lost_with_payload = true;
        }
        if peers.is_empty() {
            trace.events.push("drained");
        } else if peers[0].connecting && trace.events.last() != Some(&"connecting") {
            trace.events.push("connecting");
        }
    }

    fn pex_added(&self, _: usize) {
        panic!("a monitor candidate was counted as PEX");
    }

    fn candidates(&self) -> Vec<SocketAddr> {
        let mut trace = self.trace.lock().unwrap();
        // Once peer A has delivered data the next group must cross
        // exhausted / retry / revalidate even if a new peer is available.
        assert!(!trace.lost_with_payload || !trace.exhausted.is_empty());
        let batch = usize::from(!trace.exhausted.is_empty());
        let count = trace.reads.len();
        trace.discovery[batch].get_or_insert(count);
        vec![self.peers[batch]]
    }

    fn exhausted(&self) {
        let mut trace = self.trace.lock().unwrap();
        trace.events.push("exhausted");
        let completed = (trace.reads.len(), trace.writes.len());
        trace.exhausted.push(completed);
    }

    fn retry_delay(&self, failures: u32) -> Option<Duration> {
        let mut trace = self.trace.lock().unwrap();
        trace.events.push("retry");
        trace.delays.push(failures);
        (trace.delays.len() == 1).then_some(Duration::ZERO)
    }

    fn hash_failed(&self, index: u32) {
        self.trace.lock().unwrap().rejected.push(index);
    }

    fn corrupt(&self, addr: SocketAddr) {
        self.trace.lock().unwrap().corrupt.push(addr);
    }
}

fn accept(listener: TcpListener) -> io::Result<TcpStream> {
    listener.set_nonblocking(true)?;
    let start = Instant::now();
    loop {
        match listener.accept() {
            Ok((socket, _)) => {
                socket.set_nonblocking(false)?;
                return Ok(socket);
            }
            Err(e) if e.kind() == ErrorKind::WouldBlock && start.elapsed() < LIMIT => {
                thread::sleep(Duration::from_millis(1));
            }
            Err(e) => return Err(e),
        }
    }
}

fn sha1(data: &[u8]) -> [u8; 20] {
    digest(&SHA1_FOR_LEGACY_USE_ONLY, data)
        .as_ref()
        .try_into()
        .unwrap()
}

fn exercise(pieces: usize, piece_size: usize, bad_first_block: bool) -> io::Result<()> {
    let size = pieces * piece_size;
    let mut data = vec![0; size];
    for (i, block) in data.chunks_mut(BLOCK).enumerate() {
        block.fill((i % 251 + 1) as u8);
    }
    let mut raw = format!(
        "d6:lengthi{size}e4:name7:lab.bin12:piece lengthi{piece_size}e6:pieces{}:",
        pieces * 20
    )
    .into_bytes();
    for piece in data.chunks(piece_size) {
        raw.extend_from_slice(&sha1(piece));
    }
    raw.push(b'e');
    let hash = sha1(&raw);
    let info = Info::parse(hash, &raw)?;
    let v1 = info.torrent()?;
    let layout = Layout::new(&info, &[(0, size as u64)], &[])?;
    let mut source = tempfile::tempfile()?;
    source.write_all(&data)?;
    let seed = v1.verify(&mut source)?;
    // A dishonest source can advertise this info hash and send unrelated
    // bytes. B and the downloader always use the authenticated metadata.
    let bogus_hashes;
    let bogus = if bad_first_block {
        assert_eq!(pieces, 1);
        let wrong = vec![0xff; size];
        bogus_hashes = [sha1(&wrong)];
        source.rewind()?;
        source.write_all(&wrong)?;
        Some(V1::new(hash, size as u64, piece_size as u32, &bogus_hashes)?.verify(&mut source)?)
    } else {
        None
    };

    let mut file = tempfile::tempfile()?;
    file.write_all(&data[..size - 2 * BLOCK])?;
    file.set_len(size as u64)?; // Only the final two blocks need downloading.
    let a = TcpListener::bind((Ipv4Addr::LOCALHOST, 0))?;
    let b = TcpListener::bind((Ipv4Addr::LOCALHOST, 0))?;
    let host = Arc::new(Host {
        file: Mutex::new(file),
        trace: Mutex::default(),
        peers: [a.local_addr()?, b.local_addr()?],
        piece_size,
        hash: data_encoding::HEXLOWER.encode(&hash),
    });
    let options = SwarmOptions {
        timeout: LIMIT,
        network: Network {
            monitor: Some(host.clone()),
            peer_id: Some([9; 20]),
            pex: true,
            ..Default::default()
        },
        ..Default::default()
    };

    let mut progress = Vec::new();
    let sent_by_b = if bad_first_block { 3 * BLOCK } else { BLOCK };
    let done = thread::scope(|scope| {
        let servers = scope.spawn(|| -> io::Result<()> {
            let mut requests = 0;
            let first = bogus.as_ref().unwrap_or(&seed);
            let lost = first.serve_one_paced(accept(a)?, |_| {
                requests += 1;
                if requests == 2 {
                    return Err(ErrorKind::ConnectionAborted.into());
                }
                Ok(())
            });
            assert_eq!(lost.unwrap_err().kind(), ErrorKind::ConnectionAborted);
            assert_eq!(seed.serve_one(accept(b)?)?, sent_by_b as u64);
            Ok(())
        });
        let result = v1.download_storage(&[], &layout, &*host, &options, |p| {
            if p.checking {
                assert!(progress.is_empty(), "re-entered initial verification");
            } else if progress.last() != Some(&p.verified_bytes) {
                progress.push(p.verified_bytes);
            }
        });
        servers.join().unwrap()?;
        result
    })?;
    assert_eq!(done.stats.reconnections, 1);
    assert_eq!(done.stats.network_bytes, (BLOCK + sent_by_b) as u64);
    assert_eq!(done.stats.hash_failures, u32::from(bad_first_block));
    assert!(done.verified.has_piece((pieces - 1) as u32));

    let mut result = Vec::new();
    let mut file = host.file.lock().unwrap();
    file.rewind()?;
    file.read_to_end(&mut result)?;
    assert!(result == data, "payload differs from the original");
    let trace = host.trace.lock().unwrap();
    assert_eq!(
        trace.events,
        [
            "started",
            "connecting",
            "connected",
            "drained",
            "exhausted",
            "retry",
            "revalidated",
            "started",
            "connecting",
            "connected",
            "drained",
        ]
    );
    assert!(
        trace.corrupt.is_empty(),
        "misattributed a mixed-source failure"
    );
    assert_eq!(
        trace.rejected,
        if bad_first_block { vec![0] } else { vec![] }
    );
    let end_a = pieces + usize::from(piece_size == BLOCK);
    assert_eq!(trace.exhausted, [(end_a, 1)]);
    assert_eq!(trace.delays, [1]);
    assert_eq!(trace.discovery, [Some(pieces), Some(end_a)]);
    assert_eq!(trace.checks, [0, end_a]);
    assert_eq!(trace.revalidated, [(end_a, 1)]);
    assert!(trace.reads.iter().copied().take(pieces).eq(0..pieces));
    if piece_size == BLOCK {
        // 1023 verified pieces survive A. Only B's last piece may be read.
        assert_eq!(&trace.reads[pieces..], &[pieces - 2, pieces - 1]);
        assert_eq!(trace.writes, [pieces - 2, pieces - 1]);
        assert_eq!(
            progress,
            [
                (size - 2 * BLOCK) as u64,
                (size - BLOCK) as u64,
                size as u64
            ]
        );
    } else {
        // In-flight writes are preserved. No progress is published until the
        // full piece passes, including after an isolated retry from B.
        assert_eq!(progress, [0, size as u64]);
        if bad_first_block {
            assert_eq!(&trace.reads[pieces..], &[0, 0]);
            assert_eq!(trace.writes, [0, 1, 0, 1]);
        } else {
            assert_eq!(&trace.reads[pieces..], &[0]);
            assert_eq!(trace.writes, [0, 1]);
        }
    }
    Ok(())
}

#[test]
fn reconnect_does_not_reread_the_verified_prefix() -> io::Result<()> {
    exercise(1024, BLOCK, false)
}

#[test]
fn reconnect_keeps_the_first_block_of_an_unfinished_piece() -> io::Result<()> {
    exercise(1, 2 * BLOCK, false)
}

#[test]
fn mixed_piece_failure_retries_without_blaming_either_source() -> io::Result<()> {
    exercise(1, 2 * BLOCK, true)
}
