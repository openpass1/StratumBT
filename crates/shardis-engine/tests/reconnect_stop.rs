//! One download_storage call per scenario. The first peer accepts a real
//! handshake and closes before replying. All endpoints are on this machine.
#[path = "reconnect_stop/fresh.rs"]
mod fresh;
#[path = "reconnect_stop/refill.rs"]
mod refill;

use std::{
    cell::{Cell, RefCell},
    io::{self, ErrorKind, Read, Write},
    net::{Ipv4Addr, SocketAddr, TcpListener, TcpStream},
    sync::{
        Arc, Mutex,
        atomic::{AtomicUsize, Ordering},
    },
    thread,
    time::{Duration, Instant},
};

use ring::digest::{SHA1_FOR_LEGACY_USE_ONLY, digest};
use shardis_engine::{
    metainfo::Info,
    network::{Monitor, Network, Peer},
    storage::{FileIo, Layout},
    wire::{SwarmOptions, SwarmStats},
};

const DATA: &[u8] = b"one short verified piece";
const LIMIT: Duration = Duration::from_secs(5);

fn info() -> io::Result<Info> {
    let mut raw = format!(
        "d6:lengthi{}e4:name1:x12:piece lengthi16384e6:pieces20:",
        DATA.len()
    )
    .into_bytes();
    raw.extend_from_slice(digest(&SHA1_FOR_LEGACY_USE_ONLY, DATA).as_ref());
    raw.push(b'e');
    let hash = digest(&SHA1_FOR_LEGACY_USE_ONLY, &raw);
    Info::parse(hash.as_ref().try_into().unwrap(), &raw)
}

fn listener() -> io::Result<TcpListener> {
    let server = TcpListener::bind((Ipv4Addr::LOCALHOST, 0))?;
    server.set_nonblocking(true)?;
    Ok(server)
}

fn accept(server: &TcpListener) -> io::Result<TcpStream> {
    let start = Instant::now();
    loop {
        match server.accept() {
            Ok((socket, _)) => {
                socket.set_nonblocking(false)?;
                socket.set_read_timeout(Some(LIMIT))?;
                return Ok(socket);
            }
            Err(e) if e.kind() == ErrorKind::WouldBlock => {
                if start.elapsed() >= LIMIT {
                    return Err(io::Error::new(
                        ErrorKind::TimedOut,
                        "expected peer was never contacted",
                    ));
                }
                thread::sleep(Duration::from_millis(2));
            }
            Err(e) => return Err(e),
        }
    }
}

fn untouched(server: &TcpListener) {
    assert_eq!(server.accept().unwrap_err().kind(), ErrorKind::WouldBlock);
}

#[derive(Default)]
struct Attempts {
    delay: Duration,
    offers: Vec<Vec<SocketAddr>>,
    blocked: Option<SocketAddr>,
    groups: AtomicUsize,
    losses: AtomicUsize,
    failures: AtomicUsize,
    polls: AtomicUsize,
}

impl Monitor for Attempts {
    fn group_started(&self) {
        self.groups.fetch_add(1, Ordering::SeqCst);
    }

    fn exhausted(&self) {
        self.losses.fetch_add(1, Ordering::SeqCst);
    }

    fn retry_delay(&self, failures: u32) -> Option<Duration> {
        self.failures.store(failures as usize, Ordering::SeqCst);
        Some(self.delay)
    }

    fn candidates(&self) -> Vec<SocketAddr> {
        if self.losses.load(Ordering::SeqCst) == 0 {
            return Vec::new();
        }
        let i = self.polls.fetch_add(1, Ordering::SeqCst);
        self.offers.get(i).cloned().unwrap_or_default()
    }

    fn allows_candidate(&self, addr: SocketAddr) -> bool {
        self.blocked != Some(addr)
    }
}

impl Attempts {
    fn assert_single_loss(&self, groups: usize) {
        assert_eq!(self.groups.load(Ordering::SeqCst), groups);
        assert_eq!(self.losses.load(Ordering::SeqCst), 1);
        assert_eq!(self.failures.load(Ordering::SeqCst), 1);
    }
}

fn options(monitor: Arc<dyn Monitor>) -> SwarmOptions {
    SwarmOptions {
        timeout: LIMIT,
        network: Network {
            monitor: Some(monitor),
            ..Default::default()
        },
        ..Default::default()
    }
}

#[derive(Default)]
struct Host {
    failure: Option<ErrorKind>,
    checks: Cell<usize>,
    validations: Cell<usize>,
    writes: Cell<usize>,
    bytes: RefCell<Vec<u8>>,
}

impl FileIo for Host {
    fn check_torrent(&self, _: &str) -> io::Result<()> {
        self.checks.set(self.checks.get() + 1);
        if self.checks.get() > 1 && self.failure == Some(ErrorKind::PermissionDenied) {
            return Err(ErrorKind::PermissionDenied.into());
        }
        Ok(())
    }

    fn validate_cached(&self) -> io::Result<()> {
        self.validations.set(self.validations.get() + 1);
        if self.failure == Some(ErrorKind::InvalidData) {
            return Err(ErrorKind::InvalidData.into());
        }
        Ok(())
    }

    fn read(&self, id: u32, at: u64, buf: &mut [u8]) -> io::Result<()> {
        assert_eq!((id, at, buf.len()), (0, 0, DATA.len()));
        let bytes = self.bytes.borrow();
        if bytes.is_empty() {
            return Err(ErrorKind::UnexpectedEof.into());
        }
        buf.copy_from_slice(&bytes);
        Ok(())
    }

    fn write(&self, id: u32, at: u64, buf: &[u8]) -> io::Result<()> {
        assert_eq!((id, at, buf), (0, 0, DATA));
        self.writes.set(self.writes.get() + 1);
        if self.failure == Some(ErrorKind::StorageFull) {
            return Err(ErrorKind::StorageFull.into());
        }
        self.bytes.borrow_mut().extend_from_slice(buf);
        Ok(())
    }
}

fn transfer(host: &Host, opts: &SwarmOptions) -> io::Result<SwarmStats> {
    let meta = info()?;
    let layout = Layout::new(&meta, &[(0, DATA.len() as u64)], &[0])?;
    let first = listener()?;
    thread::scope(|scope| {
        let broken = scope.spawn(|| accept(&first)?.read_exact(&mut [0; 68]));
        let result =
            meta.torrent()?
                .download_storage(&[first.local_addr()?], &layout, host, opts, |_| {});
        broken.join().unwrap()?;
        untouched(&first);
        result.map(|download| download.stats)
    })
}

#[test]
fn initial_contact_respects_the_same_blocklist_as_reconnect() -> io::Result<()> {
    struct Blocked(SocketAddr);
    impl Monitor for Blocked {
        fn candidates(&self) -> Vec<SocketAddr> {
            vec![self.0]
        }
        fn allows_candidate(&self, addr: SocketAddr) -> bool {
            self.0 != addr
        }
    }
    let trap = listener()?;
    let addr = trap.local_addr()?;
    let meta = info()?;
    let layout = Layout::new(&meta, &[(0, DATA.len() as u64)], &[0])?;
    let host = Host::default();
    let opts = options(Arc::new(Blocked(addr)));
    for (peers, kind) in [
        (&[][..], ErrorKind::UnexpectedEof),
        (&[addr][..], ErrorKind::PermissionDenied),
    ] {
        let err = meta
            .torrent()?
            .download_storage(peers, &layout, &host, &opts, |_| {})
            .err()
            .unwrap();
        assert_eq!(err.kind(), kind);
        untouched(&trap);
    }
    Ok(())
}

#[test]
fn a_monitor_without_a_retry_policy_preserves_the_network_error() -> io::Result<()> {
    struct Passive {
        losses: AtomicUsize,
        replacement: SocketAddr,
        reports: Mutex<Vec<(usize, usize, usize)>>,
    }

    impl Monitor for Passive {
        fn peers(&self, peers: &[Peer]) {
            let counts = (
                peers.len(),
                peers.iter().filter(|p| p.connecting).count(),
                peers.iter().filter(|p| p.connected).count(),
            );
            let mut reports = self.reports.lock().unwrap();
            if reports.last() != Some(&counts) {
                reports.push(counts);
            }
        }

        fn exhausted(&self) {
            self.losses.fetch_add(1, Ordering::SeqCst);
        }

        fn candidates(&self) -> Vec<SocketAddr> {
            if self.losses.load(Ordering::SeqCst) == 0 {
                return Vec::new();
            }
            vec![self.replacement]
        }
    }

    let replacement = listener()?;
    let monitor = Arc::new(Passive {
        losses: AtomicUsize::new(0),
        replacement: replacement.local_addr()?,
        reports: Mutex::default(),
    });
    let host = Host::default();
    let error = transfer(&host, &options(monitor.clone())).unwrap_err();
    assert!(matches!(
        error.kind(),
        ErrorKind::UnexpectedEof | ErrorKind::ConnectionReset | ErrorKind::ConnectionAborted
    ));
    assert_eq!(monitor.losses.load(Ordering::SeqCst), 1);
    // The failed handshake stops counting as pending before group teardown.
    assert_eq!(
        *monitor.reports.lock().unwrap(),
        [(1, 1, 0), (1, 0, 0), (0, 0, 0)]
    );
    assert_eq!(host.checks.get(), 1);
    untouched(&replacement);
    Ok(())
}

#[test]
fn stop_interrupts_backoff_and_waiting_for_new_candidates() -> io::Result<()> {
    for delay in [Duration::from_secs(30), Duration::ZERO] {
        let trap = listener()?;
        let monitor = Arc::new(Attempts {
            delay,
            offers: if delay.is_zero() {
                vec![]
            } else {
                vec![vec![trap.local_addr()?]]
            },
            ..Default::default()
        });
        let options = options(monitor.clone());
        let host = Host::default();
        thread::scope(|scope| {
            let stop = scope.spawn(|| {
                let start = Instant::now();
                // Wait for the specific phase, independently of handshake speed.
                while monitor.failures.load(Ordering::SeqCst) == 0
                    || (delay.is_zero() && monitor.polls.load(Ordering::SeqCst) == 0)
                {
                    assert!(start.elapsed() < LIMIT);
                    thread::sleep(Duration::from_millis(2));
                }
                thread::sleep(Duration::from_millis(40));
                let requested = Instant::now();
                options.stop.store(true, Ordering::Release);
                requested
            });
            let result = transfer(&host, &options);
            let finished = Instant::now();
            let requested = stop.join().unwrap();
            assert_eq!(result.unwrap_err().kind(), ErrorKind::Interrupted);
            assert!(finished >= requested && finished - requested < Duration::from_secs(1));
        });
        monitor.assert_single_loss(1);
        assert_eq!(host.checks.get(), 1);
        assert_eq!(host.writes.get(), 0);
        untouched(&trap);
    }
    Ok(())
}

#[test]
fn the_original_deadline_applies_to_backoff_and_empty_candidate_polls() {
    for delay in [Duration::from_secs(30), Duration::ZERO] {
        let monitor = Arc::new(Attempts {
            delay,
            ..Default::default()
        });
        let mut options = options(monitor.clone());
        options.timeout = Duration::from_millis(600);
        let host = Host::default();
        let start = Instant::now();
        let error = transfer(&host, &options).unwrap_err();
        let elapsed = start.elapsed();
        assert_eq!(error.kind(), ErrorKind::TimedOut);
        assert!(elapsed >= options.timeout && elapsed < Duration::from_secs(2));
        monitor.assert_single_loss(1);
        assert_eq!(monitor.polls.load(Ordering::SeqCst) > 0, delay.is_zero());
        assert_eq!(host.checks.get(), 1);
    }
}

#[test]
fn reauthorization_or_cached_identity_failure_prevents_reconnecting() -> io::Result<()> {
    for kind in [ErrorKind::PermissionDenied, ErrorKind::InvalidData] {
        let replacement = listener()?;
        let monitor = Arc::new(Attempts {
            offers: vec![vec![replacement.local_addr()?]],
            ..Default::default()
        });
        let host = Host {
            failure: Some(kind),
            ..Default::default()
        };
        let error = transfer(&host, &options(monitor.clone())).unwrap_err();
        assert_eq!(error.kind(), kind);
        monitor.assert_single_loss(1);
        assert_eq!(host.checks.get(), 2);
        assert_eq!(
            host.validations.get(),
            usize::from(kind == ErrorKind::InvalidData)
        );
        assert_eq!(host.writes.get(), 0);
        untouched(&replacement);
    }
    Ok(())
}

#[test]
fn rejected_candidates_are_skipped_and_disk_failure_never_retries() -> io::Result<()> {
    for failure in [None, Some(ErrorKind::StorageFull)] {
        let blocked = listener()?;
        let denied = blocked.local_addr()?;
        let mapped = SocketAddr::new(Ipv4Addr::LOCALHOST.to_ipv6_mapped().into(), denied.port());
        let zero = (Ipv4Addr::LOCALHOST, 0).into();
        let replacement = listener()?;
        let allowed = replacement.local_addr()?;
        // The first batch is unusable. In the next one, blocked entries
        // must not consume any of the 32 available connection slots.
        let mut later = vec![denied; 32];
        later.extend([allowed, allowed]);
        let monitor = Arc::new(Attempts {
            blocked: Some(denied),
            offers: vec![vec![zero, mapped, denied], later],
            ..Default::default()
        });
        let host = Host {
            failure,
            ..Default::default()
        };
        let meta = info()?;
        let mut source = tempfile::tempfile()?;
        source.write_all(DATA)?;
        let seed = meta.torrent()?.verify(&mut source)?;
        let result = thread::scope(|scope| {
            let server = scope.spawn(|| seed.serve_one(accept(&replacement)?));
            let result = transfer(&host, &options(monitor.clone()));
            assert_eq!(server.join().unwrap()?, DATA.len() as u64);
            result
        });
        match failure {
            None => {
                let stats = result?;
                assert_eq!(stats.reconnections, 1);
                assert_eq!(stats.addresses, [allowed]);
                assert_eq!(stats.network_bytes, DATA.len() as u64);
                assert_eq!(host.bytes.borrow().as_slice(), DATA);
            }
            Some(kind) => {
                assert_eq!(result.unwrap_err().kind(), kind);
                assert!(host.bytes.borrow().is_empty());
            }
        }
        monitor.assert_single_loss(2);
        assert_eq!(host.checks.get(), 2);
        assert_eq!(host.validations.get(), 1);
        assert_eq!(host.writes.get(), 1);
        untouched(&blocked);
        untouched(&replacement);
    }
    Ok(())
}
