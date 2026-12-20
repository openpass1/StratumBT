use super::*;
use std::{
    io::ErrorKind,
    sync::mpsc,
    thread,
    time::{Duration, Instant},
};

// Independently generated v1 metadata for 2 full pieces and a short tail.
const SIZE: usize = 65_553;
const HASH: &str = "ee0984706e9b8104852187e784ae6b941fa644bd";

fn fixture() -> Vec<u8> {
    let mut bytes =
        b"d4:infod6:lengthi65553e4:name8:test.bin12:piece lengthi32768e6:pieces60:".to_vec();
    let full = parse_hash("0b4b4de5f4beed22520b81f23125caa7fd22e792").unwrap();
    bytes.extend(full);
    bytes.extend(full);
    bytes.extend(parse_hash("c581684280d49a15cc85e290bad601e5234aae13").unwrap());
    bytes.extend(b"ee");
    bytes
}

struct Memory {
    bytes: Mutex<Vec<u8>>,
    hash: &'static str,
    gate: Option<(mpsc::Sender<()>, Mutex<mpsc::Receiver<()>>)>,
    tail_error: Option<ErrorKind>,
}

impl Memory {
    fn new(fill: u8) -> Self {
        Self {
            bytes: Mutex::new(vec![fill; SIZE]),
            hash: HASH,
            gate: None,
            tail_error: None,
        }
    }
}

impl Storage for Memory {
    fn info_hash(&self) -> String {
        self.hash.to_owned()
    }

    fn layout(&self) -> Vec<(u32, u64)> {
        vec![(0, lock(&self.bytes).len() as u64)]
    }

    fn read(&self, file: u32, offset: u64, buf: &mut [u8]) -> Result<()> {
        ensure!(file == 0);
        if offset == 65_536
            && let Some(kind) = self.tail_error
        {
            return Err(std::io::Error::from(kind)).context("read tail");
        }
        if offset == 0
            && let Some((entered, release)) = &self.gate
        {
            entered.send(())?;
            lock(release).recv_timeout(Duration::from_secs(10))?;
        }
        let start = offset as usize;
        buf.copy_from_slice(&lock(&self.bytes)[start..start + buf.len()]);
        Ok(())
    }

    fn write(&self, file: u32, offset: u64, data: &[u8]) -> Result<()> {
        ensure!(file == 0);
        let start = offset as usize;
        lock(&self.bytes)[start..start + data.len()].copy_from_slice(data);
        Ok(())
    }
}

fn wait(t: &Torrent, ready: impl Fn(&Stats) -> bool) -> Result<Stats> {
    let start = Instant::now();
    loop {
        let stats = t.stats()?;
        if ready(&stats) {
            return Ok(stats);
        }
        ensure!(
            start.elapsed() < Duration::from_secs(25),
            "timeout {stats:?}"
        );
        thread::sleep(Duration::from_millis(25));
    }
}

#[test]
fn global_limits_are_applied_and_can_be_removed() -> Result<()> {
    let s = Session::new(true)?;
    assert!(version().starts_with("2.0."));
    let max = i32::MAX as u32 - 1;
    s.set_limits(Some(NonZeroU32::MAX), Some(NonZeroU32::MAX))?;
    assert_eq!(s.limits()?, (max, max));
    for (down, up) in [(0, 1_250_000), (40_000, 6_250_000), (0, 0)] {
        s.set_limits(NonZeroU32::new(down), NonZeroU32::new(up))?;
        assert_eq!(s.limits()?, (down, up));
    }
    Ok(())
}

// Exercise the actual TCP stream. Reading the setting back cannot detect
// peer-class exemptions or a limit accidentally applied per connection.
#[test]
#[ignore = "real-time measurement with two TCP peers, takes about a minute"]
fn shared_upload_budget_on_loopback() -> Result<()> {
    const BYTES: usize = 24 * 1024 * 1024;
    let mut meta =
        b"d4:infod6:lengthi25165824e4:name8:test.bin12:piece lengthi32768e6:pieces15360:".to_vec();
    let full = parse_hash("0b4b4de5f4beed22520b81f23125caa7fd22e792")?;
    for _ in 0..BYTES / 32768 {
        meta.extend(full);
    }
    meta.extend(b"ee");
    let add = |s: &Session, fill: u8, peers: &[SocketAddr]| -> Result<_> {
        let data = Arc::new(Memory {
            bytes: Mutex::new(vec![fill; BYTES]),
            hash: "af2e0055b1e29095a9ac51552cdf9e928605e546",
            ..Memory::new(fill)
        });
        let t = s.add(&meta, &[], peers, data.clone())?;
        let ready = wait(&t, |stat| !stat.checking)?;
        assert!(ready.paused);
        assert_eq!(ready.finished, fill == 15);
        Ok((t, data))
    };
    for mbps in [10, 50, 0] {
        let seed = Session::new(true)?;
        seed.set_limits(None, NonZeroU32::new(mbps * 125_000))?;
        let (source, original) = add(&seed, 15, &[])?;
        source.resume()?;
        let peers = [SocketAddr::from(([127, 0, 0, 1], seed.listen_port()))];
        let (a, first) = add(&Session::new(true)?, 0, &peers)?;
        let (b, second) = add(&Session::new(true)?, 0, &peers)?;
        let start = Instant::now();
        a.resume()?;
        b.resume()?;
        while !a.stats()?.finished || !b.stats()?.finished {
            ensure!(
                start.elapsed() < Duration::from_secs(120),
                "transfer stalled"
            );
            thread::sleep(Duration::from_millis(10));
        }
        let rate = (BYTES * 2 * 8) as f64 / start.elapsed().as_secs_f64() / 1e6;
        println!("limit {mbps} Mbit/s, aggregate {rate:.2} Mbit/s");
        // Allow a short initial burst, with no minimum throughput assumption.
        assert!(mbps == 0 || rate <= f64::from(mbps) * 1.1);
        assert_eq!(*lock(&first.bytes), *lock(&original.bytes));
        assert_eq!(*lock(&second.bytes), *lock(&original.bytes));
        assert!(source.stats()?.uploaded_bytes >= (2 * BYTES) as u64);
    }
    Ok(())
}

#[test]
fn preview_checks_hash_and_layout_without_a_session() -> Result<()> {
    let data = fixture();
    let layout = vec![(0, SIZE as u64)];
    validate(&data, HASH, layout.clone())?;
    assert!(validate(&data, &"1".repeat(40), layout.clone()).is_err());
    assert!(validate(&data, "bogus", layout.clone()).is_err());
    assert!(validate(&data, HASH, vec![(1, SIZE as u64)]).is_err());
    assert!(validate(&data, HASH, vec![(0, SIZE as u64 - 1)]).is_err());
    assert!(validate(&data, HASH, vec![]).is_err());
    assert!(validate(&data[..30], HASH, layout).is_err());
    Ok(())
}

#[test]
fn refuses_malformed_and_mismatched_metadata_without_leaking_storage() -> Result<()> {
    let s = Session::new(true)?;
    let source = Arc::new(Memory::new(15));
    let data = fixture();
    assert!(s.add(b"broken", &[], &[], source.clone()).is_err());
    assert!(s.add(&data, &[1], &[], source.clone()).is_err());
    assert!(
        s.add(&data, &[], &["192.0.2.1:1234".parse()?], source.clone())
            .is_err()
    );
    let mut missing = data.clone();
    let offset = data.len() - 62;
    missing[offset..offset + 20].fill(0);
    let bad = Arc::new(Memory {
        hash: "fd5bd84a59d0984d054b9448c6b89063a97c24eb",
        ..Memory::new(15)
    });
    assert!(s.add(&missing, &[], &[], bad).is_err());
    let mut private = data.clone();
    private.truncate(data.len() - 2);
    private.extend(b"7:privatei1eee");
    let restricted = Arc::new(Memory {
        hash: "834e16ebc50c7db6474b37e658c9ed043a5f24e1",
        ..Memory::new(15)
    });
    assert!(s.add(&private, &[], &[], restricted).is_err());
    lock(&source.bytes).pop();
    assert!(s.add(&data, &[], &[], source.clone()).is_err());
    assert_eq!(Arc::strong_count(&source), 1);
    Ok(())
}

#[test]
fn short_tail_needs_redownload_but_permission_failure_stops_the_job() -> Result<()> {
    let s = Session::new(true)?;
    let short = Arc::new(Memory {
        tail_error: Some(ErrorKind::UnexpectedEof),
        ..Memory::new(15)
    });
    let torrent = s.add(&fixture(), &[], &[], short)?;
    let stats = wait(&torrent, |s| !s.checking)?;
    assert!(stats.paused && !stats.finished);
    assert_eq!(stats.progress_bytes, 65_536);
    torrent.stop()?;
    let blocked = Arc::new(Memory {
        tail_error: Some(ErrorKind::PermissionDenied),
        ..Memory::new(15)
    });
    let torrent = s.add(&fixture(), &[], &[], blocked)?;
    let err = wait(&torrent, |s| !s.checking).unwrap_err();
    assert!(err.to_string().contains("read tail"), "{err:#}");
    assert!(torrent.resume().is_err());
    Ok(())
}

#[test]
fn local_exchange_pauses_before_network_and_rechecks_after_edit() -> Result<()> {
    let seed = Session::new(true)?;
    let source = Arc::new(Memory::new(15));
    let t = seed.add(&fixture(), &[], &[], source.clone())?;
    let stats = wait(&t, |s| !s.checking)?;
    assert!(stats.finished && stats.paused);
    assert!(seed.add(&fixture(), &[], &[], source.clone()).is_err());
    assert!(seed.listen_port() > 0);
    t.resume()?;

    let target = Session::new(true)?;
    let destination = Arc::new(Memory::new(0));
    let addr = SocketAddr::from(([127, 0, 0, 1], seed.listen_port()));
    let download = target.add(&fixture(), &[0], &[addr], destination.clone())?;
    let stats = wait(&download, |s| !s.checking)?;
    assert!(stats.paused && !stats.finished);
    assert_eq!(stats.progress_bytes, 0);
    assert!(download.peers()?.is_empty());
    assert_eq!(download.pieces()?, [false; 3]);
    download.resume()?;
    let stats = wait(&download, |s| s.finished)?;
    assert_eq!(stats.file_progress, [SIZE as u64]);
    assert_eq!(download.pieces()?, [true; 3]);
    assert_eq!(*lock(&destination.bytes), *lock(&source.bytes));
    download.stop()?;
    download.stop()?;
    assert!(download.stats().is_err());
    assert_eq!(Arc::strong_count(&destination), 1);

    lock(&destination.bytes)[SIZE - 1] = 0;
    let next = target.add(&fixture(), &[], &[], destination)?;
    let stats = wait(&next, |s| !s.checking)?;
    assert!(!stats.finished && stats.paused);
    assert_eq!(stats.progress_bytes, 65_536);
    assert_eq!(next.pieces()?, [true, true, false]);
    drop(seed);
    assert!(t.stats()?.uploaded_bytes >= SIZE as u64);
    Ok(())
}

#[test]
fn stop_waits_for_read_then_releases_storage_before_restart() -> Result<()> {
    let s = Session::new(true)?;
    let (begin, entered) = mpsc::channel();
    let (release, permit) = mpsc::channel();
    let source = Arc::new(Memory {
        gate: Some((begin, Mutex::new(permit))),
        ..Memory::new(15)
    });
    let t = s.add(&fixture(), &[], &[], source.clone())?;
    entered.recv_timeout(Duration::from_secs(10))?;
    let (stopped, done) = mpsc::channel();
    let thread = thread::spawn(move || {
        let result = t.stop();
        let _ = stopped.send(result);
    });
    assert!(matches!(
        done.recv_timeout(Duration::from_millis(80)),
        Err(mpsc::RecvTimeoutError::Timeout)
    ));
    release.send(())?;
    done.recv_timeout(Duration::from_secs(10))??;
    thread.join().unwrap();
    assert_eq!(Arc::strong_count(&source), 1);
    let next = s.add(&fixture(), &[], &[], Arc::new(Memory::new(15)))?;
    assert!(wait(&next, |s| !s.checking)?.finished);
    Ok(())
}
