//! Loopback magnet → HTTP tracker → BEP 9 → disk transfer and offline recheck.
//! Run `cargo test -p shardis-engine --test discovery_libtorrent -- --ignored`.

use std::{
    fs::{self, File},
    io::{self, Read, Seek, SeekFrom, Write},
    net::{Ipv4Addr, TcpListener},
    path::Path,
    process::{Child, Command},
    thread::sleep,
    time::{Duration, Instant},
};

use shardis_engine::{magnet::Magnet, storage::Part, wire::SwarmOptions};

const NAME: &str = "discovery.bin";
const LENGTH: u64 = 64 * 1024 * 1024 + 12345;
const PIECE: u64 = 64 * 1024;
const PIECES: u32 = LENGTH.div_ceil(PIECE) as u32;

struct Partner(Child);

impl Drop for Partner {
    fn drop(&mut self) {
        let _ = self.0.kill();
        let _ = self.0.wait();
    }
}

fn launch(root: &Path, port: u16) -> io::Result<(Partner, String)> {
    let python = std::env::var_os("PYTHON")
        .unwrap_or_else(|| if cfg!(windows) { "python" } else { "python3" }.into());
    let mut partner = Partner(
        Command::new(python)
            .arg("-B")
            .arg(Path::new(env!("CARGO_MANIFEST_DIR")).join("tests/lt_discovery.py"))
            .arg(port.to_string())
            .current_dir(root)
            .spawn()?,
    );
    let deadline = Instant::now() + Duration::from_secs(30);
    loop {
        assert!(partner.0.try_wait()?.is_none(), "test peer quit early");
        match fs::read_to_string(root.join("magnet.txt")) {
            Ok(uri) => return Ok((partner, uri)),
            Err(e) if e.kind() == io::ErrorKind::NotFound => {}
            Err(e) => return Err(e),
        }
        assert!(Instant::now() < deadline, "test peer did not start");
        sleep(Duration::from_millis(25));
    }
}

fn compare_files(mut source: File, mut received: File) -> io::Result<()> {
    assert_eq!(source.metadata()?.len(), LENGTH);
    assert_eq!(received.metadata()?.len(), LENGTH);
    let mut expected = vec![0; PIECE as usize];
    let mut actual = vec![0; PIECE as usize];
    for i in 0..PIECES {
        let len = (LENGTH - u64::from(i) * PIECE).min(PIECE) as usize;
        source.read_exact(&mut expected[..len])?;
        received.read_exact(&mut actual[..len])?;
        assert!(actual[..len] == expected[..len], "piece {i} differs");
    }
    Ok(())
}

#[test]
#[ignore = "requires Python with libtorrent 2.1.3"]
fn discover_seed_and_stream_past_the_snapshot_limit() -> io::Result<()> {
    let dir = tempfile::tempdir()?;
    let root = dir.path();
    let listener = TcpListener::bind((Ipv4Addr::LOCALHOST, 0))?;
    let port = listener.local_addr()?.port();
    let (mut partner, uri) = launch(root, port)?;
    // No peer address or metainfo arrives through the fixture channel.
    let resolved = Magnet::parse(&uri)?.resolve(port, Duration::from_secs(20))?;
    assert_eq!(resolved.peers.len(), 1);
    assert_eq!(resolved.peers[0].ip(), Ipv4Addr::LOCALHOST);
    assert_eq!(resolved.info.name(), NAME);
    assert_eq!(resolved.info.length(), LENGTH);
    let files = resolved.info.files();
    assert_eq!(files.len(), 1);
    assert_eq!(files[0].len, LENGTH);
    assert!(!files[0].padding);
    assert_eq!(files[0].path, [NAME]);

    let torrent = resolved.info.torrent()?;
    let path = root.join("received.bin");
    let open = |create| -> io::Result<_> {
        Ok(vec![Part {
            len: files[0].len,
            selected: true,
            file: File::options()
                .read(true)
                .write(create)
                .create_new(create)
                .open(&path)?,
        }])
    };
    let options = SwarmOptions {
        timeout: Duration::from_secs(90),
        request_timeout: Duration::from_secs(12),
        ..Default::default()
    };
    let result = torrent.download_to_disk(&resolved.peers, open(true)?, &options)?;
    assert_eq!(result.stats.reused_bytes, 0);
    assert_eq!(result.stats.selected_bytes, LENGTH);
    assert_eq!(result.stats.by_peer, [LENGTH]);
    assert_eq!(result.stats.network_bytes, LENGTH);
    assert_eq!(result.stats.hash_failures, 0);
    assert!(result.stats.peak_disk_jobs > 0);
    assert!((0..PIECES).all(|i| result.verified.has_piece(i)));
    drop(result);

    // Shut down libtorrent and the tracker before reopening the file. The
    // engine must reconstruct its verified map solely from bytes on disk.
    fs::write(root.join("received"), [])?;
    let deadline = Instant::now() + Duration::from_secs(30);
    while partner.0.try_wait()?.is_none() {
        assert!(Instant::now() < deadline, "test peer did not stop");
        sleep(Duration::from_millis(25));
    }
    assert!(partner.0.wait()?.success());
    let check = torrent.download_to_disk(&[], open(false)?, &options)?;
    assert_eq!(check.stats.reused_bytes, LENGTH);
    assert_eq!(check.stats.network_bytes, 0);
    assert!((0..PIECES).all(|i| check.verified.has_piece(i)));
    compare_files(
        File::open(root.join("source").join(NAME))?,
        File::open(&path)?,
    )?;

    // Keep the length unchanged but damage the tail beyond the old 64 MiB
    // limit. A second offline check must not reuse the previous verdict.
    let mut damaged = File::options().read(true).write(true).open(&path)?;
    let mut tail = [0];
    damaged.seek(SeekFrom::End(-1))?;
    damaged.read_exact(&mut tail)?;
    damaged.seek(SeekFrom::End(-1))?;
    damaged.write_all(&[tail[0] ^ 1])?;
    drop(damaged);
    let error = torrent
        .download_to_disk(&[], open(false)?, &options)
        .unwrap_err();
    assert_eq!(error.kind(), io::ErrorKind::UnexpectedEof);
    Ok(())
}
