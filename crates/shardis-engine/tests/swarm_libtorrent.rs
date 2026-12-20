//! Run `cargo test -p shardis-engine --test swarm_libtorrent -- --ignored`
//! with the libtorrent 2.1.3 Python wheel. All three peers use loopback only.

use std::{
    fs::{self, File},
    io::{self, ErrorKind, Write},
    net::{Ipv4Addr, SocketAddr, TcpListener},
    path::{Path, PathBuf},
    process::{Child, Command},
    thread::sleep,
    time::{Duration, Instant},
};

use shardis_engine::{
    storage::Part,
    wire::{SwarmOptions, V1},
};

const PIECE: usize = 32768;
const TOTAL: usize = 10 * PIECE + 24601;
// The first block of piece 1 spans all three files. The middle one is
// skipped but its bytes are needed to verify (and subsequently seed) it.
const SIZES: [usize; 3] = [PIECE + 7, 7777, TOTAL - PIECE - 7 - 7777];

struct Partner(Child);

impl Drop for Partner {
    fn drop(&mut self) {
        let _ = self.0.kill();
        let _ = self.0.wait();
    }
}

fn wait_for<T>(mut poll: impl FnMut() -> Option<T>) -> T {
    let start = Instant::now();
    loop {
        if let Some(result) = poll() {
            return result;
        }
        assert!(start.elapsed() < Duration::from_secs(30), "peer timed out");
        sleep(Duration::from_millis(25));
    }
}

fn launch(root: &Path, port: u16) -> io::Result<Partner> {
    let python = std::env::var_os("PYTHON")
        .unwrap_or_else(|| if cfg!(windows) { "python" } else { "python3" }.into());
    Ok(Partner(
        Command::new(python)
            .arg("-B")
            .arg(Path::new(env!("CARGO_MANIFEST_DIR")).join("tests/lt_swarm.py"))
            .arg(port.to_string())
            .arg(PIECE.to_string())
            .args(SIZES.map(|size| size.to_string()))
            .current_dir(root)
            .spawn()?,
    ))
}

fn verify_files(paths: [PathBuf; 3], expected: &[u8]) -> io::Result<()> {
    let mut offset = 0;
    for (path, len) in paths.into_iter().zip(SIZES) {
        assert!(
            fs::read(&path)? == expected[offset..offset + len],
            "bad file {path:?}"
        );
        offset += len;
    }
    Ok(())
}

#[test]
#[ignore = "requires Python with libtorrent 2.1.3"]
fn resume_from_disjoint_peers_and_reseed() -> Result<(), Box<dyn std::error::Error>> {
    let dir = tempfile::tempdir()?;
    let root = dir.path();
    let listener = TcpListener::bind((Ipv4Addr::LOCALHOST, 0))?;
    let mut partner = launch(root, listener.local_addr()?.port())?;
    let mut running = || {
        assert!(
            partner.0.try_wait().unwrap().is_none(),
            "test peer quit early"
        );
    };
    let meta = wait_for(|| {
        running();
        fs::read(root.join("ready.bin")).ok()
    });
    // Both endpoints and the hashes come from the independent Python peer.
    assert_eq!(meta.len(), 24 + TOTAL.div_ceil(PIECE) * 20);
    let peers = [[meta[0], meta[1]], [meta[2], meta[3]]]
        .map(|port| SocketAddr::from((Ipv4Addr::LOCALHOST, u16::from_be_bytes(port))));
    assert_ne!(peers[0], peers[1]);
    let (hashes, _) = meta[24..].as_chunks::<20>();
    let spec = V1::new(meta[4..24].try_into()?, TOTAL as u64, PIECE as u32, hashes)?;
    let expected: Vec<u8> = (0..TOTAL).map(|i| (i % 251 + 1) as u8).collect();
    let paths = ["first", "scratch", "last"].map(|name| root.join(name));
    let mut files = Vec::new();
    for (i, len) in SIZES.into_iter().enumerate() {
        let mut file = File::options()
            .create_new(true)
            .write(true)
            .read(true)
            .open(&paths[i])?;
        if i == 0 {
            file.write_all(&expected[..PIECE])?;
        }
        files.push(Part {
            len: len as u64,
            selected: i != 1,
            file,
        });
    }
    let options = SwarmOptions {
        timeout: Duration::from_secs(40),
        request_timeout: Duration::from_secs(12),
        ..Default::default()
    };
    let result = spec.download_swarm(&peers, files, &options)?;
    assert_eq!(result.stats.reused_bytes, PIECE as u64);
    assert_eq!(result.stats.selected_bytes, (TOTAL - SIZES[1]) as u64);
    assert_eq!(result.stats.network_bytes, (TOTAL - PIECE) as u64);
    assert_eq!(result.stats.hash_failures, 0);
    let mut by_peer = [0u64; 2];
    for (index, piece) in expected.chunks(PIECE).enumerate() {
        assert!(result.verified.has_piece(index as u32));
        if index != 0 {
            by_peer[index % 2] += piece.len() as u64;
        }
    }
    assert_eq!(result.stats.by_peer, by_peer);
    verify_files(paths, &expected)?;

    // Python pauses both partial peers before connecting the empty client.
    fs::write(root.join("received"), [])?;
    listener.set_nonblocking(true)?;
    let stream = wait_for(|| {
        running();
        match listener.accept() {
            Ok((socket, _)) => Some(socket),
            Err(e) if e.kind() == ErrorKind::WouldBlock => None,
            Err(e) => panic!("accept failed: {e}"),
        }
    });
    stream.set_nonblocking(false)?;
    assert!(result.verified.serve_one(stream)? >= TOTAL as u64);
    assert!(wait_for(|| partner.0.try_wait().unwrap()).success());
    let received = [0, 1, 2].map(|i| root.join(format!("target/batch/{i}.bin")));
    verify_files(received, &expected)?;
    Ok(())
}
