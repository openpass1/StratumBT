//! Optional cross-implementation check with the Python libtorrent 2.1.3 wheel.
//! Run `cargo test -p shardis-engine --test wire_libtorrent -- --ignored`.

use std::{
    fs::{self, File},
    io::ErrorKind,
    net::{Ipv4Addr, SocketAddr, TcpListener},
    path::Path,
    process::{Child, Command},
    thread::sleep,
    time::{Duration, Instant},
};

use shardis_engine::wire::V1;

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

#[test]
#[ignore = "requires Python with libtorrent 2.1.3"]
fn independent_seed_then_independent_receiver() -> Result<(), Box<dyn std::error::Error>> {
    let dir = tempfile::tempdir()?;
    let root = dir.path();
    let listener = TcpListener::bind((Ipv4Addr::LOCALHOST, 0))?;
    let python = std::env::var_os("PYTHON")
        .unwrap_or_else(|| if cfg!(windows) { "python" } else { "python3" }.into());
    let mut partner = Partner(
        Command::new(python)
            .arg(Path::new(env!("CARGO_MANIFEST_DIR")).join("tests/lt_peer.py"))
            .arg(listener.local_addr()?.port().to_string())
            .current_dir(root)
            .spawn()?,
    );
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
    // The test peer generated the bencoded info dictionary and hashes.
    let port = u16::from_be_bytes(meta[..2].try_into()?);
    let info_hash = meta[2..22].try_into()?;
    let hashes = meta[22..].as_chunks::<20>();
    assert!(hashes.1.is_empty());
    let source = fs::read(root.join("source/v1.bin"))?;
    let spec = V1::new(info_hash, source.len() as u64, 32768, hashes.0)?;
    let path = root.join("received.bin");
    let mut file = File::options()
        .create_new(true)
        .write(true)
        .read(true)
        .open(&path)?;
    let verified = spec.download(SocketAddr::from((Ipv4Addr::LOCALHOST, port)), &mut file)?;
    drop(file);
    assert_eq!(fs::read(path)?, source);
    // The partner pauses the original seed before connecting its new session.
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
    let sent = verified.serve_one(stream)?;
    assert!(sent >= source.len() as u64);
    assert!(wait_for(|| partner.0.try_wait().unwrap()).success());
    assert_eq!(fs::read(root.join("target/v1.bin"))?, source);
    Ok(())
}
