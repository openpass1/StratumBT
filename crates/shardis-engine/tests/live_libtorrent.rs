//! A libtorrent receiver downloads the prefix while Shardis is still
//! missing the tail. It can finish on the same connection or reconnect.

use std::{
    fs, io,
    net::{Ipv4Addr, SocketAddr, TcpListener},
    path::Path,
    process::{Child, Command},
    sync::Mutex,
    thread,
    time::{Duration, Instant},
};

use shardis_engine::{
    metainfo::TorrentFile,
    storage::{FileIo, Layout},
    wire::{LiveStorage, SwarmOptions},
};

const LIMIT: Duration = Duration::from_secs(30);
const HEAD: usize = 16384;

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
        if let Some(value) = poll() {
            return value;
        }
        assert!(start.elapsed() < LIMIT, "libtorrent timed out");
        thread::sleep(Duration::from_millis(25));
    }
}

struct Disk(Mutex<Vec<u8>>);

impl FileIo for Disk {
    fn read(&self, _: u32, at: u64, buf: &mut [u8]) -> io::Result<()> {
        buf.copy_from_slice(&self.0.lock().unwrap()[at as usize..][..buf.len()]);
        Ok(())
    }

    fn write(&self, _: u32, at: u64, data: &[u8]) -> io::Result<()> {
        self.0.lock().unwrap()[at as usize..][..data.len()].copy_from_slice(data);
        Ok(())
    }
}

#[test]
#[ignore = "requires Python with libtorrent 2.1.3"]
fn receiver_gets_the_missing_tail_on_the_original_connection() -> io::Result<()> {
    exchange(false)
}

#[test]
#[ignore = "requires Python with libtorrent 2.1.3"]
fn receiver_can_reconnect_without_refetching_the_prefix() -> io::Result<()> {
    exchange(true)
}

fn exchange(reconnect: bool) -> io::Result<()> {
    let dir = tempfile::tempdir()?;
    let root = dir.path();
    let listener = TcpListener::bind((Ipv4Addr::LOCALHOST, 0))?;
    listener.set_nonblocking(true)?;
    let python = std::env::var_os("PYTHON")
        .unwrap_or_else(|| if cfg!(windows) { "python" } else { "python3" }.into());
    let mut partner = Partner(
        Command::new(python)
            .arg("-B")
            .arg(Path::new(env!("CARGO_MANIFEST_DIR")).join("tests/lt_live.py"))
            .arg(listener.local_addr()?.port().to_string())
            .arg(if reconnect { "reconnect" } else { "single" })
            .current_dir(root)
            .spawn()?,
    );
    let mut running = || {
        assert!(
            partner.0.try_wait().unwrap().is_none(),
            "test peer quit early"
        )
    };
    let accept = |running: &mut dyn FnMut()| {
        wait_for(|| {
            running();
            match listener.accept() {
                Err(e) if e.kind() == io::ErrorKind::WouldBlock => None,
                other => Some(other),
            }
        })
    };
    let (stream, _) = accept(&mut running)?;
    let ready = fs::read(root.join("ready.bin"))?;
    let source = SocketAddr::from((
        Ipv4Addr::LOCALHOST,
        u16::from_be_bytes([ready[0], ready[1]]),
    ));
    let torrent = TorrentFile::parse(&ready[2..])?;
    let len = torrent.info.length();
    let layout = Layout::new(&torrent.info, &[(0, len)], &[])?;
    let mut partial = vec![0; len as usize];
    partial[..HEAD].fill(b'A');
    let disk = Disk(Mutex::new(partial));
    let options = SwarmOptions::default();
    let live = LiveStorage::new(torrent.info.torrent()?, &layout, &disk, &options, LIMIT)?;
    thread::scope(|scope| -> io::Result<()> {
        let mut connection = Some(stream);
        let mut uploader = None;
        let stats = live.download(&[source], |progress| {
            if !progress.checking
                && let Some(socket) = connection.take()
            {
                assert_eq!(progress.have, [true, false]);
                uploader = Some(scope.spawn(|| live.serve(socket, |_| Ok(()), |_| {})));
                // No outbound connection until the receiver verifies piece 0.
                wait_for(|| {
                    running();
                    root.join("first-piece").exists().then_some(())
                });
            }
        })?;
        assert_eq!(stats.reused_bytes, HEAD as u64);
        assert_eq!(stats.network_bytes, len - HEAD as u64);
        let sent = uploader.unwrap().join().unwrap()?;
        if reconnect && sent != len {
            assert_eq!(sent, HEAD as u64);
            let (socket, _) = accept(&mut running)?;
            let tail = live.serve(socket, |_| Ok(()), |_| {})?;
            assert_eq!(tail, len - HEAD as u64);
            eprintln!("Received {sent} bytes on the first connection and {tail} on the second");
        } else {
            assert_eq!(sent, len);
        }
        Ok(())
    })?;
    assert!(wait_for(|| partner.0.try_wait().unwrap()).success());
    assert!(
        fs::read(root.join("target/live.bin"))? == *disk.0.lock().unwrap(),
        "libtorrent and Shardis content differs"
    );
    Ok(())
}
