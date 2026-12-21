//! Discover a necessary second peer through BEP 11 alone. Both sides must
//! receive a PEX update before either supplies its disjoint piece.

use std::{
    fs,
    io::{self, ErrorKind, Read, Write},
    net::{Ipv4Addr, SocketAddr, TcpListener, TcpStream},
    path::Path,
    process::{Child, Command},
    sync::{Arc, Mutex, mpsc},
    thread,
    time::{Duration, Instant},
};

use ring::digest::{SHA1_FOR_LEGACY_USE_ONLY, digest};
use shardis_engine::{
    network::{Monitor, Network},
    storage::Part,
    wire::{SwarmOptions, V1},
};
use tempfile::NamedTempFile;

const HASH: [u8; 20] = [41; 20];
const PEER_ID: [u8; 20] = *b"-SH0001-abcdefghijkl";
const SIZE: usize = 16384;
const LIMIT: Duration = Duration::from_secs(8);

struct Admissions {
    blocked: SocketAddr,
    batches: Mutex<Vec<usize>>,
}

impl Monitor for Admissions {
    fn allows_candidate(&self, addr: SocketAddr) -> bool {
        addr != self.blocked
    }

    fn pex_added(&self, count: usize) {
        self.batches.lock().unwrap().push(count);
    }
}

fn accept(listener: TcpListener) -> io::Result<TcpStream> {
    let start = Instant::now();
    listener.set_nonblocking(true)?;
    let socket = loop {
        match listener.accept() {
            Ok((socket, _)) => break socket,
            Err(e) if e.kind() == ErrorKind::WouldBlock && start.elapsed() < LIMIT => {
                thread::sleep(Duration::from_millis(1));
            }
            Err(e) => return Err(e),
        }
    };
    socket.set_nonblocking(false)?;
    socket.set_nodelay(true)?;
    socket.set_read_timeout(Some(LIMIT))?;
    socket.set_write_timeout(Some(LIMIT))?;
    Ok(socket)
}

fn send(socket: &mut TcpStream, data: &[u8]) -> io::Result<()> {
    socket.write_all(&(data.len() as u32).to_be_bytes())?;
    socket.write_all(data)
}

fn read(socket: &mut TcpStream) -> io::Result<Vec<u8>> {
    let mut prefix = [0; 4];
    socket.read_exact(&mut prefix)?;
    let size = u32::from_be_bytes(prefix) as usize;
    assert!(size <= 1024);
    let mut frame = vec![0; size];
    socket.read_exact(&mut frame)?;
    Ok(frame)
}

fn serve(
    listener: TcpListener,
    other: SocketAddr,
    blocked: SocketAddr,
    index: u8,
    data: &[u8],
    ready: mpsc::Sender<()>,
    wait: mpsc::Receiver<()>,
) -> io::Result<()> {
    let mut socket = accept(listener)?;
    let mut hello = [0; 68];
    socket.read_exact(&mut hello)?;
    assert_eq!(hello[25], 0x10);
    assert_eq!(hello[28..48], HASH);
    assert_eq!(hello[48..], PEER_ID);
    hello[48..].fill(42 + index);
    socket.write_all(&hello)?;
    assert_eq!(read(&mut socket)?, b"\x14\0d1:md6:ut_pexi3eee");
    assert_eq!(read(&mut socket)?, [2]);
    // The local and remote PEX IDs differ. As with libtorrent, the extension
    // handshake comes before the bitfield. Ignore an unrelated extension.
    send(&mut socket, b"\x14\0d1:md6:ut_pexi73eee")?;
    send(&mut socket, &[20, 74, 255])?;
    send(&mut socket, &[5, 0x80 >> index])?;
    send(&mut socket, &[1])?;
    let mut compact = Ipv4Addr::LOCALHOST.octets().to_vec();
    compact.extend_from_slice(&other.port().to_be_bytes());
    // Only the first peer adds a new candidate. The second refers back
    // to the already connected first peer. Both include rejected offers.
    let mut hints = b"\x14\x03d5:added24:".to_vec();
    hints.extend_from_slice(&compact);
    hints.extend_from_slice(&compact);
    hints.extend_from_slice(&[192, 0, 2, 1, 0, 80]); // outside the lab
    hints.extend_from_slice(&Ipv4Addr::LOCALHOST.octets());
    hints.extend_from_slice(&blocked.port().to_be_bytes());
    hints.extend_from_slice(b"7:added.f4:\0\0\0\0e");
    send(&mut socket, &hints)?;
    let mut pex = b"\x14\x49d5:added6:".to_vec();
    pex.extend_from_slice(&compact);
    pex.extend_from_slice(b"7:added.f1:\x10e");
    let mut request = vec![6, 0, 0, 0, index, 0, 0, 0, 0];
    request.extend_from_slice(&(data.len() as u32).to_be_bytes());
    let a = read(&mut socket)?;
    let b = read(&mut socket)?;
    assert!((a == request && b == pex) || (a == pex && b == request));
    ready.send(()).unwrap();
    wait.recv_timeout(LIMIT).unwrap();
    let mut block = vec![7, 0, 0, 0, index, 0, 0, 0, 0];
    block.extend_from_slice(data);
    send(&mut socket, &block)
}

#[test]
fn pex_discovers_second_source_and_announces_only_live_connections() -> io::Result<()> {
    let a = TcpListener::bind((Ipv4Addr::LOCALHOST, 0))?;
    let b = TcpListener::bind((Ipv4Addr::LOCALHOST, 0))?;
    let first = a.local_addr()?;
    let second = b.local_addr()?;
    let denied = TcpListener::bind((Ipv4Addr::LOCALHOST, 0))?;
    denied.set_nonblocking(true)?;
    let blocked = denied.local_addr()?;
    let monitor = Arc::new(Admissions {
        blocked,
        batches: Mutex::default(),
    });
    let data = vec![9; SIZE + 7];
    let hashes: Vec<[u8; 20]> = data
        .chunks(SIZE)
        .map(|piece| {
            digest(&SHA1_FOR_LEGACY_USE_ONLY, piece)
                .as_ref()
                .try_into()
                .unwrap()
        })
        .collect();
    let spec = V1::new(HASH, data.len() as u64, SIZE as u32, &hashes)?;
    let target = NamedTempFile::new()?;
    let part = Part {
        file: target.reopen()?,
        len: data.len() as u64,
        selected: true,
    };
    let options = SwarmOptions {
        timeout: LIMIT,
        network: Network {
            pex: true,
            peer_id: Some(PEER_ID),
            monitor: Some(monitor.clone()),
            ..Default::default()
        },
        ..Default::default()
    };
    let (a_ready, wait_a) = mpsc::channel();
    let (b_ready, wait_b) = mpsc::channel();
    let result = thread::scope(|scope| {
        let initial = scope.spawn(|| serve(a, second, blocked, 0, &data[..SIZE], a_ready, wait_b));
        let discovered =
            scope.spawn(|| serve(b, first, blocked, 1, &data[SIZE..], b_ready, wait_a));
        let result = spec.download_swarm(&[first], vec![part], &options);
        initial.join().unwrap()?;
        discovered.join().unwrap()?;
        result
    })?;
    assert_eq!(*monitor.batches.lock().unwrap(), [1]);
    assert_eq!(denied.accept().unwrap_err().kind(), ErrorKind::WouldBlock);
    assert_eq!(result.stats.addresses, [first, second]);
    assert_eq!(result.stats.by_peer, [SIZE as u64, 7]);
    assert_eq!(fs::read(target.path())?, data);
    Ok(())
}

struct Partner(Child);

impl Drop for Partner {
    fn drop(&mut self) {
        let _ = self.0.kill();
        let _ = self.0.wait();
    }
}

#[test]
#[ignore = "requires Python with libtorrent 2.1.3"]
fn independent_libtorrent_sources_exchange_the_missing_address() -> io::Result<()> {
    let dir = tempfile::tempdir()?;
    let root = dir.path();
    let python = std::env::var_os("PYTHON")
        .unwrap_or_else(|| if cfg!(windows) { "python" } else { "python3" }.into());
    let mut partner = Partner(
        Command::new(python)
            .arg("-B")
            .arg(Path::new(env!("CARGO_MANIFEST_DIR")).join("tests/lt_pex.py"))
            .current_dir(root)
            .spawn()?,
    );
    let start = Instant::now();
    let timeout = Duration::from_secs(30);
    let ready = root.join("ready.bin");
    while !ready.exists() {
        assert!(partner.0.try_wait()?.is_none(), "test peer quit early");
        assert!(start.elapsed() < timeout, "test peer did not start");
        thread::sleep(Duration::from_millis(25));
    }
    let raw = fs::read(ready)?;
    assert_eq!(raw.len(), 64);
    let peers = [[raw[0], raw[1]], [raw[2], raw[3]]]
        .map(|p| SocketAddr::from((Ipv4Addr::LOCALHOST, u16::from_be_bytes(p))));
    let hashes = raw[24..].as_chunks::<20>().0;
    let len = (SIZE * 2) as u64;
    let spec = V1::new(raw[4..24].try_into().unwrap(), len, SIZE as u32, hashes)?;
    let target = NamedTempFile::new_in(root)?;
    let part = Part {
        file: target.reopen()?,
        len,
        selected: true,
    };
    let options = SwarmOptions {
        timeout: Duration::from_secs(15),
        network: Network {
            pex: true,
            ..Default::default()
        },
        ..Default::default()
    };
    // The second endpoint from the fixture is used only for the assertion.
    let result = spec.download_swarm(&peers[..1], vec![part], &options)?;
    assert_eq!(result.stats.addresses, peers);
    assert_eq!(result.stats.by_peer, [SIZE as u64; 2]);
    assert!(fs::read(target.path())? == [vec![b'a'; SIZE], vec![b'b'; SIZE]].concat());
    fs::write(root.join("received"), [])?;
    loop {
        if let Some(status) = partner.0.try_wait()? {
            assert!(status.success(), "libtorrent peer upload count disagrees");
            break;
        }
        assert!(start.elapsed() < timeout, "test peer did not finish");
        thread::sleep(Duration::from_millis(25));
    }
    Ok(())
}
