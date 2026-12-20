//! Scripted BEP 10/BEP 9 peers, confined to loopback.

use std::{
    io::{self, ErrorKind, Read, Write},
    net::{Ipv4Addr, TcpListener, TcpStream},
    thread,
    time::{Duration, Instant},
};

use ring::digest::{SHA1_FOR_LEGACY_USE_ONLY, digest};
use shardis_engine::{
    metadata::{fetch, fetch_in, serve_one},
    network::Scope,
};

const ID: [u8; 20] = *b"-SH0001-abcdefghijkl";
const LIMIT: Duration = Duration::from_secs(5);
const BLOCK: usize = 16384;

struct Peer(TcpStream, [u8; 68]);

impl Peer {
    fn send(&mut self, data: &[u8]) -> io::Result<()> {
        self.0.write_all(&(data.len() as u32).to_be_bytes())?;
        self.0.write_all(data)
    }

    fn expect(&mut self, id: u8, body: &str) -> io::Result<()> {
        self.expect_bytes(id, body.as_bytes())
    }

    fn expect_bytes(&mut self, id: u8, body: &[u8]) -> io::Result<()> {
        let mut frame = vec![0; 6 + body.len()];
        self.0.read_exact(&mut frame)?;
        assert_eq!(frame[..4], ((body.len() + 2) as u32).to_be_bytes());
        assert_eq!(frame[4..6], [20, id]);
        assert_eq!(&frame[6..], body);
        Ok(())
    }

    fn hello(&mut self) -> io::Result<()> {
        self.0.write_all(&self.1[..23])?;
        self.0.write_all(&self.1[23..])?;
        self.expect(0, "d1:md11:ut_metadatai1eee")
    }

    fn block(&mut self, index: usize, total: usize, data: &[u8]) -> io::Result<()> {
        let mut msg =
            format!("\x14\x01d8:msg_typei1e5:piecei{index}e10:total_sizei{total}ee").into_bytes();
        msg.extend_from_slice(data);
        self.send(&msg)
    }
}

fn hash(raw: &[u8]) -> [u8; 20] {
    digest(&SHA1_FOR_LEGACY_USE_ONLY, raw)
        .as_ref()
        .try_into()
        .unwrap()
}

fn exchange(
    raw: &[u8],
    timeout: Duration,
    script: impl FnOnce(TcpStream, [u8; 20]) -> io::Result<()>,
) -> io::Result<Vec<u8>> {
    let hash = hash(raw);
    let listener = TcpListener::bind((Ipv4Addr::LOCALHOST, 0))?;
    let address = listener.local_addr()?;
    thread::scope(|scope| {
        let client = scope.spawn(|| fetch(address, hash, ID, timeout));
        listener.set_nonblocking(true)?;
        let start = Instant::now();
        let socket = loop {
            match listener.accept() {
                Ok((stream, _)) => break stream,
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
        script(socket, hash)?;
        client.join().unwrap()
    })
}

fn run(raw: &[u8], script: impl FnOnce(&mut Peer) -> io::Result<()>) -> io::Result<Vec<u8>> {
    exchange(raw, LIMIT, |mut socket, hash| {
        let mut hello = [0; 68];
        socket.read_exact(&mut hello)?;
        assert_eq!(&hello[..20], b"\x13BitTorrent protocol");
        assert_eq!(hello[25] & 0x10, 0x10);
        assert_eq!(hello[28..48], hash);
        assert_eq!(hello[48..], ID);
        hello[48..].fill(42);
        script(&mut Peer(socket, hello))
    })
}

fn padded_info(size: usize) -> Vec<u8> {
    let mut raw =
        b"d6:lengthi1e4:name1:x12:piece lengthi16384e6:pieces20:012345678901234567896:source"
            .to_vec();
    let padding = size - raw.len() - size.to_string().len() - 2;
    raw.extend_from_slice(format!("{padding}:").as_bytes());
    raw.extend((0..padding).map(|i| (i % 251) as u8));
    raw.push(b'e');
    assert_eq!(raw.len(), size);
    raw
}

#[test]
fn metadata_seed_round_trip_and_local_validation() -> io::Result<()> {
    let raw = padded_info(3 * BLOCK + 11);
    let fetched = exchange(&raw, LIMIT, |socket, hash| {
        serve_one(socket, hash, &raw, LIMIT)
    })?;
    assert_eq!(fetched, raw);
    for (expected, data) in [([0; 20], raw.as_slice()), (hash(b"de"), &b"de"[..])] {
        let listener = TcpListener::bind((Ipv4Addr::LOCALHOST, 0))?;
        let _client = TcpStream::connect(listener.local_addr()?)?;
        let rejected = serve_one(listener.accept()?.0, expected, data, LIMIT);
        assert_eq!(rejected.unwrap_err().kind(), ErrorKind::InvalidData);
    }
    Ok(())
}

#[test]
fn seed_rejects_bad_index_then_serves_a_subset_until_clean_eof() -> io::Result<()> {
    let raw = padded_info(BLOCK + 13);
    let hash = hash(&raw);
    let listener = TcpListener::bind((Ipv4Addr::LOCALHOST, 0))?;
    let mut peer = Peer(TcpStream::connect(listener.local_addr()?)?, [0; 68]);
    peer.0.set_read_timeout(Some(LIMIT))?;
    peer.0.set_write_timeout(Some(LIMIT))?;
    peer.0.set_nodelay(true)?;
    let (stream, _) = listener.accept()?;
    thread::scope(|scope| {
        let server = scope.spawn(|| serve_one(stream, hash, &raw, LIMIT));
        peer.1[..20].copy_from_slice(b"\x13BitTorrent protocol");
        peer.1[25] = 0x10;
        peer.1[28..48].copy_from_slice(&hash);
        peer.1[48..].copy_from_slice(&ID);
        peer.0.write_all(&peer.1)?;
        peer.0.read_exact(&mut peer.1)?;
        assert_eq!(peer.1[28..48], hash);
        let size = raw.len();
        peer.expect(
            0,
            &format!("d1:md11:ut_metadatai1ee13:metadata_sizei{size}ee"),
        )?;
        peer.send(b"\x14\x00d1:md11:ut_metadatai42eee")?;
        peer.send(b"\x14\x01d8:msg_typei0e5:piecei2ee")?;
        peer.expect(42, "d8:msg_typei2e5:piecei2ee")?;
        peer.send(b"\x14\x01d8:msg_typei0e5:piecei1ee")?;
        let mut expected = format!("d8:msg_typei1e5:piecei1e10:total_sizei{size}ee").into_bytes();
        expected.extend_from_slice(&raw[BLOCK..]);
        peer.expect_bytes(42, &expected)?;
        peer.0.shutdown(std::net::Shutdown::Write)?;
        server.join().unwrap()
    })
}

#[test]
fn trickling_handshake_cannot_extend_the_deadline() {
    let result = exchange(b"de", Duration::from_millis(250), |mut socket, _| {
        let mut hello = [0; 68];
        socket.read_exact(&mut hello)?;
        for byte in &hello[..30] {
            if socket.write_all(&[*byte]).is_err() {
                break;
            }
            thread::sleep(Duration::from_millis(20));
        }
        Ok(())
    });
    assert_eq!(result.unwrap_err().kind(), ErrorKind::TimedOut);
}

#[test]
fn direction_specific_ids_bitfield_and_short_final_block() -> io::Result<()> {
    let data = padded_info(2 * BLOCK + 37);
    let fetched = run(&data, |p| {
        p.hello()?;
        p.send(&[5, 0x80])?;
        p.send(&[])?;
        p.send(&[1])?;
        p.send(
            format!(
                "\x14\x00d1:md11:ut_metadatai243ee13:metadata_sizei{}ee",
                data.len()
            )
            .as_bytes(),
        )?;
        p.expect(243, "d8:msg_typei0e5:piecei0ee")?;
        p.send(&[20, 243, 0xff])?; // Unknown local extension.
        p.send(b"\x14\x01d8:msg_typei99ee")?;
        p.send(b"\x14\x01d8:msg_typei0e5:piecei0ee")?;
        p.expect(243, "d8:msg_typei2e5:piecei0ee")?;
        // A later extended handshake updates the remote mapping.
        p.send(b"\x14\x00d1:md11:ut_metadatai7eee")?;
        for (index, block) in data.chunks(BLOCK).enumerate() {
            if index != 0 {
                p.expect(7, &format!("d8:msg_typei0e5:piecei{index}ee"))?;
            }
            p.block(index, data.len(), block)?;
        }
        Ok(())
    })?;
    assert_eq!(fetched, data);
    Ok(())
}

#[test]
fn exact_limit_size_disclosed_in_first_data_message() -> io::Result<()> {
    let data = padded_info(2 * 1024 * 1024);
    let fetched = run(&data, |p| {
        p.hello()?;
        p.send(b"\x14\x00d1:md11:ut_metadatai2eee")?;
        for (index, block) in data.chunks(BLOCK).enumerate() {
            p.expect(2, &format!("d8:msg_typei0e5:piecei{index}ee"))?;
            p.block(index, data.len(), block)?;
        }
        Ok(())
    })?;
    assert_eq!(fetched, data);
    Ok(())
}

#[test]
fn rejects_wrong_handshake_and_invalid_extension_parameters() {
    for (offset, kind) in [(25, ErrorKind::Unsupported), (28, ErrorKind::InvalidData)] {
        let result = run(b"de", |p| {
            p.1[offset] ^= 0x10;
            p.0.write_all(&p.1)
        });
        assert_eq!(result.unwrap_err().kind(), kind);
    }
    for (body, kind) in [
        ("d1:md11:ut_metadatai0eee", ErrorKind::Unsupported),
        ("d1:md11:ut_metadatai256eee", ErrorKind::InvalidData),
        (
            "d1:md11:ut_metadatai2ee13:metadata_sizei0ee",
            ErrorKind::InvalidData,
        ),
        (
            "d1:md11:ut_metadatai2ee13:metadata_sizei2097153ee",
            ErrorKind::InvalidData,
        ),
        ("d1:md11:ut_metadatai2eee!", ErrorKind::InvalidData),
    ] {
        let result = run(b"de", |p| {
            p.hello()?;
            p.send(format!("\x14\x00{body}").as_bytes())
        });
        assert_eq!(result.unwrap_err().kind(), kind, "{body}");
    }
    let oversized = run(b"de", |p| {
        p.hello()?;
        p.0.write_all(&u32::MAX.to_be_bytes())
    });
    assert_eq!(oversized.unwrap_err().kind(), ErrorKind::InvalidData);
}

#[test]
fn rejects_refusal_unrequested_data_changed_size_and_wrong_hash() {
    for (index, total, block) in [
        (1, 2, "de"),
        (0, 3, "dee"),
        (0, 2, "d"),
        (0, 2, "dex"),
        (0, 2, "le"),
    ] {
        let result = run(b"de", |p| {
            p.hello()?;
            p.send(b"\x14\x00d1:md11:ut_metadatai2ee13:metadata_sizei2ee")?;
            p.expect(2, "d8:msg_typei0e5:piecei0ee")?;
            p.block(index, total, block.as_bytes())
        });
        assert_eq!(result.unwrap_err().kind(), ErrorKind::InvalidData);
    }
    let rejected = run(b"de", |p| {
        p.hello()?;
        p.send(b"\x14\x00d1:md11:ut_metadatai2eee")?;
        p.expect(2, "d8:msg_typei0e5:piecei0ee")?;
        p.send(b"\x14\x01d8:msg_typei2e5:piecei0ee")
    });
    assert_eq!(rejected.unwrap_err().kind(), ErrorKind::NotFound);
}

#[test]
fn loopback_only_and_a_silent_peer_times_out() -> io::Result<()> {
    let remote = (Ipv4Addr::new(192, 0, 2, 1), 6881).into();
    let denied = fetch(remote, [2; 20], ID, LIMIT).unwrap_err();
    assert_eq!(denied.kind(), ErrorKind::PermissionDenied);
    let listener = TcpListener::bind((Ipv4Addr::LOCALHOST, 0))?;
    listener.set_nonblocking(true)?;
    let public = fetch_in(Scope::Public, listener.local_addr()?, [2; 20], ID, LIMIT).unwrap_err();
    assert_eq!(public.kind(), ErrorKind::PermissionDenied);
    assert_eq!(listener.accept().unwrap_err().kind(), ErrorKind::WouldBlock);
    for timeout in [Duration::ZERO, Duration::from_millis(100)] {
        let start = Instant::now();
        let result = fetch(listener.local_addr()?, [2; 20], ID, timeout);
        assert_eq!(result.unwrap_err().kind(), ErrorKind::TimedOut);
        assert!(start.elapsed() < Duration::from_secs(2));
    }
    Ok(())
}
