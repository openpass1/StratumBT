use std::{
    fs::File,
    io::{self, ErrorKind, Read, Seek, Write},
    net::{Ipv4Addr, SocketAddr, TcpListener, TcpStream},
    thread,
    time::{Duration, Instant},
};

use ring::digest::{SHA1_FOR_LEGACY_USE_ONLY, digest};
use shardis_engine::{
    storage::Part,
    wire::{SwarmOptions, V1},
};
use tempfile::tempfile;

const HASH: [u8; 20] = [41; 20];
const UNCHOKE: [u8; 5] = [0, 0, 0, 1, 1];
const ONE_PIECE: [u8; 6] = [0, 0, 0, 2, 5, 0x80];

fn hashes(bytes: &[u8], size: u32) -> Vec<[u8; 20]> {
    bytes
        .chunks(size as usize)
        .map(|p| {
            digest(&SHA1_FOR_LEGACY_USE_ONLY, p)
                .as_ref()
                .try_into()
                .unwrap()
        })
        .collect()
}

fn loopback(
    server: impl FnOnce(TcpStream) -> io::Result<()> + Send,
    client: impl FnOnce(SocketAddr) -> io::Result<()>,
) -> io::Result<()> {
    let listener = TcpListener::bind((Ipv4Addr::LOCALHOST, 0))?;
    listener.set_nonblocking(true)?;
    let addr = listener.local_addr()?;
    thread::scope(|s| {
        let task = s.spawn(|| {
            let deadline = Instant::now() + Duration::from_secs(5);
            let socket = loop {
                match listener.accept() {
                    Ok((socket, _)) => break socket,
                    Err(e) if e.kind() == ErrorKind::WouldBlock && Instant::now() < deadline => {
                        thread::sleep(Duration::from_millis(2));
                    }
                    Err(e) => return Err(e),
                }
            };
            socket.set_nonblocking(false)?;
            socket.set_read_timeout(Some(Duration::from_secs(5)))?;
            socket.set_write_timeout(Some(Duration::from_secs(5)))?;
            server(socket)
        });
        let result = client(addr);
        task.join().unwrap()?;
        result
    })
}

#[test]
fn round_trip_short_exact_and_pipelined_pieces() -> io::Result<()> {
    for (size, length) in [(16384, 1), (16384, 8 * 16384), (262144, 262144 + 24601)] {
        let bytes: Vec<_> = (0..length).map(|i| (i % 251) as u8).collect();
        let sums = hashes(&bytes, size);
        let spec = V1::new(HASH, length as u64, size, &sums)?;
        let mut source = tempfile()?;
        source.write_all(&bytes)?;
        let verified = spec.verify(&mut source)?;
        drop(source);
        let mut copy = tempfile()?;
        loopback(
            |socket| {
                assert_eq!(verified.serve_one(socket)?, length as u64);
                Ok(())
            },
            |seed| spec.download(seed, &mut copy).map(drop),
        )?;
        assert_file(&mut copy, &bytes)?;
    }
    Ok(())
}

fn assert_file(file: &mut File, expected: &[u8]) -> io::Result<()> {
    file.rewind()?;
    let mut actual = Vec::new();
    file.read_to_end(&mut actual)?;
    assert_eq!(actual, expected);
    Ok(())
}

#[test]
fn rejects_unknown_geometry_untrusted_seed_and_existing_destination() -> io::Result<()> {
    let sums = hashes(b"a", 16384);
    assert!(V1::new(HASH, 0, 16384, &[]).is_err());
    assert!(V1::new(HASH, 1, 0, &sums).is_err());
    assert!(V1::new(HASH, 16384, 16384, &[[1; 20], [2; 20]]).is_err());
    assert!(V1::new(HASH, 65 * 1024 * 1024, 16384, &sums).is_err());
    let spec = V1::new(HASH, 1, 16384, &sums)?;
    let mut file = tempfile()?;
    let outside = SocketAddr::from(([192, 0, 2, 1], 0));
    assert_eq!(
        spec.download(outside, &mut file).err().unwrap().kind(),
        ErrorKind::PermissionDenied
    );
    file.write_all(b"b")?;
    assert!(spec.verify(&mut file).is_err());
    assert_eq!(
        spec.download(outside, &mut file).err().unwrap().kind(),
        ErrorKind::InvalidInput
    );
    assert_file(&mut file, b"b")
}

fn handshake(stream: &mut TcpStream, valid: bool) -> io::Result<()> {
    let mut hello = [0; 68];
    stream.read_exact(&mut hello)?;
    assert_eq!(&hello[..20], b"\x13BitTorrent protocol");
    assert_eq!(hello[20..28], [0; 8]);
    assert_eq!(hello[28..48], HASH);
    hello[48..].fill(42);
    if !valid {
        hello[28] ^= 1;
    }
    stream.write_all(&hello[..13])?;
    stream.write_all(&hello[13..])?;
    if valid {
        let mut interested = [0; 5];
        stream.read_exact(&mut interested)?;
        assert_eq!(interested, [0, 0, 0, 1, 2]);
    }
    Ok(())
}

fn block(begin: u32, bytes: &[u8]) -> Vec<u8> {
    let mut out = (9 + bytes.len() as u32).to_be_bytes().to_vec();
    out.extend_from_slice(&[7, 0, 0, 0, 0]);
    out.extend_from_slice(&begin.to_be_bytes());
    out.extend_from_slice(bytes);
    out
}

#[test]
fn reissues_after_choke_and_discards_late_duplicate() -> io::Result<()> {
    let bytes = vec![3; 16385];
    let sums = hashes(&bytes, 32768);
    let spec = V1::new(HASH, 16385, 32768, &sums)?;
    let mut file = tempfile()?;
    loopback(
        |mut stream| {
            handshake(&mut stream, true)?;
            // Keepalive and HAVE, then UNCHOKE, spanning several reads.
            stream.write_all(&[0, 0, 0, 0, 0, 0])?;
            stream.write_all(&[0, 5, 4, 0, 0, 0, 0])?;
            stream.write_all(&UNCHOKE)?;
            let mut first = [0; 34];
            stream.read_exact(&mut first)?;
            assert_eq!(first[4], 6);
            assert_eq!(&first[13..17], &16384u32.to_be_bytes());
            assert_eq!(&first[26..30], &16384u32.to_be_bytes());
            assert_eq!(&first[30..34], &1u32.to_be_bytes());
            stream.write_all(&[0, 0, 0, 1, 0])?;
            stream.write_all(&block(16384, &[9]))?;
            stream.write_all(&UNCHOKE)?;
            let mut retried = [0; 34];
            stream.read_exact(&mut retried)?;
            assert_eq!(retried, first);
            stream.write_all(&block(16384, &[3]))?;
            stream.write_all(&block(16384, &[8]))?;
            stream.write_all(&block(0, &bytes[..16384]))?;
            let mut have = [0; 9];
            stream.read_exact(&mut have)?;
            assert_eq!(have, [0, 0, 0, 5, 4, 0, 0, 0, 0]);
            Ok(())
        },
        |addr| spec.download(addr, &mut file).map(drop),
    )?;
    assert_file(&mut file, &bytes)
}

#[test]
fn refuses_bad_frames_before_writing() -> io::Result<()> {
    let sums = hashes(b"x", 16384);
    let spec = V1::new(HASH, 1, 16384, &sums)?;
    for (valid, data, kind) in [
        (false, vec![], ErrorKind::InvalidData),
        (true, vec![0, 0], ErrorKind::UnexpectedEof),
        (true, vec![0, 0, 0, 5, 4, 0], ErrorKind::UnexpectedEof),
        (
            true,
            u32::MAX.to_be_bytes().to_vec(),
            ErrorKind::InvalidData,
        ),
        (true, vec![0, 0, 0, 2, 5, 0x81], ErrorKind::InvalidData),
        (
            true,
            vec![0, 0, 0, 5, 4, 0, 0, 0, 1],
            ErrorKind::InvalidData,
        ),
        (
            true,
            [ONE_PIECE, ONE_PIECE].concat(),
            ErrorKind::InvalidData,
        ),
        (true, block(0, b"x"), ErrorKind::InvalidData),
        (true, block(u32::MAX, b"x"), ErrorKind::InvalidData),
        (true, block(0, b"xx"), ErrorKind::InvalidData),
    ] {
        let mut file = tempfile()?;
        let problem = loopback(
            |mut s| {
                handshake(&mut s, valid)?;
                s.write_all(&data)
            },
            |addr| spec.download(addr, &mut file).map(drop),
        )
        .unwrap_err();
        assert_eq!(problem.kind(), kind);
        assert_file(&mut file, &[])?;
    }
    Ok(())
}

#[test]
fn corrupt_block_never_yields_a_seed() -> io::Result<()> {
    let sums = hashes(b"x", 16384);
    let spec = V1::new(HASH, 1, 16384, &sums)?;
    let mut file = tempfile()?;
    let error = loopback(
        |mut s| {
            handshake(&mut s, true)?;
            s.write_all(&ONE_PIECE)?;
            s.write_all(&UNCHOKE)?;
            s.read_exact(&mut [0; 17])?;
            s.write_all(&block(0, b"y"))
        },
        |addr| spec.download(addr, &mut file).map(drop),
    )
    .unwrap_err();
    assert_eq!(error.kind(), ErrorKind::InvalidData);
    assert_file(&mut file, b"y")?;
    assert!(spec.verify(&mut file).is_err());
    Ok(())
}

#[test]
fn upload_requires_unchoke_and_ranges_inside_the_piece() -> io::Result<()> {
    // Even correct bytes in a skipped whole piece may not be advertised
    // or returned on demand. Only the first piece passed the local check.
    let sums = hashes(&[7; 16386], 16384);
    let spec = V1::new(HASH, 16386, 16384, &sums)?;
    let mut files = vec![];
    for (len, selected) in [(16384, true), (2, false)] {
        let mut file = tempfile()?;
        file.write_all(&vec![7; len])?;
        files.push(Part {
            len: len as u64,
            selected,
            file,
        });
    }
    let verified = spec
        .download_swarm(&[], files, &SwarmOptions::default())?
        .verified;
    for (interested, index, begin, length) in [
        (false, 0u32, 0u32, 1u32),
        (true, 0, 0, 0),
        (true, 0, 16383, 2),
        (true, 0, u32::MAX, 1),
        (true, 0, 0, u32::MAX),
        (true, 1, 0, 2),
    ] {
        loopback(
            |stream| {
                assert_eq!(
                    verified.serve_one(stream).unwrap_err().kind(),
                    ErrorKind::InvalidData
                );
                Ok(())
            },
            |addr| {
                let mut stream = TcpStream::connect_timeout(&addr, Duration::from_secs(5))?;
                stream.set_read_timeout(Some(Duration::from_secs(5)))?;
                let mut hello = [0; 68];
                hello[..20].copy_from_slice(b"\x13BitTorrent protocol");
                hello[28..48].copy_from_slice(&HASH);
                stream.write_all(&hello)?;
                stream.read_exact(&mut hello)?;
                let mut field = [0; 6];
                stream.read_exact(&mut field)?;
                assert_eq!(field, ONE_PIECE);
                if interested {
                    stream.write_all(&[0, 0, 0, 1, 2])?;
                    let mut reply = [0; 5];
                    stream.read_exact(&mut reply)?;
                    assert_eq!(reply, UNCHOKE);
                }
                let mut request = vec![0, 0, 0, 13, 6];
                request.extend_from_slice(&index.to_be_bytes());
                request.extend_from_slice(&begin.to_be_bytes());
                request.extend_from_slice(&length.to_be_bytes());
                stream.write_all(&request)?;
                assert_eq!(stream.read(&mut [0; 1])?, 0);
                Ok(())
            },
        )?;
    }
    Ok(())
}
