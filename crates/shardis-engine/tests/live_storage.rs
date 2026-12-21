//! A selected file starts in the last piece of a skipped neighbour.
use std::{
    io::{self, ErrorKind, Read, Write},
    net::{Ipv4Addr, Shutdown, TcpListener, TcpStream},
    sync::Mutex,
    time::Duration,
};

use ring::digest::{SHA1_FOR_LEGACY_USE_ONLY, digest};
use shardis_engine::{
    metainfo::TorrentFile,
    storage::{FileIo, Layout},
    wire::{DiskVerified, LiveStorage, SwarmOptions, UploadEvent},
};

const TIMEOUT: Duration = Duration::from_secs(5);
const SHARED: &[u8] = b"xy\0data";

fn fixture() -> io::Result<(TorrentFile, Layout)> {
    let mut bytes = concat!(
        "d4:infod5:filesl",
        "d6:lengthi16386e4:pathl4:skipee",
        "d4:attr1:p6:lengthi1e4:pathl3:padee",
        "d6:lengthi4e4:pathl4:keepee",
        "e4:name4:live12:piece lengthi16384e6:pieces40:",
    )
    .as_bytes()
    .to_vec();
    for data in [&[0; 16384][..], SHARED] {
        bytes.extend_from_slice(digest(&SHA1_FOR_LEGACY_USE_ONLY, data).as_ref());
    }
    bytes.extend_from_slice(b"ee");
    let torrent = TorrentFile::parse(&bytes)?;
    let layout = Layout::new(&torrent.info, &[(0, 16386), (2, 4)], &[2])?;
    Ok((torrent, layout))
}

// Only the two scratch bytes adjacent to the selection exist. Padding and
// the entire first piece must never reach the host, even on a peer request.
struct Host {
    scratch: Mutex<Option<[u8; 2]>>,
}

impl FileIo for Host {
    fn read(&self, id: u32, offset: u64, buf: &mut [u8]) -> io::Result<()> {
        match (id, offset, buf.len()) {
            (0, 16384, 2) => {
                let bytes = self
                    .scratch
                    .lock()
                    .unwrap()
                    .ok_or(ErrorKind::UnexpectedEof)?;
                buf.copy_from_slice(&bytes);
            }
            (2, 0, 4) => buf.copy_from_slice(b"data"),
            _ => panic!(
                "unexpected read of file {id} at {offset} for {} bytes",
                buf.len()
            ),
        }
        Ok(())
    }

    fn write(&self, _: u32, _: u64, _: &[u8]) -> io::Result<()> {
        panic!("all selected bytes are already present")
    }
}

// A single request and a half-close fit in a loopback socket buffer. No
// timing dependency between the client's request and the server's reply.
fn request(hash: [u8; 20], block: [u32; 3]) -> io::Result<(TcpStream, TcpStream)> {
    let listener = TcpListener::bind((Ipv4Addr::LOCALHOST, 0))?;
    let mut peer = TcpStream::connect_timeout(&listener.local_addr()?, TIMEOUT)?;
    let (server, _) = listener.accept()?;
    peer.set_read_timeout(Some(TIMEOUT))?;
    peer.set_write_timeout(Some(TIMEOUT))?;
    let mut hello = [0; 68];
    hello[..20].copy_from_slice(b"\x13BitTorrent protocol");
    hello[28..48].copy_from_slice(&hash);
    hello[48..].fill(42);
    peer.write_all(&hello)?;
    peer.write_all(&[0, 0, 0, 1, 2])?; // Interested
    peer.write_all(&[0, 0, 0, 13, 6])?; // Request
    for field in block {
        peer.write_all(&field.to_be_bytes())?;
    }
    peer.shutdown(Shutdown::Write)?;
    Ok((peer, server))
}

#[test]
fn live_selection_serves_only_the_verified_boundary_piece() -> io::Result<()> {
    let (torrent, layout) = fixture()?;
    let host = Host {
        scratch: Mutex::new(Some(*b"xy")),
    };
    let options = SwarmOptions::default();
    let live = LiveStorage::new(torrent.info.torrent()?, &layout, &host, &options, TIMEOUT)?;
    let stats = live.download(&[], |p| {
        if !p.checking {
            assert_eq!(p.have, [false, true]);
            assert_eq!(p.file_progress, [0, 0, 4]);
            assert_eq!(p.verified_piece_bytes, 7);
        }
    })?;
    assert_eq!(stats.selected_bytes, 4);
    assert_eq!(stats.reused_bytes, 4);
    assert_eq!(stats.network_bytes, 0);

    let (_peer, server) = request(torrent.hash, [0, 0, 1])?;
    let error = live
        .serve(
            server,
            |_| panic!("skipped piece"),
            |event| {
                assert_eq!(event, UploadEvent::Connected);
            },
        )
        .unwrap_err();
    assert_eq!(error.kind(), ErrorKind::InvalidData);
    assert!(!DiskVerified::is_source_error(&error));

    let (mut peer, server) = request(torrent.hash, [1, 0, 7])?;
    let mut events = Vec::new();
    let mut budget = 0;
    let sent = live.serve(
        server,
        |n| {
            budget += n;
            Ok(())
        },
        |event| events.push(event),
    )?;
    assert_eq!((sent, budget), (7, 7));
    assert_eq!(events, [UploadEvent::Connected, UploadEvent::Sent(7)]);
    peer.read_exact(&mut [0; 68])?;
    let mut reply = [0; 31];
    peer.read_exact(&mut reply)?;
    assert_eq!(&reply[..6], &[0, 0, 0, 2, 5, 0x40]); // Bitfield
    assert_eq!(&reply[6..11], &[0, 0, 0, 1, 1]); // Unchoke
    assert_eq!(&reply[11..24], &[0, 0, 0, 16, 7, 0, 0, 0, 1, 0, 0, 0, 0]);
    assert_eq!(&reply[24..], SHARED);
    assert_eq!(
        live.download(&[], |_| {}).unwrap_err().kind(),
        ErrorKind::AlreadyExists
    );
    Ok(())
}

#[test]
fn live_upload_checks_bytes_outside_the_request_before_reserving_bandwidth() -> io::Result<()> {
    let (torrent, layout) = fixture()?;
    let host = Host {
        scratch: Mutex::new(Some(*b"xy")),
    };
    let options = SwarmOptions::default();
    let live = LiveStorage::new(torrent.info.torrent()?, &layout, &host, &options, TIMEOUT)?;
    live.download(&[], |_| {})?;

    // The requested "data" is unchanged. Corruption or loss of the adjacent
    // scratch still invalidates the whole piece on this new connection.
    for (scratch, kind) in [
        (Some(*b"zy"), ErrorKind::InvalidData),
        (None, ErrorKind::UnexpectedEof),
    ] {
        *host.scratch.lock().unwrap() = scratch;
        let (_peer, server) = request(torrent.hash, [1, 3, 4])?;
        let mut events = Vec::new();
        let err = live
            .serve(
                server,
                |_| panic!("untrusted source"),
                |event| events.push(event),
            )
            .unwrap_err();
        assert!(DiskVerified::is_source_error(&err));
        assert_eq!(err.kind(), kind);
        assert_eq!(events, [UploadEvent::Connected]);
    }
    Ok(())
}
