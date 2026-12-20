//! Exercise the path-free host adapter using an in-memory authorized plan.
use std::{
    io::{self, ErrorKind},
    net::{Ipv4Addr, SocketAddr, TcpListener, TcpStream},
    sync::{Mutex, atomic::Ordering},
    thread,
    time::{Duration, Instant},
};

use ring::digest::{SHA1_FOR_LEGACY_USE_ONLY, digest};
use shardis_engine::{
    metainfo::Info,
    network::Scope,
    storage::{FileIo, Layout},
    wire::{Progress, SwarmOptions},
};

const P: usize = 16_384;
const A: usize = P - 37;
const C: usize = P + 2;
const FILES: &[(u32, u64)] = &[(0, A as u64), (2, (P + 31) as u64), (3, C as u64), (4, 0)];
const SELECTED: &[u32] = &[0, 3];

fn sha1(data: &[u8]) -> [u8; 20] {
    digest(&SHA1_FOR_LEGACY_USE_ONLY, data)
        .as_ref()
        .try_into()
        .unwrap()
}

fn info() -> io::Result<Info> {
    info_with_piece_size(P)
}

fn info_with_piece_size(size: usize) -> io::Result<Info> {
    // With size P, piece 0 spans file 0, virtual padding and a scratch prefix. Piece 1
    // is entirely skipped. Piece 2 starts in scratch and finishes in file 3.
    let mut payload = vec![1; 3 * P + 13];
    payload[A..A + 17].fill(0);
    payload[A + 17..2 * P + 11].fill(2);
    payload[2 * P + 11..].fill(3);
    let mut raw = format!(
        concat!(
            "d5:filesl",
            "d6:lengthi{}e4:pathl1:aee",
            "d4:attr1:p6:lengthi17e4:pathl3:padee",
            "d6:lengthi{}e4:pathl1:bee",
            "d6:lengthi{}e4:pathl1:cee",
            "d6:lengthi0e4:pathl1:dee",
            "e4:name6:bridge12:piece lengthi{}e6:pieces{}:"
        ),
        A,
        P + 31,
        C,
        size,
        20 * payload.len().div_ceil(size)
    )
    .into_bytes();
    for piece in payload.chunks(size) {
        raw.extend_from_slice(&sha1(piece));
    }
    raw.push(b'e');
    Info::parse(sha1(&raw), &raw)
}

struct Host(Mutex<[Vec<u8>; 5]>);

impl Host {
    fn seed() -> Self {
        Self(Mutex::new([
            vec![1; A],
            vec![],
            vec![2; P + 31],
            vec![3; C],
            vec![],
        ]))
    }
    fn partial() -> Self {
        let mut tail = vec![0; C];
        tail[C - 13..].fill(3);
        Self(Mutex::new([vec![], vec![], vec![47; P + 31], tail, vec![]]))
    }
}

impl FileIo for Host {
    fn read(&self, id: u32, at: u64, buf: &mut [u8]) -> io::Result<()> {
        assert!(matches!(id, 0 | 2 | 3));
        let files = self.0.lock().unwrap();
        let data = files[id as usize]
            .get(at as usize..at as usize + buf.len())
            .ok_or(ErrorKind::UnexpectedEof)?;
        buf.copy_from_slice(data);
        Ok(())
    }
    fn write(&self, id: u32, at: u64, buf: &[u8]) -> io::Result<()> {
        assert!(matches!(id, 0 | 2 | 3));
        let mut files = self.0.lock().unwrap();
        let file = &mut files[id as usize];
        let end = at as usize + buf.len();
        if end > file.len() {
            file.resize(end, 0);
        }
        file[at as usize..end].copy_from_slice(buf);
        Ok(())
    }
}

fn exchange<T>(
    serve: impl FnOnce(TcpStream) -> io::Result<()> + Send,
    client: impl FnOnce(SocketAddr) -> io::Result<T>,
) -> io::Result<T> {
    let listener = TcpListener::bind((Ipv4Addr::LOCALHOST, 0))?;
    let addr = listener.local_addr()?;
    listener.set_nonblocking(true)?;
    thread::scope(|scope| {
        let task = scope.spawn(move || {
            let start = Instant::now();
            loop {
                match listener.accept() {
                    Ok((socket, _)) => {
                        socket.set_nonblocking(false)?;
                        return serve(socket);
                    }
                    Err(e)
                        if e.kind() == ErrorKind::WouldBlock
                            && start.elapsed() < Duration::from_secs(8) =>
                    {
                        thread::sleep(Duration::from_millis(2))
                    }
                    Err(e) => return Err(e),
                }
            }
        });
        let result = client(addr);
        task.join().unwrap()?;
        result
    })
}

#[test]
fn offline_snapshot_then_resume_preserves_padding_scratch_and_selected_progress() -> io::Result<()>
{
    let info = info()?;
    let meta = info.torrent()?;
    let layout = Layout::new(&info, FILES, SELECTED)?;
    let opts = SwarmOptions::default();
    let source = Host::seed();
    let target = Host::partial();
    let seed = meta
        .check_storage(&layout, &source, &opts, |_| {})?
        .verified;
    assert!(!seed.has_piece(1));
    let mut latest = Progress::default();
    let partial = meta.check_storage(&layout, &target, &opts, |p| latest = p.clone())?;
    assert_eq!(partial.stats.reused_bytes, 13);
    assert_eq!(partial.stats.network_bytes, 0);
    assert_eq!(latest.have, [false, false, false, true]);
    assert!(partial.verified.has_piece(3));
    assert_eq!(latest.checked_bytes, (A + C) as u64);
    assert!(!latest.checking);
    assert_eq!(latest.file_progress, [0, 0, 0, 13, 0]);
    assert!(target.0.lock().unwrap()[0].is_empty());

    let result = exchange(
        |stream| {
            let mut budget = 0;
            let sent = seed.serve_storage(stream, &layout, &source, |len| {
                budget += u64::from(len);
                Ok(())
            })?;
            assert_eq!(sent, budget);
            assert_eq!(sent, (2 * P) as u64);
            Ok(())
        },
        |peer| {
            meta.download_storage(&[peer], &layout, &target, &opts, |p| {
                assert!(p.verified_bytes <= p.checked_bytes);
                assert_eq!(p.verified_bytes, p.file_progress.iter().sum::<u64>());
                latest = p.clone();
            })
        },
    )?;
    assert_eq!(result.stats.by_peer, [(2 * P) as u64]);
    assert_eq!(result.stats.reused_bytes, 13);
    assert_eq!(latest.have, [true, false, true, true]);
    assert_eq!(latest.file_progress, [A as u64, 0, 0, C as u64, 0]);
    assert_eq!(latest.verified_bytes, latest.selected_bytes);
    let files = target.0.lock().unwrap();
    assert_eq!(files[0], vec![1; A]);
    assert_eq!(files[3], vec![3; C]);
    assert_eq!(&files[2][..20], &[2; 20]);
    assert_eq!(&files[2][20..20 + P], vec![47; P]);
    assert_eq!(&files[2][20 + P..], &[2; 11]);
    Ok(())
}

#[test]
fn network_changes_reconstruct_the_verified_file_slots_across_gaps() -> io::Result<()> {
    // At P the scratch file borders pieces 0 and 2. At 4P both scratch
    // and padding lie between selected slots inside a single piece.
    for (size, selected, expected) in [
        (P, SELECTED, vec![(0, 0..1), (2, 3..4)]),
        (P, &[][..], vec![(0, 0..3), (1, 2..3), (2, 2..4)]),
        (4 * P, SELECTED, vec![(0, 0..4)]),
    ] {
        let info = info_with_piece_size(size)?;
        let meta = info.torrent()?;
        let layout = Layout::new(&info, FILES, selected)?;
        let opts = SwarmOptions::default();
        let source = Host::seed();
        let target = Host::partial();
        let seed = meta
            .check_storage(&layout, &source, &opts, |p| assert!(p.change.is_none()))?
            .verified;
        let mut baseline = None::<Progress>;
        let mut changes = Vec::new();
        exchange(
            |stream| {
                seed.serve_storage(stream, &layout, &source, |_| Ok(()))
                    .map(|_| ())
            },
            |peer| {
                meta.download_storage(&[peer], &layout, &target, &opts, |p| {
                    if p.checking {
                        assert!(p.change.is_none());
                    } else if let Some(previous) = &mut baseline {
                        let (piece, slots) = p.change.clone().expect("verified network piece");
                        let index = piece as usize;
                        assert!(!previous.have[index]);
                        previous.have[index] = true;
                        previous.file_progress[slots.clone()]
                            .copy_from_slice(&p.file_progress[slots.clone()]);
                        assert_eq!(previous.have, p.have);
                        assert_eq!(previous.file_progress, p.file_progress);
                        changes.push((piece, slots));
                    } else {
                        // The end of the local check supplies the full baseline,
                        // including the 13-byte tail already present at size P.
                        assert!(p.change.is_none());
                        assert_eq!(p.verified_bytes, if size == P { 13 } else { 0 });
                        baseline = Some(p.clone());
                    }
                })
            },
        )?;
        changes.sort_by_key(|(piece, _)| *piece);
        assert_eq!(changes, expected);
    }
    Ok(())
}

#[test]
fn invalid_authorizations_and_io_failures_abort_without_writes() -> io::Result<()> {
    struct Denied;
    impl FileIo for Denied {
        fn read(&self, _: u32, _: u64, _: &mut [u8]) -> io::Result<()> {
            Err(ErrorKind::PermissionDenied.into())
        }
        fn write(&self, _: u32, _: u64, _: &[u8]) -> io::Result<()> {
            panic!("unexpected write")
        }
    }
    let info = info()?;
    let meta = info.torrent()?;
    for ids in [&[1][..], &[4], &[99], &[0, 1]] {
        assert!(Layout::new(&info, FILES, ids).is_err());
    }
    assert!(Layout::new(&info, &FILES[..3], SELECTED).is_err());
    let mut bad = FILES.to_vec();
    bad.swap(0, 1);
    assert!(Layout::new(&info, &bad, SELECTED).is_err());
    let layout = Layout::new(&info, FILES, &[])?;
    assert_eq!(layout.selected_bytes(), info.length() - 17);
    let opts = SwarmOptions::default();
    let error = meta
        .check_storage(&layout, &Denied, &opts, |_| {})
        .unwrap_err();
    assert_eq!(error.kind(), ErrorKind::PermissionDenied);
    let error = meta
        .check_storage(&layout, &Host::seed(), &opts, |p| {
            if p.checking {
                opts.stop.store(true, Ordering::Release)
            }
        })
        .unwrap_err();
    assert_eq!(error.kind(), ErrorKind::Interrupted);
    Ok(())
}

#[test]
fn upload_can_be_interrupted_and_public_scope_rejects_loopback() -> io::Result<()> {
    let info = info()?;
    let meta = info.torrent()?;
    let layout = Layout::new(&info, FILES, SELECTED)?;
    let source = Host::seed();
    let target = Host::partial();
    for scope in [Scope::Loopback, Scope::Public] {
        let mut opts = SwarmOptions::default();
        opts.network.scope = scope;
        let seed = meta
            .check_storage(&layout, &source, &opts, |_| {})?
            .verified;
        exchange(
            |stream| {
                let err = seed
                    .serve_storage(stream, &layout, &source, |_| {
                        Err(ErrorKind::Interrupted.into())
                    })
                    .unwrap_err();
                assert_eq!(
                    err.kind(),
                    if scope == Scope::Loopback {
                        ErrorKind::Interrupted
                    } else {
                        ErrorKind::PermissionDenied
                    }
                );
                Ok(())
            },
            |peer| {
                assert!(
                    meta.download_storage(
                        &[peer],
                        &layout,
                        &target,
                        &SwarmOptions::default(),
                        |_| {}
                    )
                    .is_err()
                );
                Ok(())
            },
        )?;
        assert!(target.0.lock().unwrap()[0].is_empty());
    }
    Ok(())
}

#[test]
fn stop_from_verified_piece_callback_leaves_reusable_data() -> io::Result<()> {
    let info = info()?;
    let meta = info.torrent()?;
    let layout = Layout::new(&info, FILES, SELECTED)?;
    let opts = SwarmOptions::default();
    let source = Host::seed();
    let target = Host::partial();
    let seed = meta
        .check_storage(&layout, &source, &opts, |_| {})?
        .verified;
    let mut verified = 0;
    exchange(
        |socket| {
            // Aborting a client with pipelined requests can reset the socket.
            let _ = seed.serve_storage(socket, &layout, &source, |_| Ok(()));
            Ok(())
        },
        |peer| {
            let err = meta
                .download_storage(&[peer], &layout, &target, &opts, |p| {
                    if !p.checking && p.verified_bytes > 13 {
                        assert_eq!(verified, 0);
                        verified = p.verified_bytes;
                        opts.stop.store(true, Ordering::Release);
                    }
                })
                .unwrap_err();
            assert_eq!(err.kind(), ErrorKind::Interrupted);
            Ok(())
        },
    )?;
    assert!(verified > 13);
    let resumed = meta.check_storage(&layout, &target, &SwarmOptions::default(), |_| {})?;
    assert!(resumed.stats.reused_bytes >= verified);
    Ok(())
}
