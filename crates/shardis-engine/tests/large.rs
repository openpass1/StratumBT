//! End-to-end BEP 3 checks with no torrent-sized payload in memory. All file
//! paths, handles and loopback addresses originate in this test controller.
use std::{
    fs::File,
    io::{self, ErrorKind, Read, Seek, SeekFrom, Write},
    net::{Ipv4Addr, SocketAddr, TcpListener, TcpStream},
    path::Path,
    thread,
    time::{Duration, Instant},
};

use ring::digest::{SHA1_FOR_LEGACY_USE_ONLY, digest};
use shardis_engine::{
    storage::Part,
    wire::{SwarmOptions, V1},
};
use tempfile::{tempdir, tempfile};

fn sha1(data: &[u8]) -> [u8; 20] {
    digest(&SHA1_FOR_LEGACY_USE_ONLY, data)
        .as_ref()
        .try_into()
        .unwrap()
}

fn exchange<T>(
    serve: impl FnOnce(TcpStream) -> io::Result<()> + Send,
    download: impl FnOnce(SocketAddr) -> io::Result<T>,
) -> io::Result<T> {
    let listener = TcpListener::bind((Ipv4Addr::LOCALHOST, 0))?;
    let addr = listener.local_addr()?;
    listener.set_nonblocking(true)?;
    thread::scope(|scope| {
        let server = scope.spawn(move || {
            let start = Instant::now();
            loop {
                match listener.accept() {
                    Ok((socket, _)) => {
                        socket.set_nonblocking(false)?;
                        return serve(socket);
                    }
                    Err(e) if e.kind() == ErrorKind::WouldBlock => {
                        // Resume hashes existing data before dialing the peer.
                        if start.elapsed() >= Duration::from_secs(90) {
                            return Err(io::Error::new(
                                ErrorKind::TimedOut,
                                "client did not connect",
                            ));
                        }
                        thread::sleep(Duration::from_millis(2));
                    }
                    Err(e) => return Err(e),
                }
            }
        });
        let result = download(addr);
        server.join().unwrap()?;
        result
    })
}

fn exclusive(path: &Path, write: bool) -> io::Result<File> {
    let mut options = File::options();
    options.read(true).write(write);
    // On Windows an outstanding handle would prevent the next open.
    #[cfg(windows)]
    {
        use std::os::windows::fs::OpenOptionsExt;
        options.share_mode(0);
    }
    options.open(path)
}

fn single(file: File, len: u64) -> Vec<Part> {
    vec![Part {
        file,
        len,
        selected: true,
    }]
}

#[test]
fn transfer_over_64_mib_then_repair_only_the_edited_piece() -> io::Result<()> {
    const SIZE: usize = 512 * 1024;
    const FULL: usize = 128;
    const TAIL: usize = 73;
    const TOTAL: u64 = (SIZE * FULL + TAIL) as u64;
    let root = tempdir()?;
    let source = root.path().join("seed");
    let target = root.path().join("copy");
    let mut hashes = Vec::new();
    let mut buf = vec![0; SIZE];
    {
        let mut file = File::create(&source)?;
        for index in 0..=FULL {
            let piece = &mut buf[..if index == FULL { TAIL } else { SIZE }];
            piece.fill(index as u8 + 1);
            hashes.push(sha1(piece));
            file.write_all(piece)?;
        }
    }
    let mut info = format!(
        "d6:lengthi{TOTAL}e4:name4:seed12:piece lengthi{SIZE}e6:pieces{}:",
        hashes.len() * 20
    )
    .into_bytes();
    info.extend_from_slice(hashes.as_flattened());
    info.push(b'e');
    let meta = V1::new(sha1(&info), TOTAL, SIZE as u32, &hashes)?;
    let opts = SwarmOptions {
        timeout: Duration::from_secs(90),
        request_timeout: Duration::from_secs(12),
        ..Default::default()
    };
    let open = || Ok(single(exclusive(&source, false)?, TOTAL));
    let seed = meta.download_to_disk(&[], open()?, &opts)?;
    assert_eq!(seed.stats.reused_bytes, TOTAL);
    let verified = seed.verified.with_upload_timeout(opts.timeout)?;
    File::create(&target)?;

    for expected in [TOTAL, SIZE as u64] {
        let result = exchange(
            |socket| {
                let mut first = true;
                let uploaded = verified.serve_one_paced(socket, open, |_| {
                    if first {
                        // The disk handle must already be gone during pacing.
                        drop(exclusive(&source, true)?);
                        first = false;
                    }
                    Ok(())
                })?;
                assert_eq!(uploaded, expected);
                Ok(())
            },
            |addr| meta.download_to_disk(&[addr], single(exclusive(&target, true)?, TOTAL), &opts),
        )?;
        assert_eq!(result.stats.by_peer, [expected]);
        assert_eq!(result.stats.network_bytes, expected);
        assert_eq!(result.stats.reused_bytes, TOTAL - expected);
        assert_eq!(result.stats.selected_bytes, TOTAL);
        assert!((1..=16).contains(&result.stats.peak_disk_jobs));
        assert!(result.verified.has_piece(FULL as u32));
        let mut file = exclusive(&target, true)?;
        assert_eq!(file.metadata()?.len(), TOTAL);
        for index in 0..=FULL {
            let piece = &mut buf[..if index == FULL { TAIL } else { SIZE }];
            file.read_exact(piece)?;
            assert!(piece == vec![index as u8 + 1; piece.len()]);
        }
        if expected == TOTAL {
            file.seek(SeekFrom::Start(TOTAL - TAIL as u64 - 1))?;
            file.write_all(&[0])?;
        }
    }
    let checked = meta.download_to_disk(&[], single(exclusive(&target, false)?, TOTAL), &opts)?;
    assert_eq!(checked.stats.reused_bytes, TOTAL);
    assert_eq!(checked.stats.network_bytes, 0);
    std::fs::remove_file(target)?;
    std::fs::remove_file(source)
}

#[test]
fn last_of_65536_pieces_uses_u64_offsets_and_no_snapshot() -> io::Result<()> {
    const SIZE: u32 = 4 * 1024 * 1024;
    const COUNT: usize = 65_536;
    const PREFIX: u64 = (COUNT - 1) as u64 * SIZE as u64;
    const TAIL: &[u8] = b"selected tail";
    const TOTAL: u64 = PREFIX + TAIL.len() as u64;
    let mut hashes = vec![[1; 20]; COUNT + 1];
    let id = [1; 20];
    assert!(V1::new(id, (COUNT + 1) as u64 * SIZE as u64, SIZE, &hashes).is_err());
    assert!(V1::new(id, 1, SIZE + 1, &hashes[..1]).is_err());
    hashes.pop();
    hashes[COUNT - 1] = sha1(TAIL);
    let meta = V1::new(id, TOTAL, SIZE, &hashes)?;
    let opts = SwarmOptions::default();
    let mut empty = tempfile()?;
    assert_eq!(
        meta.verify(&mut empty).unwrap_err().kind(),
        ErrorKind::InvalidInput
    );
    assert_eq!(
        meta.download((Ipv4Addr::LOCALHOST, 0).into(), &mut empty)
            .unwrap_err()
            .kind(),
        ErrorKind::InvalidInput
    );
    assert_eq!(
        meta.download_swarm(&[], single(tempfile()?, TOTAL), &opts)
            .unwrap_err()
            .kind(),
        ErrorKind::InvalidInput
    );

    // Skip almost 256 GiB without allocating that range in RAM or on disk.
    let layout = |file| -> io::Result<_> {
        Ok(vec![
            Part {
                len: PREFIX,
                selected: false,
                file: tempfile()?,
            },
            Part {
                len: TAIL.len() as u64,
                selected: true,
                file,
            },
        ])
    };
    let open = || {
        let mut file = tempfile()?;
        file.write_all(TAIL)?;
        layout(file)
    };
    let seed = meta.download_to_disk(&[], open()?, &opts)?;
    assert!(!seed.verified.has_piece(0));
    assert!(seed.verified.has_piece(65_535));
    assert!(!seed.verified.has_piece(65_536));
    let mut target = tempfile()?;
    let downloaded = exchange(
        |socket| {
            assert_eq!(seed.verified.serve_one(socket, open)?, TAIL.len() as u64);
            Ok(())
        },
        |addr| meta.download_to_disk(&[addr], layout(target.try_clone()?)?, &opts),
    )?;
    assert_eq!(downloaded.stats.network_bytes, TAIL.len() as u64);
    assert_eq!(downloaded.stats.selected_bytes, TAIL.len() as u64);
    target.rewind()?;
    let mut bytes = Vec::new();
    target.read_to_end(&mut bytes)?;
    assert_eq!(bytes, TAIL);
    Ok(())
}

#[test]
fn stale_seed_rechecks_entire_piece_before_sending_the_first_block() -> io::Result<()> {
    const LEN: usize = 32_768;
    let root = tempdir()?;
    let path = root.path().join("seed");
    let data = vec![19; LEN];
    std::fs::write(&path, &data)?;
    let hashes = [sha1(&data)];
    let meta = V1::new([42; 20], LEN as u64, LEN as u32, &hashes)?;
    let open = || Ok(single(exclusive(&path, false)?, LEN as u64));
    let seed = meta.download_to_disk(&[], open()?, &SwarmOptions::default())?;
    {
        // Modify only the second block, keeping both size and path unchanged.
        let mut file = exclusive(&path, true)?;
        file.seek(SeekFrom::End(-1))?;
        file.write_all(&[0])?;
    }
    let mut output = tempfile()?;
    exchange(
        |socket| {
            let error = seed
                .verified
                .serve_one_paced(socket, open, |_| {
                    panic!("no block should consume upload budget")
                })
                .unwrap_err();
            assert_eq!(error.kind(), ErrorKind::InvalidData);
            Ok(())
        },
        |addr| {
            assert!(meta.download(addr, &mut output).is_err());
            assert_eq!(output.metadata()?.len(), 0);
            Ok(())
        },
    )
}

#[test]
fn disk_seed_rejects_relabelled_scratch_and_invalid_deadlines() -> io::Result<()> {
    let data = b"same bytes, different selection";
    let hashes = [sha1(data)];
    let meta = V1::new([12; 20], data.len() as u64, 16_384, &hashes)?;
    let open = |selected| -> io::Result<_> {
        let mut file = tempfile()?;
        file.write_all(data)?;
        Ok(vec![Part {
            file,
            len: data.len() as u64,
            selected,
        }])
    };
    let seed = meta.download_to_disk(&[], open(true)?, &SwarmOptions::default())?;
    exchange(
        |socket| {
            let err = seed.verified.serve_one(socket, || open(false)).unwrap_err();
            assert_eq!(err.kind(), ErrorKind::InvalidData);
            Ok(())
        },
        |addr| {
            let mut output = tempfile()?;
            assert!(meta.download(addr, &mut output).is_err());
            assert_eq!(output.metadata()?.len(), 0);
            Ok(())
        },
    )?;
    let err = seed
        .verified
        .with_upload_timeout(Duration::ZERO)
        .unwrap_err();
    assert_eq!(err.kind(), ErrorKind::InvalidInput);
    Ok(())
}
