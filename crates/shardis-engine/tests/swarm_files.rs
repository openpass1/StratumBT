//! End-to-end file selection and recovery with a real loopback BEP 3 seed.
//! All paths and file handles are created by the test controller.
use std::{
    fs::{self, File},
    io::{self, ErrorKind, Read, Seek, Write},
    net::{Ipv4Addr, SocketAddr, TcpListener},
    path::Path,
    thread,
    time::{Duration, Instant},
};

use ring::digest::{SHA1_FOR_LEGACY_USE_ONLY, digest};
use shardis_engine::{
    storage::{Part, Storage},
    wire::{SwarmOptions, SwarmResult, V1, Verified},
};
use tempfile::{tempdir, tempfile};

const PIECE: usize = 32_768;
const SENTINEL: &[u8] = b"private local sentinel";

fn sha1(data: &[u8]) -> [u8; 20] {
    digest(&SHA1_FOR_LEGACY_USE_ONLY, data)
        .as_ref()
        .try_into()
        .unwrap()
}

fn payload(len: usize) -> Vec<u8> {
    (0..len).map(|i| (i % 251) as u8).collect()
}

// Use the original bencoded info dictionary for the handshake, including the
// bytes of skipped files in the concatenated v1 piece hashes.
fn torrent<'a>(files: &[(&str, usize)], hashes: &'a [[u8; 20]]) -> io::Result<V1<'a>> {
    let mut info = b"d5:filesl".to_vec();
    let mut total = 0;
    for &(name, len) in files {
        write!(info, "d6:lengthi{len}e4:pathl{}:{name}ee", name.len())?;
        total += len;
    }
    write!(
        info,
        "e4:name5:batch12:piece lengthi{PIECE}e6:pieces{}:",
        hashes.len() * 20
    )?;
    info.extend_from_slice(hashes.as_flattened());
    info.push(b'e');
    V1::new(sha1(&info), total as u64, PIECE as u32, hashes)
}

fn seed<'a>(meta: V1<'a>, data: &[u8]) -> io::Result<Verified<'a>> {
    let mut source = tempfile()?;
    source.write_all(data)?;
    meta.verify(&mut source)
}

fn part(path: &Path, len: usize, selected: bool) -> io::Result<Part> {
    let mut options = File::options();
    options.read(true).write(true).create(true).truncate(false);
    // A surviving handle would prevent both restart and external file access.
    #[cfg(windows)]
    {
        use std::os::windows::fs::OpenOptionsExt;
        options.share_mode(0);
    }
    Ok(Part {
        len: len as u64,
        selected,
        file: options.open(path)?,
    })
}

fn with_seed<T>(
    source: &Verified<'_>,
    expected_upload: usize,
    client: impl FnOnce(SocketAddr) -> io::Result<T>,
) -> io::Result<T> {
    let listener = TcpListener::bind((Ipv4Addr::LOCALHOST, 0))?;
    listener.set_nonblocking(true)?;
    let address = listener.local_addr()?;
    thread::scope(|scope| {
        let task = scope.spawn(|| {
            let deadline = Instant::now() + Duration::from_secs(10);
            loop {
                match listener.accept() {
                    Ok((socket, _)) => {
                        socket.set_nonblocking(false)?;
                        return source.serve_one(socket);
                    }
                    Err(e) if e.kind() == ErrorKind::WouldBlock && Instant::now() < deadline => {
                        thread::sleep(Duration::from_millis(2));
                    }
                    Err(e) => return Err(e),
                }
            }
        });
        let result = client(address)?;
        assert_eq!(task.join().unwrap()?, expected_upload as u64);
        Ok(result)
    })
}

fn download<'a>(
    meta: V1<'a>,
    source: &Verified<'_>,
    files: Vec<Part>,
    network: usize,
) -> io::Result<SwarmResult<'a>> {
    let result = with_seed(source, network, |addr| {
        meta.download_swarm(&[addr], files, &SwarmOptions::default())
    })?;
    assert_eq!(result.stats.network_bytes, network as u64);
    assert_eq!(result.stats.by_peer, [network as u64]);
    Ok(result)
}

fn receive_copy(meta: V1<'_>, addr: SocketAddr, data: &[u8]) -> io::Result<()> {
    let mut receiver = tempfile()?;
    meta.download(addr, &mut receiver)?;
    receiver.rewind()?;
    let mut received = Vec::new();
    receiver.read_to_end(&mut received)?;
    assert_eq!(received, data);
    Ok(())
}

#[test]
fn shared_piece_cases_survive_offline_restart_and_reseed_after_close() -> io::Result<()> {
    // The three fixtures from the original bridge.csv interoperability lab.
    for (selected, skipped) in [(33_545, 16_000), (16_385, 16_383), (65_535, 1)] {
        let root = tempdir()?;
        let first = root.path().join("selected.bin");
        let untouched = root.path().join("skip.bin");
        let scratch = root.path().join("1.parts");
        fs::write(&untouched, SENTINEL)?;
        let open = || -> io::Result<_> {
            Ok(vec![
                part(&first, selected, true)?,
                part(&scratch, skipped, false)?,
            ])
        };
        let data = payload(selected + skipped);
        let hashes: Vec<_> = data.chunks(PIECE).map(sha1).collect();
        let meta = torrent(
            &[("selected.bin", selected), ("skip.bin", skipped)],
            &hashes,
        )?;
        let initial = download(meta, &seed(meta, &data)?, open()?, data.len())?;
        assert_eq!(initial.stats.selected_bytes, selected as u64);
        assert_eq!(initial.stats.reused_bytes, 0);
        assert_eq!(fs::read(&first)?, data[..selected]);
        assert_eq!(fs::read(&scratch)?, data[selected..]);
        assert_eq!(fs::read(&untouched)?, SENTINEL);
        drop(initial);

        let resumed = meta.download_swarm(&[], open()?, &SwarmOptions::default())?;
        assert_eq!(resumed.stats.selected_bytes, selected as u64);
        assert_eq!(resumed.stats.reused_bytes, selected as u64);
        assert_eq!(resumed.stats.network_bytes, 0);
        assert!(resumed.stats.by_peer.is_empty());
        for i in 0..hashes.len() {
            assert!(resumed.verified.has_piece(i as u32));
        }
        fs::remove_file(first)?;
        fs::remove_file(scratch)?;
        with_seed(&resumed.verified, data.len(), |addr| {
            receive_copy(meta, addr, &data)
        })?;
        assert_eq!(fs::read(untouched)?, SENTINEL);
    }
    Ok(())
}

#[test]
fn a_skipped_whole_piece_is_fetched_only_when_selection_expands() -> io::Result<()> {
    let root = tempdir()?;
    let left = root.path().join("left");
    let right = root.path().join("right");
    let scratch = root.path().join("1.parts");
    let middle = root.path().join("middle");
    // The skipped file supplies 31 and 53 boundary bytes. Its entire central
    // piece must remain untouched until the controller selects that file.
    let (a, b, c) = (PIECE - 31, PIECE + 31 + 53, PIECE - 53);
    fs::write(&scratch, vec![0xad; b])?;
    let open = |select: bool| -> io::Result<_> {
        Ok(vec![
            part(&left, a, true)?,
            part(if select { &middle } else { &scratch }, b, select)?,
            part(&right, c, true)?,
        ])
    };
    let data = payload(3 * PIECE);
    let hashes: Vec<_> = data.chunks(PIECE).map(sha1).collect();
    let meta = torrent(&[("left", a), ("middle", b), ("right", c)], &hashes)?;
    let source = seed(meta, &data)?;
    let partial = download(meta, &source, open(false)?, 2 * PIECE)?;
    assert_eq!(partial.stats.selected_bytes, (a + c) as u64);
    assert_eq!(partial.stats.reused_bytes, 0);
    assert!(partial.verified.has_piece(0));
    assert!(!partial.verified.has_piece(1));
    assert!(partial.verified.has_piece(2));
    assert_eq!(fs::read(&left)?, data[..a]);
    assert_eq!(fs::read(&right)?, data[a + b..]);
    let boundary = fs::read(&scratch)?;
    assert_eq!(boundary[..31], data[a..PIECE]);
    assert!(boundary[31..31 + PIECE].iter().all(|&b| b == 0xad));
    assert_eq!(boundary[31 + PIECE..], data[2 * PIECE..a + b]);
    assert!(!middle.exists());

    // Another downloader can obtain both noncontiguous verified pieces.
    let second = vec![
        Part {
            len: a as u64,
            selected: true,
            file: tempfile()?,
        },
        Part {
            len: b as u64,
            selected: false,
            file: tempfile()?,
        },
        Part {
            len: c as u64,
            selected: true,
            file: tempfile()?,
        },
    ];
    let copy = download(meta, &partial.verified, second, 2 * PIECE)?;
    assert!(!copy.verified.has_piece(1));

    // Transfer only the verified boundaries into a fresh user destination.
    // The contents of the unverified scratch hole must stay private.
    let old = open(false)?;
    let mut next = Vec::new();
    for file in &old {
        next.push(if file.selected {
            Part {
                len: file.len,
                selected: true,
                file: file.file.try_clone()?,
            }
        } else {
            part(&middle, b, true)?
        });
    }
    let mut storage = Storage::new(data.len() as u64, old)?;
    let ranges: Vec<_> = (0..3)
        .filter(|&i| partial.verified.has_piece(i))
        .map(|i| (i as u64 * PIECE as u64)..((i + 1) as u64 * PIECE as u64))
        .collect();
    storage.reselect(next, &ranges)?;
    assert_eq!(
        meta.download_swarm(&[], storage.into_parts(), &SwarmOptions::default())
            .unwrap_err()
            .kind(),
        ErrorKind::UnexpectedEof
    );
    assert!(fs::read(&middle)?[31..31 + PIECE].iter().all(|&b| b == 0));
    let expanded = download(meta, &source, open(true)?, PIECE)?;
    assert_eq!(expanded.stats.selected_bytes, data.len() as u64);
    assert_eq!(expanded.stats.reused_bytes, (2 * PIECE) as u64);
    assert!(expanded.verified.has_piece(1));
    assert_eq!(fs::read(&middle)?, data[a..a + b]);
    assert_eq!(fs::read(&scratch)?, boundary);
    Ok(())
}

#[test]
fn same_size_edit_in_either_half_repairs_only_the_shared_piece() -> io::Result<()> {
    let root = tempdir()?;
    let first = root.path().join("selected.bin");
    let scratch = root.path().join("1.parts");
    let (a, b) = (PIECE + 777, 16_000);
    let open = || -> io::Result<_> { Ok(vec![part(&first, a, true)?, part(&scratch, b, false)?]) };
    let data = payload(a + b);
    let hashes: Vec<_> = data.chunks(PIECE).map(sha1).collect();
    let meta = torrent(&[("selected.bin", a), ("skip.bin", b)], &hashes)?;
    let source = seed(meta, &data)?;
    fs::write(&first, &data[..a])?;
    fs::write(&scratch, &data[a..])?;
    for (path, offset) in [(&first, PIECE + 1), (&scratch, b - 1)] {
        let mut edited = fs::read(path)?;
        edited[offset] ^= 1;
        fs::write(path, &edited)?;
        assert_eq!(
            meta.download_swarm(&[], open()?, &SwarmOptions::default())
                .unwrap_err()
                .kind(),
            ErrorKind::UnexpectedEof
        );
        assert_eq!(fs::read(path)?, edited);
        let repaired = download(meta, &source, open()?, data.len() - PIECE)?;
        assert_eq!(repaired.stats.reused_bytes, PIECE as u64);
        assert_eq!(repaired.stats.selected_bytes, a as u64);
        assert_eq!(fs::read(&first)?, data[..a]);
        assert_eq!(fs::read(&scratch)?, data[a..]);
    }
    Ok(())
}

#[cfg(windows)]
#[test]
fn verified_executable_can_run_move_and_disappear_while_seeding() -> io::Result<()> {
    use std::process::Command;
    let root = tempdir()?;
    let dir = root.path();
    fs::write(
        dir.join("fixture.rs"),
        r#"fn main() { println!("Shardis test"); }"#,
    )?;
    assert!(
        Command::new("rustc")
            .current_dir(dir)
            .args(["fixture.rs", "-o", "source.exe"])
            .status()?
            .success()
    );
    let data = fs::read(dir.join("source.exe"))?;
    let hashes: Vec<_> = data.chunks(PIECE).map(sha1).collect();
    let meta = torrent(&[("verified.exe", data.len())], &hashes)?;
    let path = dir.join("verified.exe");
    let result = download(
        meta,
        &seed(meta, &data)?,
        vec![part(&path, data.len(), true)?],
        data.len(),
    )?;
    assert_eq!(fs::read(&path)?, data);
    with_seed(&result.verified, data.len(), |addr| {
        let output = Command::new(&path).current_dir(dir).output()?;
        assert!(output.status.success());
        assert_eq!(
            String::from_utf8_lossy(&output.stdout).trim(),
            "Shardis test"
        );
        let moved = dir.join("moved.exe");
        fs::rename(&path, &moved)?;
        fs::remove_file(moved)?;
        receive_copy(meta, addr, &data)
    })
}
