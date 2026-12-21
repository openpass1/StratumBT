//! A local seed supplies three pieces while a second connection downloads
//! from the live receiver. Channel barriers control exactly which pieces
//! have been published to incoming peers. No sleeps determine visibility.
use std::{
    io::{self, ErrorKind, Read, Write},
    net::{Ipv4Addr, TcpListener, TcpStream},
    sync::{Mutex, mpsc},
    thread,
    time::{Duration, Instant},
};

use ring::digest::{SHA1_FOR_LEGACY_USE_ONLY, digest};
use shardis_engine::{
    metainfo::TorrentFile,
    storage::{FileIo, Layout},
    wire::{DiskVerified, LiveStorage, SwarmOptions, UploadEvent},
};

const PIECE: usize = 16_384;
const COUNT: usize = 3;
const WAIT: Duration = Duration::from_secs(5);

#[derive(Default)]
struct Files(Mutex<[Option<Vec<u8>>; COUNT]>);

impl FileIo for Files {
    fn read(&self, id: u32, at: u64, buf: &mut [u8]) -> io::Result<()> {
        assert_eq!(id, 0);
        let files = self.0.lock().unwrap();
        let data = files[at as usize / PIECE]
            .as_ref()
            .ok_or(ErrorKind::UnexpectedEof)?;
        let offset = at as usize % PIECE;
        buf.copy_from_slice(&data[offset..offset + buf.len()]);
        Ok(())
    }

    fn write(&self, id: u32, at: u64, buf: &[u8]) -> io::Result<()> {
        assert_eq!((id, at as usize % PIECE, buf.len()), (0, 0, PIECE));
        self.0.lock().unwrap()[at as usize / PIECE] = Some(buf.to_vec());
        Ok(())
    }
}

fn accept(listener: &TcpListener) -> io::Result<TcpStream> {
    listener.set_nonblocking(true)?;
    let start = Instant::now();
    loop {
        match listener.accept() {
            Ok((socket, _)) => {
                socket.set_nonblocking(false)?;
                return Ok(socket);
            }
            Err(e) if e.kind() == ErrorKind::WouldBlock && start.elapsed() < WAIT => {
                thread::sleep(Duration::from_millis(2));
            }
            Err(e) => return Err(e),
        }
    }
}

struct Steps {
    release: mpsc::Sender<()>,
    checked: mpsc::Receiver<Option<u32>>,
}

impl Steps {
    // Release the previous callback, then pause inside the next one.
    // The returned piece is verified on disk and still awaiting publication.
    fn next_checked(&self) -> u32 {
        self.release.send(()).unwrap();
        self.checked.recv_timeout(WAIT).unwrap().unwrap()
    }
}

fn during_download(
    exercise: impl FnOnce(&LiveStorage<'_, '_>, &Steps, &TorrentFile, &[u8]) -> io::Result<()>,
) -> io::Result<()> {
    let data: Vec<_> = (0..COUNT * PIECE).map(|i| (i % 251) as u8).collect();
    let mut raw = format!(
        "d4:infod6:lengthi{}e4:name1:x12:piece lengthi{PIECE}e6:pieces{}:",
        data.len(),
        COUNT * 20
    )
    .into_bytes();
    for piece in data.chunks(PIECE) {
        raw.extend_from_slice(digest(&SHA1_FOR_LEGACY_USE_ONLY, piece).as_ref());
    }
    raw.extend_from_slice(b"ee");
    let torrent = TorrentFile::parse(&raw)?;
    let meta = torrent.info.torrent()?;
    let mut source = tempfile::tempfile()?;
    source.write_all(&data)?;
    let seed = meta.verify(&mut source)?;
    let listener = TcpListener::bind((Ipv4Addr::LOCALHOST, 0))?;
    let address = listener.local_addr()?;
    let layout = Layout::new(&torrent.info, &[(0, data.len() as u64)], &[])?;
    let files = Files::default();
    let options = SwarmOptions {
        timeout: WAIT * 3,
        ..Default::default()
    };
    let live = LiveStorage::new(meta, &layout, &files, &options, WAIT * 2)?;

    thread::scope(|scope| {
        let upstream = scope.spawn(|| seed.serve_one(accept(&listener)?));
        let (notify, checked) = mpsc::channel();
        let (release, proceed) = mpsc::channel();
        let receiver = &live;
        let download = scope.spawn(move || {
            let mut seen = [false; COUNT];
            receiver.download(&[address], |progress| {
                if progress.checking {
                    return;
                }
                let index = progress
                    .have
                    .iter()
                    .zip(seen)
                    .position(|(&now, old)| now && !old);
                seen.copy_from_slice(&progress.have);
                if notify.send(index.map(|i| i as u32)).is_ok() {
                    // Dropping Steps also releases this callback on early return.
                    assert_ne!(
                        proceed.recv_timeout(WAIT * 2),
                        Err(mpsc::RecvTimeoutError::Timeout)
                    );
                }
            })
        });
        let steps = Steps { release, checked };
        assert_eq!(steps.checked.recv_timeout(WAIT).unwrap(), None);
        let result = exercise(&live, &steps, &torrent, &data);
        drop(steps);
        result?;
        let stats = download.join().unwrap()?;
        assert_eq!(stats.reused_bytes, 0);
        assert_eq!(stats.network_bytes, data.len() as u64);
        assert_eq!(upstream.join().unwrap()?, data.len() as u64);
        Ok(())
    })
}

#[derive(Debug, Eq, PartialEq)]
enum Credit {
    Event(UploadEvent),
    Reserve(u32),
}

fn frame(id: u8, fields: &[u32], payload: &[u8]) -> Vec<u8> {
    let size = (1 + fields.len() * 4 + payload.len()) as u32;
    let mut data = size.to_be_bytes().to_vec();
    data.push(id);
    for field in fields {
        data.extend_from_slice(&field.to_be_bytes());
    }
    data.extend_from_slice(payload);
    data
}

fn expect(socket: &mut TcpStream, expected: &[u8]) -> io::Result<()> {
    let mut actual = vec![0; expected.len()];
    socket.read_exact(&mut actual)?;
    assert_eq!(actual, expected);
    Ok(())
}

fn incoming(
    live: &LiveStorage<'_, '_>,
    hash: [u8; 20],
    bitfield: u8,
    script: impl FnOnce(&mut TcpStream) -> io::Result<()>,
) -> io::Result<(io::Result<u64>, Vec<Credit>)> {
    let listener = TcpListener::bind((Ipv4Addr::LOCALHOST, 0))?;
    let mut client = TcpStream::connect_timeout(&listener.local_addr()?, WAIT)?;
    client.set_read_timeout(Some(WAIT))?;
    client.set_write_timeout(Some(WAIT))?;
    client.set_nodelay(true)?;
    let stream = accept(&listener)?;
    thread::scope(|scope| {
        let upload = scope.spawn(|| {
            let ledger = Mutex::new(Vec::new());
            let sent = live.serve(
                stream,
                |bytes| {
                    ledger.lock().unwrap().push(Credit::Reserve(bytes));
                    Ok(())
                },
                |event| ledger.lock().unwrap().push(Credit::Event(event)),
            );
            (sent, ledger.into_inner().unwrap())
        });
        let mut hello = [0; 68];
        hello[..20].copy_from_slice(b"\x13BitTorrent protocol");
        hello[28..48].copy_from_slice(&hash);
        hello[48..].fill(42);
        client.write_all(&hello)?;
        let mut reply = [0; 68];
        client.read_exact(&mut reply)?;
        assert_eq!(reply[28..48], hash);
        expect(&mut client, &frame(5, &[], &[bitfield]))?;
        script(&mut client)?;
        drop(client);
        Ok(upload.join().unwrap())
    })
}

#[test]
fn idle_peer_gets_have_without_request_and_can_resume_interest() -> io::Result<()> {
    during_download(|live, steps, torrent, bytes| {
        let (sent, ledger) = incoming(live, torrent.hash, 0, |peer| {
            peer.write_all(&frame(3, &[], &[]))?; // NOT_INTERESTED
            let first = steps.next_checked();
            let second = steps.next_checked();
            for (index, begin, len) in [(first, 17, 211), (second, 93, 73)] {
                // There is no outstanding REQUEST to wake the serving socket.
                expect(peer, &frame(4, &[index], &[]))?;
                peer.write_all(&frame(2, &[], &[]))?; // INTERESTED
                if index == first {
                    expect(peer, &frame(1, &[], &[]))?; // UNCHOKE
                }
                peer.write_all(&frame(6, &[index, begin, len], &[]))?;
                let start = index as usize * PIECE + begin as usize;
                expect(
                    peer,
                    &frame(7, &[index, begin], &bytes[start..start + len as usize]),
                )?;
                if index == first {
                    peer.write_all(&frame(3, &[], &[]))?;
                    let third = steps.next_checked();
                    assert!(third != first && third != second);
                }
            }
            Ok(())
        })?;
        assert_eq!(sent?, 211 + 73);
        assert_eq!(
            ledger,
            [
                Credit::Event(UploadEvent::Connected),
                Credit::Reserve(211),
                Credit::Event(UploadEvent::Sent(211)),
                Credit::Reserve(73),
                Credit::Event(UploadEvent::Sent(73)),
            ]
        );
        Ok(())
    })
}

#[test]
fn old_disinterest_can_cross_the_final_have() -> io::Result<()> {
    during_download(|live, steps, torrent, bytes| {
        let first = steps.next_checked();
        let second = steps.next_checked();
        let last = steps.next_checked();
        let bits = (0x80 >> first) | (0x80 >> second);
        let (sent, _) = incoming(live, torrent.hash, bits, |peer| {
            steps.release.send(()).unwrap();
            expect(peer, &frame(4, &[last], &[]))?;
            // NOT_INTERESTED may already be in flight as the last HAVE
            // leaves the server. An existing peer can still change its mind.
            peer.write_all(&frame(3, &[], &[]))?;
            peer.write_all(&frame(2, &[], &[]))?;
            expect(peer, &frame(1, &[], &[]))?;
            peer.write_all(&frame(6, &[last, 0, 7], &[]))?;
            let start = last as usize * PIECE;
            expect(peer, &frame(7, &[last, 0], &bytes[start..start + 7]))
        })?;
        assert_eq!(sent?, 7);
        Ok(())
    })
}

#[test]
fn late_peer_cannot_request_a_piece_awaiting_publication() -> io::Result<()> {
    during_download(|live, steps, torrent, _| {
        let available = steps.next_checked();
        let pending = steps.next_checked();
        assert_ne!(available, pending);
        let (sent, ledger) = incoming(live, torrent.hash, 0x80 >> available, |peer| {
            peer.write_all(&frame(2, &[], &[]))?;
            expect(peer, &frame(1, &[], &[]))?;
            // This range is syntactically valid and already present on disk.
            peer.write_all(&frame(6, &[pending, 0, 32], &[]))
        })?;
        let error = sent.unwrap_err();
        assert_eq!(error.kind(), ErrorKind::InvalidData);
        assert!(!DiskVerified::is_source_error(&error));
        assert_eq!(ledger, [Credit::Event(UploadEvent::Connected)]);
        Ok(())
    })
}
