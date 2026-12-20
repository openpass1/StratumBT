//! A disk seed owns no handles. A successful check authorizes advertising
//! a piece, but each new copy must be verified before sending any block.

use std::{
    io,
    net::{SocketAddr, TcpStream},
    sync::{
        Arc,
        atomic::{AtomicBool, Ordering},
    },
    time::Duration,
};

use super::{FileIo, Layout, Part, Progress, Storage, SwarmOptions, SwarmStats, V1, invalid};
use crate::{
    network::Scope,
    wire::{
        Availability, PieceLog, UploadEvent,
        codec::{self, Connection},
    },
};

// Protocol violations and damaged files can both be InvalidData. Preserve
// the original kind for existing callers and tag only local source failures.
#[derive(Debug, thiserror::Error)]
#[error(transparent)]
struct SourceError(io::Error);

fn source_error(error: io::Error) -> io::Error {
    io::Error::new(error.kind(), SourceError(error))
}

#[derive(Debug)]
pub(super) enum Source {
    Files(Vec<(u64, bool)>),
    Host(Layout),
}

/// Metadata and availability from a completed disk transfer or offline check.
#[derive(Debug)]
pub struct DiskVerified<'a> {
    pub(super) upload: Uploader<'a>,
    pub(super) have: Vec<bool>,
    pub(super) layout: Source,
}

#[derive(Debug)]
pub(super) struct Uploader<'a> {
    meta: V1<'a>,
    scope: Scope,
    peer_id: Option<[u8; 20]>,
    timeout: Duration,
    stop: Option<Arc<AtomicBool>>,
}

fn check_timeout(timeout: Duration) -> io::Result<()> {
    if timeout.is_zero() || std::time::Instant::now().checked_add(timeout).is_none() {
        return Err(io::Error::new(
            io::ErrorKind::InvalidInput,
            "invalid upload timeout",
        ));
    }
    Ok(())
}

impl DiskVerified<'_> {
    /// True for an inaccessible or untrusted source, including a failed
    /// whole-piece checksum. Peer I/O and budget errors affect only one upload.
    pub fn is_source_error(error: &io::Error) -> bool {
        error.get_ref().is_some_and(|e| e.is::<SourceError>())
    }

    /// Set the total time budget per incoming transfer (default 60 seconds).
    /// The shorter idle timeout still applies to every socket operation.
    pub fn with_upload_timeout(mut self, timeout: Duration) -> io::Result<Self> {
        check_timeout(timeout)?;
        self.upload.timeout = timeout;
        Ok(self)
    }

    /// Interrupt network waits, including idle peers and partial handshakes.
    /// The caller still controls cancellation of disk and budget callbacks.
    pub fn with_upload_stop(mut self, stop: Arc<AtomicBool>) -> Self {
        self.upload.stop = Some(stop);
        self
    }

    /// Availability at the last full check. The underlying files may change.
    pub fn has_piece(&self, index: u32) -> bool {
        self.have.get(index as usize).copied().unwrap_or(false)
    }

    /// Serve one permitted connection. The caller must reopen only authorized
    /// files, in original order, using dedicated scratch for skipped entries.
    /// Read-only handles suffice. A changed or missing piece aborts the upload.
    pub fn serve_one(
        &self,
        stream: TcpStream,
        open: impl FnMut() -> io::Result<Vec<Part>>,
    ) -> io::Result<u64> {
        self.serve_one_paced(stream, open, |_| Ok(()))
    }

    /// Reserve bandwidth per validated block. No handle is held during
    /// pacing or socket I/O. Consecutive requests for the same piece use
    /// its immutable checked copy even if the original changes meanwhile.
    pub fn serve_one_paced(
        &self,
        stream: TcpStream,
        mut open: impl FnMut() -> io::Result<Vec<Part>>,
        reserve: impl FnMut(u32) -> io::Result<()>,
    ) -> io::Result<u64> {
        let Source::Files(layout) = &self.layout else {
            return Err(source_error(invalid("expected a file-backed seed")));
        };
        self.upload.serve_checked(
            stream,
            Availability::Fixed(&self.have),
            |offset, piece| {
                let parts = open()?;
                if parts
                    .iter()
                    .map(|p| (p.len, p.selected))
                    .ne(layout.iter().copied())
                {
                    return Err(invalid("seed file layout changed"));
                }
                Storage::new(self.upload.meta.length, parts)?.read(offset, piece)
            },
            reserve,
            |_| {},
        )
    }

    /// Serve the verified subset through the host's authorized storage.
    /// The host can adjust its shared budget on every block and return
    /// Interrupted from `reserve` to stop. Shut down the socket from the
    /// controlling thread to interrupt a blocked network read or write.
    pub fn serve_storage(
        &self,
        stream: TcpStream,
        layout: &Layout,
        io: &dyn FileIo,
        reserve: impl FnMut(u32) -> io::Result<()>,
    ) -> io::Result<u64> {
        self.serve_storage_observed(stream, layout, io, reserve, |_| {})
    }

    /// Like [`Self::serve_storage`], reporting a completed handshake and
    /// each successful block write separately from bandwidth reservations.
    /// A rejected handshake, failed write or interrupted reservation earns
    /// no payload credit.
    pub fn serve_storage_observed(
        &self,
        stream: TcpStream,
        layout: &Layout,
        io: &dyn FileIo,
        reserve: impl FnMut(u32) -> io::Result<()>,
        observe: impl FnMut(UploadEvent),
    ) -> io::Result<u64> {
        if !matches!(&self.layout, Source::Host(original) if original == layout) {
            return Err(source_error(invalid("seed file layout changed")));
        }
        layout
            .validate(self.upload.meta.info_hash, self.upload.meta.length, io)
            .map_err(source_error)?;
        self.upload.serve_checked(
            stream,
            Availability::Fixed(&self.have),
            |offset, piece| layout.read(io, offset, piece),
            reserve,
            observe,
        )
    }
}

impl<'a> Uploader<'a> {
    pub(super) fn new(meta: V1<'a>, options: &SwarmOptions) -> Self {
        Self {
            meta,
            scope: options.network.scope,
            peer_id: options.network.peer_id,
            timeout: codec::TRANSFER_LIMIT,
            stop: None,
        }
    }

    fn serve_checked(
        &self,
        stream: TcpStream,
        availability: Availability<'_>,
        mut load: impl FnMut(u64, &mut [u8]) -> io::Result<()>,
        mut reserve: impl FnMut(u32) -> io::Result<()>,
        observe: impl FnMut(UploadEvent),
    ) -> io::Result<u64> {
        let mut cached = None;
        let mut piece = Vec::new();
        let peer = Connection::accept(
            stream,
            &self.meta,
            self.timeout,
            self.scope,
            self.peer_id,
            self.stop.clone(),
        )?;
        self.meta.serve(peer, availability, observe, |peer, block| {
            if cached != Some(block.index) {
                let size = self.meta.piece_len(block.index)? as usize;
                // Going from a short final piece to a full one must not
                // double a nearly full buffer for every incoming connection.
                piece.reserve_exact(size.saturating_sub(piece.len()));
                piece.resize(size, 0);
                load(self.meta.piece_offset(block.index), &mut piece).map_err(source_error)?;
                if !self.meta.matches(block.index, &piece) {
                    return Err(source_error(invalid("seed piece checksum mismatch")));
                }
                cached = Some(block.index);
            }
            let begin = block.begin as usize;
            reserve(block.len)?;
            peer.send_block(block, &piece[begin..begin + block.len as usize])
        })
    }
}

/// A single download and its concurrent incoming connections. The same
/// storage, file selection and cancellation flag apply to all connections.
/// An explicitly configured peer id is shared across handshakes. Without it
/// each connection generates its own id. The host must serialize file access
/// with finalization and close.
/// A new run always needs a new session and a fresh disk check.
pub struct LiveStorage<'a, 's> {
    upload: Uploader<'a>,
    layout: &'s Layout,
    io: &'s (dyn FileIo + Sync),
    options: &'s SwarmOptions,
    started: AtomicBool,
    pieces: PieceLog,
}

impl<'a, 's> LiveStorage<'a, 's> {
    pub fn new(
        meta: V1<'a>,
        layout: &'s Layout,
        io: &'s (dyn FileIo + Sync),
        options: &'s SwarmOptions,
        upload_timeout: Duration,
    ) -> io::Result<Self> {
        check_timeout(upload_timeout)?;
        layout.validate(meta.info_hash, meta.length, io)?;
        let mut upload = Uploader::new(meta, options);
        upload.stop = Some(options.stop.clone());
        upload.timeout = upload_timeout;
        Ok(Self {
            upload,
            layout,
            io,
            options,
            started: AtomicBool::new(false),
            pieces: PieceLog::default(),
        })
    }

    /// Check and fetch selected pieces exactly once. Failure interrupts all
    /// incoming transfers through the shared stop flag. A successful call
    /// leaves the verified data available to existing and future peers.
    pub fn download(
        &self,
        peers: &[SocketAddr],
        report: impl FnMut(&Progress),
    ) -> io::Result<SwarmStats> {
        if self.started.swap(true, Ordering::AcqRel) {
            return Err(io::ErrorKind::AlreadyExists.into());
        }
        let result = self.upload.meta.host_transfer(
            Some(peers),
            self.layout,
            self.io,
            self.options,
            Some(&self.pieces),
            report,
        );
        if result.is_err() {
            self.options.stop.store(true, Ordering::Release);
        }
        self.pieces.finish();
        result.map(|done| done.stats)
    }

    /// Report verified pieces as they become available. Every new piece
    /// copy is checked again before reserving any upload bandwidth.
    /// Use [`DiskVerified::is_source_error`] to distinguish damaged or
    /// inaccessible data from an individual peer's disconnection.
    pub fn serve(
        &self,
        stream: TcpStream,
        reserve: impl FnMut(u32) -> io::Result<()>,
        observe: impl FnMut(UploadEvent),
    ) -> io::Result<u64> {
        let meta = self.upload.meta;
        self.layout
            .validate(meta.info_hash, meta.length, self.io)
            .map_err(source_error)?;
        self.upload.serve_checked(
            stream,
            Availability::Live(&self.pieces),
            |offset, piece| self.layout.read(self.io, offset, piece),
            reserve,
            observe,
        )
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::{
        metainfo::TorrentFile,
        pieces::Block,
        wire::{SwarmOptions, codec},
    };
    use ring::digest::{SHA1_FOR_LEGACY_USE_ONLY, digest};
    use std::{
        io::{ErrorKind, Read, Write},
        net::{Ipv4Addr, Shutdown, TcpListener},
    };

    struct Disk(Option<&'static [u8; 3]>);

    impl FileIo for Disk {
        fn read(&self, _: u32, _: u64, buf: &mut [u8]) -> io::Result<()> {
            buf.copy_from_slice(self.0.ok_or(ErrorKind::UnexpectedEof)?);
            Ok(())
        }
        fn write(&self, _: u32, _: u64, _: &[u8]) -> io::Result<()> {
            panic!("a seed cannot write")
        }
    }

    fn fixture() -> io::Result<TorrentFile> {
        let mut bytes = b"d4:infod6:lengthi3e4:name3:abc12:piece lengthi16384e6:pieces20:".to_vec();
        bytes.extend_from_slice(digest(&SHA1_FOR_LEGACY_USE_ONLY, b"abc").as_ref());
        bytes.extend_from_slice(b"ee");
        TorrentFile::parse(&bytes)
    }

    #[test]
    fn upload_stop_wakes_partial_handshake_and_idle_connection_without_peer_close() -> io::Result<()>
    {
        use std::{sync::atomic::Ordering, thread, time::Instant};
        let torrent = fixture()?;
        let meta = torrent.info.torrent()?;
        let layout = Layout::new(&torrent.info, &[(0, 3)], &[])?;
        let disk = Disk(Some(b"abc"));
        let listener = TcpListener::bind((Ipv4Addr::LOCALHOST, 0))?;
        for idle in [false, true] {
            let stop = Arc::new(AtomicBool::new(false));
            let seed = meta
                .check_storage(&layout, &disk, &SwarmOptions::default(), |_| {})?
                .verified
                .with_upload_stop(stop.clone());
            let mut peer =
                TcpStream::connect_timeout(&listener.local_addr()?, Duration::from_secs(2))?;
            peer.set_read_timeout(Some(Duration::from_secs(3)))?;
            let (socket, _) = listener.accept()?;
            thread::scope(|scope| -> io::Result<()> {
                let server = scope.spawn(|| seed.serve_storage(socket, &layout, &disk, |_| Ok(())));
                let hello = codec::Geometry::from(&meta).handshake(Some([42; 20]))?;
                if idle {
                    peer.write_all(&hello)?;
                    peer.read_exact(&mut [0; 68])?;
                } else {
                    peer.write_all(&hello[..3])?;
                }
                thread::sleep(Duration::from_millis(100));
                let start = Instant::now();
                stop.store(true, Ordering::Release);
                let error = server.join().unwrap().unwrap_err();
                assert_eq!(error.kind(), ErrorKind::ConnectionAborted);
                assert!(start.elapsed() < Duration::from_secs(2));
                Ok(())
            })?;
        }
        Ok(())
    }

    #[test]
    fn incoming_connections_reuse_the_announced_peer_id() -> io::Result<()> {
        let torrent = fixture()?;
        let meta = torrent.info.torrent()?;
        let listener = TcpListener::bind((Ipv4Addr::LOCALHOST, 0))?;
        let address = listener.local_addr()?;
        let announced = crate::tracker::Announce::new(torrent.hash, address.port(), 0)?.peer_id;
        let mut options = SwarmOptions::default();
        options.network.peer_id = Some(announced);
        let layout = Layout::new(&torrent.info, &[(0, 3)], &[])?;
        let disk = Disk(Some(b"abc"));
        let host = meta.check_storage(&layout, &disk, &options, |_| {})?;
        let mut file = tempfile::tempfile()?;
        file.write_all(b"abc")?;
        let part = Part {
            file,
            len: 3,
            selected: true,
        };
        let files = meta.download_to_disk(&[], vec![part], &options)?;
        let timeout = Duration::from_secs(3);
        for seed in [&host.verified, &files.verified] {
            for remote in [[42; 20], [43; 20], announced] {
                let mut peer = TcpStream::connect_timeout(&address, timeout)?;
                let (socket, _) = listener.accept()?;
                peer.set_write_timeout(Some(timeout))?;
                peer.set_read_timeout(Some(timeout))?;
                peer.write_all(&codec::Geometry::from(&meta).handshake(Some(remote))?)?;
                peer.shutdown(Shutdown::Write)?;
                let result = match &seed.layout {
                    Source::Host(_) => {
                        let mut events = Vec::new();
                        let result = seed.serve_storage_observed(
                            socket,
                            &layout,
                            &disk,
                            |_| Ok(()),
                            |event| events.push(event),
                        );
                        if remote == announced {
                            assert!(events.is_empty());
                        } else {
                            assert_eq!(events, [UploadEvent::Connected]);
                        }
                        result
                    }
                    Source::Files(_) => seed.serve_one(socket, || panic!("no block requested")),
                };
                if remote == announced {
                    assert_eq!(result.unwrap_err().kind(), ErrorKind::InvalidData);
                    continue;
                }
                assert_eq!(result?, 0);
                let mut reply = [0; 68];
                peer.read_exact(&mut reply)?;
                assert_eq!(reply[28..48], torrent.hash);
                assert_eq!(reply[48..], announced);
            }
        }
        Ok(())
    }

    #[test]
    fn upload_credits_only_complete_block_writes() -> io::Result<()> {
        let torrent = fixture()?;
        let meta = torrent.info.torrent()?;
        let layout = Layout::new(&torrent.info, &[(0, 3)], &[])?;
        let disk = Disk(Some(b"abc"));
        let seed = meta
            .check_storage(&layout, &disk, &SwarmOptions::default(), |_| {})?
            .verified;
        let listener = TcpListener::bind((Ipv4Addr::LOCALHOST, 0))?;
        let timeout = Duration::from_secs(3);
        for fail_second in [true, false] {
            let mut peer = TcpStream::connect_timeout(&listener.local_addr()?, timeout)?;
            let (socket, _) = listener.accept()?;
            let control = socket.try_clone()?;
            peer.set_write_timeout(Some(timeout))?;
            peer.write_all(&codec::Geometry::from(&meta).handshake(Some([42; 20]))?)?;
            peer.write_all(codec::INTERESTED)?;
            for (begin, len) in [(0, 1), (1, 2)] {
                peer.write_all(&codec::request(Block {
                    index: 0,
                    begin,
                    len,
                }))?;
            }
            peer.shutdown(Shutdown::Write)?;
            let mut reserved = 0;
            let mut events = Vec::new();
            let result = seed.serve_storage_observed(
                socket,
                &layout,
                &disk,
                |bytes| {
                    reserved += bytes;
                    if fail_second && reserved == 3 {
                        // Fail the write after granting the second reservation.
                        control.shutdown(Shutdown::Write)?;
                    }
                    Ok(())
                },
                |event| events.push(event),
            );
            assert_eq!(reserved, 3);
            if fail_second {
                assert!(!DiskVerified::is_source_error(&result.unwrap_err()));
                assert_eq!(events, [UploadEvent::Connected, UploadEvent::Sent(1)]);
            } else {
                assert_eq!(result?, 3);
                assert_eq!(
                    events,
                    [
                        UploadEvent::Connected,
                        UploadEvent::Sent(1),
                        UploadEvent::Sent(2)
                    ]
                );
            }
        }
        Ok(())
    }

    #[test]
    fn local_data_failures_are_distinct_from_peer_and_budget_errors() -> io::Result<()> {
        let torrent = fixture()?;
        let meta = torrent.info.torrent()?;
        let layout = Layout::new(&torrent.info, &[(0, 3)], &[])?;
        let seed = meta
            .check_storage(
                &layout,
                &Disk(Some(b"abc")),
                &SwarmOptions::default(),
                |_| {},
            )?
            .verified;
        let listener = TcpListener::bind((Ipv4Addr::LOCALHOST, 0))?;
        let timeout = Duration::from_secs(3);
        for (contents, len, kind, local) in [
            (Some(b"bad"), 3, ErrorKind::InvalidData, true),
            (None, 3, ErrorKind::UnexpectedEof, true),
            // Both the malformed request and the damaged file are InvalidData.
            (Some(b"abc"), 4, ErrorKind::InvalidData, false),
            (Some(b"abc"), 3, ErrorKind::Interrupted, false),
        ] {
            let mut peer = TcpStream::connect_timeout(&listener.local_addr()?, timeout)?;
            let (socket, _) = listener.accept()?;
            peer.set_write_timeout(Some(timeout))?;
            peer.write_all(&codec::Geometry::from(&meta).handshake(Some([42; 20]))?)?;
            peer.write_all(codec::INTERESTED)?;
            peer.write_all(&codec::request(Block {
                index: 0,
                begin: 0,
                len,
            }))?;
            peer.shutdown(Shutdown::Write)?;
            let err = seed
                .serve_storage(socket, &layout, &Disk(contents), |_| {
                    Err(ErrorKind::Interrupted.into())
                })
                .unwrap_err();
            assert_eq!(err.kind(), kind);
            assert_eq!(DiskVerified::is_source_error(&err), local);
        }
        Ok(())
    }
}
