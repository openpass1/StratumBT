//! BEP 3 interoperability. Use a worker thread, trusted v1
//! metadata and exclusively owned files. No paths come from a peer.

#[path = "wire_availability.rs"]
mod availability;
#[path = "wire_codec.rs"]
mod codec;
#[path = "net.rs"]
mod net;
#[path = "swarm.rs"]
mod swarm;

pub(crate) use availability::{Availability, PieceLog};
pub use swarm::{
    DiskResult, DiskVerified, LiveStorage, Progress, SwarmOptions, SwarmResult, SwarmStats,
};

use std::{
    fs::File,
    io::{self, ErrorKind, Read, Seek, SeekFrom, Write},
    net::{SocketAddr, TcpStream},
};

use ring::digest::{SHA1_FOR_LEGACY_USE_ONLY, digest};

use crate::network::Scope;
use crate::pieces::{BLOCK_SIZE, Block, Piece, Request};
use codec::{Connection, Event, FRAME_CAPACITY};

const MAX_SNAPSHOT: u64 = 64 * 1024 * 1024;
const MAX_PIECES: usize = 65_536;
const MAX_PIECE: u32 = 4 * 1024 * 1024;
const WINDOW: usize = 8;
const PEER: u64 = 1;

fn invalid(message: &'static str) -> io::Error {
    io::Error::new(ErrorKind::InvalidData, message)
}

/// Metadata supplied by the test controller. The info hash must come from the
/// original bencoded info dictionary. This module never constructs one.
#[derive(Clone, Copy, Debug)]
pub struct V1<'a> {
    pub(crate) info_hash: [u8; 20],
    length: u64,
    piece_size: u32,
    hashes: &'a [[u8; 20]],
}

/// A bounded snapshot lets the caller release all file handles before serving.
/// Only verified pieces are advertised, including on partial downloads.
pub struct Verified<'a> {
    meta: V1<'a>,
    bytes: Vec<u8>,
    have: Vec<bool>,
}

// Do not dump user data (or a full 64 MiB snapshot) on a failed assertion.
impl std::fmt::Debug for Verified<'_> {
    fn fmt(&self, out: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        out.debug_struct("Verified")
            .field("length", &self.meta.length)
            .field("pieces", &self.have.iter().filter(|&&b| b).count())
            .finish_non_exhaustive()
    }
}

impl<'a> V1<'a> {
    /// Bounds the v1 bitfield to 8 KiB and each complete piece to 4 MiB.
    /// Use [`Self::download_to_disk`] above the 64 MiB snapshot limit.
    pub fn new(
        info_hash: [u8; 20],
        length: u64,
        piece_size: u32,
        hashes: &'a [[u8; 20]],
    ) -> io::Result<Self> {
        if length == 0
            || hashes.len() > MAX_PIECES
            || !(BLOCK_SIZE..=MAX_PIECE).contains(&piece_size)
            || length.div_ceil(u64::from(piece_size)) != hashes.len() as u64
        {
            return Err(io::Error::new(
                ErrorKind::InvalidInput,
                "unsupported v1 geometry",
            ));
        }
        Ok(Self {
            info_hash,
            length,
            piece_size,
            hashes,
        })
    }

    fn snapshot_len(&self) -> io::Result<usize> {
        if self.length > MAX_SNAPSHOT {
            return Err(io::Error::new(
                ErrorKind::InvalidInput,
                "snapshot exceeds 64 MiB, use download_to_disk",
            ));
        }
        Ok(self.length as usize)
    }

    fn piece_offset(&self, index: u32) -> u64 {
        u64::from(index) * u64::from(self.piece_size)
    }

    fn piece_len(&self, index: u32) -> io::Result<u32> {
        if index as usize >= self.hashes.len() {
            return Err(invalid("unknown piece index"));
        }
        let left = self.length - self.piece_offset(index);
        Ok(left.min(u64::from(self.piece_size)) as u32)
    }

    fn offset(&self, block: Block) -> u64 {
        self.piece_offset(block.index) + u64::from(block.begin)
    }

    fn matches(&self, index: u32, piece: &[u8]) -> bool {
        // The v1 wire format mandates SHA-1, including for the short last piece.
        digest(&SHA1_FOR_LEGACY_USE_ONLY, piece).as_ref() == self.hashes[index as usize]
    }

    /// Validate a local seed before advertising any of its pieces.
    pub fn verify(&self, file: &mut File) -> io::Result<Verified<'a>> {
        let len = self.snapshot_len()?;
        let stat = file.metadata()?;
        if !stat.is_file() || stat.len() != self.length {
            return Err(invalid("unexpected seed size"));
        }
        file.rewind()?;
        let mut bytes = vec![0; len];
        file.read_exact(&mut bytes)?;
        for (index, piece) in bytes.chunks(self.piece_size as usize).enumerate() {
            if !self.matches(index as u32, piece) {
                return Err(invalid("seed piece checksum mismatch"));
            }
        }
        Ok(self.complete(bytes))
    }

    fn complete(&self, bytes: Vec<u8>) -> Verified<'a> {
        Verified {
            meta: *self,
            bytes,
            have: vec![true; self.hashes.len()],
        }
    }

    /// Download into a new, empty, readable and writable file. On error the
    /// caller owns the incomplete file. Only a successful result can seed.
    pub fn download(&self, seed: SocketAddr, file: &mut File) -> io::Result<Verified<'a>> {
        let len = self.snapshot_len()?;
        let stat = file.metadata()?;
        if !stat.is_file() || stat.len() != 0 {
            return Err(io::Error::new(
                ErrorKind::InvalidInput,
                "expected an empty file",
            ));
        }
        let mut peer = Connection::connect(seed, self)?;
        peer.interested()?;
        let mut bytes = vec![0; len];
        let mut frame = vec![0; FRAME_CAPACITY];
        let mut offset = 0;
        for index in 0..self.hashes.len() as u32 {
            let end = offset + self.piece_len(index)? as usize;
            self.fetch_piece(&mut peer, index, file, &mut bytes[offset..end], &mut frame)?;
            // The sender may already have left after the last block. Its
            // disconnect cannot invalidate a complete, verified local copy.
            let announcement = peer.announce(index);
            if end < bytes.len() {
                announcement?;
            }
            offset = end;
        }
        Ok(self.complete(bytes))
    }

    fn fetch_piece(
        &self,
        peer: &mut Connection,
        index: u32,
        file: &mut File,
        snapshot: &mut [u8],
        frame: &mut [u8],
    ) -> io::Result<()> {
        let len = snapshot.len() as u32;
        let mut piece = Piece::new(1, index, len, len).map_err(|_| invalid("invalid piece"))?;
        let mut pending = Vec::<Request>::with_capacity(WINDOW);
        let mut requested_end = 0;
        loop {
            while peer.can_request(index) && pending.len() < WINDOW {
                // This one-peer experiment aborts the whole run on timeout.
                let Some(req) = piece.request(PEER, codec::TRANSFER_LIMIT.as_millis() as u64)
                else {
                    break;
                };
                let b = req.block;
                peer.request(b)?;
                requested_end = requested_end.max(b.begin + b.len);
                pending.push(req);
            }
            match peer.receive(self, frame)? {
                Event::Choke => {
                    piece.disconnect(PEER);
                    pending.clear();
                }
                Event::Block(b, data) => {
                    let Some(slot) = pending.iter().position(|req| req.block == b) else {
                        // Late replies to a previous piece or a pre-choke
                        // request must not be written or counted twice.
                        let end = self.piece_len(b.index)?;
                        if b.begin.is_multiple_of(BLOCK_SIZE)
                            && b.len == BLOCK_SIZE.min(end - b.begin)
                            && (b.index < index
                                || (b.index == index && b.begin + b.len <= requested_end))
                        {
                            continue;
                        }
                        return Err(invalid("unsolicited piece block"));
                    };
                    let req = pending.swap_remove(slot);
                    if !piece.receive(req, b) {
                        return Err(invalid("stale block reservation"));
                    }
                    file.seek(SeekFrom::Start(self.offset(b)))
                        .and_then(|_| file.write_all(data))
                        .inspect_err(|_| {
                            piece.write_failed(req);
                        })?;
                    if let Some(check) = piece.written(req) {
                        file.seek(SeekFrom::Start(self.piece_offset(index)))
                            .and_then(|_| file.read_exact(snapshot))
                            .inspect_err(|_| {
                                piece.check_failed(check);
                            })?;
                        if !piece.checked(check, self.matches(index, snapshot))
                            || !piece.verified()
                            || piece.progress() != len
                        {
                            return Err(invalid("downloaded piece checksum mismatch"));
                        }
                        return Ok(());
                    }
                }
                Event::Request(_) => return Err(invalid("request from a choked peer")),
                Event::Closed => {
                    return Err(io::Error::new(
                        ErrorKind::UnexpectedEof,
                        "seed disconnected",
                    ));
                }
                _ => {}
            }
        }
    }
}

/// Incoming peer activity after protocol validation and socket I/O.
#[derive(Clone, Copy, Debug, Eq, PartialEq)]
pub enum UploadEvent {
    /// Both sides completed the BitTorrent handshake.
    Connected,
    /// The complete block frame was written. Count payload bytes only.
    Sent(u32),
}

impl Verified<'_> {
    pub fn has_piece(&self, index: u32) -> bool {
        self.have.get(index as usize).copied().unwrap_or(false)
    }

    /// Answer requests from a single accepted loopback connection until
    /// disinterest or disconnect. Returns payload bytes sent, including repeats.
    pub fn serve_one(&self, stream: TcpStream) -> io::Result<u64> {
        self.serve_one_paced(stream, |_| Ok(()))
    }

    /// Like `serve_one`, but ask for an upload slot before sending each
    /// validated block. The callback receives the payload length, may share
    /// a budget across connections, and must return within the peer timeout.
    pub fn serve_one_paced(
        &self,
        stream: TcpStream,
        mut reserve: impl FnMut(u32) -> io::Result<()>,
    ) -> io::Result<u64> {
        let peer = Connection::accept(
            stream,
            &self.meta,
            codec::TRANSFER_LIMIT,
            Scope::Loopback,
            None,
            None,
        )?;
        self.meta.serve(
            peer,
            Availability::Fixed(&self.have),
            |_| {},
            |peer, b| {
                // Only bounded snapshots can reach this path.
                let start = self.meta.offset(b) as usize;
                let block = &self.bytes[start..start + b.len as usize];
                reserve(b.len)?;
                peer.send_block(b, block)
            },
        )
    }
}

impl V1<'_> {
    // Only accepted connections reach this loop. Both serving modes enforce
    // the same choke and range rules before dispatching to a data source.
    fn serve(
        &self,
        mut peer: Connection,
        availability: Availability<'_>,
        mut observe: impl FnMut(UploadEvent),
        mut send: impl FnMut(&mut Connection, Block) -> io::Result<()>,
    ) -> io::Result<u64> {
        observe(UploadEvent::Connected);
        let mut advertised = availability.start(self.hashes.len())?;
        // A peer can send NOT_INTERESTED based on the old bitfield just
        // as our last HAVE is leaving the socket. Keep accepting renewed
        // interest even once the publication log is exhausted.
        let joined_while_downloading = advertised.live();
        peer.advertise(&advertised.have)?;
        let mut frame = vec![0; FRAME_CAPACITY];
        let mut sent = 0;
        let mut interested = false;
        let mut unchoked = false;
        loop {
            match peer.receive_with_idle(self, &mut frame, |p| advertised.update(p))? {
                Event::Interested => {
                    interested = true;
                    if !unchoked {
                        peer.unchoke()?;
                        unchoked = true;
                    }
                }
                Event::Request(b) if interested && unchoked => {
                    if !advertised.have[b.index as usize] {
                        return Err(invalid("request for an unavailable piece"));
                    }
                    send(&mut peer, b)?;
                    observe(UploadEvent::Sent(b.len));
                    sent += u64::from(b.len);
                }
                Event::Request(_) => return Err(invalid("request before unchoke")),
                // A downloader waiting for a useful HAVE can change its
                // mind. Disinterest does not revoke the existing unchoke.
                Event::NotInterested if joined_while_downloading => interested = false,
                Event::NotInterested | Event::Closed => return Ok(sent),
                Event::Block(..) => return Err(invalid("unsolicited data from downloader")),
                _ => {}
            }
        }
    }
}
