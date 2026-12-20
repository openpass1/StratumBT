//! Base BEP 3 framing. No extension bits are advertised. Both the idle timeout
//! and the total transfer deadline apply even to partially received frames.

use std::{
    io::{self, ErrorKind, Read, Write},
    net::{SocketAddr, TcpStream},
    time::{Duration, Instant},
};

use ring::rand::{SecureRandom, SystemRandom};

use super::{BLOCK_SIZE, Block, V1, invalid};

const HEADER: &[u8] = b"\x13BitTorrent protocol";
const IDLE: Duration = Duration::from_secs(10);
pub(super) const TRANSFER_LIMIT: Duration = Duration::from_secs(60);
pub(super) const FRAME_CAPACITY: usize = BLOCK_SIZE as usize + 9;

pub(super) enum Event<'a> {
    Control,
    Choke,
    Interested,
    NotInterested,
    Request(Block),
    Block(Block, &'a [u8]),
    Closed,
}

pub(super) struct Connection {
    socket: TcpStream,
    deadline: Instant,
    first: bool,
    choked: bool,
    have: Vec<bool>,
}

fn local(addr: SocketAddr) -> io::Result<()> {
    if !addr.ip().is_loopback() {
        return Err(io::Error::new(
            ErrorKind::PermissionDenied,
            "lab accepts loopback only",
        ));
    }
    Ok(())
}

impl Connection {
    pub(super) fn connect(addr: SocketAddr, meta: &V1<'_>) -> io::Result<Self> {
        local(addr)?;
        Self::open(TcpStream::connect_timeout(&addr, IDLE)?, meta, true)
    }

    pub(super) fn accept(stream: TcpStream, meta: &V1<'_>) -> io::Result<Self> {
        Self::open(stream, meta, false)
    }

    fn open(socket: TcpStream, meta: &V1<'_>, outgoing: bool) -> io::Result<Self> {
        local(socket.local_addr()?)?;
        local(socket.peer_addr()?)?;
        socket.set_nodelay(true)?;
        let mut peer = Self {
            socket,
            deadline: Instant::now() + TRANSFER_LIMIT,
            first: true,
            choked: true,
            have: vec![false; meta.hashes.len()],
        };
        let mut hello = [0; 68];
        hello[..20].copy_from_slice(HEADER);
        hello[28..48].copy_from_slice(&meta.info_hash);
        hello[48..56].copy_from_slice(b"-SH0001-");
        SystemRandom::new()
            .fill(&mut hello[56..])
            .map_err(|_| io::Error::other("peer ID generation failed"))?;
        if outgoing {
            peer.write_all(&hello)?;
        }
        let mut remote = [0; 68];
        peer.read_exact(&mut remote)?;
        if &remote[..20] != HEADER
            || remote[28..48] != meta.info_hash
            || remote[48..] == hello[48..]
        {
            return Err(invalid("unexpected BitTorrent handshake"));
        }
        if !outgoing {
            peer.write_all(&hello)?;
        }
        Ok(peer)
    }

    fn send(&mut self, id: u8, fields: &[u32], payload: &[u8]) -> io::Result<()> {
        let size = 1 + 4 * fields.len() + payload.len();
        let mut frame = Vec::with_capacity(4 + size);
        frame.extend_from_slice(&(size as u32).to_be_bytes());
        frame.push(id);
        for field in fields {
            frame.extend_from_slice(&field.to_be_bytes());
        }
        frame.extend_from_slice(payload);
        self.write_all(&frame)
    }

    pub(super) fn interested(&mut self) -> io::Result<()> {
        self.send(2, &[], &[])
    }

    pub(super) fn request(&mut self, b: Block) -> io::Result<()> {
        self.send(6, &[b.index, b.begin, b.len], &[])
    }

    pub(super) fn announce(&mut self, index: u32) -> io::Result<()> {
        self.send(4, &[index], &[])
    }

    pub(super) fn advertise_seed(&mut self) -> io::Result<()> {
        let pieces = self.have.len();
        let mut bitfield = vec![u8::MAX; pieces.div_ceil(8)];
        if !pieces.is_multiple_of(8) {
            bitfield[pieces / 8] <<= 8 - pieces % 8;
        }
        self.send(5, &[], &bitfield)
    }

    pub(super) fn unchoke(&mut self) -> io::Result<()> {
        self.send(1, &[], &[])
    }

    pub(super) fn send_block(&mut self, b: Block, bytes: &[u8]) -> io::Result<()> {
        self.send(7, &[b.index, b.begin], bytes)
    }

    pub(super) fn can_request(&self, index: u32) -> bool {
        !self.choked && self.have[index as usize]
    }

    pub(super) fn receive<'a>(
        &mut self,
        meta: &V1<'_>,
        buffer: &'a mut [u8],
    ) -> io::Result<Event<'a>> {
        let Some(len) = self.frame_len()? else {
            return Ok(Event::Closed);
        };
        if len == 0 {
            return Ok(Event::Control);
        }
        let frame = buffer
            .get_mut(..len)
            .ok_or_else(|| invalid("oversized message"))?;
        self.read_exact(frame)?;
        let first = std::mem::take(&mut self.first);
        match &*frame {
            [0] => {
                self.choked = true;
                Ok(Event::Choke)
            }
            [1] => {
                self.choked = false;
                Ok(Event::Control)
            }
            [2] => Ok(Event::Interested),
            [3] => Ok(Event::NotInterested),
            [4, index @ ..] if index.len() == 4 => {
                let i = number(index);
                meta.piece_len(i)?;
                self.have[i as usize] = true;
                Ok(Event::Control)
            }
            [5, bits @ ..] if first => {
                let count = self.have.len();
                if bits.len() != count.div_ceil(8)
                    || (!count.is_multiple_of(8) && bits[count / 8] << (count % 8) != 0)
                {
                    return Err(invalid("invalid bitfield length or spare bits"));
                }
                for (i, flag) in self.have.iter_mut().enumerate() {
                    *flag = bits[i / 8] & (0x80 >> (i % 8)) != 0;
                }
                Ok(Event::Control)
            }
            [id @ (6 | 8), body @ ..] if body.len() == 12 => {
                let b = range(meta, body, number(&body[8..]))?;
                // No upload queue. A cancellation can only arrive after send.
                if *id == 6 {
                    Ok(Event::Request(b))
                } else {
                    Ok(Event::Control)
                }
            }
            [7, body @ ..] if body.len() > 8 => {
                let bytes = &body[8..];
                let b = range(meta, body, bytes.len() as u32)?;
                Ok(Event::Block(b, bytes))
            }
            _ => Err(invalid("unsupported or malformed message")),
        }
    }

    // EOF between complete messages is a normal end for the serving side.
    // EOF inside a prefix or payload must propagate as UnexpectedEof.
    fn frame_len(&mut self) -> io::Result<Option<usize>> {
        let mut header = [0; 4];
        loop {
            match self.read(&mut header) {
                Ok(0) => return Ok(None),
                Ok(n) => {
                    self.read_exact(&mut header[n..])?;
                    return Ok(Some(u32::from_be_bytes(header) as usize));
                }
                Err(e) if e.kind() == ErrorKind::Interrupted => continue,
                Err(e) => return Err(e),
            }
        }
    }

    fn remaining(&self) -> io::Result<Duration> {
        let left = self.deadline.saturating_duration_since(Instant::now());
        if left.is_zero() {
            return Err(io::Error::new(
                ErrorKind::TimedOut,
                "transfer deadline expired",
            ));
        }
        Ok(IDLE.min(left))
    }
}

impl Read for Connection {
    fn read(&mut self, buf: &mut [u8]) -> io::Result<usize> {
        self.socket.set_read_timeout(Some(self.remaining()?))?;
        self.socket.read(buf)
    }
}

impl Write for Connection {
    fn write(&mut self, buf: &[u8]) -> io::Result<usize> {
        self.socket.set_write_timeout(Some(self.remaining()?))?;
        self.socket.write(buf)
    }

    fn flush(&mut self) -> io::Result<()> {
        self.socket.flush()
    }
}

// Each caller has matched the exact length of this integer in the frame.
fn number(bytes: &[u8]) -> u32 {
    u32::from_be_bytes(bytes.try_into().expect("four-byte field"))
}

fn range(meta: &V1<'_>, body: &[u8], len: u32) -> io::Result<Block> {
    let index = number(&body[..4]);
    let begin = number(&body[4..8]);
    let piece = meta.piece_len(index)?;
    if !(1..=BLOCK_SIZE).contains(&len) || begin >= piece || len > piece - begin {
        return Err(invalid("block crosses piece boundary"));
    }
    Ok(Block { index, begin, len })
}
