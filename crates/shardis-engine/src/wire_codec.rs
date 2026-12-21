//! Base BEP 3 framing. Extension negotiation is opt-in. Both the idle timeout
//! and the total transfer deadline apply even to partially received frames.

use std::{
    io::{self, ErrorKind, Read, Write},
    net::{SocketAddr, TcpStream},
    sync::{
        Arc,
        atomic::{AtomicBool, Ordering},
    },
    time::{Duration, Instant},
};

use ring::rand::{SecureRandom, SystemRandom};

use super::{BLOCK_SIZE, Block, V1, invalid};
use crate::network::Scope;

const HEADER: &[u8] = b"\x13BitTorrent protocol";
pub(super) const IDLE: Duration = Duration::from_secs(10);
pub(super) const PUBLIC_IDLE: Duration = Duration::from_secs(180);
pub(super) const TRANSFER_LIMIT: Duration = Duration::from_secs(60);
pub(super) const FRAME_CAPACITY: usize = BLOCK_SIZE as usize + 9;
const POLL_INTERVAL: Duration = Duration::from_millis(100);

pub(super) enum Event<'a> {
    Control,
    Choke,
    Unchoke,
    Interested,
    NotInterested,
    Have(u32),
    Bitfield(Vec<bool>),
    Request(Block),
    Block(Block, &'a [u8]),
    Closed,
}

// Cancelling a blocking recv by shutting down a duplicate socket does not
// reliably wake an in-progress Winsock operation. In the desktop seeder use
// nonblocking I/O and check the signal even in an incomplete handshake.
struct Interruptible {
    stream: mio::net::TcpStream,
    poll: mio::Poll,
    events: mio::Events,
    interest: mio::Interest,
    stop: Arc<AtomicBool>,
}

impl Interruptible {
    fn new(socket: TcpStream, stop: Arc<AtomicBool>) -> io::Result<Self> {
        socket.set_nonblocking(true)?;
        let mut stream = mio::net::TcpStream::from_std(socket);
        let poll = mio::Poll::new()?;
        poll.registry()
            .register(&mut stream, mio::Token(0), mio::Interest::READABLE)?;
        Ok(Self {
            stream,
            poll,
            events: mio::Events::with_capacity(2),
            interest: mio::Interest::READABLE,
            stop,
        })
    }

    fn perform(
        &mut self,
        timeout: Duration,
        interest: mio::Interest,
        mut op: impl FnMut(&mut mio::net::TcpStream) -> io::Result<usize>,
    ) -> io::Result<usize> {
        let start = Instant::now();
        loop {
            // read_exact/write_all retry Interrupted, so use ConnectionAborted.
            if self.stop.load(Ordering::Acquire) {
                return Err(ErrorKind::ConnectionAborted.into());
            }
            let remaining = timeout.saturating_sub(start.elapsed());
            if remaining.is_zero() {
                return Err(ErrorKind::TimedOut.into());
            }
            match op(&mut self.stream) {
                Err(e) if e.kind() == ErrorKind::WouldBlock => {}
                other => return other,
            }
            // Windows rearms all registered interests on WouldBlock.
            // A writable socket must not wake a reader waiting for data.
            if self.interest != interest {
                self.poll
                    .registry()
                    .reregister(&mut self.stream, mio::Token(0), interest)?;
                self.interest = interest;
            }
            self.poll
                .poll(&mut self.events, Some(remaining.min(POLL_INTERVAL)))?;
        }
    }
}

enum Socket {
    Timed(TcpStream),
    Cancellable(Interruptible),
}

pub(super) struct Connection {
    socket: Socket,
    deadline: Instant,
    frame_idle: Duration,
    first: bool,
    choked: bool,
    have: Vec<bool>,
}

pub(super) fn endpoints(scope: Scope, local: SocketAddr, remote: SocketAddr) -> io::Result<()> {
    // An Internet connection behind NAT normally has a private local address.
    // In the lab both ends must be loopback, regardless of the listening bind.
    if scope == Scope::Loopback {
        scope.check(local)?;
    } else {
        let ip = local.ip().to_canonical();
        if ip.is_loopback() || ip.is_unspecified() || ip.is_multicast() || local.port() == 0 {
            return Err(ErrorKind::PermissionDenied.into());
        }
    }
    scope.check(remote)
}

#[test]
fn nat_allows_a_private_bind_but_never_a_private_public_peer() {
    let nat = ([192, 168, 1, 2], 50000).into();
    let peer = ([1, 1, 1, 1], 6881).into();
    let local = ([127, 0, 0, 1], 6881).into();
    assert!(endpoints(Scope::Public, nat, peer).is_ok());
    assert!(endpoints(Scope::Public, peer, nat).is_err());
    assert!(endpoints(Scope::Public, local, peer).is_err());
    assert!(endpoints(Scope::Loopback, nat, local).is_err());
    assert!(endpoints(Scope::Loopback, local, peer).is_err());
}

#[test]
fn live_ticks_preserve_partial_frames_and_never_renew_the_idle_limit() -> io::Result<()> {
    use std::{
        net::{Ipv4Addr, TcpListener},
        thread,
    };
    let meta = V1::new([2; 20], 3, BLOCK_SIZE, &[[0; 20]])?;
    let listener = TcpListener::bind((Ipv4Addr::LOCALHOST, 0))?;
    let mut client = TcpStream::connect_timeout(&listener.local_addr()?, IDLE)?;
    client.set_write_timeout(Some(IDLE))?;
    client.write_all(&Geometry::from(&meta).handshake(Some([3; 20]))?)?;
    client.write_all(&INTERESTED[..1])?;
    let mut peer = Connection::accept(
        listener.accept()?.0,
        &meta,
        IDLE,
        Scope::Loopback,
        Some([4; 20]),
        Some(Arc::default()),
    )?;
    let mut frame = [0; 1];
    thread::scope(|scope| {
        let rest = scope.spawn(|| {
            thread::sleep(POLL_INTERVAL * 2);
            client.write_all(&INTERESTED[1..])
        });
        assert!(matches!(
            peer.receive_with_idle(&meta, &mut frame, |_| Ok(true))?,
            Event::Interested
        ));
        rest.join().unwrap()
    })?;
    peer.frame_idle = POLL_INTERVAL * 2;
    let idle = peer.receive_with_idle(&meta, &mut frame, |p| {
        p.announce(0)?;
        Ok(true)
    });
    assert!(matches!(idle, Err(e) if e.kind() == ErrorKind::TimedOut));
    assert!(
        Instant::now() < peer.deadline,
        "wait continued until total timeout"
    );
    // A peer that sent only the prefix must not occupy a worker until
    // the (much later) session deadline.
    let deadline = peer.deadline;
    client.write_all(&INTERESTED[..4])?;
    let partial = peer.receive_with_idle(&meta, &mut frame, |_| Ok(true));
    assert!(matches!(partial, Err(e) if e.kind() == ErrorKind::TimedOut));
    assert_eq!(deadline, peer.deadline);
    assert!(Instant::now() < deadline);
    Ok(())
}

// Copy only the geometry needed to validate frames. No worker owns or borrows
// the list of hashes, which stays with the piece verifier.
#[derive(Clone, Copy)]
pub(super) struct Geometry {
    info_hash: [u8; 20],
    count: usize,
    piece_size: u32,
    last_size: u32,
}

impl From<&V1<'_>> for Geometry {
    fn from(meta: &V1<'_>) -> Self {
        Self {
            info_hash: meta.info_hash,
            count: meta.hashes.len(),
            piece_size: meta.piece_size,
            last_size: ((meta.length - 1) % u64::from(meta.piece_size) + 1) as u32,
        }
    }
}

impl Geometry {
    pub(super) fn handshake(&self, peer_id: Option<[u8; 20]>) -> io::Result<[u8; 68]> {
        let mut hello = [0; 68];
        hello[..20].copy_from_slice(HEADER);
        hello[28..48].copy_from_slice(&self.info_hash);
        if let Some(id) = peer_id {
            hello[48..].copy_from_slice(&id);
        } else {
            hello[48..56].copy_from_slice(b"-SH0001-");
            SystemRandom::new()
                .fill(&mut hello[56..])
                .map_err(|_| io::Error::other("peer ID generation failed"))?;
        }
        Ok(hello)
    }

    pub(super) fn validate_piece(&self, index: u32) -> io::Result<()> {
        if index as usize >= self.count {
            return Err(invalid("unknown piece index"));
        }
        Ok(())
    }

    pub(super) fn validate_block(&self, block: Block) -> io::Result<()> {
        self.validate_piece(block.index)?;
        let len = if block.index as usize + 1 == self.count {
            self.last_size
        } else {
            self.piece_size
        };
        if !(1..=BLOCK_SIZE).contains(&block.len)
            || block.begin >= len
            || block.len > len - block.begin
        {
            return Err(invalid("block crosses piece boundary"));
        }
        Ok(())
    }
}

pub(super) fn check_handshake(hello: &[u8; 68], remote: &[u8; 68]) -> io::Result<()> {
    if &remote[..20] != HEADER || remote[28..48] != hello[28..48] || remote[48..] == hello[48..] {
        return Err(invalid("unexpected BitTorrent handshake"));
    }
    Ok(())
}

fn frame(id: u8, fields: &[u32], payload: &[u8]) -> Vec<u8> {
    let size = 1 + 4 * fields.len() + payload.len();
    let mut frame = Vec::with_capacity(4 + size);
    frame.extend_from_slice(&(size as u32).to_be_bytes());
    frame.push(id);
    for field in fields {
        frame.extend_from_slice(&field.to_be_bytes());
    }
    frame.extend_from_slice(payload);
    frame
}

pub(super) const INTERESTED: &[u8] = &[0, 0, 0, 1, 2];

pub(super) fn extension(id: u8, payload: &[u8]) -> Vec<u8> {
    let mut frame = Vec::with_capacity(6 + payload.len());
    frame.extend_from_slice(&(payload.len() as u32 + 2).to_be_bytes());
    frame.extend_from_slice(&[20, id]);
    frame.extend_from_slice(payload);
    frame
}

pub(super) fn request(b: Block) -> Vec<u8> {
    frame(6, &[b.index, b.begin, b.len], &[])
}

pub(super) fn cancel(b: Block) -> Vec<u8> {
    frame(8, &[b.index, b.begin, b.len], &[])
}

pub(super) fn have(index: u32) -> Vec<u8> {
    let mut message = Vec::with_capacity(9);
    append_have(&mut message, index);
    message
}

pub(super) fn append_have(out: &mut Vec<u8>, index: u32) {
    out.extend_from_slice(&[0, 0, 0, 5, 4]);
    out.extend_from_slice(&index.to_be_bytes());
}

impl Connection {
    pub(super) fn connect(addr: SocketAddr, meta: &V1<'_>) -> io::Result<Self> {
        if !Scope::Loopback.allows(addr) {
            return Err(ErrorKind::PermissionDenied.into());
        }
        Self::open(
            TcpStream::connect_timeout(&addr, IDLE)?,
            meta,
            true,
            TRANSFER_LIMIT,
            Scope::Loopback,
            None,
            None,
        )
    }

    pub(super) fn accept(
        stream: TcpStream,
        meta: &V1<'_>,
        limit: Duration,
        scope: Scope,
        peer_id: Option<[u8; 20]>,
        stop: Option<Arc<AtomicBool>>,
    ) -> io::Result<Self> {
        Self::open(stream, meta, false, limit, scope, peer_id, stop)
    }

    fn open(
        socket: TcpStream,
        meta: &V1<'_>,
        outgoing: bool,
        limit: Duration,
        scope: Scope,
        peer_id: Option<[u8; 20]>,
        stop: Option<Arc<AtomicBool>>,
    ) -> io::Result<Self> {
        endpoints(scope, socket.local_addr()?, socket.peer_addr()?)?;
        socket.set_nodelay(true)?;
        let socket = match stop {
            None => Socket::Timed(socket),
            Some(stop) => Socket::Cancellable(Interruptible::new(socket, stop)?),
        };
        let mut peer = Self {
            socket,
            deadline: Instant::now()
                .checked_add(limit)
                .ok_or_else(|| invalid("invalid connection deadline"))?,
            frame_idle: if scope == Scope::Public {
                PUBLIC_IDLE
            } else {
                IDLE
            },
            first: true,
            choked: true,
            have: vec![false; meta.hashes.len()],
        };
        let hello = Geometry::from(meta).handshake(peer_id)?;
        if outgoing {
            peer.write_all(&hello)?;
        }
        let mut remote = [0; 68];
        peer.before(Instant::now() + IDLE, |p| p.read_exact(&mut remote))?;
        check_handshake(&hello, &remote)?;
        if !outgoing {
            peer.write_all(&hello)?;
        }
        Ok(peer)
    }

    pub(super) fn interested(&mut self) -> io::Result<()> {
        self.write_all(INTERESTED)
    }

    pub(super) fn request(&mut self, b: Block) -> io::Result<()> {
        self.write_all(&request(b))
    }

    pub(super) fn announce(&mut self, index: u32) -> io::Result<()> {
        self.write_all(&have(index))
    }

    pub(super) fn advertise(&mut self, have: &[bool]) -> io::Result<()> {
        if have.len() != self.have.len() {
            return Err(invalid("wrong number of pieces in local bitfield"));
        }
        let mut bitfield = vec![0; have.len().div_ceil(8)];
        for (index, present) in have.iter().enumerate() {
            if *present {
                bitfield[index / 8] |= 0x80 >> (index % 8);
            }
        }
        self.write_all(&frame(5, &[], &bitfield))
    }

    pub(super) fn unchoke(&mut self) -> io::Result<()> {
        self.write_all(&frame(1, &[], &[]))
    }

    pub(super) fn send_block(&mut self, b: Block, bytes: &[u8]) -> io::Result<()> {
        self.write_all(&frame(7, &[b.index, b.begin], bytes))
    }

    pub(super) fn can_request(&self, index: u32) -> bool {
        !self.choked && self.have[index as usize]
    }

    pub(super) fn receive<'a>(
        &mut self,
        meta: &V1<'_>,
        buffer: &'a mut [u8],
    ) -> io::Result<Event<'a>> {
        self.receive_with_idle(meta, buffer, |_| Ok(false))
    }

    // The callback sends pending announcements and returns true while
    // more pieces may become available, even without an incoming request.
    pub(super) fn receive_with_idle<'a>(
        &mut self,
        meta: &V1<'_>,
        buffer: &'a mut [u8],
        update: impl FnMut(&mut Self) -> io::Result<bool>,
    ) -> io::Result<Event<'a>> {
        let Some(len) = self.read_frame(buffer, update)? else {
            return Ok(Event::Closed);
        };
        let frame = &buffer[..len];
        let event = Geometry::from(meta).decode(&mut self.first, frame)?;
        match &event {
            Event::Choke => self.choked = true,
            Event::Unchoke => self.choked = false,
            Event::Have(i) => self.have[*i as usize] = true,
            Event::Bitfield(bits) => self.have.copy_from_slice(bits),
            _ => {}
        }
        Ok(event)
    }

    // EOF between complete messages is a normal end for the serving side.
    // EOF inside a prefix or payload must propagate as UnexpectedEof.
    fn read_frame(
        &mut self,
        buffer: &mut [u8],
        mut update: impl FnMut(&mut Self) -> io::Result<bool>,
    ) -> io::Result<Option<usize>> {
        let mut header = [0; 4];
        let until = self.deadline.min(Instant::now() + self.frame_idle);
        loop {
            if Instant::now() >= until {
                return Err(ErrorKind::TimedOut.into());
            }
            let polling = self.before(until, |peer| update(peer))?;
            // Neither idle ticks nor outgoing HAVE messages reset a deadline.
            let left = until.saturating_duration_since(Instant::now());
            if left.is_zero() {
                return Err(ErrorKind::TimedOut.into());
            }
            let wait = if polling {
                left.min(POLL_INTERVAL)
            } else {
                left
            };
            match self.read_with_idle(&mut header, wait) {
                Ok(0) => return Ok(None),
                Ok(n) => {
                    // One deadline for the rest of the prefix and payload.
                    // Neither a partial read nor a tick can renew it.
                    let end = Instant::now() + self.frame_idle.min(IDLE);
                    return self.before(end, |peer| {
                        peer.read_exact(&mut header[n..])?;
                        let len = u32::from_be_bytes(header) as usize;
                        peer.read_exact(frame_slice(buffer, len)?)?;
                        Ok(Some(len))
                    });
                }
                Err(e) if e.kind() == ErrorKind::Interrupted => continue,
                Err(e)
                    if polling
                        && matches!(e.kind(), ErrorKind::TimedOut | ErrorKind::WouldBlock) =>
                {
                    continue;
                }
                Err(e) => return Err(e),
            }
        }
    }

    fn before<T>(
        &mut self,
        end: Instant,
        operation: impl FnOnce(&mut Self) -> io::Result<T>,
    ) -> io::Result<T> {
        let session = self.deadline;
        self.deadline = session.min(end);
        let result = operation(self);
        self.deadline = session;
        result
    }

    fn read_with_idle(&mut self, buf: &mut [u8], idle: Duration) -> io::Result<usize> {
        let timeout = self.remaining(idle)?;
        match &mut self.socket {
            Socket::Timed(stream) => {
                stream.set_read_timeout(Some(timeout))?;
                stream.read(buf)
            }
            Socket::Cancellable(c) => c.perform(timeout, mio::Interest::READABLE, |s| s.read(buf)),
        }
    }

    fn remaining(&self, idle: Duration) -> io::Result<Duration> {
        let left = self.deadline.saturating_duration_since(Instant::now());
        if left.is_zero() {
            return Err(io::Error::new(
                ErrorKind::TimedOut,
                "transfer deadline expired",
            ));
        }
        Ok(idle.min(left))
    }
}

impl Read for Connection {
    fn read(&mut self, buf: &mut [u8]) -> io::Result<usize> {
        self.read_with_idle(buf, IDLE)
    }
}

impl Write for Connection {
    fn write(&mut self, buf: &[u8]) -> io::Result<usize> {
        let timeout = self.remaining(IDLE)?;
        match &mut self.socket {
            Socket::Timed(stream) => {
                stream.set_write_timeout(Some(timeout))?;
                stream.write(buf)
            }
            Socket::Cancellable(c) => c.perform(timeout, mio::Interest::WRITABLE, |s| s.write(buf)),
        }
    }

    fn flush(&mut self) -> io::Result<()> {
        match &mut self.socket {
            Socket::Timed(s) => s.flush(),
            Socket::Cancellable(c) => c.stream.flush(),
        }
    }
}

// Each caller has matched the exact length of this integer in the frame.
fn number(bytes: &[u8]) -> u32 {
    u32::from_be_bytes(bytes.try_into().expect("four-byte field"))
}

pub(super) fn frame_slice(buffer: &mut [u8], len: usize) -> io::Result<&mut [u8]> {
    buffer
        .get_mut(..len)
        .ok_or_else(|| invalid("oversized message"))
}

impl Geometry {
    fn range(&self, body: &[u8], len: u32) -> io::Result<Block> {
        let block = Block {
            index: number(&body[..4]),
            begin: number(&body[4..8]),
            len,
        };
        self.validate_block(block)?;
        Ok(block)
    }

    // Both blocking and Tokio connections decode only complete frames. A
    // keepalive doesn't consume the optional initial BITFIELD position.
    pub(super) fn decode<'a>(&self, first: &mut bool, frame: &'a [u8]) -> io::Result<Event<'a>> {
        if frame.is_empty() {
            return Ok(Event::Control);
        }
        let first = std::mem::take(first);
        match frame {
            [0] => Ok(Event::Choke),
            [1] => Ok(Event::Unchoke),
            [2] => Ok(Event::Interested),
            [3] => Ok(Event::NotInterested),
            [4, index @ ..] if index.len() == 4 => {
                let i = number(index);
                self.validate_piece(i)?;
                Ok(Event::Have(i))
            }
            [5, bits @ ..] if first => {
                let count = self.count;
                if bits.len() != count.div_ceil(8)
                    || (!count.is_multiple_of(8) && bits[count / 8] << (count % 8) != 0)
                {
                    return Err(invalid("invalid bitfield length or spare bits"));
                }
                let have = (0..count)
                    .map(|i| bits[i / 8] & (0x80 >> (i % 8)) != 0)
                    .collect();
                Ok(Event::Bitfield(have))
            }
            [id @ (6 | 8), body @ ..] if body.len() == 12 => {
                let b = self.range(body, number(&body[8..]))?;
                // No upload queue. A cancellation can only arrive after send.
                if *id == 6 {
                    Ok(Event::Request(b))
                } else {
                    Ok(Event::Control)
                }
            }
            [7, body @ ..] if body.len() > 8 => {
                let bytes = &body[8..];
                let b = self.range(body, bytes.len() as u32)?;
                Ok(Event::Block(b, bytes))
            }
            _ => Err(invalid("unsupported or malformed message")),
        }
    }
}
