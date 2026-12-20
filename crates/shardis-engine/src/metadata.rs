//! Standalone BEP 10 / BEP 9 sessions. No file paths or swarm state cross
//! this boundary. The caller parses the hash-verified info dictionary.

mod seed;
pub use seed::serve_one;

use std::{
    io::{self, ErrorKind, Read, Write},
    net::{SocketAddr, TcpStream},
    sync::atomic::{AtomicBool, Ordering},
    time::{Duration, Instant},
};

use ring::digest::{SHA1_FOR_LEGACY_USE_ONLY, digest};

use crate::{
    bencode::{MAX_BYTES, Value, parse, prefix},
    network::{Scope, cancel},
};

const BLOCK: usize = 16 * 1024;
const MAX_FRAME: usize = 64 * 1024;
const MAX_MESSAGES: usize = 2048;
const EXTENDED: u8 = 20;
const LOCAL_ID: u8 = 1;
const HEADER: &[u8] = b"\x13BitTorrent protocol";

fn invalid(message: &'static str) -> io::Error {
    io::Error::new(ErrorKind::InvalidData, message)
}

fn remaining(deadline: Instant) -> io::Result<Duration> {
    deadline
        .checked_duration_since(Instant::now())
        .filter(|left| !left.is_zero())
        .ok_or_else(|| ErrorKind::TimedOut.into())
}

struct Peer<'a> {
    socket: TcpStream,
    deadline: Instant,
    stop: Option<&'a AtomicBool>,
}

impl Read for Peer<'_> {
    fn read(&mut self, data: &mut [u8]) -> io::Result<usize> {
        self.poll(|socket, left| {
            socket.set_read_timeout(Some(left))?;
            socket.read(data)
        })
    }
}

impl Write for Peer<'_> {
    fn write(&mut self, data: &[u8]) -> io::Result<usize> {
        self.poll(|socket, left| {
            socket.set_write_timeout(Some(left))?;
            socket.write(data)
        })
    }

    fn flush(&mut self) -> io::Result<()> {
        self.socket.flush()
    }
}

impl<'a> Peer<'a> {
    // read_exact and write_all retry Interrupted. Return ConnectionAborted
    // inside these adapters and map the stop flag at the fetch boundary.
    fn poll<T>(
        &mut self,
        mut io: impl FnMut(&mut TcpStream, Duration) -> io::Result<T>,
    ) -> io::Result<T> {
        loop {
            let mut left = remaining(self.deadline)?;
            if let Some(stop) = self.stop {
                if stop.load(Ordering::Acquire) {
                    return Err(ErrorKind::ConnectionAborted.into());
                }
                left = left.min(cancel::POLL);
            }
            match io(&mut self.socket, left) {
                Err(e) if matches!(e.kind(), ErrorKind::TimedOut | ErrorKind::WouldBlock) => {}
                result => return result,
            }
        }
    }

    fn new(
        scope: Scope,
        socket: TcpStream,
        deadline: Instant,
        stop: Option<&'a AtomicBool>,
    ) -> io::Result<Self> {
        if scope == Scope::Loopback {
            scope.check(socket.local_addr()?)?;
        }
        scope.check(socket.peer_addr()?)?;
        socket.set_nonblocking(false)?;
        socket.set_nodelay(true)?;
        Ok(Self {
            socket,
            deadline,
            stop,
        })
    }

    fn handshake(
        &mut self,
        hash: [u8; 20],
        peer_id: [u8; 20],
        serving: Option<usize>,
    ) -> io::Result<()> {
        let mut hello = [0; 68];
        hello[..20].copy_from_slice(HEADER);
        hello[25] = 0x10; // BEP 10 extension protocol
        hello[28..48].copy_from_slice(&hash);
        hello[48..].copy_from_slice(&peer_id);
        if serving.is_none() {
            self.write_all(&hello)?;
        }
        let mut reply = [0; 68];
        self.read_exact(&mut reply)?;
        if &reply[..20] != HEADER || reply[28..48] != hash || reply[48..] == peer_id {
            return Err(invalid("unexpected metadata peer handshake"));
        }
        if reply[25] & 0x10 == 0 {
            return Err(ErrorKind::Unsupported.into());
        }
        let size = if let Some(size) = serving {
            self.write_all(&hello)?;
            format!("13:metadata_sizei{size}e")
        } else {
            String::new()
        };
        self.send(0, format!("d1:md11:ut_metadatai{LOCAL_ID}ee{size}e"))
    }

    fn send(&mut self, id: u8, message: String) -> io::Result<()> {
        self.send_data(id, &message, &[])
    }

    fn send_data(&mut self, id: u8, message: &str, data: &[u8]) -> io::Result<()> {
        let size = 2 + message.len() + data.len();
        let mut frame = Vec::with_capacity(4 + size);
        frame.extend_from_slice(&(size as u32).to_be_bytes());
        frame.extend_from_slice(&[EXTENDED, id]);
        frame.extend_from_slice(message.as_bytes());
        frame.extend_from_slice(data);
        self.write_all(&frame)
    }

    // EOF is clean only at a frame boundary. Never size a buffer from a peer.
    fn frame<'b>(&mut self, buffer: &'b mut [u8]) -> io::Result<Option<&'b [u8]>> {
        let mut prefix = [0; 4];
        match self.read_exact(&mut prefix[..1]) {
            Err(e) if e.kind() == ErrorKind::UnexpectedEof => return Ok(None),
            result => result?,
        }
        self.read_exact(&mut prefix[1..])?;
        let frame = buffer
            .get_mut(..u32::from_be_bytes(prefix) as usize)
            .ok_or_else(|| invalid("oversized extension frame"))?;
        self.read_exact(frame)?;
        if frame == [EXTENDED] {
            return Err(invalid("missing extension id"));
        }
        Ok(Some(frame))
    }
}

// BEP 10 updates are additive. A zero ID disables the extension.
fn remote_id(hello: &Value<'_>, previous: Option<u8>) -> io::Result<u8> {
    if !matches!(hello, Value::Dict(_)) {
        return Err(invalid("expected extension dictionary"));
    }
    let Some(value) = hello.get(b"m").and_then(|m| m.get(b"ut_metadata")) else {
        return previous.ok_or_else(|| ErrorKind::Unsupported.into());
    };
    match value.int().and_then(|n| u8::try_from(n).ok()) {
        Some(0) => Err(ErrorKind::Unsupported.into()),
        Some(id) => Ok(id),
        None => Err(invalid("invalid ut_metadata id")),
    }
}

fn integer(value: &Value<'_>, key: &[u8]) -> io::Result<i64> {
    value
        .get(key)
        .and_then(Value::int)
        .ok_or_else(|| invalid("invalid metadata integer"))
}

#[derive(Default)]
struct Transfer {
    remote_id: Option<u8>,
    size: Option<usize>,
    info: Vec<u8>,
}

impl Transfer {
    fn set_size(&mut self, value: i64) -> io::Result<usize> {
        let size = usize::try_from(value).map_err(|_| invalid("negative metadata size"))?;
        if !(1..=MAX_BYTES).contains(&size) || self.size.is_some_and(|old| old != size) {
            return Err(invalid("invalid or inconsistent metadata size"));
        }
        self.size = Some(size);
        Ok(size)
    }

    fn negotiate(&mut self, peer: &mut Peer, body: &[u8]) -> io::Result<()> {
        let hello = parse(body)?;
        let id = remote_id(&hello, self.remote_id)?;
        if hello.get(b"metadata_size").is_some() {
            self.set_size(integer(&hello, b"metadata_size")?)?;
        }
        if self.remote_id.replace(id).is_none() {
            // Some peers declare the size only in their first DATA header.
            peer.send(id, "d8:msg_typei0e5:piecei0ee".into())?;
        }
        Ok(())
    }

    fn message(&mut self, peer: &mut Peer, body: &[u8]) -> io::Result<bool> {
        let id = self
            .remote_id
            .ok_or_else(|| invalid("metadata before extension handshake"))?;
        let (header, used) = prefix(body)?;
        let kind = integer(&header, b"msg_type")?;
        if !(0..=2).contains(&kind) {
            return Ok(false); // BEP 9 reserves other types for future use.
        }
        let index = usize::try_from(integer(&header, b"piece")?)
            .map_err(|_| invalid("negative metadata piece"))?;
        if kind == 0 {
            // We cannot serve unverified metadata in this fetch-only session.
            peer.send(id, format!("d8:msg_typei2e5:piecei{index}ee"))?;
            return Ok(false);
        }
        if index != self.info.len() / BLOCK {
            return Err(invalid("unrequested metadata piece"));
        }
        if kind == 2 {
            return Err(io::Error::new(
                ErrorKind::NotFound,
                "metadata request rejected",
            ));
        }
        let size = self.set_size(integer(&header, b"total_size")?)?;
        let block = &body[used..];
        if block.len() != BLOCK.min(size - self.info.len()) {
            return Err(invalid("incorrect metadata block length"));
        }
        self.info.extend_from_slice(block);
        if self.info.len() == size {
            return Ok(true);
        }
        let next = index + 1;
        peer.send(id, format!("d8:msg_typei0e5:piecei{next}ee"))?;
        Ok(false)
    }
}

/// Retrieve the original v1 info bytes from one loopback peer. The timeout
/// covers the connection and every message. The dictionary may be at most
/// 2 MiB. Only one 16 KiB block is requested at a time.
pub fn fetch(
    peer: SocketAddr,
    hash: [u8; 20],
    peer_id: [u8; 20],
    timeout: Duration,
) -> io::Result<Vec<u8>> {
    fetch_in(Scope::Loopback, peer, hash, peer_id, timeout)
}

/// Fetch metadata from a pre-resolved numeric endpoint in the chosen scope.
/// A public client can have a private local address behind NAT.
pub fn fetch_in(
    scope: Scope,
    peer: SocketAddr,
    hash: [u8; 20],
    peer_id: [u8; 20],
    timeout: Duration,
) -> io::Result<Vec<u8>> {
    fetch_in_with_stop(scope, peer, hash, peer_id, timeout, &AtomicBool::new(false))
}

pub(crate) fn fetch_in_with_stop(
    scope: Scope,
    peer: SocketAddr,
    hash: [u8; 20],
    peer_id: [u8; 20],
    timeout: Duration,
    stop: &AtomicBool,
) -> io::Result<Vec<u8>> {
    cancel::check(stop)?;
    scope.check(peer)?;
    let deadline = Instant::now()
        .checked_add(timeout)
        .ok_or(ErrorKind::InvalidInput)?;
    let socket = cancel::run(stop, async {
        let connection = tokio::net::TcpStream::connect(peer);
        tokio::time::timeout(remaining(deadline)?, connection)
            .await
            .map_err(|_| ErrorKind::TimedOut)??
            .into_std()
    })?;
    if socket.peer_addr()? != peer {
        return Err(invalid("unexpected metadata endpoint"));
    }
    let peer = Peer::new(scope, socket, deadline, Some(stop))?;
    let result = receive(peer, hash, peer_id);
    cancel::check(stop)?;
    result
}

fn receive(mut peer: Peer<'_>, hash: [u8; 20], peer_id: [u8; 20]) -> io::Result<Vec<u8>> {
    peer.handshake(hash, peer_id, None)?;
    let mut transfer = Transfer::default();
    let mut buffer = vec![0; MAX_FRAME];
    // At most 128 DATA blocks. Allow unrelated messages, but also cap work
    // when an endpoint sends a stream of keepalives or unknown extensions.
    for _ in 0..MAX_MESSAGES {
        let frame = peer.frame(&mut buffer)?.ok_or(ErrorKind::UnexpectedEof)?;
        match frame {
            [EXTENDED, 0, body @ ..] => transfer.negotiate(&mut peer, body)?,
            [EXTENDED, LOCAL_ID, body @ ..] => {
                if !transfer.message(&mut peer, body)? {
                    continue;
                }
                if digest(&SHA1_FOR_LEGACY_USE_ONLY, &transfer.info).as_ref() != hash {
                    return Err(invalid("metadata info hash mismatch"));
                }
                remaining(peer.deadline)?;
                return Ok(transfer.info);
            }
            _ => {} // keepalive, bitfield, non-metadata or unknown extension
        }
    }
    Err(invalid("too many messages during metadata exchange"))
}
