//! BEP 9 v1 discovery. A magnet supplies a hash, never a trusted file name.
//! Only explicit trackers and x.pe hints are used before the private flag
//! is known. File creation and consent remain separate operations.

use std::{
    fmt, io,
    net::SocketAddr,
    sync::atomic::AtomicBool,
    time::{Duration, Instant},
};

use data_encoding::{BASE32_NOPAD, HEXLOWER_PERMISSIVE};
use percent_encoding::percent_decode_str;
use url::Url;

use crate::{
    metadata,
    metainfo::Info,
    network::{Scope, cancel},
    tracker::{self, Announce, Event},
};

const MAX_PEERS: usize = 32;
const MAX_TRACKERS: usize = 16;

#[derive(Clone)]
pub struct Magnet {
    scope: Scope,
    hash: [u8; 20],
    trackers: Vec<Url>,
    direct: Vec<(String, u16)>,
}

// Tracker URLs may contain private tokens. Keep them out of diagnostics.
impl fmt::Debug for Magnet {
    fn fmt(&self, out: &mut fmt::Formatter<'_>) -> fmt::Result {
        out.debug_struct("Magnet")
            .field("trackers", &self.trackers.len())
            .field("direct_peers", &self.direct.len())
            .finish_non_exhaustive()
    }
}

pub struct Resolved {
    pub info: Info,
    pub peers: Vec<SocketAddr>,
    /// Original authenticated bencoding. Re-encoding can change the v1 hash.
    pub raw_info: Vec<u8>,
    /// Validated URLs from the magnet, in order. May contain passkeys.
    pub trackers: Vec<Url>,
}

impl fmt::Debug for Resolved {
    fn fmt(&self, out: &mut fmt::Formatter<'_>) -> fmt::Result {
        out.debug_struct("Resolved")
            .field("peers", &self.peers.len())
            .field("trackers", &self.trackers.len())
            .field("info_bytes", &self.raw_info.len())
            .finish_non_exhaustive()
    }
}

fn invalid(message: &'static str) -> io::Error {
    io::Error::new(io::ErrorKind::InvalidInput, message)
}

fn parse_hash(xt: &str) -> io::Result<[u8; 20]> {
    if !xt
        .get(..9)
        .is_some_and(|s| s.eq_ignore_ascii_case("urn:btih:"))
    {
        return Err(invalid("only v1 btih topics are supported"));
    }
    let raw = &xt[9..];
    let bytes = match raw.len() {
        40 => HEXLOWER_PERMISSIVE.decode(raw.as_bytes()),
        32 => BASE32_NOPAD.decode(raw.to_ascii_uppercase().as_bytes()),
        _ => return Err(invalid("invalid btih length")),
    }
    .map_err(|_| invalid("invalid btih encoding"))?;
    bytes.try_into().map_err(|_| invalid("invalid btih"))
}

fn direct_hint(scope: Scope, value: &str) -> io::Result<(String, u16)> {
    if value.contains('%') {
        return Err(invalid("invalid peer endpoint"));
    }
    if let Ok(peer) = value.parse::<SocketAddr>() {
        scope.check(peer)?;
        return Ok((peer.ip().to_string(), peer.port()));
    }
    // IPv6 must have been accepted above in bracketed socket syntax.
    let (host, port) = value
        .rsplit_once(':')
        .filter(|(host, port)| {
            !host.contains([':', '[', ']']) && port.bytes().all(|b| b.is_ascii_digit())
        })
        .ok_or_else(|| invalid("invalid peer endpoint"))?;
    let port = port.parse().map_err(|_| invalid("invalid peer port"))?;
    scope.validate_host(host, port)?;
    Ok((host.to_ascii_lowercase(), port))
}

fn remaining(until: Instant) -> io::Result<Duration> {
    until
        .checked_duration_since(Instant::now())
        .filter(|d| !d.is_zero())
        .ok_or_else(|| io::Error::new(io::ErrorKind::TimedOut, "magnet discovery deadline expired"))
}

// A stalled first endpoint must not consume the entire discovery budget
// while another source is already known.
fn allowance(left: Duration, cap: u64, fallback: bool) -> Duration {
    let slice = if fallback { left / 2 } else { left };
    slice
        .min(Duration::from_secs(cap))
        .max(Duration::from_nanos(1))
}

fn add_peers(peers: &mut Vec<SocketAddr>, addresses: Vec<SocketAddr>) {
    for peer in addresses {
        if peers.len() == MAX_PEERS {
            break;
        }
        if !peers.contains(&peer) {
            peers.push(peer);
        }
    }
}

impl Magnet {
    /// Parse without network access. Accept hex or base32 btih, repeated
    /// trackers and optional x.pe endpoints. Ignore untrusted display hints.
    pub fn parse(input: &str) -> io::Result<Self> {
        Self::parse_in(Scope::Loopback, input)
    }

    /// Parse without DNS. The selected scope also applies to every peer
    /// and tracker contacted by subsequent calls to `resolve`.
    pub fn parse_in(scope: Scope, input: &str) -> io::Result<Self> {
        if input.len() > 32 * 1024
            || !input
                .get(..8)
                .is_some_and(|s| s.eq_ignore_ascii_case("magnet:?"))
            || input.contains('#')
            || input.chars().any(char::is_control)
            || !tracker::valid_escapes(input)
        {
            return Err(invalid("invalid magnet URI"));
        }
        let mut hash = None;
        let mut trackers = Vec::new();
        let mut direct = Vec::new();
        for field in input[8..].split('&').filter(|s| !s.is_empty()) {
            let (key, value) = field
                .split_once('=')
                .ok_or_else(|| invalid("invalid magnet parameter"))?;
            let decode = |s: &str| {
                percent_decode_str(s)
                    .decode_utf8()
                    .map(|s| s.into_owned())
                    .map_err(|_| invalid("invalid URI text"))
            };
            let key = decode(key)?.to_ascii_lowercase();
            if !matches!(key.as_str(), "xt" | "tr" | "x.pe") {
                continue;
            }
            let value = decode(value)?;
            if value.chars().any(char::is_control) || value.trim() != value {
                return Err(invalid("invalid magnet value"));
            }
            match key.as_str() {
                "xt" => {
                    let requested = parse_hash(&value)?;
                    if hash.replace(requested).is_some_and(|old| old != requested) {
                        return Err(invalid("ambiguous btih"));
                    }
                }
                "tr" => {
                    let url = Url::parse(&value).map_err(|_| invalid("invalid tracker URL"))?;
                    tracker::validate_in(scope, &url)?;
                    if !trackers.contains(&url) {
                        trackers.push(url);
                    }
                }
                "x.pe" => {
                    let peer = direct_hint(scope, &value)?;
                    if !direct.contains(&peer) {
                        direct.push(peer);
                    }
                }
                _ => unreachable!(),
            }
            if trackers.len() > MAX_TRACKERS || direct.len() > MAX_PEERS {
                return Err(invalid("too many magnet endpoints"));
            }
        }
        Ok(Self {
            scope,
            hash: hash.ok_or_else(|| invalid("missing btih"))?,
            trackers,
            direct,
        })
    }

    /// Metadata must be obtained without publicly exposing an unknown hash.
    pub fn has_sources(&self) -> bool {
        !self.direct.is_empty() || !self.trackers.is_empty()
    }

    pub fn info_hash(&self) -> [u8; 20] {
        self.hash
    }

    /// Blocking one-shot discovery, including a best-effort stopped event
    /// for each contacted tracker. Use the actual listening port. No files
    /// are opened. The same deadline covers tracker and metadata exchanges.
    pub fn resolve(&self, port: u16, timeout: Duration) -> io::Result<Resolved> {
        self.resolve_with_stop(port, timeout, &AtomicBool::new(false))
    }

    /// The caller sets `stop` to cancel discovery, including a stalled
    /// tracker or metadata handshake. A cancelled call returns Interrupted.
    pub fn resolve_with_stop(
        &self,
        port: u16,
        timeout: Duration,
        stop: &AtomicBool,
    ) -> io::Result<Resolved> {
        cancel::check(stop)?;
        if timeout.is_zero() || timeout > Duration::from_secs(120) {
            return Err(invalid("invalid discovery timeout"));
        }
        let deadline = Instant::now() + timeout;
        // A nonzero sentinel avoids announcing as a seed before we know
        // the size of the data. Discovery never sends a completed event.
        let mut request = Announce::new(self.hash, port, 1)?;
        let mut peers = Vec::new();
        let mut attempted = 0;
        let mut last_error = io::Error::new(
            io::ErrorKind::NotFound,
            match self.scope {
                Scope::Loopback => "no peers for magnet",
                Scope::Public => {
                    "no peers from tr or x.pe; DHT is disabled until verified metadata rules out a private torrent"
                }
            },
        );
        // Resolve each direct hostname once and retain only numeric sockets.
        // Leave most of the deadline available for trackers and BEP 9.
        let lookup_until = Instant::now() + timeout / 4;
        for (host, port) in &self.direct {
            cancel::check(stop)?;
            let budget = lookup_until.saturating_duration_since(Instant::now());
            if budget.is_zero() && host.parse::<std::net::IpAddr>().is_err() {
                continue;
            }
            match self.scope.resolve_with_stop(
                host,
                *port,
                budget.min(Duration::from_secs(2)),
                stop,
            ) {
                Ok(addresses) => add_peers(&mut peers, addresses),
                Err(e) => last_error = e,
            }
            if peers.len() == MAX_PEERS {
                break;
            }
        }
        let sources = std::iter::once(None).chain(self.trackers.iter().map(Some));
        for (number, tracker) in sources.enumerate() {
            cancel::check(stop)?;
            let more = number < self.trackers.len() && peers.len() < MAX_PEERS;
            if let Some(url) = tracker {
                let budget = allowance(remaining(deadline)?, 4, more);
                match tracker::announce_in_with_stop(self.scope, url, &request, budget, stop) {
                    Ok(reply) => add_peers(&mut peers, reply.peers),
                    Err(e) => {
                        last_error = e;
                        continue;
                    }
                }
            }
            let mut verified = None;
            while attempted < peers.len() {
                cancel::check(stop)?;
                let peer = peers[attempted];
                attempted += 1;
                let Ok(left) = remaining(deadline) else { break };
                let budget = allowance(left, 8, more || attempted < peers.len());
                match metadata::fetch_in_with_stop(
                    self.scope,
                    peer,
                    self.hash,
                    request.peer_id,
                    budget,
                    stop,
                ) {
                    Ok(raw) => {
                        verified = Some(raw);
                        break;
                    }
                    Err(e) => last_error = e,
                }
            }
            cancel::check(stop)?;
            if let Some(url) = tracker
                && let Ok(left) = remaining(deadline)
            {
                let mut stopped = request.clone();
                stopped.event = Event::Stopped;
                stopped.num_want = 0;
                let budget = if more && verified.is_none() {
                    left / 4
                } else {
                    left
                };
                let _ = tracker::announce_in_with_stop(
                    self.scope,
                    url,
                    &stopped,
                    budget.min(Duration::from_millis(500)),
                    stop,
                );
                cancel::check(stop)?;
            }
            if let Some(raw) = verified {
                // Once the hash matches, invalid content (e.g. private, v2,
                // or an unsafe path) must stop discovery across all trackers.
                let info = Info::parse(self.hash, &raw)?;
                cancel::check(stop)?;
                return Ok(Resolved {
                    info,
                    peers,
                    raw_info: raw,
                    trackers: self.trackers.clone(),
                });
            }
            if peers.len() == MAX_PEERS {
                break;
            }
            request.num_want = (MAX_PEERS - peers.len()) as u16;
        }
        cancel::check(stop)?;
        remaining(deadline)?;
        Err(last_error)
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use std::{
        io::{ErrorKind, Read, Write},
        net::{Ipv4Addr, TcpListener, UdpSocket},
        sync::atomic::Ordering,
        thread,
    };

    const LINK: &str = "magnet:?xt=urn:btih:0000000000000000000000000000000000000000";
    const TIMEOUT: Duration = Duration::from_secs(10);

    #[test]
    fn cancelled_magnet_never_starts_an_announce() -> io::Result<()> {
        let listener = TcpListener::bind((Ipv4Addr::LOCALHOST, 0))?;
        listener.set_nonblocking(true)?;
        let link = Magnet::parse(&format!(
            "{LINK}&tr=http://{}/announce",
            listener.local_addr()?
        ))?;
        let err = link
            .resolve_with_stop(6881, TIMEOUT, &AtomicBool::new(true))
            .unwrap_err();
        assert_eq!(err.kind(), ErrorKind::Interrupted);
        assert_eq!(listener.accept().unwrap_err().kind(), ErrorKind::WouldBlock);
        Ok(())
    }

    #[test]
    fn closing_a_magnet_interrupts_http_and_partial_peer_handshakes() -> io::Result<()> {
        for tracker in [true, false] {
            let listener = TcpListener::bind((Ipv4Addr::LOCALHOST, 0))?;
            listener.set_nonblocking(true)?;
            let address = listener.local_addr()?;
            let hint = if tracker {
                format!("tr=http://{address}/announce")
            } else {
                format!("x.pe={address}")
            };
            let link = Magnet::parse(&format!("{LINK}&{hint}"))?;
            let stop = AtomicBool::new(false);
            thread::scope(|scope| -> io::Result<()> {
                let worker = scope.spawn(|| link.resolve_with_stop(6881, TIMEOUT, &stop));
                let deadline = Instant::now() + Duration::from_secs(3);
                let mut stream = loop {
                    match listener.accept() {
                        Ok((socket, _)) => break socket,
                        Err(e)
                            if e.kind() == ErrorKind::WouldBlock && Instant::now() < deadline =>
                        {
                            thread::sleep(Duration::from_millis(2));
                        }
                        Err(e) => return Err(e),
                    }
                };
                stream.set_nonblocking(false)?;
                stream.set_read_timeout(Some(Duration::from_secs(3)))?;
                stream.read_exact(&mut [0; 4])?;
                // A partial reply keeps the worker inside the protocol read.
                stream.write_all(if tracker { b"HTTP" } else { b"\x13Bit" })?;
                let start = Instant::now();
                stop.store(true, Ordering::Release);
                assert_eq!(
                    worker.join().unwrap().unwrap_err().kind(),
                    ErrorKind::Interrupted
                );
                assert!(start.elapsed() < Duration::from_secs(1));
                Ok(())
            })?;
        }
        Ok(())
    }

    #[test]
    fn closing_a_magnet_interrupts_a_silent_udp_tracker() -> io::Result<()> {
        let socket = UdpSocket::bind((Ipv4Addr::LOCALHOST, 0))?;
        socket.set_read_timeout(Some(Duration::from_secs(3)))?;
        let link = Magnet::parse(&format!(
            "{LINK}&tr=udp://{}/announce",
            socket.local_addr()?
        ))?;
        let stop = AtomicBool::new(false);
        thread::scope(|scope| {
            let worker = scope.spawn(|| link.resolve_with_stop(6881, TIMEOUT, &stop));
            let (n, _) = socket.recv_from(&mut [0; 16])?;
            assert_eq!(n, 16);
            let start = Instant::now();
            stop.store(true, Ordering::Release);
            assert_eq!(
                worker.join().unwrap().unwrap_err().kind(),
                ErrorKind::Interrupted
            );
            assert!(start.elapsed() < Duration::from_secs(1));
            Ok(())
        })
    }
}
