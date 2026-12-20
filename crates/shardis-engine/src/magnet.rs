//! BEP 9 v1 discovery. A magnet supplies a hash, never a trusted file name.
//! Resolution only contacts the loopback trackers and peers explicitly
//! allowed by this lab. File creation and consent remain separate operations.

use std::{
    fmt, io,
    net::SocketAddr,
    time::{Duration, Instant},
};

use data_encoding::{BASE32_NOPAD, HEXLOWER_PERMISSIVE};
use percent_encoding::percent_decode_str;
use url::Url;

use crate::{
    metadata,
    metainfo::Info,
    tracker::{self, Announce, Event},
};

const MAX_PEERS: usize = 32;
const MAX_TRACKERS: usize = 16;

#[derive(Clone)]
pub struct Magnet {
    hash: [u8; 20],
    trackers: Vec<Url>,
    direct: Vec<SocketAddr>,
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

#[derive(Debug)]
pub struct Resolved {
    pub info: Info,
    pub peers: Vec<SocketAddr>,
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

impl Magnet {
    /// Parse without network access. Accept hex or base32 btih, repeated
    /// trackers and optional x.pe endpoints. Ignore untrusted display hints.
    pub fn parse(input: &str) -> io::Result<Self> {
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
                    tracker::validate(&url)?;
                    if !trackers.contains(&url) {
                        trackers.push(url);
                    }
                }
                "x.pe" => {
                    let peer: SocketAddr = value
                        .parse()
                        .map_err(|_| invalid("invalid peer endpoint"))?;
                    if !peer.ip().is_loopback() || peer.port() == 0 || value.contains('%') {
                        return Err(invalid("expected a local peer endpoint"));
                    }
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
            hash: hash.ok_or_else(|| invalid("missing btih"))?,
            trackers,
            direct,
        })
    }

    pub fn info_hash(&self) -> [u8; 20] {
        self.hash
    }

    /// Blocking one-shot discovery, including a best-effort stopped event
    /// for each contacted tracker. Use the actual listening port. No files
    /// are opened. The same deadline covers tracker and metadata exchanges.
    pub fn resolve(&self, port: u16, timeout: Duration) -> io::Result<Resolved> {
        if timeout.is_zero() || timeout > Duration::from_secs(120) {
            return Err(invalid("invalid discovery timeout"));
        }
        let deadline = Instant::now() + timeout;
        // A nonzero sentinel avoids announcing as a seed before we know
        // the size of the data. Discovery never sends a completed event.
        let mut request = Announce::new(self.hash, port, 1)?;
        let mut peers = self.direct.clone();
        let mut attempted = 0;
        let mut last_error = io::Error::new(io::ErrorKind::NotFound, "no peers for magnet");
        let sources = std::iter::once(None).chain(self.trackers.iter().map(Some));
        for (number, tracker) in sources.enumerate() {
            let more = number < self.trackers.len() && peers.len() < MAX_PEERS;
            if let Some(url) = tracker {
                let budget = allowance(remaining(deadline)?, 4, more);
                match tracker::announce(url, &request, budget) {
                    Ok(reply) => {
                        for peer in reply.peers {
                            if !peers.contains(&peer) && peers.len() < MAX_PEERS {
                                peers.push(peer);
                            }
                        }
                    }
                    Err(e) => {
                        last_error = e;
                        continue;
                    }
                }
            }
            let mut verified = None;
            while attempted < peers.len() {
                let peer = peers[attempted];
                attempted += 1;
                let Ok(left) = remaining(deadline) else { break };
                let budget = allowance(left, 8, more || attempted < peers.len());
                match metadata::fetch(peer, self.hash, request.peer_id, budget) {
                    Ok(raw) => {
                        verified = Some(raw);
                        break;
                    }
                    Err(e) => last_error = e,
                }
            }
            if let Some(url) = tracker
                && let Ok(left) = remaining(deadline)
            {
                let mut stop = request.clone();
                stop.event = Event::Stopped;
                stop.num_want = 0;
                let budget = if more && verified.is_none() {
                    left / 4
                } else {
                    left
                };
                let _ = tracker::announce(url, &stop, budget.min(Duration::from_millis(500)));
            }
            if let Some(raw) = verified {
                // Once the hash matches, invalid content (e.g. private, v2,
                // or an unsafe path) must stop discovery across all trackers.
                let info = Info::parse(self.hash, &raw)?;
                return Ok(Resolved { info, peers });
            }
            if peers.len() == MAX_PEERS {
                break;
            }
            request.num_want = (MAX_PEERS - peers.len()) as u16;
        }
        remaining(deadline)?;
        Err(last_error)
    }
}
