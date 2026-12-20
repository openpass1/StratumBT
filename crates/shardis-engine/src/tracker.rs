//! One-shot tracker announces for an isolated BitTorrent v1 lab.
//! A tracker must be an explicit loopback IP. No DNS, proxies or redirects.

use std::{
    io,
    net::{IpAddr, SocketAddr},
    time::Duration,
};

use ring::rand::{SecureRandom, SystemRandom};
use url::{Host, Url};

#[derive(Clone, Copy, PartialEq, Eq, Debug)]
pub enum Event {
    None,
    Completed,
    Started,
    Stopped,
}

/// Keep one peer ID and key across all announces in the same session.
#[derive(Clone)]
pub struct Announce {
    pub info_hash: [u8; 20],
    pub peer_id: [u8; 20],
    pub port: u16,
    pub uploaded: u64,
    pub downloaded: u64,
    pub left: u64,
    pub event: Event,
    pub key: u32,
    pub num_want: u16,
}

impl Announce {
    pub fn new(info_hash: [u8; 20], port: u16, left: u64) -> io::Result<Self> {
        if port == 0 {
            return Err(bad_input("missing listening port"));
        }
        let mut random = [0; 16];
        SystemRandom::new()
            .fill(&mut random)
            .map_err(|_| io::Error::other("could not initialize tracker session"))?;
        let mut peer_id = [0; 20];
        peer_id[..8].copy_from_slice(b"-SH0001-");
        peer_id[8..].copy_from_slice(&random[..12]);
        Ok(Self {
            info_hash,
            peer_id,
            port,
            uploaded: 0,
            downloaded: 0,
            left,
            event: Event::Started,
            key: u32::from_be_bytes(random[12..].try_into().unwrap()),
            num_want: 32,
        })
    }
}

/// All addresses are checked again before the peer handshake.
#[derive(Clone, Debug)]
pub struct Reply {
    pub interval: Duration,
    pub complete: Option<u32>,
    pub incomplete: Option<u32>,
    pub peers: Vec<SocketAddr>,
}

fn bad_input(msg: &'static str) -> io::Error {
    io::Error::new(io::ErrorKind::InvalidInput, msg)
}

fn address(url: &Url) -> io::Result<SocketAddr> {
    let ip = match url.host() {
        Some(Host::Ipv4(addr)) => IpAddr::V4(addr),
        Some(Host::Ipv6(addr)) => IpAddr::V6(addr),
        // URL treats IPv4 as an opaque host for non-special schemes.
        Some(Host::Domain(host)) if url.scheme() == "udp" => host
            .parse()
            .map_err(|_| bad_input("expected numeric UDP tracker address"))?,
        _ => return Err(bad_input("expected numeric tracker address")),
    };
    if !ip.is_loopback() {
        return Err(io::Error::new(
            io::ErrorKind::PermissionDenied,
            "lab tracker must be on loopback",
        ));
    }
    let port = url
        .port_or_known_default()
        .filter(|p| *p > 0)
        .ok_or_else(|| bad_input("invalid tracker port"))?;
    Ok(SocketAddr::new(ip, port))
}

pub(crate) fn valid_escapes(text: &str) -> bool {
    let bytes = text.as_bytes();
    bytes.iter().enumerate().all(|(i, &b)| {
        b != b'%'
            || bytes
                .get(i + 1..i + 3)
                .is_some_and(|pair| pair.iter().all(u8::is_ascii_hexdigit))
    })
}

/// Reject ambiguous announce parameters before any request. Errors and
/// formatting never include the URL, which may contain tracker credentials.
pub fn validate(url: &Url) -> io::Result<()> {
    if !matches!(url.scheme(), "http" | "https" | "udp")
        || url.as_str().len() > 2048
        || !url.username().is_empty()
        || url.password().is_some()
        || url.fragment().is_some()
        || !valid_escapes(url.as_str())
    {
        return Err(bad_input("invalid tracker endpoint"));
    }
    address(url)?;
    const RESERVED: &[&str] = &[
        "info_hash",
        "peer_id",
        "port",
        "uploaded",
        "downloaded",
        "left",
        "compact",
        "numwant",
        "key",
        "event",
        "ip",
        "ipv4",
        "ipv6",
        "trackerid",
        "no_peer_id",
        "supportcrypto",
        "requirecrypto",
        "corrupt",
        "redundant",
    ];
    for (key, _) in url.query_pairs() {
        if key.is_empty()
            || !key
                .bytes()
                .all(|c| c.is_ascii_alphanumeric() || matches!(c, b'-' | b'_' | b'.'))
            || RESERVED.iter().any(|name| key.eq_ignore_ascii_case(name))
        {
            return Err(bad_input("invalid or duplicate tracker parameter"));
        }
    }
    Ok(())
}

mod http;
mod udp;

fn invalid(msg: &'static str) -> io::Error {
    io::Error::new(io::ErrorKind::InvalidData, msg)
}

fn compact(data: &[u8], v6: bool) -> io::Result<Vec<SocketAddr>> {
    let size = if v6 { 18 } else { 6 };
    if !data.len().is_multiple_of(size) || data.len() / size > 2048 {
        return Err(invalid("invalid compact address list"));
    }
    Ok(data
        .chunks_exact(size)
        .map(|p| {
            let ip = if v6 {
                IpAddr::from(<[u8; 16]>::try_from(&p[..16]).unwrap())
            } else {
                IpAddr::from(<[u8; 4]>::try_from(&p[..4]).unwrap())
            };
            SocketAddr::new(ip, u16::from_be_bytes([p[size - 2], p[size - 1]]))
        })
        .collect())
}

/// Perform one blocking announce with a deadline. Use from a worker thread.
/// A tracker cannot direct the lab to remote addresses, even over IPv6.
pub fn announce(url: &Url, request: &Announce, timeout: Duration) -> io::Result<Reply> {
    validate(url)?;
    if request.port == 0
        || request.num_want > 200
        || timeout.is_zero()
        || timeout > Duration::from_secs(120)
    {
        return Err(bad_input("invalid announce parameters"));
    }
    let mut reply = match url.scheme() {
        "udp" => udp::announce(url, request, timeout)?,
        _ => http::announce(url, request, timeout)?,
    };
    let mut seen = std::collections::HashSet::new();
    reply
        .peers
        .retain(|p| p.ip().is_loopback() && p.port() != 0 && seen.insert(*p));
    reply.peers.truncate(usize::from(request.num_want));
    Ok(reply)
}

#[cfg(test)]
mod tests {
    use super::*;
    #[test]
    fn preflight_never_allows_an_override_or_a_nonlocal_endpoint() {
        for raw in [
            "https://127.0.0.1/a?%69nfo_hash=secret",
            "http://127.0.0.1/b?peer_id=secret",
            "http://127.0.0.1/?IP=secret",
            "udp://[::1]:123/?Event=secret",
            "http://user:secret@127.0.0.1/",
            "https://127.0.0.1:0/",
            "https://localhost/",
            "https://example.org/",
            "udp://127.0.0.1/announce",
            "http://192.0.2.1:9999/announce",
            "http://[::ffff:127.0.0.1]/",
            "file:///tmp/secret",
            "http://127.0.0.1/?token=secret#frag",
            "http://127.0.0.1/%ff%2",
        ] {
            let error = validate(&Url::parse(raw).unwrap()).unwrap_err();
            assert!(!format!("{error:?}").contains("secret"));
        }
        for raw in [
            "https://[::1]/announce?token=secret",
            "udp://127.0.0.1:1024/announce",
            "http://127.0.0.1/",
        ] {
            validate(&Url::parse(raw).unwrap()).unwrap();
        }
    }
}
