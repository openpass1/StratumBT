//! One-shot BitTorrent v1 tracker announces. Loopback is the default.
//! Public requests pin the filtered DNS result for the entire transaction.

use std::{
    io,
    net::{IpAddr, SocketAddr},
    sync::atomic::AtomicBool,
    time::{Duration, Instant},
};

use ring::rand::{SecureRandom, SystemRandom};
use url::Url;

use crate::network::{Scope, cancel};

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

fn endpoint(url: &Url) -> io::Result<(&str, u16)> {
    let host = url
        .host_str()
        .ok_or_else(|| bad_input("missing tracker address"))?;
    let port = url
        .port_or_known_default()
        .filter(|p| *p > 0)
        .ok_or_else(|| bad_input("invalid tracker port"))?;
    Ok((host, port))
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
    validate_in(Scope::Loopback, url)
}

/// Syntactic validation only. DNS is deferred until an actual announce.
pub fn validate_in(scope: Scope, url: &Url) -> io::Result<()> {
    if !matches!(url.scheme(), "http" | "https" | "udp")
        || url.as_str().len() > 2048
        || !url.username().is_empty()
        || url.password().is_some()
        || url.fragment().is_some()
        || !valid_escapes(url.as_str())
    {
        return Err(bad_input("invalid tracker endpoint"));
    }
    let (host, port) = endpoint(url)?;
    scope.validate_host(host, port)?;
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
    announce_in(Scope::Loopback, url, request, timeout)
}

/// Resolve once, connect only to approved numeric endpoints, then filter
/// all advertised peers in the same scope before applying the wanted count.
pub fn announce_in(
    scope: Scope,
    url: &Url,
    request: &Announce,
    timeout: Duration,
) -> io::Result<Reply> {
    announce_in_with_stop(scope, url, request, timeout, &AtomicBool::new(false))
}

/// Like `announce_in`, with cooperative cancellation during DNS and I/O.
pub fn announce_in_with_stop(
    scope: Scope,
    url: &Url,
    request: &Announce,
    timeout: Duration,
    stop: &AtomicBool,
) -> io::Result<Reply> {
    cancel::check(stop)?;
    validate_in(scope, url)?;
    if request.port == 0
        || request.num_want > 200
        || timeout.is_zero()
        || timeout > Duration::from_secs(120)
    {
        return Err(bad_input("invalid announce parameters"));
    }
    let deadline = Instant::now() + timeout;
    let (host, port) = endpoint(url)?;
    let remotes = scope.resolve_with_stop(host, port, timeout, stop)?;
    cancel::check(stop)?;
    if remotes.is_empty()
        || remotes
            .iter()
            .any(|&a| a.port() != port || !scope.allows(a))
    {
        return Err(io::Error::new(
            io::ErrorKind::PermissionDenied,
            "tracker outside network scope",
        ));
    }
    let left = deadline
        .checked_duration_since(Instant::now())
        .filter(|t| !t.is_zero())
        .ok_or(io::ErrorKind::TimedOut)?;
    let result = match url.scheme() {
        "udp" => udp::announce(url, request, left, &remotes, stop),
        _ => http::announce(url, request, left, remotes, stop),
    };
    cancel::check(stop)?;
    let mut reply = result?;
    filter_peers(scope, &mut reply.peers, request.num_want);
    Ok(reply)
}

fn filter_peers(scope: Scope, peers: &mut Vec<SocketAddr>, count: u16) {
    let mut seen = std::collections::HashSet::new();
    peers.retain(|p| scope.allows(*p) && seen.insert(*p));
    peers.truncate(usize::from(count));
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn public_validation_is_offline_and_requires_an_explicit_scope() {
        for raw in [
            "https://tracker.example.org/announce?token=secret",
            "udp://tracker.example.org:6969/announce",
            "http://1.1.1.1/",
            "udp://[2606:4700:4700::1111]:80/",
        ] {
            let url = Url::parse(raw).unwrap();
            validate_in(Scope::Public, &url).unwrap();
            assert!(validate(&url).is_err());
        }
        for raw in [
            "https://127.1/secret",
            "http://0x7f000001/secret",
            "udp://[::1]:80/secret",
            "udp://[::ffff:10.1.1.1]:80/secret",
            "http://192.168.9.4/secret",
            "udp://localhost:80/secret",
            "https://tracker.local/secret",
            "udp://tracker.example.org:80/?%69p=secret",
            "https://user:secret@tracker.example.org/",
        ] {
            let url = Url::parse(raw).unwrap();
            let error = validate_in(Scope::Public, &url).unwrap_err();
            assert!(!format!("{error:?}").contains("secret"));
        }
    }

    #[test]
    fn scope_and_uniqueness_are_applied_before_numwant() {
        let v4 = "1.1.1.1:123".parse::<SocketAddr>().unwrap();
        let v6 = "[2606:4700:4700::1111]:456".parse().unwrap();
        let local = "127.0.0.1:80".parse().unwrap();
        let mut peers = vec![
            local,
            "10.0.0.1:25".parse().unwrap(),
            "1.1.1.1:0".parse().unwrap(),
            "[::ffff:127.0.0.1]:80".parse().unwrap(),
            v4,
            v4,
            v6,
            "1.1.1.1:1000".parse().unwrap(),
        ];
        let mut lab = peers.clone();
        filter_peers(Scope::Public, &mut peers, 2);
        filter_peers(Scope::Loopback, &mut lab, 2);
        assert_eq!(peers, [v4, v6]);
        assert_eq!(lab, [local]);
    }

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
