//! Network boundaries shared by discovery, metadata, TCP and peer exchange.
//! The default is still a self-contained lab. Public mode never falls back
//! to local addresses, including in the presence of DNS rebinding.
pub(crate) mod cancel;
mod pacing;
pub use pacing::RequestQueue;
pub(crate) use pacing::Turn;
use std::{
    fmt, io,
    net::{IpAddr, Ipv4Addr, Ipv6Addr, SocketAddr, ToSocketAddrs},
    sync::{
        Arc,
        atomic::{AtomicBool, AtomicUsize, Ordering},
        mpsc,
    },
    thread,
    time::{Duration, Instant},
};

#[derive(Debug, Clone, Copy, PartialEq, Eq, Default)]
pub enum Scope {
    #[default]
    Loopback,
    Public,
}

fn denied() -> io::Error {
    io::Error::new(
        io::ErrorKind::PermissionDenied,
        "address outside network scope",
    )
}

fn public_v4(ip: Ipv4Addr) -> bool {
    let [a, b, c, _] = ip.octets();
    !(ip.is_private()
        || ip.is_loopback()
        || ip.is_link_local()
        || ip.is_documentation()
        || a == 0
        || a >= 224
        || matches!(
            (a, b, c),
            (100, 64..=127, _) | (192, 0, 0) | (192, 88, 99) | (198, 18..=19, _)
        ))
}

fn public_v6(ip: Ipv6Addr) -> bool {
    let [a, b, ..] = ip.segments();
    // Global unicast only. Excludes link-local, IPv4 aliases, NAT64,
    // 6to4, Teredo, protocol assignments and documentation ranges.
    (0x2000..=0x3fff).contains(&a)
        && a != 0x2002
        && !(a == 0x2001 && (b <= 0x01ff || b == 0x0db8))
        && !(a == 0x3fff && b < 0x1000)
}

fn bare(host: &str) -> &str {
    host.strip_prefix('[')
        .and_then(|s| s.strip_suffix(']'))
        .unwrap_or(host)
}

impl Scope {
    /// Discovered peers share one candidate slot per public IP. Loopback tests use a
    /// different port for each independent source on the same machine.
    pub fn same_peer(self, a: SocketAddr, b: SocketAddr) -> bool {
        a == b || (self == Self::Public && a.ip() == b.ip())
    }

    pub fn allows(&self, addr: SocketAddr) -> bool {
        if addr.port() == 0 || matches!(addr,SocketAddr::V6(v) if v.scope_id()!=0) {
            return false;
        }
        match (self, addr.ip()) {
            (Self::Loopback, ip) => ip.is_loopback(),
            (Self::Public, IpAddr::V4(ip)) => public_v4(ip),
            (Self::Public, IpAddr::V6(ip)) => public_v6(ip),
        }
    }
    pub fn check(&self, addr: SocketAddr) -> io::Result<()> {
        if addr.port() == 0 {
            return Err(io::ErrorKind::InvalidInput.into());
        }
        self.allows(addr).then_some(()).ok_or_else(denied)
    }

    pub fn validate_host(&self, host: &str, port: u16) -> io::Result<()> {
        let host = bare(host);
        if let Ok(ip) = host.parse::<IpAddr>() {
            return self.check(SocketAddr::new(ip, port));
        }
        let domain = host.trim_end_matches('.').to_ascii_lowercase();
        let suffix = domain.rsplit('.').next().unwrap_or_default();
        if *self == Self::Loopback
            || port == 0
            || host.len() > 253
            || host.ends_with("..")
            || !domain.contains('.')
            || !suffix.bytes().any(|b| b.is_ascii_alphabetic())
            || matches!(
                suffix,
                "local"
                    | "localhost"
                    | "internal"
                    | "lan"
                    | "home"
                    | "arpa"
                    | "onion"
                    | "invalid"
                    | "test"
                    | "example"
            )
            || domain.split('.').any(|label| {
                label.is_empty()
                    || label.len() > 63
                    || label.starts_with('-')
                    || label.ends_with('-')
                    || !label
                        .bytes()
                        .all(|c| c.is_ascii_alphanumeric() || c == b'-')
            })
        {
            return Err(denied());
        }
        Ok(())
    }

    /// Resolve once and connect only to one of the returned addresses.
    /// The OS resolver can outlast the caller. Bound even abandoned workers.
    pub fn resolve(&self, host: &str, port: u16, timeout: Duration) -> io::Result<Vec<SocketAddr>> {
        self.resolve_with_stop(host, port, timeout, &AtomicBool::new(false))
    }

    pub(crate) fn resolve_with_stop(
        &self,
        host: &str,
        port: u16,
        timeout: Duration,
        stop: &AtomicBool,
    ) -> io::Result<Vec<SocketAddr>> {
        if stop.load(Ordering::Acquire) {
            return Err(io::ErrorKind::Interrupted.into());
        }
        self.validate_host(host, port)?;
        let host = bare(host);
        if let Ok(ip) = host.parse::<IpAddr>() {
            return Ok(vec![SocketAddr::new(ip, port)]);
        }
        static PENDING: AtomicUsize = AtomicUsize::new(0);
        struct Slot;
        impl Drop for Slot {
            fn drop(&mut self) {
                PENDING.fetch_sub(1, Ordering::Relaxed);
            }
        }
        PENDING
            .try_update(Ordering::Relaxed, Ordering::Relaxed, |n| {
                (n < 16).then_some(n + 1)
            })
            .map_err(|_| io::Error::new(io::ErrorKind::WouldBlock, "resolver busy"))?;
        let guard = Slot;
        let (tx, rx) = mpsc::sync_channel(1);
        let scope = *self;
        let name = host.to_owned();
        thread::Builder::new()
            .name("shardis-dns".into())
            .spawn(move || {
                let _slot = guard;
                let addresses = (name.as_str(), port).to_socket_addrs().map(|list| {
                    list.filter(|a| scope.allows(*a))
                        .take(16)
                        .collect::<Vec<_>>()
                });
                let _ = tx.send(addresses);
            })?;
        let started = Instant::now();
        let addresses = loop {
            if stop.load(Ordering::Acquire) {
                return Err(io::ErrorKind::Interrupted.into());
            }
            let left = timeout.saturating_sub(started.elapsed());
            if left.is_zero() {
                return Err(io::ErrorKind::TimedOut.into());
            }
            match rx.recv_timeout(left.min(Duration::from_millis(100))) {
                Ok(list) => break list?,
                Err(mpsc::RecvTimeoutError::Disconnected) => {
                    return Err(io::ErrorKind::BrokenPipe.into());
                }
                Err(mpsc::RecvTimeoutError::Timeout) => {}
            }
        };
        if addresses.is_empty() {
            return Err(denied());
        }
        Ok(addresses)
    }
}

/// Called by the coordinator. Keep callbacks short and never perform disk I/O.
pub trait Monitor: Send + Sync {
    /// Once before attempting any connections in the initial or a replacement group.
    fn group_started(&self) {}
    /// Number of new PEX candidates admitted to this group after filtering.
    /// Empty batches and offers from other discovery sources are not reported.
    fn pex_added(&self, _count: usize) {}
    /// Additional candidates since the last call, subject to the same scope and capacity checks.
    fn candidates(&self) -> Vec<SocketAddr> {
        Vec::new()
    }
    /// Additional candidates within a running group. Hosts that rotate a
    /// bounded pool can skip previously attempted peers before batching.
    /// The limit hints how many slots remain. The coordinator still
    /// independently checks all offers.
    fn additional_candidates(&self, _attempted: &[SocketAddr], _limit: usize) -> Vec<SocketAddr> {
        self.candidates()
    }
    /// Opt in to replacing a group whose connection IDs are exhausted
    /// and whose remaining peers advertise no needed work. The driver
    /// rechecks these offers before reconnecting and honors retry_delay.
    /// Returning nothing leaves the existing group running.
    fn replacement_candidates(&self, _attempted: &[SocketAddr], _limit: usize) -> Vec<SocketAddr> {
        Vec::new()
    }
    /// Optional early retry during a backoff. Return only new candidates
    /// discovered after retry_delay, never a rotation of existing entries.
    /// Hosts without late discovery retain the original retry schedule.
    fn fresh_candidates(&self) -> Vec<SocketAddr> {
        Vec::new()
    }
    /// A peer group stopped making progress. All of its sockets and
    /// outstanding disk work have been drained before this notification.
    fn exhausted(&self) {}
    /// Opt in to reconnecting without a new disk scan. The first loss
    /// (and the first after verified progress) has failures=1. Return None
    /// to propagate the last network error. Storage errors never retry.
    fn retry_delay(&self, _failures: u32) -> Option<Duration> {
        None
    }
    /// A valid handshake makes a PEX candidate eligible for later retries.
    fn peer_connected(&self, _address: SocketAddr) {}
    fn peers(&self, _peers: &[Peer]) {}
    /// Read-only scheduling hint, also used to distinguish rate limiting
    /// from a stalled swarm. A positive result reserves no bandwidth.
    fn can_request(&self) -> bool {
        true
    }
    fn requested(&self, _bytes: u32) {}
    /// Optionally share a FIFO queue and report the earliest permitted time.
    /// Use one stable queue per budget. Return None without a rate limit.
    fn request_schedule(&self) -> Option<(&RequestQueue, Instant)> {
        None
    }

    /// Reserve the exact block length immediately before enqueueing a request.
    /// Return false without waiting or charging to defer scheduling.
    /// The default preserves the two legacy callbacks. Their separate check
    /// and charge are not atomic across sessions sharing a counter. Such
    /// monitors must override this method and perform both under one lock.
    fn try_reserve_request(&self, bytes: u32) -> bool {
        if !self.can_request() {
            return false;
        }
        self.requested(bytes);
        true
    }
    /// A sendable request waited on our rate limit. Only reported while
    /// no issued request or disk operation could be making progress.
    fn request_waited(&self, _elapsed: Duration) {}
    fn downloaded(&self, _block: crate::pieces::Block) {}
    fn allows_candidate(&self, _addr: SocketAddr) -> bool {
        true
    }
    /// A complete piece assembled from network data failed verification.
    /// Report every failed check, even when no single peer can be blamed.
    /// Initial disk scans and I/O errors do not produce this event.
    fn hash_failed(&self, _index: u32) {}
    fn corrupt(&self, _source: SocketAddr) {}
}
#[derive(Clone, Copy, Debug)]
pub struct Peer {
    pub address: SocketAddr,
    /// Connection or BitTorrent handshake is still in progress.
    pub connecting: bool,
    pub connected: bool,
    pub seed: bool,
    pub received: u64,
}

#[derive(Clone, Default)]
pub struct Network {
    pub scope: Scope,
    pub pex: bool,
    pub peer_id: Option<[u8; 20]>,
    pub monitor: Option<Arc<dyn Monitor>>,
}

impl fmt::Debug for Network {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.debug_struct("Network")
            .field("scope", &self.scope)
            .field("pex", &self.pex)
            .finish_non_exhaustive()
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    #[test]
    fn default_request_reservation_charges_legacy_monitors_once_on_success() {
        #[derive(Default)]
        struct Legacy(AtomicUsize);
        impl Monitor for Legacy {
            fn can_request(&self) -> bool {
                self.0.load(Ordering::Relaxed) == 0
            }
            fn requested(&self, bytes: u32) {
                self.0.fetch_add(bytes as usize, Ordering::Relaxed);
            }
        }

        let monitor = Legacy::default();
        assert!(monitor.try_reserve_request(37));
        assert!(!monitor.try_reserve_request(41));
        assert_eq!(monitor.0.load(Ordering::Relaxed), 37);
    }

    #[test]
    fn public_and_lab_scopes_are_disjoint() {
        for ip in [
            "127.0.0.1",
            "127.8.9.4",
            "::1",
            "10.0.0.1",
            "192.168.3.15",
            "172.16.0.1",
            "100.64.5.1",
            "169.254.169.254",
            "0.0.0.0",
            "198.18.0.1",
            "203.0.113.1",
            "224.0.0.1",
            "255.255.255.255",
            "fe80::1",
            "::ffff:127.0.0.1",
            "2002:7f00:1::",
            "64:ff9b::a00:1",
            "fc00::1",
            "2001:db8::1",
            "3fff::1",
            "::",
        ] {
            let addr = SocketAddr::new(ip.parse().unwrap(), 6881);
            assert!(!Scope::Public.allows(addr), "{ip}");
            assert_eq!(Scope::Loopback.allows(addr), addr.ip().is_loopback());
        }
        for ip in ["1.1.1.1", "2606:4700:4700::1111"] {
            let addr = SocketAddr::new(ip.parse().unwrap(), 6881);
            assert!(Scope::Public.allows(addr));
            assert!(!Scope::Loopback.allows(addr));
        }
    }

    #[test]
    fn rejects_special_names_before_dns() {
        for host in [
            "localhost",
            "a.local",
            "test.internal",
            "192.168.1.1",
            "[::1]",
            "127.1",
            "[::ffff:10.0.0.1]",
            "bad..com",
            "foo.com%00",
            "foo.home.arpa",
        ] {
            assert!(Scope::Public.validate_host(host, 443).is_err());
        }
        assert!(
            Scope::Loopback
                .validate_host("tracker.example.com", 80)
                .is_err()
        );
        assert_eq!(
            Scope::Loopback
                .resolve("[::1]", 81, Duration::ZERO)
                .unwrap(),
            ["[::1]:81".parse::<SocketAddr>().unwrap()]
        );
    }
}
