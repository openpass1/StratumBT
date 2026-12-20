//! One bounded BEP 5 lookup for a public v1 torrent. No background routing
//! table, inbound service, or announcement of a temporary UDP socket.

mod identity;
mod protocol;

use std::{
    collections::HashSet,
    io::{self, ErrorKind},
    net::{IpAddr, Ipv4Addr, Ipv6Addr, SocketAddr, UdpSocket},
    sync::atomic::{AtomicBool, Ordering},
    thread,
    time::{Duration, Instant},
};

use ring::rand::{SecureRandom, SystemRandom};

use crate::network::Scope;
use identity::Identity;
use protocol::{Reply, Response};

type Id = [u8; 20];
type Transaction = [u8; 4];

const ROUTERS: [&str; 3] = [
    "router.bittorrent.com",
    "router.utorrent.com",
    "dht.transmissionbt.com",
];
const ALPHA: usize = 3;
const K: usize = 8;
const REQUEST_LIMIT: usize = 64;
const PACKET_LIMIT: usize = 512;
const PEER_LIMIT: usize = 128;
const QUERY_TTL: Duration = Duration::from_millis(1200);
const POLL: Duration = Duration::from_millis(5);

fn random<const N: usize>() -> io::Result<[u8; N]> {
    let mut buffer = [0; N];
    SystemRandom::new()
        .fill(&mut buffer)
        .map_err(|_| io::Error::other("could not initialize DHT identity"))?;
    Ok(buffer)
}

fn check_stop(stop: &AtomicBool) -> io::Result<()> {
    if stop.load(Ordering::Acquire) {
        return Err(ErrorKind::Interrupted.into());
    }
    Ok(())
}

fn distance(a: Id, b: Id) -> Id {
    // Bytewise lexicographic comparison is unsigned, big-endian XOR order.
    std::array::from_fn(|i| a[i] ^ b[i])
}

struct Channel {
    socket: UdpSocket,
    identity: Identity,
}

impl Channel {
    fn bind(local: IpAddr) -> io::Result<Self> {
        let socket = UdpSocket::bind((local, 0))?;
        socket.set_nonblocking(true)?;
        Ok(Self {
            socket,
            identity: Identity::new(random()?, local),
        })
    }
}

#[derive(Clone, Copy)]
struct Node {
    addr: SocketAddr,
    id: Option<Id>, // A bootstrap endpoint has no advertised node ID.
}

struct Pending {
    node: Node,
    transaction: Transaction,
    local_id: Id,
    expires: Instant,
}

struct Responder {
    distance: Id,
    addr: SocketAddr,
    local_id: Id,
    token: Option<Vec<u8>>,
}

struct Search {
    scope: Scope,
    enabled: [bool; 2],
    target: Id,
    candidates: Vec<Node>,
    visited: HashSet<SocketAddr>,
    pending: Vec<Pending>,
    closest: Vec<Responder>,
    peers: Vec<SocketAddr>,
    last_error: Option<io::Error>,
}

impl Search {
    fn enqueue(&mut self, node: Node) {
        if self.enabled[usize::from(node.addr.is_ipv6())]
            && self.scope.allows(node.addr)
            && !self.visited.contains(&node.addr)
            && !self.candidates.iter().any(|old| old.addr == node.addr)
        {
            self.candidates.push(node);
        }
    }

    fn rank(&mut self) {
        self.candidates.sort_by_key(|node| {
            (
                node.id.is_none(),
                node.id.map(|id| distance(id, self.target)),
            )
        });
        self.candidates.truncate(REQUEST_LIMIT);
        if self.closest.len() == K {
            let farthest = self.closest[K - 1].distance;
            self.candidates.retain(|node| {
                node.id
                    .is_some_and(|id| distance(id, self.target) < farthest)
            });
        }
    }

    fn request(
        &mut self,
        channels: &[Option<Channel>; 2],
        until: Instant,
        stop: &AtomicBool,
    ) -> io::Result<()> {
        while self.pending.len() < ALPHA
            && self.visited.len() < REQUEST_LIMIT
            && !self.candidates.is_empty()
            && Instant::now() < until
        {
            check_stop(stop)?;
            let node = self.candidates.remove(0);
            self.visited.insert(node.addr);
            let Some(channel) = &channels[usize::from(node.addr.is_ipv6())] else {
                continue;
            };
            let transaction = random()?;
            let local_id = channel.identity.id;
            let packet = protocol::query(&local_id, &self.target, &transaction, None);
            if let Err(error) = channel.socket.send_to(&packet, node.addr) {
                self.last_error = Some(error);
                continue;
            }
            self.pending.push(Pending {
                node,
                transaction,
                local_id,
                expires: until.min(Instant::now() + QUERY_TTL),
            });
        }
        Ok(())
    }

    fn receive(&mut self, channel: &mut Channel, source: SocketAddr, packet: &[u8]) {
        let Some(i) = self.pending.iter().position(|p| p.node.addr == source) else {
            return;
        };
        let request = &self.pending[i];
        if Instant::now() >= request.expires {
            return;
        }
        let Some(response) = protocol::response(packet, &request.transaction, request.node.id)
        else {
            return;
        };
        match response {
            Response::Rejected => {
                self.pending.swap_remove(i);
                // Never pass arbitrary error text from a node to the user.
                self.last_error = Some(io::Error::new(
                    ErrorKind::InvalidData,
                    "DHT request rejected",
                ));
            }
            Response::Found(reply) => {
                if reply.id == request.local_id {
                    return;
                }
                if let Some(addr) = reply.observed.filter(|&addr| self.scope.allows(addr)) {
                    channel.identity.observe(source.ip(), addr.ip());
                }
                let sent = self.pending.swap_remove(i);
                self.record(sent, reply);
            }
        }
    }

    fn record(&mut self, request: Pending, reply: Reply) {
        for addr in reply.peers {
            if self.peers.len() >= PEER_LIMIT {
                break;
            }
            if self.scope.allows(addr) && !self.peers.contains(&addr) {
                self.peers.push(addr);
            }
        }
        let rank = distance(reply.id, self.target);
        if !self.closest.iter().any(|r| r.distance == rank) {
            self.closest.push(Responder {
                distance: rank,
                addr: request.node.addr,
                local_id: request.local_id,
                token: reply.token,
            });
            self.closest.sort_unstable_by_key(|r| r.distance);
            self.closest.truncate(K);
        }
        for node in reply.nodes {
            if node.id != Some(request.local_id) && node.id != Some(reply.id) {
                self.enqueue(node);
            }
        }
        self.rank();
    }

    fn run(
        &mut self,
        channels: &mut [Option<Channel>; 2],
        until: Instant,
        stop: &AtomicBool,
    ) -> io::Result<()> {
        // Receive the whole UDP datagram so a truncated prefix cannot be
        // accepted as a smaller, syntactically valid KRPC response.
        let mut buffer = vec![0; 65_536];
        let mut received = 0;
        while Instant::now() < until && self.peers.len() < PEER_LIMIT && received < PACKET_LIMIT {
            check_stop(stop)?;
            let now = Instant::now();
            self.pending.retain(|p| p.expires > now);
            self.request(channels, until, stop)?;
            if self.pending.is_empty() {
                break;
            }
            let mut idle = true;
            for (family, channel) in channels.iter_mut().enumerate() {
                if received == PACKET_LIMIT {
                    break;
                }
                let Some(channel) = channel else { continue };
                if let Ok((len, source)) = channel.socket.recv_from(&mut buffer) {
                    idle = false;
                    received += 1;
                    if len <= protocol::MAX_PACKET && family == usize::from(source.is_ipv6()) {
                        self.receive(channel, source, &buffer[..len]);
                    }
                }
            }
            if idle {
                thread::sleep(POLL.min(until.saturating_duration_since(Instant::now())));
            }
        }
        Ok(())
    }

    /// Best effort. A token is only valid at its issuer, on this source
    /// socket. Never send the listener port without a prior token.
    fn announce(
        &self,
        channels: &[Option<Channel>; 2],
        port: u16,
        deadline: Instant,
        stop: &AtomicBool,
    ) -> io::Result<()> {
        for node in &self.closest {
            check_stop(stop)?;
            if Instant::now() >= deadline {
                break;
            }
            if let Some(token) = &node.token
                && let Some(channel) = &channels[usize::from(node.addr.is_ipv6())]
            {
                let packet = protocol::query(
                    &node.local_id,
                    &self.target,
                    &random()?,
                    Some((port, token)),
                );
                let _ = channel.socket.send_to(&packet, node.addr);
            }
        }
        Ok(())
    }
}

fn routers(scope: Scope, deadline: Instant, stop: &AtomicBool) -> io::Result<Vec<SocketAddr>> {
    if scope != Scope::Public {
        return Err(io::Error::new(
            ErrorKind::InvalidInput,
            "loopback DHT requires explicit nodes",
        ));
    }
    let mut nodes = Vec::new();
    for host in ROUTERS {
        check_stop(stop)?;
        let budget = deadline.saturating_duration_since(Instant::now()) / 4;
        if budget.is_zero() {
            break;
        }
        if let Ok(addresses) =
            scope.resolve_with_stop(host, 6881, budget.min(Duration::from_millis(500)), stop)
        {
            nodes.extend(addresses.into_iter().filter(|&a| scope.allows(a)).take(4));
        }
    }
    check_stop(stop)?;
    if nodes.is_empty() {
        return Err(io::Error::new(
            ErrorKind::AddrNotAvailable,
            "no public DHT routers resolved",
        ));
    }
    Ok(nodes)
}

/// Blocking, cancellable get_peers traversal. Call only when DHT is allowed
/// for this torrent. The caller must enforce private-torrent policy before
/// disclosing the hash. An empty bootstrap uses DNS only in Public scope.
///
/// Use None for discovery alone. Pass Some(port) only for an active inbound
/// TCP listener on the queried address families. Announcements are best
/// effort and never imply reachability.
pub fn lookup(
    scope: Scope,
    hash: [u8; 20],
    bootstrap: &[SocketAddr],
    announce_port: Option<u16>,
    timeout: Duration,
    stop: &AtomicBool,
) -> io::Result<Vec<SocketAddr>> {
    check_stop(stop)?;
    if announce_port == Some(0) || bootstrap.len() > REQUEST_LIMIT {
        return Err(ErrorKind::InvalidInput.into());
    }
    for &addr in bootstrap {
        scope.check(addr)?;
    }
    if timeout.is_zero() {
        return Err(ErrorKind::TimedOut.into());
    }
    let deadline = Instant::now()
        .checked_add(timeout)
        .ok_or(ErrorKind::InvalidInput)?;
    let nodes = if bootstrap.is_empty() {
        routers(scope, deadline, stop)?
    } else {
        bootstrap.to_vec()
    };
    let (v4, v6) = match scope {
        Scope::Loopback => (Ipv4Addr::LOCALHOST, Ipv6Addr::LOCALHOST),
        Scope::Public => (Ipv4Addr::UNSPECIFIED, Ipv6Addr::UNSPECIFIED),
    };
    let mut channels = [Channel::bind(v4.into()).ok(), Channel::bind(v6.into()).ok()];
    let mut search = Search {
        scope,
        enabled: channels.each_ref().map(Option::is_some),
        target: hash,
        candidates: Vec::new(),
        visited: HashSet::new(),
        pending: Vec::new(),
        closest: Vec::new(),
        peers: Vec::new(),
        last_error: None,
    };
    for addr in nodes {
        search.enqueue(Node { addr, id: None });
    }
    if search.candidates.is_empty() {
        return Err(ErrorKind::AddrNotAvailable.into());
    }
    let until = if announce_port.is_some() {
        deadline - (timeout / 10).min(Duration::from_millis(10))
    } else {
        deadline
    };
    search.run(&mut channels, until, stop)?;
    check_stop(stop)?;
    if search.closest.is_empty() {
        return Err(search
            .last_error
            .unwrap_or_else(|| ErrorKind::TimedOut.into()));
    }
    if let Some(port) = announce_port {
        search.announce(&channels, port, deadline, stop)?;
    }
    Ok(search.peers)
}
