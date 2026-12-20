//! BEP 5 KRPC and BEP 32 compact addresses. There is no inbound query
//! handler or persistent routing table, so all requests carry BEP 43 ro=1.

use std::net::{IpAddr, SocketAddr};

use super::{Id, Node, Transaction};
use crate::bencode::{Value, parse};

pub(super) const MAX_PACKET: usize = 4096;

pub(super) fn query(
    id: &Id,
    target: &Id,
    transaction: &Transaction,
    announce: Option<(u16, &[u8])>,
) -> Vec<u8> {
    let mut packet = Vec::with_capacity(256);
    packet.extend_from_slice(b"d1:ad2:id20:");
    packet.extend_from_slice(id);
    packet.extend_from_slice(b"9:info_hash20:");
    packet.extend_from_slice(target);
    if let Some((port, token)) = announce {
        // Explicit TCP listener port. Never infer it from our UDP source.
        packet.extend_from_slice(format!("4:porti{port}e5:token{}:", token.len()).as_bytes());
        packet.extend_from_slice(token);
        packet.extend_from_slice(b"e1:q13:announce_peer");
    } else {
        packet.extend_from_slice(b"4:wantl2:n42:n6ee1:q9:get_peers");
    }
    packet.extend_from_slice(b"2:roi1e1:t4:");
    packet.extend_from_slice(transaction);
    packet.extend_from_slice(b"1:y1:qe");
    packet
}

pub(super) struct Reply {
    pub id: Id,
    pub token: Option<Vec<u8>>,
    pub nodes: Vec<Node>,
    pub peers: Vec<SocketAddr>,
    pub observed: Option<SocketAddr>,
}

fn address(data: &[u8]) -> Option<SocketAddr> {
    let (octets, port) = data.split_last_chunk::<2>()?;
    let ip = match octets.len() {
        4 => IpAddr::from(<[u8; 4]>::try_from(octets).ok()?),
        16 => IpAddr::from(<[u8; 16]>::try_from(octets).ok()?),
        _ => return None,
    };
    Some(SocketAddr::new(ip, u16::from_be_bytes(*port)))
}

pub(super) enum Response {
    Found(Reply),
    Rejected,
}

/// Ignore malformed datagrams without consuming the transaction. A response
/// is committed atomically, after validating even the final compact record.
pub(super) fn response(
    packet: &[u8],
    transaction: &Transaction,
    expected: Option<Id>,
) -> Option<Response> {
    let message = parse(packet).ok()?;
    if message.get(b"t")?.bytes()? != transaction {
        return None;
    }
    match message.get(b"y")?.bytes()? {
        b"e" => {
            let [Value::Int(_), Value::Bytes(_)] = message.get(b"e")?.list()? else {
                return None;
            };
            return Some(Response::Rejected);
        }
        b"r" => (),
        _ => return None,
    }
    let body = message.get(b"r")?;
    let id: Id = body.get(b"id")?.bytes()?.try_into().ok()?;
    if expected.is_some_and(|known| id != known) {
        return None;
    }
    let token = match body.get(b"token") {
        Some(token) => {
            let bytes = token.bytes()?;
            if !(1..=128).contains(&bytes.len()) {
                return None;
            }
            Some(bytes.to_vec())
        }
        None => None,
    };
    let mut nodes = Vec::new();
    let mut peers = Vec::new();
    let mut has_results = false;
    for (field, width) in [(b"nodes".as_slice(), 26), (b"nodes6".as_slice(), 38)] {
        if let Some(value) = body.get(field) {
            has_results = true;
            let records = value.bytes()?;
            if !records.len().is_multiple_of(width) || records.len() / width > 32 {
                return None;
            }
            for record in records.chunks_exact(width) {
                let (node, endpoint) = record.split_first_chunk::<20>()?;
                nodes.push(Node {
                    id: Some(*node),
                    addr: address(endpoint)?,
                });
            }
        }
    }
    if let Some(values) = body.get(b"values") {
        has_results = true;
        let values = values.list()?;
        if values.len() > 128 {
            return None;
        }
        for peer in values {
            peers.push(address(peer.bytes()?)?);
        }
    }
    let observed = message.get(b"ip").and_then(Value::bytes).and_then(address);
    has_results.then_some(Response::Found(Reply {
        id,
        token,
        nodes,
        peers,
        observed,
    }))
}
