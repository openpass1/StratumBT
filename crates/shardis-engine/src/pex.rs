//! BEP 11 on a single negotiated connection. Only the session can assert that
//! a contact is connected. Incoming hints never enter the outgoing set here.

use std::{
    collections::BTreeSet,
    io::{self, ErrorKind},
    net::{Ipv4Addr, Ipv6Addr, SocketAddr},
    time::Duration,
};

use tokio::{
    sync::watch,
    time::{Instant, sleep_until},
};

use crate::{
    bencode::{Value, parse},
    network::Scope,
};

pub(crate) const HANDSHAKE: &[u8] = b"d1:md6:ut_pexi3eee";
const LOCAL_ID: u8 = 3;
const PERIOD: Duration = Duration::from_secs(60);
const MAX_INITIAL: usize = 100;
const MAX_CHANGE: usize = 50;
const MAX_MESSAGE: usize = 8 * 1024;
const OUTGOING: u8 = 0x10;

type Contacts = BTreeSet<SocketAddr>;

fn invalid(message: &'static str) -> io::Error {
    io::Error::new(ErrorKind::InvalidData, message)
}

fn field<'a>(dict: &Value<'a>, name: &[u8]) -> io::Result<&'a [u8]> {
    match dict.get(name) {
        None => Ok(&[]),
        Some(value) => value.bytes().ok_or_else(|| invalid("non-string PEX field")),
    }
}

fn compact(dict: &Value<'_>, v4: &[u8], v6: &[u8], limit: usize) -> io::Result<Contacts> {
    let (a, tail4) = field(dict, v4)?.as_chunks::<6>();
    let (b, tail6) = field(dict, v6)?.as_chunks::<18>();
    if !tail4.is_empty() || !tail6.is_empty() || a.len() + b.len() > limit {
        return Err(invalid("invalid PEX contact list length"));
    }
    if v4 == b"added" {
        for (key, len) in [(b"added.f".as_slice(), a.len()), (b"added6.f", b.len())] {
            if dict.get(key).is_some() && field(dict, key)?.len() != len {
                return Err(invalid("invalid PEX flags length"));
            }
        }
    }
    let mut peers = Contacts::new();
    for &[a, b, c, d, hi, lo] in a {
        peers.insert((Ipv4Addr::new(a, b, c, d), u16::from_be_bytes([hi, lo])).into());
    }
    for bytes in b {
        let ip = Ipv6Addr::from(*bytes.first_chunk::<16>().unwrap());
        peers.insert((ip, u16::from_be_bytes([bytes[16], bytes[17]])).into());
    }
    Ok(peers)
}

fn decode(body: &[u8], limit: usize) -> io::Result<(Contacts, Contacts)> {
    if body.len() > MAX_MESSAGE {
        return Err(invalid("oversized PEX message"));
    }
    let dict = parse(body)?;
    let added = compact(&dict, b"added", b"added6", limit)?;
    let dropped = compact(&dict, b"dropped", b"dropped6", limit)?;
    // libtorrent can send an initial dictionary with empty strings if every
    // connection is incoming and no peer has announced a listening port.
    if ![b"added".as_slice(), b"added6", b"dropped", b"dropped6"]
        .iter()
        .any(|key| dict.get(key).is_some())
        || !added.is_disjoint(&dropped)
    {
        return Err(invalid("missing or contradictory PEX contacts"));
    }
    Ok((added, dropped))
}

fn append(out: &mut Vec<u8>, key: &str, data: &[u8]) {
    out.extend_from_slice(format!("{}:{key}{}:", key.len(), data.len()).as_bytes());
    out.extend_from_slice(data);
}

fn encode(added: &[SocketAddr], dropped: &[SocketAddr]) -> Vec<u8> {
    let mut body = vec![b'd'];
    for (key, contacts) in [("added", added), ("dropped", dropped)] {
        for ipv6 in [false, true] {
            let mut data = Vec::new();
            let mut flags = Vec::new();
            for addr in contacts.iter().filter(|a| a.is_ipv6() == ipv6) {
                match addr {
                    SocketAddr::V4(a) => data.extend_from_slice(&a.ip().octets()),
                    SocketAddr::V6(a) => data.extend_from_slice(&a.ip().octets()),
                }
                data.extend_from_slice(&addr.port().to_be_bytes());
                if key == "added" {
                    flags.push(OUTGOING);
                }
            }
            if !data.is_empty() {
                let name = if ipv6 {
                    format!("{key}6")
                } else {
                    key.to_owned()
                };
                append(&mut body, &name, &data);
                if !flags.is_empty() {
                    append(&mut body, &format!("{name}.f"), &flags);
                }
            }
        }
    }
    body.push(b'e');
    body
}

#[derive(Clone, Copy)]
struct Filter {
    scope: Scope,
    local: SocketAddr,
    remote: SocketAddr,
}

impl Filter {
    // The local test swarm uses distinct listening ports on a shared IP.
    // Public hints cannot multiply attempts by varying a single IP's port.
    fn admit(self, contacts: &mut Contacts, addr: SocketAddr) -> bool {
        if contacts.len() >= MAX_INITIAL
            || addr == self.remote
            || addr == self.local
            || addr.port() == 0
            || !self.scope.allows(addr)
            || matches!(addr, SocketAddr::V6(a) if a.scope_id() != 0 || a.flowinfo() != 0)
        {
            return false;
        }
        if self.scope == Scope::Public
            && (addr.ip() == self.remote.ip()
                || addr.ip() == self.local.ip()
                || contacts.iter().any(|a| a.ip() == addr.ip()))
        {
            return false;
        }
        contacts.insert(addr)
    }
}

pub(crate) struct Receiver {
    filter: Filter,
    remote_id: watch::Sender<Option<u8>>,
    known: Contacts,
    received: Option<Instant>,
    excess: u8,
}

pub(crate) struct Publisher {
    filter: Filter,
    remote_id: watch::Receiver<Option<u8>>,
    active: Contacts,
    announced: Contacts,
    due: Option<Instant>,
}

pub(crate) fn channel(
    scope: Scope,
    local: SocketAddr,
    remote: SocketAddr,
) -> (Receiver, Publisher) {
    let filter = Filter {
        scope,
        local,
        remote,
    };
    // Keep only the most recent BEP 10 mapping. Handshake updates must never
    // block the reader behind the socket writer or create an unbounded queue.
    let (tx, rx) = watch::channel(None);
    (
        Receiver {
            filter,
            remote_id: tx,
            known: Contacts::new(),
            received: None,
            excess: 0,
        },
        Publisher {
            filter,
            remote_id: rx,
            active: Contacts::new(),
            announced: Contacts::new(),
            due: None,
        },
    )
}

impl Receiver {
    pub(crate) fn receive(&mut self, data: &[u8], now: Instant) -> io::Result<Vec<SocketAddr>> {
        let body = match data {
            [] => return Err(invalid("missing extension id")),
            [0, hello @ ..] => {
                let dict = parse(hello)?;
                if !matches!(dict, Value::Dict(_)) {
                    return Err(invalid("expected BEP 10 dictionary"));
                }
                // Subsequent extension handshakes are additive. ID zero
                // explicitly disables PEX until it is negotiated again.
                if let Some(map) = dict.get(b"m") {
                    if !matches!(map, Value::Dict(_)) {
                        return Err(invalid("invalid BEP 10 message map"));
                    }
                    if let Some(value) = map.get(b"ut_pex") {
                        let id = value
                            .int()
                            .and_then(|n| u8::try_from(n).ok())
                            .ok_or_else(|| invalid("invalid ut_pex id"))?;
                        self.remote_id.send_replace((id != 0).then_some(id));
                    }
                }
                return Ok(Vec::new());
            }
            [LOCAL_ID, body @ ..] if self.remote_id.borrow().is_some() => body,
            _ => return Ok(Vec::new()),
        };
        if self.received.is_some_and(|last| now < last + PERIOD) {
            // Tolerate a small timing skew but never schedule the early hints.
            self.excess += 1;
            if self.excess > 3 {
                return Err(invalid("excessive PEX messages"));
            }
            return Ok(Vec::new());
        }
        let limit = if self.received.is_none() {
            MAX_INITIAL
        } else {
            MAX_CHANGE
        };
        let (added, dropped) = decode(body, limit)?;
        self.received = Some(now);
        self.excess = 0;
        // A drop concerns only this source. It never evicts our own live peer.
        self.known.retain(|addr| !dropped.contains(addr));
        Ok(added
            .into_iter()
            .filter(|&addr| self.filter.admit(&mut self.known, addr))
            .collect())
    }
}

impl Publisher {
    pub(crate) fn replace(&mut self, peers: Vec<SocketAddr>) {
        self.active.clear();
        for peer in peers {
            self.filter.admit(&mut self.active, peer);
        }
    }

    fn update(&mut self, now: Instant) -> Option<(u8, Vec<u8>)> {
        let Some(id) = *self.remote_id.borrow_and_update() else {
            self.announced.clear();
            return None;
        };
        if self.active == self.announced || self.due.is_some_and(|due| now < due) {
            return None;
        }
        let limit = if self.due.is_none() {
            MAX_INITIAL
        } else {
            MAX_CHANGE
        };
        let added: Vec<_> = self
            .active
            .difference(&self.announced)
            .copied()
            .take(limit)
            .collect();
        let dropped: Vec<_> = self
            .announced
            .difference(&self.active)
            .copied()
            .take(limit)
            .collect();
        self.announced.extend(&added);
        for addr in &dropped {
            self.announced.remove(addr);
        }
        self.due = Some(now + PERIOD);
        Some((id, encode(&added, &dropped)))
    }

    // The writer selects this future alongside its command queue. Pending
    // snapshots coalesce without resetting the minimum interval or losing a
    // required drop when one batch is too large.
    pub(crate) async fn next(&mut self) -> (u8, Vec<u8>) {
        loop {
            if let Some(packet) = self.update(Instant::now()) {
                return packet;
            }
            if self.remote_id.borrow().is_some()
                && self.active != self.announced
                && let Some(due) = self.due
            {
                sleep_until(due).await;
            } else if self.remote_id.changed().await.is_err() {
                std::future::pending::<()>().await;
            }
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    fn local(port: u16) -> SocketAddr {
        (Ipv4Addr::LOCALHOST, port).into()
    }

    fn packet(added: &[SocketAddr], dropped: &[SocketAddr]) -> Vec<u8> {
        let mut bytes = vec![LOCAL_ID];
        bytes.extend(encode(added, dropped));
        bytes
    }

    #[test]
    fn public_contacts_exclude_internal_networks_self_and_repeated_ips() -> io::Result<()> {
        let now = Instant::now();
        let remote = ([8, 8, 8, 8], 6881).into();
        let nat = ([192, 168, 0, 3], 50000).into();
        let (mut reader, mut writer) = channel(Scope::Public, nat, remote);
        let v4 = ([1, 1, 1, 1], 6881).into();
        let v6 = "[2606:4700:4700::1111]:6882".parse().unwrap();
        let contacts = [
            remote,
            nat,
            local(6881),
            v4,
            v6,
            v4,
            ([1, 1, 1, 1], 6882).into(),
            ([8, 8, 8, 8], 22).into(),
            ([10, 0, 0, 1], 1234).into(),
            ([1, 2, 3, 4], 0).into(),
            "[::ffff:127.0.0.1]:22".parse().unwrap(),
            "[fe80::1]:6881".parse().unwrap(),
        ];
        let msg = packet(&contacts, &[]);
        writer.replace(contacts.to_vec());
        assert!(writer.update(now).is_none());
        assert!(reader.receive(&msg, now)?.is_empty());
        reader.receive(b"\0d1:md6:ut_pexi255eee", now)?;
        assert_eq!(reader.receive(&msg, now)?, [v4, v6]);
        let (id, body) = writer.update(now).unwrap();
        assert_eq!(id, 255);
        assert_eq!(decode(&body, MAX_INITIAL)?.0, Contacts::from([v4, v6]));
        assert_eq!(field(&parse(&body)?, b"added.f")?, &[OUTGOING]);
        assert_eq!(field(&parse(&body)?, b"added6.f")?, &[OUTGOING]);
        Ok(())
    }

    #[test]
    fn batches_changes_across_both_families_once_per_minute() -> io::Result<()> {
        let (mut reader, mut writer) = channel(Scope::Loopback, local(1), local(2));
        let now = Instant::now();
        reader.receive(b"\0d1:md6:ut_pexi7eee", now)?;
        let addresses = |start: u16| {
            (start..start + 90)
                .map(|p| {
                    if p % 2 == 0 {
                        local(p)
                    } else {
                        (Ipv6Addr::LOCALHOST, p).into()
                    }
                })
                .collect::<Vec<_>>()
        };
        let old = addresses(1000);
        let new = addresses(2000);
        writer.replace(old.clone());
        let (id, body) = writer.update(now).unwrap();
        assert_eq!(id, 7);
        assert_eq!(decode(&body, MAX_INITIAL)?.0.len(), 90);
        writer.replace(vec![local(6000)]);
        writer.replace(new.clone());
        reader.receive(b"\0d1:md6:ut_pexi8eee", now)?;
        assert!(
            writer
                .update(now + PERIOD - Duration::from_millis(1))
                .is_none()
        );
        let mut all_added = Contacts::new();
        let mut all_dropped = Contacts::new();
        for (tick, n) in [(1, 50), (2, 40)] {
            let (id, body) = writer.update(now + tick * PERIOD).unwrap();
            assert_eq!(id, 8);
            let (added, dropped) = decode(&body, MAX_CHANGE)?;
            assert_eq!((added.len(), dropped.len()), (n, n));
            all_added.extend(added);
            all_dropped.extend(dropped);
        }
        assert_eq!(all_added, new.into_iter().collect());
        assert_eq!(all_dropped, old.into_iter().collect());
        assert!(writer.update(now + 3 * PERIOD).is_none());
        reader.receive(b"\0d1:md6:ut_pexi0eee", now)?;
        writer.replace(vec![local(3000)]);
        assert!(writer.update(now + 4 * PERIOD).is_none());
        Ok(())
    }

    #[test]
    fn rejects_bad_lengths_counts_ids_and_conflicting_updates() {
        assert!(decode(b"d5:added0:7:added.f0:7:dropped0:e", MAX_INITIAL).is_ok());
        let (mut reader, _) = channel(Scope::Loopback, local(1), local(2));
        for msg in [
            b"\0d1:md6:ut_pexi256eee".as_slice(),
            b"\0d1:md6:ut_pexi-1eee",
            b"\0d1:mi2ee",
            b"\0lee",
            b"",
        ] {
            assert!(reader.receive(msg, Instant::now()).is_err());
        }
        for body in [
            b"de".as_slice(),
            b"d5:addedi42ee",
            b"d5:added5:abcdee",
            b"d6:added66:abcdefe",
            b"d8:dropped61:ae",
            b"d5:added6:abcdef7:added.f2:abe",
            b"d5:added6:abcdef8:added6.f1:ae",
            b"d5:added6:abcdef7:dropped6:abcdefe",
        ] {
            assert!(decode(body, MAX_INITIAL).is_err(), "{body:?}");
        }
        // Check wire counts before deduplication, including repeated addresses.
        assert!(decode(&encode(&[local(3); 101], &[]), MAX_INITIAL).is_err());
        assert!(decode(&encode(&[], &[local(3); 51]), MAX_CHANGE).is_err());
        assert!(decode(&vec![0; MAX_MESSAGE + 1], MAX_INITIAL).is_err());
    }

    #[test]
    fn optional_flags_drops_and_abuse_limits() -> io::Result<()> {
        let (mut reader, _) = channel(Scope::Loopback, local(1), local(2));
        let now = Instant::now();
        reader.receive(b"\0d1:md6:ut_pexi9eee", now)?;
        let msg = b"\x03d5:added6:\x7f\0\0\x01\x1a\xe1e";
        assert_eq!(reader.receive(msg, now)?, [local(6881)]);
        assert!(reader.receive(msg, now + PERIOD)?.is_empty());
        assert!(
            reader
                .receive(&packet(&[], &[local(6881)]), now + 2 * PERIOD)?
                .is_empty()
        );
        assert_eq!(reader.receive(msg, now + 3 * PERIOD)?, [local(6881)]);
        for _ in 0..3 {
            assert!(
                reader
                    .receive(&packet(&[local(7)], &[]), now + 3 * PERIOD)?
                    .is_empty()
            );
        }
        assert!(reader.receive(msg, now + 3 * PERIOD).is_err());
        Ok(())
    }
}
