//! BEP 15. Keep the same socket across connect and announce so
//! the tracker sees the same source address and port for both transactions.
use std::{
    io::{self, ErrorKind},
    net::{IpAddr, Ipv4Addr, Ipv6Addr, SocketAddr, UdpSocket},
    sync::atomic::AtomicBool,
    time::{Duration, Instant},
};

use ring::rand::{SecureRandom, SystemRandom};
use url::{Position, Url};

use super::{Announce, Event, Reply, compact, invalid};
use crate::network::cancel;

const PROTOCOL_ID: [u8; 8] = 0x41727101980_u64.to_be_bytes();
const RETRY: Duration = Duration::from_secs(15);
const CONNECTION_TTL: Duration = Duration::from_secs(60);

fn header(id: &[u8], action: u32) -> io::Result<Vec<u8>> {
    let mut transaction = [0; 4];
    SystemRandom::new()
        .fill(&mut transaction)
        .map_err(|_| io::Error::other("cannot generate tracker transaction ID"))?;
    let mut packet = Vec::with_capacity(98);
    packet.extend_from_slice(id);
    packet.extend_from_slice(&action.to_be_bytes());
    packet.extend_from_slice(&transaction);
    Ok(packet)
}

fn announce_packet(id: &[u8], url: &Url, request: &Announce) -> io::Result<Vec<u8>> {
    let mut packet = header(id, 1)?;
    packet.extend_from_slice(&request.info_hash);
    packet.extend_from_slice(&request.peer_id);
    packet.extend_from_slice(&request.downloaded.to_be_bytes());
    packet.extend_from_slice(&request.left.to_be_bytes());
    packet.extend_from_slice(&request.uploaded.to_be_bytes());
    let event: u32 = match request.event {
        Event::None => 0,
        Event::Completed => 1,
        Event::Started => 2,
        Event::Stopped => 3,
    };
    packet.extend_from_slice(&event.to_be_bytes());
    packet.extend_from_slice(&[0; 4]); // Source IP from UDP, including for IPv6.
    packet.extend_from_slice(&request.key.to_be_bytes());
    packet.extend_from_slice(&u32::from(request.num_want).to_be_bytes());
    packet.extend_from_slice(&request.port.to_be_bytes());

    // BEP 41 URLData. Preserve escaping, order and repeated query keys.
    let data = &url[Position::BeforePath..Position::AfterQuery];
    for chunk in data.as_bytes().chunks(255) {
        packet.extend_from_slice(&[2, chunk.len() as u8]);
        packet.extend_from_slice(chunk);
    }
    Ok(packet)
}

fn receive(
    socket: &UdpSocket,
    packet: &[u8],
    buffer: &mut [u8],
    until: Instant,
    stop: &AtomicBool,
) -> io::Result<Option<usize>> {
    loop {
        cancel::check(stop)?;
        let remaining = until.saturating_duration_since(Instant::now());
        if remaining.is_zero() {
            return Ok(None);
        }
        socket.set_read_timeout(Some(remaining.min(cancel::POLL)))?;
        let n = match socket.recv(buffer) {
            Ok(n) => n,
            Err(e)
                if matches!(
                    e.kind(),
                    ErrorKind::WouldBlock | ErrorKind::TimedOut | ErrorKind::Interrupted
                ) =>
            {
                continue;
            }
            Err(e) => return Err(e),
        };
        // The OS may round its socket timeout up to the next tick.
        if Instant::now() >= until {
            return Ok(None);
        }
        // A delayed reply or unrelated datagram cannot reset the timer.
        if n < 8 || buffer[4..8] != packet[12..16] {
            continue;
        }
        if buffer[..4] == 3_u32.to_be_bytes() {
            // Trackers can echo credentials in arbitrary error strings.
            return Err(invalid("UDP tracker rejected request"));
        }
        if buffer[..4] != packet[8..12] {
            return Err(invalid("unexpected UDP tracker action"));
        }
        return Ok(Some(n));
    }
}

fn parse_reply(reply: &[u8], v6: bool) -> io::Result<Reply> {
    let Some((header, data)) = reply.split_first_chunk::<20>() else {
        return Err(invalid("truncated UDP announce reply"));
    };
    let field = |i: usize| u32::from_be_bytes(header[i..i + 4].try_into().unwrap());
    let interval = Duration::from_secs(u64::from(field(8)));
    if interval.is_zero() {
        return Err(invalid("zero tracker interval"));
    }
    Ok(Reply {
        interval,
        incomplete: Some(field(12)),
        complete: Some(field(16)),
        peers: compact(data, v6)?,
    })
}

fn connect(remote: SocketAddr) -> io::Result<UdpSocket> {
    let local = match (remote.is_ipv6(), remote.ip().is_loopback()) {
        (true, true) => IpAddr::V6(Ipv6Addr::LOCALHOST),
        (false, true) => IpAddr::V4(Ipv4Addr::LOCALHOST),
        (true, false) => IpAddr::V6(Ipv6Addr::UNSPECIFIED),
        (false, false) => IpAddr::V4(Ipv4Addr::UNSPECIFIED),
    };
    let socket = UdpSocket::bind((local, 0))?;
    socket.connect(remote)?; // Only accept datagrams from this numeric endpoint.
    Ok(socket)
}

pub(super) fn announce(
    url: &Url,
    request: &Announce,
    timeout: Duration,
    remotes: &[SocketAddr],
    stop: &AtomicBool,
) -> io::Result<Reply> {
    let deadline = Instant::now() + timeout;
    // Try another approved address if this family has no local route.
    // Once connected, reuse the exact same address across BEP 15 retries.
    let socket = remotes
        .iter()
        .find_map(|&remote| connect(remote).ok())
        .ok_or_else(|| io::Error::new(ErrorKind::NotConnected, "cannot connect to UDP tracker"))?;
    let remote = socket.peer_addr()?;
    let exchange = |packet: &[u8], buffer: &mut [u8], until: Instant| {
        let remaining = until.saturating_duration_since(Instant::now());
        if remaining.is_zero() {
            return Ok(None);
        }
        cancel::check(stop)?;
        socket.set_write_timeout(Some(remaining.min(cancel::POLL)))?;
        socket.send(packet)?;
        receive(&socket, packet, buffer, until, stop)
    };
    transactions(
        url,
        request,
        remote.is_ipv6(),
        deadline,
        Instant::now,
        exchange,
    )
}

// Keep the BEP 15 retry schedule independent of OS timer granularity.
fn transactions(
    url: &Url,
    request: &Announce,
    v6: bool,
    deadline: Instant,
    clock: impl Fn() -> Instant,
    mut exchange: impl FnMut(&[u8], &mut [u8], Instant) -> io::Result<Option<usize>>,
) -> io::Result<Reply> {
    // Receive the whole UDP datagram. Truncation to an exact number of
    // compact peers could otherwise make an oversized reply look valid.
    let mut buffer = vec![0; 65536];
    let mut packet = header(&PROTOCOL_ID, 0)?;
    let mut expires = None;
    let mut delay = RETRY;
    loop {
        let now = clock();
        if now >= deadline {
            return Err(ErrorKind::TimedOut.into());
        }
        if expires.is_some_and(|expiry| now >= expiry) {
            packet = header(&PROTOCOL_ID, 0)?;
            expires = None;
        }
        let Some(n) = exchange(&packet, &mut buffer, deadline.min(now + delay))? else {
            delay = (delay * 2).min(RETRY * 256);
            continue;
        };
        if expires.is_some() {
            return parse_reply(&buffer[..n], v6);
        }
        let id = buffer[..n]
            .get(8..16)
            .ok_or_else(|| invalid("truncated UDP connect reply"))?;
        expires = Some(clock() + CONNECTION_TTL);
        packet = announce_packet(id, url, request)?;
        delay = RETRY;
    }
}

#[cfg(test)]
mod tests {
    use std::cell::Cell;

    use super::*;

    #[test]
    fn udp_uses_only_the_pinned_socket_for_both_exchanges() -> io::Result<()> {
        let server = UdpSocket::bind((Ipv4Addr::LOCALHOST, 0))?;
        let remote = server.local_addr()?;
        let timeout = Duration::from_secs(3);
        server.set_read_timeout(Some(timeout))?;
        let url = Url::parse(&format!("udp://tracker.invalid:{}/announce", remote.port())).unwrap();
        let request = Announce::new([1; 20], 1234, 4096)?;
        std::thread::scope(|scope| {
            let client = scope
                .spawn(|| announce(&url, &request, timeout, &[remote], &AtomicBool::new(false)));
            let mut buffer = [0; 512];
            let (len, peer) = server.recv_from(&mut buffer)?;
            assert_eq!(len, 16);
            server.send_to(&[&buffer[8..16], &[3; 8]].concat(), peer)?;
            let (_, next) = server.recv_from(&mut buffer)?;
            assert_eq!(peer, next);
            assert_eq!(buffer[..8], [3; 8]);
            server.send_to(
                &[&buffer[8..16], &60u32.to_be_bytes(), &[0; 8]].concat(),
                peer,
            )?;
            assert_eq!(client.join().unwrap()?.interval, Duration::from_secs(60));
            Ok(())
        })
    }

    #[test]
    fn retries_lost_datagrams_and_renews_an_expired_connection() -> io::Result<()> {
        let url = Url::parse("udp://127.0.0.1:8000/announce").unwrap();
        let request = Announce::new([1; 20], 1234, 4096)?;
        let start = Instant::now();
        // Two independent 120-second sessions. The first loses the initial
        // connect. The second loses three announces, expiring the first ID.
        for lose_connect in [true, false] {
            let now = Cell::new(start);
            let mut sent = Vec::new();
            let mut connect_count = 0;
            let reply = transactions(
                &url,
                &request,
                false,
                start + Duration::from_secs(120),
                || now.get(),
                |packet, buffer, until| {
                    assert!(sent.len() < 6);
                    let seconds = (now.get() - start).as_secs();
                    sent.push((seconds, packet.to_vec()));
                    let connect = packet[8..12] == 0_u32.to_be_bytes();
                    if connect {
                        assert_eq!(packet[..8], PROTOCOL_ID);
                        connect_count += 1;
                    }
                    let drop = if lose_connect {
                        sent.len() == 1 || sent.len() == 3
                    } else {
                        !connect && connect_count == 1
                    };
                    if drop {
                        now.set(until);
                        return Ok(None);
                    }
                    buffer[..8].copy_from_slice(&packet[8..16]);
                    if connect {
                        buffer[8..16].fill(connect_count);
                        Ok(Some(16))
                    } else {
                        assert_eq!(packet[..8], [2; 8]);
                        buffer[8..20].fill(0);
                        buffer[8..12].copy_from_slice(&90_u32.to_be_bytes());
                        Ok(Some(20))
                    }
                },
            )?;
            assert_eq!(reply.interval, Duration::from_secs(90));
            let times: Vec<_> = sent.iter().map(|(time, _)| *time).collect();
            if lose_connect {
                assert_eq!(times, [0, 15, 15, 30]);
                assert_eq!(sent[0].1, sent[1].1);
                assert_eq!(sent[2].1, sent[3].1);
            } else {
                assert_eq!(times, [0, 0, 15, 45, 105, 105]);
                assert_eq!(sent[1].1[..8], [1; 8]);
                assert_eq!(sent[1].1, sent[2].1);
                assert_eq!(sent[1].1, sent[3].1);
            }
        }
        Ok(())
    }
}
