//! Scripted BEP 15 trackers. Tests exchange real loopback datagrams and
//! inspect the wire layout independently of the client's packet writer.
use std::{
    io::{self, ErrorKind},
    net::{IpAddr, Ipv4Addr, Ipv6Addr, SocketAddr, UdpSocket},
    sync::mpsc,
    thread,
    time::{Duration, Instant},
};

use shardis_engine::tracker::{Announce, Event, Reply, announce};
use url::Url;

const V4: IpAddr = IpAddr::V4(Ipv4Addr::LOCALHOST);
const V6: IpAddr = IpAddr::V6(Ipv6Addr::LOCALHOST);
const ID: [u8; 8] = [0x80, 1, 2, 3, 4, 5, 6, 0xff];
const LIMIT: Duration = Duration::from_secs(3);

fn request(event: Event) -> Announce {
    Announce {
        info_hash: [0xff; 20],
        peer_id: [0x42; 20],
        port: 43210,
        uploaded: (1 << 40) + 99,
        downloaded: (1 << 38) + 42,
        left: if event == Event::Completed {
            0
        } else {
            (1 << 39) + 73
        },
        event,
        key: 0x89abcdef,
        num_want: 75,
    }
}

fn serve(
    ip: IpAddr,
    path: &str,
    request: &Announce,
    script: impl FnOnce(UdpSocket) -> io::Result<()> + Send,
) -> io::Result<Reply> {
    let socket = UdpSocket::bind((ip, 0))?;
    socket.set_read_timeout(Some(LIMIT))?;
    socket.set_write_timeout(Some(LIMIT))?;
    let url = Url::parse(&format!("udp://{}{path}", socket.local_addr()?)).unwrap();
    thread::scope(|s| {
        let worker = s.spawn(|| script(socket));
        let result = announce(&url, request, LIMIT);
        worker.join().unwrap().unwrap();
        result
    })
}

fn receive(socket: &UdpSocket) -> io::Result<(Vec<u8>, SocketAddr)> {
    let mut packet = vec![0; 4096];
    let (n, from) = socket.recv_from(&mut packet)?;
    packet.truncate(n);
    assert!(from.ip().is_loopback());
    Ok((packet, from))
}

fn response(action: u32, packet: &[u8], data: &[u8]) -> Vec<u8> {
    [&action.to_be_bytes(), &packet[12..16], data].concat()
}

fn connect(socket: &UdpSocket) -> io::Result<(Vec<u8>, SocketAddr)> {
    let (first, addr) = receive(socket)?;
    assert_eq!(first.len(), 16);
    assert_eq!(&first[..12], &[0, 0, 4, 23, 39, 16, 25, 128, 0, 0, 0, 0]);
    // Both an unrelated endpoint with the right transaction ID and the
    // right endpoint with an unrelated ID must be ignored.
    let other = UdpSocket::bind((addr.ip(), 0))?;
    let mut error = response(3, &first, b"wrong transaction");
    other.send_to(&error, addr)?;
    error[4] ^= 0xff;
    socket.send_to(&error, addr)?;
    socket.send_to(&[0; 7], addr)?;
    socket.send_to(&response(0, &first, &ID), addr)?;
    let (second, from) = receive(socket)?;
    assert_eq!(from, addr);
    assert_eq!(second[..8], ID);
    assert_eq!(second[8..12], 1_u32.to_be_bytes());
    // A duplicated connect reply arrives during the announce transaction.
    socket.send_to(&response(0, &first, &ID), addr)?;
    Ok((second, addr))
}

fn round_trip(ip: IpAddr, path: &str, event: Event, code: u32) -> io::Result<()> {
    let req = request(event);
    let reply = serve(ip, path, &req, |socket| {
        let (packet, addr) = connect(&socket)?;
        assert_eq!(packet[16..36], req.info_hash);
        assert_eq!(packet[36..56], req.peer_id);
        assert_eq!(packet[56..64], req.downloaded.to_be_bytes());
        assert_eq!(packet[64..72], req.left.to_be_bytes());
        assert_eq!(packet[72..80], req.uploaded.to_be_bytes());
        assert_eq!(packet[80..84], code.to_be_bytes());
        assert_eq!(packet[84..88], [0; 4]);
        assert_eq!(packet[88..92], req.key.to_be_bytes());
        assert_eq!(packet[92..96], 75_u32.to_be_bytes());
        assert_eq!(packet[96..98], req.port.to_be_bytes());
        let mut options = &packet[98..];
        let mut data = Vec::new();
        while !options.is_empty() {
            assert_eq!(options[0], 2);
            let end = 2 + usize::from(options[1]);
            data.extend_from_slice(&options[2..end]);
            options = &options[end..];
        }
        assert_eq!(data, path.as_bytes());
        let mut payload = [1200_u32, 4, 75].map(u32::to_be_bytes).concat();
        match ip {
            IpAddr::V4(ip) => payload.extend_from_slice(&ip.octets()),
            IpAddr::V6(ip) => payload.extend_from_slice(&ip.octets()),
        }
        payload.extend_from_slice(&51000_u16.to_be_bytes());
        socket.send_to(&response(1, &packet, &payload), addr)?;
        Ok(())
    })?;
    assert_eq!(reply.interval, Duration::from_secs(1200));
    assert_eq!(reply.complete, Some(75));
    assert_eq!(reply.incomplete, Some(4));
    assert_eq!(reply.peers, [SocketAddr::new(ip, 51000)]);
    Ok(())
}

#[test]
fn v4_transactions_events_and_chunked_url_data() -> io::Result<()> {
    round_trip(V4, "", Event::None, 0)?;
    round_trip(V4, "/announce", Event::Completed, 1)?;
    let path = format!("/a%2Fb/{}?a=%2B&a=b+c", "x".repeat(512));
    round_trip(V4, &path, Event::Started, 2)?;
    round_trip(V4, "/announce", Event::Stopped, 3)
}

#[test]
fn v6_uses_the_same_announce_layout_and_18_byte_endpoints() -> io::Result<()> {
    round_trip(V6, "/announce", Event::Started, 2)
}

#[test]
fn rejects_truncated_wrong_action_and_oversized_replies_without_echoing_errors() {
    for (connecting, action, payload) in [
        (true, 0, vec![0; 7]),
        (true, 3, b"secret tracker error".to_vec()),
        (false, 3, b"secret tracker error".to_vec()),
        (false, 2, vec![1; 12]),
        (false, 1, vec![1; 11]),
        (false, 1, vec![0; 12]),
        (false, 1, vec![1; 13]),
        (false, 1, vec![1; 12 + 2049 * 6]),
    ] {
        let error = serve(V4, "/private-key", &request(Event::Started), |socket| {
            let (packet, addr) = if connecting {
                receive(&socket)?
            } else {
                connect(&socket)?
            };
            socket.send_to(&response(action, &packet, &payload), addr)?;
            Ok(())
        })
        .expect_err("bad reply accepted");
        assert_eq!(error.kind(), ErrorKind::InvalidData);
        let message = format!("{error} {error:?}");
        assert!(!message.contains("secret"));
        assert!(!message.contains("private-key"));
    }
}

#[test]
fn stale_traffic_cannot_extend_the_deadline() -> io::Result<()> {
    let socket = UdpSocket::bind((V4, 0))?;
    socket.set_read_timeout(Some(LIMIT))?;
    let url = Url::parse(&format!("udp://{}/announce", socket.local_addr()?)).unwrap();
    let (done, finished) = mpsc::channel::<()>();
    let timeout = Duration::from_millis(250);
    thread::scope(|s| {
        let worker = s.spawn(move || -> io::Result<()> {
            let (packet, addr) = connect(&socket)?;
            let mut stale = response(1, &packet, &[1; 12]);
            stale[4] ^= 0xff;
            for _ in 0..200 {
                socket.send_to(&stale, addr)?;
                if finished.recv_timeout(Duration::from_millis(10))
                    != Err(mpsc::RecvTimeoutError::Timeout)
                {
                    break;
                }
            }
            Ok(())
        });
        let start = Instant::now();
        let result = announce(&url, &request(Event::Started), timeout);
        let elapsed = start.elapsed();
        drop(done);
        worker.join().unwrap()?;
        assert_eq!(
            result.expect_err("stale transaction accepted").kind(),
            ErrorKind::TimedOut
        );
        assert!(elapsed >= timeout && elapsed < Duration::from_millis(1500));
        Ok(())
    })
}
