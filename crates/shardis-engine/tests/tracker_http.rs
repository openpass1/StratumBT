//! Exercise the public announce entry point against a real loopback tracker.
use std::{
    io::{self, BufRead, BufReader, ErrorKind, Write},
    net::{Ipv4Addr, SocketAddr, TcpListener},
    thread,
    time::{Duration, Instant},
};

use shardis_engine::tracker::{Announce, Event, Reply, announce};
use url::Url;

const LIMIT: Duration = Duration::from_secs(5);

fn exchange(
    request: &Announce,
    response: &[u8],
    timeout: Duration,
) -> io::Result<(String, io::Result<Reply>)> {
    let listener = TcpListener::bind((Ipv4Addr::LOCALHOST, 0))?;
    listener.set_nonblocking(true)?;
    let url = Url::parse(&format!(
        "http://{}/a%2Fb?passkey=private%2B%26%2F",
        listener.local_addr()?
    ))
    .unwrap();
    thread::scope(|scope| {
        let client = scope.spawn(|| announce(&url, request, timeout));
        let deadline = Instant::now() + LIMIT;
        let mut socket = loop {
            match listener.accept() {
                Ok((socket, _)) => break socket,
                Err(e) if e.kind() == ErrorKind::WouldBlock && Instant::now() < deadline => {
                    thread::sleep(Duration::from_millis(2));
                }
                Err(e) => return Err(e),
            }
        };
        socket.set_nonblocking(false)?;
        socket.set_read_timeout(Some(LIMIT))?;
        socket.set_write_timeout(Some(LIMIT))?;
        let mut reader = BufReader::new(&socket);
        let mut line = String::new();
        reader.read_line(&mut line)?;
        for header in reader.lines() {
            let header = header?.to_ascii_lowercase();
            if header.is_empty() {
                break;
            }
            assert!(!header.starts_with("authorization:"));
            assert!(!header.starts_with("cookie:"));
            assert!(!header.starts_with("accept-encoding:"));
        }
        // Keep the connection open. A truncated body must hit the request
        // deadline, and an excessive Content-Length must fail immediately.
        socket.write_all(response)?;
        Ok((line, client.join().unwrap()))
    })
}

fn ok(body: &[u8]) -> Vec<u8> {
    let mut response =
        format!("HTTP/1.1 200 OK\r\nContent-Length: {}\r\n\r\n", body.len()).into_bytes();
    response.extend_from_slice(body);
    response
}

#[test]
fn binary_identifiers_and_tracker_query_survive_http_announce() -> io::Result<()> {
    let mut request = Announce::new([0xff; 20], 6881, 50)?;
    request.info_hash[..6].copy_from_slice(b"\x00 +%&=");
    request.peer_id = [0x80; 20];
    request.uploaded = 1 << 40;
    request.downloaded = 27;
    request.num_want = 16;
    request.key = 1234;
    let mut body =
        b"d8:intervali90e12:min intervali120e8:completei27e10:incompletei7e5:peers6:".to_vec();
    body.extend_from_slice(&[127, 0, 0, 1, 0x1a, 0xe1]);
    body.extend_from_slice(b"6:peers618:");
    body.extend_from_slice(&1u128.to_be_bytes());
    body.extend_from_slice(&6882u16.to_be_bytes());
    body.push(b'e');
    let (line, reply) = exchange(&request, &ok(&body), LIMIT)?;
    assert_eq!(
        line,
        format!(
            "GET /a%2Fb?passkey=private%2B%26%2F&info_hash=%00%20%2B%25%26%3D{}&peer_id={}&port=6881&uploaded=1099511627776&downloaded=27&left=50&compact=1&numwant=16&key=1234&event=started HTTP/1.1\r\n",
            "%FF".repeat(14),
            "%80".repeat(20)
        )
    );
    let reply = reply?;
    assert_eq!(reply.interval, Duration::from_secs(120));
    assert_eq!(reply.complete, Some(27));
    assert_eq!(reply.incomplete, Some(7));
    assert_eq!(
        reply.peers,
        [
            "127.0.0.1:6881".parse::<SocketAddr>().unwrap(),
            "[::1]:6882".parse().unwrap(),
        ]
    );
    Ok(())
}

#[test]
fn listed_peers_are_local_unique_and_event_is_optional() -> io::Result<()> {
    let mut request = Announce::new([0; 20], 6881, 0)?;
    let reply = ok(b"d8:intervali30e5:peersl\
        d2:ip9:127.0.0.14:porti3333e7:peer id20:12345678901234567890e\
        d2:ip9:127.0.0.14:porti3333ee\
        d2:ip9:192.0.2.14:porti1234ee\
        d2:ip3:::14:porti0ee\
        d2:ip3:::14:porti4444eeee");
    for (event, suffix) in [
        (Event::Completed, "&event=completed"),
        (Event::Stopped, "&event=stopped"),
        (Event::None, ""),
    ] {
        request.event = event;
        let (line, result) = exchange(&request, &reply, LIMIT)?;
        assert!(line.ends_with(&format!("&key={}{suffix} HTTP/1.1\r\n", request.key)));
        let result = result?;
        assert_eq!(result.complete, None);
        assert_eq!(result.incomplete, None);
        assert_eq!(
            result.peers,
            [
                "127.0.0.1:3333".parse::<SocketAddr>().unwrap(),
                "[::1]:4444".parse().unwrap(),
            ]
        );
    }
    Ok(())
}

#[test]
fn redirects_status_and_remote_errors_do_not_leak_secrets() -> io::Result<()> {
    let target = TcpListener::bind((Ipv4Addr::LOCALHOST, 0))?;
    target.set_nonblocking(true)?;
    let request = Announce::new([0; 20], 6881, 1)?;
    for response in [
        format!(
            "HTTP/1.1 302 Found\r\nLocation: http://{}/private\r\nContent-Length: 0\r\n\r\n",
            target.local_addr()?
        )
        .into_bytes(),
        b"HTTP/1.1 403 Forbidden\r\nContent-Length: 7\r\n\r\nprivate".to_vec(),
        ok(b"d14:failure reason7:privatee"),
    ] {
        let error = exchange(&request, &response, LIMIT)?.1.unwrap_err();
        assert_eq!(error.kind(), ErrorKind::InvalidData);
        assert!(!format!("{error:?}").contains("private"));
    }
    assert_eq!(target.accept().unwrap_err().kind(), ErrorKind::WouldBlock);
    Ok(())
}

#[test]
fn limits_apply_before_body_allocation_and_during_streaming() -> io::Result<()> {
    let request = Announce::new([0; 20], 6881, 1)?;
    let mut chunked = b"HTTP/1.1 200 OK\r\nTransfer-Encoding: chunked\r\n\r\n".to_vec();
    for _ in 0..2 {
        chunked.extend_from_slice(b"10000\r\n");
        chunked.extend([b'X'; 65536]);
        chunked.extend_from_slice(b"\r\n");
    }
    chunked.extend_from_slice(b"1\r\nX\r\n0\r\n\r\n");
    for body in [
        b"HTTP/1.1 200 OK\r\nContent-Length: 4294967296\r\n\r\n".as_slice(),
        &chunked,
    ] {
        let error = exchange(&request, body, LIMIT)?.1.unwrap_err();
        assert_eq!(error.kind(), ErrorKind::InvalidData);
        assert_eq!(error.to_string(), "oversized tracker reply");
    }
    let (_, reply) = exchange(
        &request,
        b"HTTP/1.1 200 OK\r\nContent-Length: 100\r\n\r\nd",
        Duration::from_millis(500),
    )?;
    let error = reply.unwrap_err();
    assert_eq!(error.kind(), ErrorKind::TimedOut);
    assert!(!format!("{error:?}").contains("private"));
    Ok(())
}
