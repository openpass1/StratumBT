//! BEP 3, 7 and 23 HTTP announces. The parent validates the URL and
//! supplies pinned endpoints. Keep the original URL for Host, SNI and TLS.
use std::{
    fmt::Write,
    io,
    net::{IpAddr, SocketAddr},
    sync::{Arc, atomic::AtomicBool},
    time::Duration,
};

use percent_encoding::{NON_ALPHANUMERIC, percent_encode};
use reqwest::{
    Client, ClientBuilder, StatusCode,
    dns::{Addrs, Name, Resolve, Resolving},
};
use url::Url;

use super::{Announce, Event, Reply, compact, invalid};
use crate::{
    bencode::{Value, parse},
    network::cancel,
};

const BODY_LIMIT: usize = 128 * 1024;

pub(super) fn announce(
    url: &Url,
    request: &Announce,
    timeout: Duration,
    remotes: Vec<SocketAddr>,
    stop: &AtomicBool,
) -> io::Result<Reply> {
    send(url, request, timeout, remotes, stop, Client::builder())
}

// A conventional override falls back to system DNS for unexpected names.
// This per-announce resolver has no fallback, even on a connection retry.
struct Pinned {
    name: String,
    addresses: Vec<SocketAddr>,
}

impl Resolve for Pinned {
    fn resolve(&self, name: Name) -> Resolving {
        let result = if self.name.eq_ignore_ascii_case(name.as_str()) {
            Ok(Box::new(self.addresses.clone().into_iter()) as Addrs)
        } else {
            Err(invalid("unexpected tracker hostname").into())
        };
        Box::pin(std::future::ready(result))
    }
}

// Preserve the tracker-specific query and encode the identifiers directly
// from raw octets. A space must be written as %20 and a plus as %2B.
fn target(url: &Url, request: &Announce) -> Url {
    let mut url = url.clone();
    let mut query = url.query().unwrap_or_default().to_owned();
    if !query.is_empty() && !query.ends_with('&') {
        query.push('&');
    }
    write!(
        query,
        "info_hash={}&peer_id={}&port={}&uploaded={}&downloaded={}&left={}&compact=1&numwant={}&key={}",
        percent_encode(&request.info_hash, NON_ALPHANUMERIC),
        percent_encode(&request.peer_id, NON_ALPHANUMERIC),
        request.port,
        request.uploaded,
        request.downloaded,
        request.left,
        request.num_want,
        request.key
    )
    .unwrap();
    query.push_str(match request.event {
        Event::None => "",
        Event::Started => "&event=started",
        Event::Completed => "&event=completed",
        Event::Stopped => "&event=stopped",
    });
    url.set_query(Some(&query));
    url
}

fn send(
    url: &Url,
    request: &Announce,
    timeout: Duration,
    remotes: Vec<SocketAddr>,
    stop: &AtomicBool,
    builder: ClientBuilder,
) -> io::Result<Reply> {
    let pins = Arc::new(Pinned {
        name: super::endpoint(url)?.0.to_owned(),
        addresses: remotes,
    });
    let url = target(url, request);
    cancel::run(stop, exchange(builder, url, timeout, pins))
}

// A reqwest::Error may contain the passkey, info_hash and peer_id. Never
// attach it (or a remote error body) to public errors, even as a source.
fn transport(error: reqwest::Error) -> io::Error {
    if error.is_timeout() {
        io::Error::new(io::ErrorKind::TimedOut, "tracker request timed out")
    } else {
        io::Error::other("tracker HTTP transport failed")
    }
}

async fn exchange(
    builder: ClientBuilder,
    url: Url,
    timeout: Duration,
    pins: Arc<Pinned>,
) -> io::Result<Reply> {
    let client = builder
        .tls_backend_rustls()
        .tls_sslkeylogfile(false)
        .dns_resolver(pins.clone())
        .no_proxy()
        .redirect(reqwest::redirect::Policy::none())
        .retry(reqwest::retry::never())
        .http1_only()
        .http1_max_headers(64)
        .no_gzip()
        .no_brotli()
        .no_zstd()
        .no_deflate()
        .timeout(timeout)
        .build()
        .map_err(transport)?;
    let mut response = client.get(url).send().await.map_err(transport)?;
    if !response
        .remote_addr()
        .is_some_and(|remote| pins.addresses.contains(&remote))
    {
        return Err(invalid("unexpected tracker endpoint"));
    }
    if response.status() != StatusCode::OK {
        return Err(io::Error::new(
            io::ErrorKind::InvalidData,
            format!("tracker returned HTTP {}", response.status().as_u16()),
        ));
    }
    if response
        .headers()
        .contains_key(reqwest::header::CONTENT_ENCODING)
    {
        return Err(invalid("unexpected tracker content encoding"));
    }
    if response
        .content_length()
        .is_some_and(|n| n > BODY_LIMIT as u64)
    {
        return Err(invalid("oversized tracker reply"));
    }
    let mut body = Vec::new();
    while let Some(chunk) = response.chunk().await.map_err(transport)? {
        if chunk.len() > BODY_LIMIT - body.len() {
            return Err(invalid("oversized tracker reply"));
        }
        body.extend_from_slice(&chunk);
    }
    decode(&body)
}

fn number(value: &Value<'_>) -> io::Result<u32> {
    value
        .int()
        .and_then(|n| n.try_into().ok())
        .ok_or_else(|| invalid("invalid tracker number"))
}

fn listed(peer: &Value<'_>) -> io::Result<SocketAddr> {
    let ip = peer
        .get(b"ip")
        .and_then(Value::bytes)
        .and_then(|s| std::str::from_utf8(s).ok())
        .and_then(|s| s.parse::<IpAddr>().ok())
        .ok_or_else(|| invalid("invalid tracker peer address"))?;
    let port = peer
        .get(b"port")
        .and_then(Value::int)
        .and_then(|n| u16::try_from(n).ok())
        .ok_or_else(|| invalid("invalid tracker peer port"))?;
    if let Some(id) = peer.get(b"peer id")
        && id.bytes().is_none_or(|id| id.len() != 20)
    {
        return Err(invalid("invalid tracker peer id"));
    }
    Ok(SocketAddr::new(ip, port))
}

fn decode(data: &[u8]) -> io::Result<Reply> {
    let root = parse(data)?;
    if root.get(b"failure reason").is_some() {
        return Err(invalid("tracker rejected announce"));
    }
    let value = |key: &[u8]| root.get(key).map(number).transpose();
    let seconds = value(b"interval")?
        .filter(|&n| n > 0)
        .ok_or_else(|| invalid("missing or invalid tracker interval"))?;
    let seconds = seconds.max(value(b"min interval")?.unwrap_or_default());
    let mut peers = match root.get(b"peers") {
        Some(Value::Bytes(bytes)) => compact(bytes, false)?,
        Some(Value::List(list)) if list.len() <= 2048 => {
            list.iter().map(listed).collect::<io::Result<Vec<_>>>()?
        }
        None if root.get(b"peers6").is_some() => Vec::new(),
        _ => return Err(invalid("missing or invalid tracker peers")),
    };
    if let Some(v6) = root.get(b"peers6") {
        peers.extend(compact(
            v6.bytes().ok_or_else(|| invalid("invalid peers6"))?,
            true,
        )?);
    }
    Ok(Reply {
        interval: Duration::from_secs(u64::from(seconds)),
        complete: value(b"complete")?,
        incomplete: value(b"incomplete")?,
        peers,
    })
}

#[cfg(test)]
mod tests {
    use super::*;
    use rustls::{
        ServerConfig, ServerConnection, StreamOwned,
        pki_types::{CertificateDer, PrivatePkcs8KeyDer},
    };
    use std::{
        io::{BufRead, BufReader, Write},
        net::{Ipv4Addr, TcpListener, TcpStream},
        thread,
        time::Instant,
    };

    const LIMIT: Duration = Duration::from_secs(5);
    // Private CA confined to these tests. The leaf key uses the public test
    // seed [b'S'; 32]. The two leaves differ only in their IP SAN and serial.
    const CA: &[u8] = include_bytes!("../../tests/fixtures/loopback-ca.der");
    const KEY: &[u8] = include_bytes!("../../tests/fixtures/loopback-test-key.der");
    const MATCH: &[u8] = include_bytes!("../../tests/fixtures/127.0.0.1.der");
    const WRONG: &[u8] = include_bytes!("../../tests/fixtures/127.0.0.2.der");

    fn accept(listener: &TcpListener) -> io::Result<TcpStream> {
        let deadline = Instant::now() + LIMIT;
        let stream = loop {
            match listener.accept() {
                Ok((socket, _)) => break socket,
                Err(e) if e.kind() == io::ErrorKind::WouldBlock && Instant::now() < deadline => {
                    thread::sleep(Duration::from_millis(2));
                }
                Err(e) => return Err(e),
            }
        };
        stream.set_nonblocking(false)?;
        stream.set_read_timeout(Some(LIMIT))?;
        stream.set_write_timeout(Some(LIMIT))?;
        Ok(stream)
    }

    fn tls(cert: &'static [u8], trust_test_ca: bool) -> io::Result<Reply> {
        let config = ServerConfig::builder_with_provider(
            rustls::crypto::aws_lc_rs::default_provider().into(),
        )
        .with_safe_default_protocol_versions()
        .unwrap()
        .with_no_client_auth()
        .with_single_cert(
            vec![CertificateDer::from(cert)],
            PrivatePkcs8KeyDer::from(KEY).into(),
        )
        .unwrap();
        let listener = TcpListener::bind((Ipv4Addr::LOCALHOST, 0))?;
        listener.set_nonblocking(true)?;
        let url = Url::parse(&format!(
            "https://{}/announce?token=private",
            listener.local_addr()?
        ))
        .unwrap();
        let request = Announce::new([0xab; 20], 6881, 1000)?;
        thread::scope(|scope| {
            let client = scope.spawn(|| {
                if trust_test_ca {
                    let ca = reqwest::Certificate::from_der(CA).unwrap();
                    send(
                        &url,
                        &request,
                        LIMIT,
                        vec![listener.local_addr()?],
                        &AtomicBool::new(false),
                        Client::builder().tls_certs_only([ca]),
                    )
                } else {
                    announce(
                        &url,
                        &request,
                        LIMIT,
                        vec![listener.local_addr()?],
                        &AtomicBool::new(false),
                    )
                }
            });
            let stream = accept(&listener)?;
            let connection = ServerConnection::new(config.into()).unwrap();
            let mut socket = StreamOwned::new(connection, stream);
            let mut reader = BufReader::new(&mut socket);
            let mut request_line = String::new();
            if reader.read_line(&mut request_line).unwrap_or_default() > 0 {
                assert!(
                    trust_test_ca && cert == MATCH,
                    "sent request before TLS validation"
                );
                assert!(request_line.starts_with("GET /announce?token=private&info_hash="));
                for line in reader.lines() {
                    if line?.is_empty() {
                        break;
                    }
                }
                let body = b"d8:intervali300e5:peers0:e";
                write!(
                    socket,
                    "HTTP/1.1 200 OK\r\nContent-Length: {}\r\n\r\n",
                    body.len()
                )?;
                socket.write_all(body)?;
                socket.flush()?;
            }
            drop(socket);
            client.join().unwrap()
        })
    }

    #[test]
    fn http_uses_only_the_pinned_endpoint_and_preserves_host() -> io::Result<()> {
        let listener = TcpListener::bind((Ipv4Addr::LOCALHOST, 0))?;
        let remote = listener.local_addr()?;
        let url = Url::parse(&format!(
            "http://tracker.invalid:{}/announce",
            remote.port()
        ))
        .unwrap();
        let request = Announce::new([0xab; 20], 6881, 1000)?;
        listener.set_nonblocking(true)?;
        thread::scope(|scope| {
            let client = scope
                .spawn(|| announce(&url, &request, LIMIT, vec![remote], &AtomicBool::new(false)));
            let mut socket = accept(&listener)?;
            let mut host = None;
            for line in BufReader::new(&socket).lines() {
                let line = line?.to_ascii_lowercase();
                if line.is_empty() {
                    break;
                }
                if let Some(value) = line.strip_prefix("host: ") {
                    host = Some(value.to_owned());
                }
            }
            assert_eq!(host.unwrap(), format!("tracker.invalid:{}", remote.port()));
            let body = b"d8:intervali100e5:peers0:e";
            write!(
                socket,
                "HTTP/1.1 200 OK\r\nContent-Length: {}\r\n\r\n",
                body.len()
            )?;
            socket.write_all(body)?;
            assert_eq!(client.join().unwrap()?.interval, Duration::from_secs(100));
            Ok(())
        })
    }

    #[test]
    fn https_requires_trusted_chain_and_matching_ip() -> io::Result<()> {
        assert_eq!(tls(MATCH, true)?.interval, Duration::from_secs(300));
        for err in [
            tls(MATCH, false).unwrap_err(),
            tls(WRONG, true).unwrap_err(),
        ] {
            assert_eq!(err.kind(), io::ErrorKind::Other);
            assert!(!format!("{err:?}").contains("private"));
        }
        Ok(())
    }

    #[test]
    fn protocol_errors_never_return_partial_peers_or_untrusted_text() {
        for data in [
            b"d14:failure reason7:privatee".as_slice(),
            b"d8:intervali10e5:peers0:14:failure reason7:privatee",
            b"d8:intervali1ee",
            b"d5:peers0:e",
            b"d8:intervali0e5:peers0:e",
            b"d8:intervali-1e5:peers0:e",
            b"d8:intervali1e12:min intervali-1e5:peers0:e",
            b"d8:intervali1e8:completei-1e5:peers0:e",
            b"d8:intervali1e10:incompletei4294967296e5:peers0:e",
            b"d8:intervali1e5:peers7:1234567e",
            b"d8:intervali1e5:peers0:6:peers61:xe",
            b"d8:intervali1e5:peersld2:ip9:localhost4:porti80eeee",
            b"d8:intervali1e5:peersld2:ip3:::14:porti65536eeee",
            b"d8:intervali1e5:peersld2:ip3:::14:porti80e7:peer id1:xeee",
            b"d8:intervali1e5:peers0:eprivate",
        ] {
            let error = decode(data).unwrap_err();
            assert_eq!(error.kind(), io::ErrorKind::InvalidData);
            assert!(!format!("{error:?}").contains("private"));
        }
    }
}
