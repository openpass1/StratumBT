//! Two BEP 3 endpoints on one loopback HTTP listener.
use std::{
    net::SocketAddr,
    sync::atomic::{AtomicBool, Ordering},
    time::Duration,
};

use anyhow::{Context, Result, bail, ensure};
use tokio::{
    io::{AsyncReadExt, AsyncWriteExt},
    net::{TcpListener, TcpStream},
    time::timeout,
};

fn reply(peer: SocketAddr, interval: u32, complete: u32) -> Vec<u8> {
    let mut body = format!("d8:completei{complete}e8:intervali{interval}e").into_bytes();
    let SocketAddr::V4(addr) = peer else {
        unreachable!("IPv4 fixture")
    };
    body.extend_from_slice(b"5:peers6:");
    body.extend(addr.ip().octets());
    body.extend(peer.port().to_be_bytes());
    body.push(b'e');
    body
}

async fn target(socket: &mut TcpStream) -> Result<String> {
    let mut buf = [0; 8192];
    let mut len = 0;
    while !buf[..len].ends_with(b"\r\n\r\n") {
        let n = socket.read(&mut buf[len..]).await?;
        ensure!(n > 0, "incomplete or oversized tracker request");
        len += n;
    }
    let line = std::str::from_utf8(&buf[..len])?
        .lines()
        .next()
        .context("missing request")?;
    let uri = line
        .strip_prefix("GET ")
        .and_then(|s| s.strip_suffix(" HTTP/1.1"));
    Ok(uri.context("invalid tracker request line")?.to_owned())
}

#[derive(Clone, Copy, Debug)]
enum Stage {
    Start,
    Refresh,
    Failover,
    Complete,
    Stop(u8),
}

pub(super) async fn tracker(
    listener: TcpListener,
    first: SocketAddr,
    second: SocketAddr,
    length: u64,
    accepted: u64,
    disconnected: &AtomicBool,
) -> Result<()> {
    use self::Stage::*;
    ensure!(
        first != second && accepted > 0 && accepted < length,
        "invalid trial"
    );
    for addr in [listener.local_addr()?, first, second] {
        ensure!(
            addr.ip().is_loopback() && addr.port() != 0,
            "loopback required"
        );
    }
    let mut stage = Start;
    let mut identity = None;
    let mut previous = (0, length);
    let deadline = tokio::time::Instant::now() + Duration::from_secs(20);
    loop {
        let (mut socket, remote) = tokio::time::timeout_at(deadline, listener.accept())
            .await
            .with_context(|| format!("missing tracker event at {stage:?}"))??;
        ensure!(remote.ip().is_loopback(), "nonlocal tracker client");
        let uri = timeout(Duration::from_secs(3), target(&mut socket)).await??;
        let (path, query) = uri.split_once('?').context("missing query")?;
        let field = |key| {
            query
                .split('&')
                .filter_map(|s| s.split_once('='))
                .find_map(|(k, v)| (k == key).then_some(v))
        };
        let required = |key| {
            field(key)
                .filter(|v| !v.is_empty())
                .context("missing announce field")
        };
        // Compare encoded values in memory. Never print the query or identifiers.
        let id = [
            required("info_hash")?,
            required("peer_id")?,
            required("port")?,
            required("key")?,
        ]
        .map(str::to_owned);
        ensure!(
            *identity.get_or_insert_with(|| id.clone()) == id,
            "session identity changed"
        );
        let down = required("downloaded")?.parse::<u64>()?;
        let left = required("left")?.parse::<u64>()?;
        // Downloaded advances on accepted blocks, left only after verification.
        ensure!(
            down >= previous.0 && down <= length && left <= previous.1 && left >= length - down,
            "inconsistent tracker counters at {stage:?}"
        );
        previous = (down, left);
        let body = match (stage, path, field("event")) {
            (Start, "/primary", Some("started")) => {
                ensure!(previous == (0, length), "incorrect initial counters");
                stage = Refresh;
                reply(first, 1, 1)
            }
            // A short reannounce can precede disk confirmation or arrive
            // before the first peer's FIN reaches the coordinator.
            (Refresh, "/primary", None)
                if down < accepted
                    || left > length - accepted
                    || !disconnected.load(Ordering::Acquire) =>
            {
                reply(first, 1, 1)
            }
            (Refresh, "/primary", None) if previous == (accepted, length - accepted) => {
                stage = Failover;
                b"d14:failure reason4:busye".to_vec()
            }
            (Failover, "/fallback", Some("started")) => {
                ensure!(
                    previous == (accepted, length - accepted),
                    "incorrect failover counters"
                );
                stage = Complete;
                reply(second, 300, 2)
            }
            (Complete, "/fallback", Some("completed")) => {
                ensure!(previous == (length, 0), "incorrect completion counters");
                stage = Stop(0);
                reply(second, 300, 3)
            }
            (Stop(mask), "/primary" | "/fallback", Some("stopped")) => {
                let bit = if path == "/primary" { 1 } else { 2 };
                ensure!(mask & bit == 0, "duplicate stopped");
                ensure!(
                    previous == (length, 0) && required("numwant")? == "0",
                    "incorrect stop counters"
                );
                stage = Stop(mask | bit);
                b"d8:intervali300e5:peers0:e".to_vec()
            }
            _ => bail!("unexpected tracker event at {stage:?}"),
        };
        let mut response = format!(
            "HTTP/1.1 200 OK\r\nConnection: close\r\nContent-Length: {}\r\n\r\n",
            body.len()
        )
        .into_bytes();
        response.extend(body);
        timeout(Duration::from_secs(3), socket.write_all(&response)).await??;
        if matches!(stage, Stop(3)) {
            return Ok(());
        }
    }
}
