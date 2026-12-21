//! All 32 contributor IDs have been used. One connection stays open, but
//! has nothing left to send. The monitor offers a new address only once.
use super::{
    Arc, BLOCK, Host, Info, Ipv4Addr, LIMIT, Layout, Monitor, Mutex, Network, Peer, Read, Seek,
    SocketAddr, SwarmOptions, TcpListener, TcpStream, Write, accept, io, sha1, thread,
};

struct Full {
    host: Host,
    initial: Vec<SocketAddr>,
    early: Option<SocketAddr>,
    requests: Mutex<Vec<u32>>,
}

impl Monitor for Full {
    fn group_started(&self) {
        self.host.group_started();
    }

    fn peer_connected(&self, addr: SocketAddr) {
        self.host.peer_connected(addr);
    }

    fn peers(&self, peers: &[Peer]) {
        if peers.is_empty() {
            self.host.peers(peers);
        } else if peers.len() == 32
            && peers[0].connected
            && peers[1..].iter().all(|p| !p.connected && !p.connecting)
        {
            let mut t = self.host.trace.lock().unwrap();
            if !t.events.contains(&"alone") {
                t.events.push("alone");
            }
        }
    }

    fn replacement_candidates(&self, attempted: &[SocketAddr], limit: usize) -> Vec<SocketAddr> {
        let mut t = self.host.trace.lock().unwrap();
        // Both signals can arrive in either order. Neither a periodic poll
        // nor a failed handshake alone makes the new address available.
        if t.events.last() != Some(&"alone") || t.reads != [0, 1, 0] {
            return Vec::new();
        }
        assert_eq!(attempted, self.initial);
        assert!(limit > 0);
        t.events.push("offered");
        vec![self.host.peers[1]]
    }

    fn exhausted(&self) {
        self.host.exhausted();
    }

    fn retry_delay(&self, failures: u32) -> Option<super::Duration> {
        let delay = self.host.retry_delay(failures);
        if self.early.is_some() {
            // The first replacement will be overtaken by an early discovery.
            // A failed early handshake must not lose the single-use spare.
            (failures <= 2).then_some(super::Duration::from_millis(250))
        } else {
            delay
        }
    }

    fn fresh_candidates(&self) -> Vec<SocketAddr> {
        let mut trace = self.host.trace.lock().unwrap();
        if let Some(early) = self.early
            && trace.delays == [1]
            && !trace.events.contains(&"early")
        {
            trace.events.push("early");
            return vec![early];
        }
        Vec::new()
    }

    fn requested(&self, bytes: u32) {
        self.requests.lock().unwrap().push(bytes);
    }
}

// Advertise only P0 from the original peer, both pieces from the replacement.
// Keep the socket open so EOF cannot accidentally trigger the rotation.
fn serve(listener: TcpListener, index: u32, data: &[u8]) -> io::Result<TcpStream> {
    let mut socket = accept(listener)?;
    socket.set_read_timeout(Some(LIMIT))?;
    socket.set_write_timeout(Some(LIMIT))?;
    let mut hello = [0; 68];
    socket.read_exact(&mut hello)?;
    assert_eq!(&hello[..20], b"\x13BitTorrent protocol");
    hello[48..].fill(10 + index as u8);
    socket.write_all(&hello)?;
    let mut interested = [0; 5];
    socket.read_exact(&mut interested)?;
    assert_eq!(interested, [0, 0, 0, 1, 2]);
    let mask = if index == 0 { 0x80 } else { 0xc0 };
    socket.write_all(&[0, 0, 0, 2, 5, mask, 0, 0, 0, 1, 1])?;
    let mut request = [0; 17];
    socket.read_exact(&mut request)?;
    assert_eq!(&request[..5], &[0, 0, 0, 13, 6]);
    assert_eq!(request[5..9], index.to_be_bytes());
    assert_eq!(request[9..13], [0; 4]);
    assert_eq!(request[13..], (BLOCK as u32).to_be_bytes());
    let mut reply = (9 + BLOCK as u32).to_be_bytes().to_vec();
    reply.push(7);
    reply.extend_from_slice(&request[5..13]);
    reply.extend_from_slice(data);
    socket.write_all(&reply)?;
    Ok(socket)
}

#[test]
fn peer_33_replaces_a_full_group_with_no_missing_pieces_to_offer() -> io::Result<()> {
    replace(false)
}

#[test]
fn an_early_handshake_failure_preserves_the_single_use_replacement() -> io::Result<()> {
    replace(true)
}

fn replace(early: bool) -> io::Result<()> {
    let early_peer = early
        .then(|| TcpListener::bind((Ipv4Addr::LOCALHOST, 0)))
        .transpose()?;
    let mut data = vec![1; BLOCK * 2];
    data[BLOCK..].fill(2);
    let len = data.len() as u64;
    let mut raw =
        format!("d6:lengthi{len}e4:name1:x12:piece lengthi{BLOCK}e6:pieces40:").into_bytes();
    for piece in data.chunks(BLOCK) {
        raw.extend_from_slice(&sha1(piece));
    }
    raw.push(b'e');
    let hash = sha1(&raw);
    let info = Info::parse(hash, &raw)?;
    let layout = Layout::new(&info, &[(0, len)], &[])?;
    let file = tempfile::tempfile()?;
    file.set_len(len)?;
    let mut sockets = (0..33)
        .map(|_| TcpListener::bind((Ipv4Addr::LOCALHOST, 0)))
        .collect::<io::Result<Vec<_>>>()?;
    let b = sockets.pop().unwrap();
    let initial = sockets
        .iter()
        .map(TcpListener::local_addr)
        .collect::<io::Result<Vec<_>>>()?;
    let a = sockets.remove(0);
    let monitor = Arc::new(Full {
        host: Host {
            file: Mutex::new(file),
            trace: Mutex::default(),
            peers: [a.local_addr()?, b.local_addr()?],
            piece_size: BLOCK,
            hash: data_encoding::HEXLOWER.encode(&hash),
        },
        initial,
        early: early_peer
            .as_ref()
            .map(TcpListener::local_addr)
            .transpose()?,
        requests: Mutex::default(),
    });
    let options = SwarmOptions {
        timeout: LIMIT,
        network: Network {
            monitor: Some(monitor.clone()),
            peer_id: Some([9; 20]),
            ..Default::default()
        },
        ..Default::default()
    };

    let mut progress = Vec::new();
    let result = thread::scope(|scope| {
        let refusals = scope.spawn(|| {
            for socket in sockets {
                let mut connection = accept(socket)?;
                connection.set_read_timeout(Some(LIMIT))?;
                connection.read_exact(&mut [0; 68])?;
            }
            Ok::<_, io::Error>(())
        });
        let sources = scope.spawn(|| {
            let first = serve(a, 0, &data[..BLOCK])?;
            if let Some(c) = early_peer {
                let mut socket = accept(c)?;
                socket.set_read_timeout(Some(LIMIT))?;
                socket.read_exact(&mut [0; 68])?;
            }
            let second = serve(b, 1, &data[BLOCK..])?;
            Ok::<_, io::Error>((first, second))
        });
        let result = info.torrent()?.download_storage(
            &monitor.initial,
            &layout,
            &monitor.host,
            &options,
            |p| {
                if !p.checking {
                    progress.push(p.verified_bytes);
                }
            },
        );
        refusals.join().unwrap()?;
        sources.join().unwrap()?;
        result
    })?;

    assert_eq!(progress, [0, BLOCK as u64, len]);
    assert!(result.verified.has_piece(0) && result.verified.has_piece(1));
    let changes = if early { 2 } else { 1 };
    assert_eq!(result.stats.reconnections, changes);
    assert_eq!(result.stats.addresses, [monitor.host.peers[1]]);
    assert_eq!(result.stats.by_peer, [BLOCK as u64]);
    assert_eq!(result.stats.network_bytes, len);
    assert_eq!(*monitor.requests.lock().unwrap(), [BLOCK as u32; 2]);
    let trace = monitor.host.trace.lock().unwrap();
    let mut events = vec![
        "started",
        "connected",
        "alone",
        "offered",
        "drained",
        "exhausted",
        "retry",
    ];
    if early {
        events.extend([
            "early",
            "revalidated",
            "started",
            "drained",
            "exhausted",
            "retry",
        ]);
    }
    events.extend(["revalidated", "started", "connected", "drained"]);
    assert_eq!(trace.events, events);
    assert_eq!(trace.exhausted, vec![(3, 1); changes as usize]);
    assert_eq!(trace.delays, (1..=changes).collect::<Vec<_>>());
    let mut checks = vec![0];
    checks.extend(std::iter::repeat_n(3, changes as usize));
    assert_eq!(trace.checks, checks);
    assert_eq!(trace.revalidated, vec![(3, 1); changes as usize]);
    assert_eq!(trace.reads, [0, 1, 0, 1]);
    assert_eq!(trace.writes, [0, 1]);
    let mut file = monitor.host.file.lock().unwrap();
    file.rewind()?;
    let mut bytes = Vec::new();
    file.read_to_end(&mut bytes)?;
    assert!(bytes == data, "payload differs from the original");
    Ok(())
}
