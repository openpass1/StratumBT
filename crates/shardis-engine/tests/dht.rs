//! Independent, scripted KRPC responders. Every socket binds to loopback.

use std::{
    io::{self, ErrorKind},
    net::{IpAddr, Ipv4Addr, Ipv6Addr, SocketAddr, TcpListener, UdpSocket},
    sync::atomic::{AtomicBool, Ordering},
    thread,
    time::{Duration, Instant},
};

use shardis_engine::{dht::lookup, network::Scope};

const TARGET: [u8; 20] = [0xff; 20];
const LIMIT: Duration = Duration::from_secs(3);

fn socket() -> UdpSocket {
    let socket = UdpSocket::bind((Ipv4Addr::LOCALHOST, 0)).unwrap();
    socket.set_read_timeout(Some(LIMIT)).unwrap();
    socket
}

fn start(bootstrap: &UdpSocket, port: Option<u16>) -> io::Result<Vec<SocketAddr>> {
    lookup(
        Scope::Loopback,
        TARGET,
        &[bootstrap.local_addr()?],
        port,
        LIMIT,
        &AtomicBool::new(false),
    )
}

struct Request {
    from: SocketAddr,
    node: [u8; 20],
    tx: [u8; 4],
    body: Vec<u8>,
}

fn read(s: &UdpSocket) -> Request {
    let mut buffer = [0; 512];
    let (n, from) = s.recv_from(&mut buffer).unwrap();
    let data = buffer[..n].strip_prefix(b"d1:ad2:id20:").unwrap();
    let (node, data) = data.split_first_chunk().unwrap();
    let (target, data) = data
        .strip_prefix(b"9:info_hash20:")
        .unwrap()
        .split_first_chunk::<20>()
        .unwrap();
    assert_eq!(target, &TARGET);
    let (data, tx) = data
        .strip_suffix(b"1:y1:qe")
        .unwrap()
        .split_last_chunk()
        .unwrap();
    let body = data.strip_suffix(b"2:roi1e1:t4:").unwrap().to_vec();
    Request {
        from,
        node: *node,
        tx: *tx,
        body,
    }
}

fn get(s: &UdpSocket) -> Request {
    let req = read(s);
    assert_eq!(req.body, b"4:wantl2:n42:n6ee1:q9:get_peers");
    req
}

fn compact(addr: SocketAddr) -> Vec<u8> {
    let mut bytes = match addr.ip() {
        IpAddr::V4(ip) => ip.octets().to_vec(),
        IpAddr::V6(ip) => ip.octets().to_vec(),
    };
    bytes.extend_from_slice(&addr.port().to_be_bytes());
    bytes
}

fn node(id: u8, s: &UdpSocket) -> Vec<u8> {
    let mut bytes = vec![id; 20];
    bytes.extend(compact(s.local_addr().unwrap()));
    bytes
}

fn reply(tx: [u8; 4], id: u8, fields: &[u8]) -> Vec<u8> {
    [
        b"d1:rd2:id20:".as_slice(),
        &[id; 20],
        fields,
        b"e1:t4:",
        &tx,
        b"1:y1:re",
    ]
    .concat()
}

fn respond(s: &UdpSocket, req: &Request, id: u8, fields: &[u8]) {
    s.send_to(&reply(req.tx, id, fields), req.from).unwrap();
}

fn values(peers: &[SocketAddr]) -> Vec<u8> {
    let mut bytes = b"6:valuesl".to_vec();
    for &peer in peers {
        let compact = compact(peer);
        bytes.extend(format!("{}:", compact.len()).bytes());
        bytes.extend(compact);
    }
    bytes.push(b'e');
    bytes
}

fn assert_quiet(s: &UdpSocket) {
    s.set_nonblocking(true).unwrap();
    assert_eq!(
        s.recv_from(&mut [0; 512]).unwrap_err().kind(),
        ErrorKind::WouldBlock
    );
    s.set_nonblocking(false).unwrap();
}

#[test]
fn dht_follows_compact_nodes_and_announces_only_with_issuer_tokens() {
    let root = socket();
    let leaf = socket();
    let listener = TcpListener::bind((Ipv4Addr::LOCALHOST, 0)).unwrap();
    let port = listener.local_addr().unwrap().port();
    let peer = SocketAddr::from((Ipv4Addr::LOCALHOST, 6801));
    let ipv6 = SocketAddr::from((Ipv6Addr::LOCALHOST, 6802));

    thread::scope(|scope| {
        let task = scope.spawn(|| start(&root, Some(port)));
        let first = get(&root);
        let mut fields = b"5:nodes52:".to_vec();
        fields.extend(node(2, &leaf));
        fields.extend(node(2, &leaf)); // duplicate referral
        fields.extend_from_slice(b"5:token4:one\0");
        respond(&root, &first, 1, &fields);
        let second = get(&leaf);
        assert_eq!(second.from, first.from);
        assert_eq!(second.node, first.node);
        let mut fields = b"5:nodes26:".to_vec();
        fields.extend(node(1, &root)); // cycle
        fields.extend_from_slice(b"5:token4:two\xff");
        fields.extend(values(&[
            peer,
            peer,
            ipv6,
            SocketAddr::from((Ipv4Addr::LOCALHOST, 0)),
            "192.0.2.1:123".parse().unwrap(),
            "[::ffff:127.0.0.1]:1".parse().unwrap(),
        ]));
        respond(&leaf, &second, 2, &fields);
        assert_eq!(task.join().unwrap().unwrap(), [peer, ipv6]);

        for (s, original, token) in [(&root, first, b"one\0"), (&leaf, second, b"two\xff")] {
            let announcement = read(s);
            assert_eq!(announcement.from, original.from);
            assert_eq!(announcement.node, original.node);
            let mut expected = format!("4:porti{port}e5:token4:").into_bytes();
            expected.extend_from_slice(token);
            expected.extend_from_slice(b"e1:q13:announce_peer");
            assert_eq!(announcement.body, expected);
            assert_quiet(s);
        }
    });
}

#[test]
fn dht_rejects_stale_wrong_source_or_malformed_replies_without_losing_request() {
    let root = socket();
    let leaf = socket();
    let wrong = socket();
    let unsolicited = SocketAddr::from((Ipv4Addr::LOCALHOST, 6880));
    let valid = SocketAddr::from((Ipv4Addr::LOCALHOST, 6881));
    thread::scope(|scope| {
        let task = scope.spawn(|| start(&root, None));
        let first = get(&root);
        let mut fields = b"5:nodes26:".to_vec();
        fields.extend(node(2, &leaf));
        respond(&root, &first, 1, &fields);
        let pending = get(&leaf);
        let misleading = values(&[unsolicited]);
        respond(&wrong, &pending, 2, &misleading);
        let mut stale = pending.tx;
        stale[0] ^= 0xff;
        leaf.send_to(&reply(stale, 2, &misleading), pending.from)
            .unwrap();
        respond(&leaf, &pending, 3, &misleading); // wrong advertised node ID
        for tail in [
            b"5:nodes1:x".as_slice(),
            b"6:nodes61:x",
            b"5:token0:",
            b"6:valuesle",
            b"2:id20:xxxxxxxxxxxxxxxxxxxx",
        ] {
            respond(&leaf, &pending, 2, &[&misleading[..], tail].concat());
        }
        let mut good = b"5:token1:x".to_vec();
        good.extend(values(&[valid]));
        respond(&leaf, &pending, 2, &good);
        assert_eq!(task.join().unwrap().unwrap(), [valid]);
        assert_quiet(&leaf); // No publication in discovery-only mode.
        assert_quiet(&root);
    });
}

#[test]
fn dht_queries_three_nearest_xor_distances_before_a_fourth() {
    let root = socket();
    let leaves = [socket(), socket(), socket(), socket()];
    thread::scope(|scope| {
        let task = scope.spawn(|| start(&root, None));
        let first = get(&root);
        let mut fields = b"5:nodes104:".to_vec();
        for (i, leaf) in leaves.iter().enumerate() {
            fields.extend(node(i as u8 + 1, leaf));
        }
        respond(&root, &first, 0, &fields);
        // For an all-ones target the highest numeric node ID is closest.
        let requests = [get(&leaves[1]), get(&leaves[2]), get(&leaves[3])];
        assert_quiet(&leaves[0]);
        for (i, req) in requests.iter().enumerate() {
            respond(&leaves[i + 1], req, i as u8 + 2, b"5:nodes0:");
        }
        let last = get(&leaves[0]);
        respond(&leaves[0], &last, 1, b"5:nodes0:");
        assert!(task.join().unwrap().unwrap().is_empty());
    });
}

#[test]
fn dht_crosses_from_nodes6_to_ipv6_when_loopback_is_available() {
    let Ok(v6) = UdpSocket::bind((Ipv6Addr::LOCALHOST, 0)) else {
        return;
    };
    v6.set_read_timeout(Some(LIMIT)).unwrap();
    let v4 = socket();
    let peer = SocketAddr::from((Ipv6Addr::LOCALHOST, 1234));
    thread::scope(|scope| {
        let task = scope.spawn(|| start(&v4, None));
        let first = get(&v4);
        let mut fields = b"6:nodes638:".to_vec();
        fields.extend(node(5, &v6));
        respond(&v4, &first, 4, &fields);
        let second = get(&v6);
        assert!(second.from.is_ipv6());
        respond(&v6, &second, 5, &values(&[peer]));
        assert_eq!(task.join().unwrap().unwrap(), [peer]);
    });
}

#[test]
fn dht_checks_deadlines_cancellation_and_bootstrap_before_sending() {
    let root = socket();
    let stop = AtomicBool::new(false);
    let addr = root.local_addr().unwrap();
    let call = |nodes: &[SocketAddr], port, timeout| {
        lookup(Scope::Loopback, TARGET, nodes, port, timeout, &stop)
            .unwrap_err()
            .kind()
    };
    assert_eq!(call(&[], None, LIMIT), ErrorKind::InvalidInput);
    assert_eq!(call(&[addr], Some(0), LIMIT), ErrorKind::InvalidInput);
    assert_eq!(call(&[addr; 65], None, LIMIT), ErrorKind::InvalidInput);
    assert_eq!(call(&[addr], None, Duration::ZERO), ErrorKind::TimedOut);
    assert_quiet(&root);

    let timeout = Duration::from_millis(70);
    let before = Instant::now();
    assert_eq!(call(&[addr], None, timeout), ErrorKind::TimedOut);
    assert!(before.elapsed() >= timeout && before.elapsed() < LIMIT);
    get(&root);
    thread::scope(|scope| {
        let task = scope.spawn(|| call(&[addr], None, LIMIT));
        get(&root);
        stop.store(true, Ordering::Release);
        assert_eq!(task.join().unwrap(), ErrorKind::Interrupted);
    });
    assert_eq!(call(&[addr], None, LIMIT), ErrorKind::Interrupted);
    assert_quiet(&root);
}

#[test]
fn dht_rpc_error_never_echoes_remote_content() {
    let root = socket();
    thread::scope(|scope| {
        let task = scope.spawn(|| start(&root, None));
        let request = get(&root);
        let body = [
            b"d1:eli203e6:secrete1:t4:".as_slice(),
            &request.tx,
            b"1:y1:ee",
        ]
        .concat();
        root.send_to(&body, request.from).unwrap();
        let err = task.join().unwrap().unwrap_err();
        assert_eq!(err.kind(), ErrorKind::InvalidData);
        assert!(!err.to_string().contains("secret"));
    });
}
