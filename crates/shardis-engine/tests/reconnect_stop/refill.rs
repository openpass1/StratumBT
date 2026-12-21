//! Supply each new batch only when the previous one has actually failed.
//! No timing assumptions about the coordinator's periodic discovery poll.
use super::{
    Arc, DATA, Duration, Host, Layout, Monitor, Mutex, Peer, Read, SocketAddr, TcpListener, Write,
    accept, info, io, listener, options, thread, untouched,
};

#[derive(Default)]
struct Trace {
    closed: Vec<usize>,
    groups: usize,
    losses: usize,
    retries: Vec<u32>,
}

struct Refill {
    addresses: Vec<SocketAddr>,
    blocked: SocketAddr,
    trace: Mutex<Trace>,
}

impl Monitor for Refill {
    fn group_started(&self) {
        self.trace.lock().unwrap().groups += 1;
    }

    fn peers(&self, peers: &[Peer]) {
        if peers.is_empty()
            || peers
                .iter()
                .any(|p| p.connecting || p.connected || p.received > 0)
        {
            return;
        }
        let mut trace = self.trace.lock().unwrap();
        if trace.groups == 1 && trace.closed.last() != Some(&peers.len()) {
            trace.closed.push(peers.len());
        }
    }

    fn allows_candidate(&self, addr: SocketAddr) -> bool {
        addr != self.blocked
    }

    fn additional_candidates(&self, attempted: &[SocketAddr], limit: usize) -> Vec<SocketAddr> {
        assert_eq!(limit, (32 - attempted.len()).min(8));
        if self.trace.lock().unwrap().groups == 1 {
            assert_eq!(attempted, &self.addresses[..attempted.len()]);
        }
        self.candidates()
    }

    fn candidates(&self) -> Vec<SocketAddr> {
        let trace = self.trace.lock().unwrap();
        let Some(&closed) = trace.closed.last() else {
            return Vec::new();
        };
        if closed == 32 {
            // No polling for peer 33 until the previous group has rotated.
            assert_eq!(trace.retries, [1]);
        }
        let mut offers = vec![self.blocked];
        if trace.retries.is_empty() {
            offers.push(self.addresses[0]); // already attempted
        }
        offers.extend(self.addresses[closed..].iter().copied().take(8));
        offers
    }

    fn exhausted(&self) {
        self.trace.lock().unwrap().losses += 1;
    }

    fn retry_delay(&self, failures: u32) -> Option<Duration> {
        let mut trace = self.trace.lock().unwrap();
        trace.retries.push(failures);
        (trace.retries.len() == 1).then_some(Duration::ZERO)
    }
}

fn check_refill(closed: &[usize], retries: usize) -> io::Result<()> {
    let failed = *closed.last().unwrap();
    // Keep all ephemeral ports bound until after the transfer. Reading the
    // complete handshake before closing guarantees a real TCP connection.
    let sockets = (0..=failed)
        .map(|_| listener())
        .collect::<io::Result<Vec<_>>>()?;
    let blocked = listener()?;
    let monitor = Arc::new(Refill {
        blocked: blocked.local_addr()?,
        addresses: sockets
            .iter()
            .map(TcpListener::local_addr)
            .collect::<io::Result<_>>()?,
        trace: Mutex::default(),
    });
    let meta = info()?;
    let len = DATA.len() as u64;
    let layout = Layout::new(&meta, &[(0, len)], &[0])?;
    let host = Host::default();
    let mut source = tempfile::tempfile()?;
    source.write_all(DATA)?;
    let seed = meta.torrent()?.verify(&mut source)?;
    let mut progress = Vec::new();
    let result = thread::scope(|scope| {
        let server = scope.spawn(|| {
            for socket in &sockets[..failed] {
                accept(socket)?.read_exact(&mut [0; 68])?;
            }
            seed.serve_one(accept(&sockets[failed])?)
        });
        let result = meta.torrent()?.download_storage(
            &monitor.addresses[..8],
            &layout,
            &host,
            &options(monitor.clone()),
            |p| {
                if !p.checking {
                    progress.push(p.verified_bytes);
                }
            },
        );
        assert_eq!(server.join().unwrap()?, len);
        result
    })?;
    untouched(&blocked);
    for socket in &sockets {
        untouched(socket);
    }

    let trace = monitor.trace.lock().unwrap();
    assert_eq!(trace.closed, closed);
    assert_eq!(trace.groups, 1 + retries);
    assert_eq!(trace.losses, retries);
    assert_eq!(trace.retries, vec![1; retries]);
    assert_eq!(host.checks.get(), 1 + retries);
    assert_eq!(host.validations.get(), retries);
    assert_eq!(host.writes.get(), 1);
    assert_eq!(host.bytes.borrow().as_slice(), DATA);
    assert_eq!(progress, [0, len]);
    assert!(result.verified.has_piece(0));
    let stats = result.stats;
    let start = if retries == 0 { 0 } else { failed };
    assert_eq!(stats.reconnections as usize, retries);
    assert_eq!(stats.addresses, monitor.addresses[start..]);
    let mut payloads = vec![0; failed - start];
    payloads.push(len);
    assert_eq!(stats.by_peer, payloads);
    assert_eq!(stats.network_bytes, len);
    Ok(())
}

#[test]
fn eight_failed_handshakes_refill_the_same_group_without_retry() -> io::Result<()> {
    check_refill(&[8], 0)
}

#[test]
fn peer_33_requires_a_new_group_and_storage_revalidation() -> io::Result<()> {
    check_refill(&[8, 16, 24, 32], 1)
}
