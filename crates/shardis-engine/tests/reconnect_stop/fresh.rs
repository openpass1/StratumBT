//! Early retries may use a new candidate, never a replay of the failed group.
use super::{
    Arc, Attempts, DATA, Duration, ErrorKind, Host, Monitor, Mutex, Ordering, Peer, SocketAddr,
    Write, accept, info, io, listener, options, thread, transfer, untouched,
};
use std::sync::atomic::AtomicBool;

struct Fresh {
    attempts: Attempts,
    prior: Mutex<Option<SocketAddr>>,
    replacement: SocketAddr,
    after_refusal: Option<SocketAddr>,
    stop_on_offer: Option<Arc<AtomicBool>>,
}

impl Monitor for Fresh {
    fn group_started(&self) {
        self.attempts.group_started();
    }

    fn peers(&self, peers: &[Peer]) {
        if let Some(first) = peers.first() {
            self.prior.lock().unwrap().get_or_insert(first.address);
        }
    }

    fn exhausted(&self) {
        self.attempts.exhausted();
    }

    fn retry_delay(&self, failures: u32) -> Option<Duration> {
        self.attempts.retry_delay(failures)
    }

    fn allows_candidate(&self, addr: SocketAddr) -> bool {
        self.attempts.allows_candidate(addr)
    }

    fn candidates(&self) -> Vec<SocketAddr> {
        // Ordinary discovery is fine within either group. The original
        // backoff is longer than the entire transfer deadline.
        if self.attempts.groups.load(Ordering::SeqCst) == 1 {
            assert_eq!(self.attempts.losses.load(Ordering::SeqCst), 0);
        }
        Vec::new()
    }

    fn additional_candidates(&self, attempted: &[SocketAddr], _: usize) -> Vec<SocketAddr> {
        let Some(last) = self.after_refusal else {
            return self.candidates();
        };
        if self.attempts.groups.load(Ordering::SeqCst) == 1 {
            return Vec::new();
        }
        let old = self.prior.lock().unwrap().unwrap();
        assert!(attempted.contains(&old));
        // Even a monitor that returns an old address despite this hint
        // cannot force the coordinator to redial it early.
        vec![old, last]
    }

    fn fresh_candidates(&self) -> Vec<SocketAddr> {
        self.attempts.assert_single_loss(1);
        let old = self.prior.lock().unwrap().unwrap();
        let mut offer = vec![old, self.attempts.blocked.unwrap()];
        // The first poll cannot authorize a retry. Only the second adds
        // a usable source. Keep the invalid entries in the mixed batch.
        if self.attempts.polls.fetch_add(1, Ordering::SeqCst) > 0 {
            offer.extend([self.replacement; 2]);
            if let Some(stop) = &self.stop_on_offer {
                stop.store(true, Ordering::Release);
            }
        }
        offer
    }
}

fn exercise(failure: Option<ErrorKind>, refuse: bool) -> io::Result<()> {
    let blocked = listener()?;
    let replacement = listener()?;
    let refused = refuse.then(listener).transpose()?;
    let stopped = failure == Some(ErrorKind::Interrupted);
    let monitor = Arc::new(Fresh {
        attempts: Attempts {
            delay: Duration::from_secs(30),
            blocked: Some(blocked.local_addr()?),
            ..Default::default()
        },
        prior: Mutex::default(),
        replacement: refused.as_ref().unwrap_or(&replacement).local_addr()?,
        after_refusal: refuse.then_some(replacement.local_addr()?),
        stop_on_offer: stopped.then(Arc::default),
    });
    let mut opts = options(monitor.clone());
    if let Some(stop) = &monitor.stop_on_offer {
        opts.stop = stop.clone();
    }
    let host = Host {
        failure,
        ..Default::default()
    };
    if let Some(kind) = failure {
        assert_eq!(transfer(&host, &opts).unwrap_err().kind(), kind);
        monitor.attempts.assert_single_loss(1);
        assert_eq!(host.writes.get(), 0);
        assert!(host.bytes.borrow().is_empty());
    } else {
        let meta = info()?;
        let mut source = tempfile::tempfile()?;
        source.write_all(DATA)?;
        let seed = meta.torrent()?.verify(&mut source)?;
        let stats = thread::scope(|scope| {
            let server = scope.spawn(|| {
                if let Some(socket) = &refused {
                    std::io::Read::read_exact(&mut accept(socket)?, &mut [0; 68])?;
                }
                seed.serve_one(accept(&replacement)?)
            });
            let result = transfer(&host, &opts);
            assert_eq!(server.join().unwrap()?, DATA.len() as u64);
            result
        })?;
        monitor.attempts.assert_single_loss(2);
        assert_eq!(stats.reconnections, 1);
        if let Some(socket) = &refused {
            assert_eq!(
                stats.addresses,
                [socket.local_addr()?, replacement.local_addr()?]
            );
            assert_eq!(stats.by_peer, [0, DATA.len() as u64]);
            untouched(socket);
        } else {
            assert_eq!(stats.addresses, [monitor.replacement]);
            assert_eq!(stats.by_peer, [DATA.len() as u64]);
        }
        assert_eq!(host.writes.get(), 1);
        assert_eq!(host.bytes.borrow().as_slice(), DATA);
    }
    assert_eq!(monitor.attempts.polls.load(Ordering::SeqCst), 2);
    assert_eq!(host.checks.get(), 1 + usize::from(!stopped));
    assert_eq!(host.validations.get(), usize::from(!stopped));
    untouched(&blocked);
    untouched(&replacement);
    Ok(())
}

#[test]
fn a_fresh_peer_interrupts_backoff_after_an_unusable_offer() -> io::Result<()> {
    exercise(None, false)
}

#[test]
fn cached_identity_failure_prevents_contacting_a_fresh_peer() -> io::Result<()> {
    exercise(Some(ErrorKind::InvalidData), false)
}

#[test]
fn stop_on_fresh_offer_prevents_revalidation_and_contact() -> io::Result<()> {
    exercise(Some(ErrorKind::Interrupted), false)
}

#[test]
fn failed_early_peer_does_not_reopen_a_deferred_address_during_refill() -> io::Result<()> {
    exercise(None, true)
}

#[test]
fn an_early_group_failure_preserves_the_original_wait_and_failure_count() -> io::Result<()> {
    struct Retry {
        old: Mutex<Option<SocketAddr>>,
        refused: SocketAddr,
        source: SocketAddr,
        failures: Mutex<Vec<u32>>,
    }

    impl Monitor for Retry {
        fn peers(&self, peers: &[Peer]) {
            if let Some(first) = peers.first() {
                self.old.lock().unwrap().get_or_insert(first.address);
            }
        }

        fn retry_delay(&self, failures: u32) -> Option<Duration> {
            self.failures.lock().unwrap().push(failures);
            // A short second delay stresses the original peer's longer
            // exclusion. Real host policies can reset after progress.
            match failures {
                1 => Some(Duration::from_secs(30)),
                2 => Some(Duration::from_millis(100)),
                _ => None,
            }
        }

        fn fresh_candidates(&self) -> Vec<SocketAddr> {
            assert_eq!(*self.failures.lock().unwrap(), [1]);
            vec![self.refused]
        }

        fn candidates(&self) -> Vec<SocketAddr> {
            if self.failures.lock().unwrap().len() == 2 {
                vec![self.old.lock().unwrap().unwrap(), self.source]
            } else {
                Vec::new()
            }
        }
    }

    let refused = listener()?;
    let source = listener()?;
    let monitor = Arc::new(Retry {
        old: Mutex::default(),
        refused: refused.local_addr()?,
        source: source.local_addr()?,
        failures: Mutex::default(),
    });
    let host = Host::default();
    let meta = info()?;
    let mut file = tempfile::tempfile()?;
    file.write_all(DATA)?;
    let seed = meta.torrent()?.verify(&mut file)?;
    let stats = thread::scope(|scope| {
        let server = scope.spawn(|| {
            std::io::Read::read_exact(&mut accept(&refused)?, &mut [0; 68])?;
            seed.serve_one(accept(&source)?)
        });
        let result = transfer(&host, &options(monitor.clone()));
        assert_eq!(server.join().unwrap()?, DATA.len() as u64);
        result
    })?;
    assert_eq!(*monitor.failures.lock().unwrap(), [1, 2]);
    assert_eq!(stats.reconnections, 2);
    assert_eq!(stats.addresses, [monitor.source]);
    assert_eq!(host.validations.get(), 2);
    assert_eq!(host.bytes.borrow().as_slice(), DATA);
    untouched(&refused);
    untouched(&source);
    Ok(())
}
