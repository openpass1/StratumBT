//! One live upload queue throughout, including every change of rate.
use super::*;
#[cfg(windows)]
mod window;

const JOBS: usize = 5;
const CAPS: [u32; 3] = [10, 50, 100];
const CYCLE: [usize; 5] = [0, 1, 2, 1, 0];
const ROUNDS: usize = 3;
const SWITCHES: usize = (CYCLE.len() + 1) * ROUNDS;

fn rate(index: usize) -> NonZeroU32 {
    NonZeroU32::new(CAPS[index] * 125_000).unwrap()
}

// Check the exact amount of work between successive grants. A boundary
// timestamp comes from inside the same mutex as both adjacent charges.
#[derive(Default)]
struct Measurements {
    grants: [u64; CAPS.len()],
    elapsed: [Duration; CAPS.len()],
    gaps: [u32; CAPS.len()],
    crossings: usize,
    previous: Option<(usize, Instant, Instant)>,
}

impl Measurements {
    fn check(&mut self, cap: usize, grants: &[(Instant, u32)], end: Instant) {
        assert!(grants.len() >= JOBS);
        assert!(grants.iter().all(|&(_, size)| size == BLOCK_SIZE));
        let first = grants[0].0;
        let last = grants.last().unwrap().0;
        let work = |i, elapsed: Duration| elapsed.as_nanos() * u128::from(rate(i).get());
        let required = u128::from(BLOCK_SIZE) * UNITS_PER_BYTE;
        if let Some((old, before, at)) = self.previous {
            assert!(before <= at && at <= first);
            assert!(
                work(old, at - before) + work(cap, first - at) >= required,
                "early grant at a rate change"
            );
            self.crossings += 1;
        }
        for pair in grants.windows(2) {
            assert!(work(cap, pair[1].0 - pair[0].0) >= required, "early grant");
        }
        self.previous = Some((cap, last, end));
        self.grants[cap] += grants.len() as u64;
        self.gaps[cap] += grants.len() as u32 - 1;
        self.elapsed[cap] += last - first;
    }
}

fn sent_blocks(jobs: &[Arc<State>]) -> u64 {
    jobs.iter()
        .map(|job| job.uploaded.load(Ordering::Acquire) / u64::from(BLOCK_SIZE))
        .sum()
}

fn run_changes(limits: Arc<Limits>, jobs: Vec<Arc<State>>, end: Instant) {
    let poll = || {
        assert!(Instant::now() < end, "live rate changes stalled");
        thread::sleep(Duration::from_millis(1));
    };
    let addr = SocketAddr::from(([127, 0, 0, 1], 8000));
    limits.set(None, Some(rate(0)));
    limits.record_reservations();
    let workers: Vec<_> = jobs
        .iter()
        .map(|job| {
            let job = job.clone();
            thread::spawn(move || {
                job.connect(addr);
                for count in 0..16_384u64 {
                    if let Err(e) = job.reserve(BLOCK_SIZE) {
                        assert!(job.stopped());
                        assert_eq!(e.kind(), io::ErrorKind::Interrupted);
                        return count;
                    }
                    // Simulate one successful write per admission, with a bound on
                    // the offer rate when all workers can run without a deadline.
                    job.sent(addr, BLOCK_SIZE);
                    if job.limits.up.lock().unwrap().budget.rate.is_none() {
                        thread::sleep(Duration::from_millis(1));
                    }
                }
                panic!("exceeded the block budget");
            })
        })
        .collect();

    let mut sample = Measurements::default();
    let mut free_minimum = 0;
    for _ in 0..ROUNDS {
        for (i, &cap) in CYCLE.iter().enumerate() {
            let before: Vec<_> = jobs
                .iter()
                .map(|j| j.uploaded.load(Ordering::Acquire))
                .collect();
            thread::sleep(Duration::from_millis(320));
            // A worker can still have one write from its previous rate.
            while jobs
                .iter()
                .zip(&before)
                .any(|(j, &n)| j.uploaded.load(Ordering::Acquire) - n < 2 * u64::from(BLOCK_SIZE))
            {
                poll();
            }
            let (grants, changed) = {
                let mut up = limits.up.lock().unwrap();
                let grants = std::mem::take(up.budget.trace.as_mut().unwrap());
                let changed = Instant::now();
                up.set_rate(CYCLE.get(i + 1).copied().map(rate), changed);
                (grants, changed)
            };
            sample.check(cap, &grants, changed);
        }
        sample.previous = None;
        let before = sent_blocks(&jobs);
        thread::sleep(Duration::from_millis(100));
        // At most one outstanding send per worker could belong to the old cap.
        while sent_blocks(&jobs) <= before + JOBS as u64 {
            poll();
        }
        free_minimum += sent_blocks(&jobs) - before - JOBS as u64;
        limits.set(None, Some(rate(0)));
    }

    // Stop all senders while they are registered. No write can be in flight
    // and no new admission can sneak between this observation and Stop.
    thread::sleep(Duration::from_millis(450));
    let (stopping, frozen, charged) = loop {
        let up = limits.up.lock().unwrap();
        let charged = up.budget.trace.as_ref().unwrap().len();
        if up.waiters.len() == JOBS && charged >= JOBS {
            let at = Instant::now();
            let frozen = sent_blocks(&jobs);
            for job in &jobs {
                job.stop.store(true, Ordering::Release);
            }
            break (at, frozen, charged);
        }
        drop(up);
        poll();
    };
    let counts: Vec<_> = workers
        .into_iter()
        .map(|worker| worker.join().unwrap())
        .collect();
    let stop_time = stopping.elapsed();
    assert!(limits.up.lock().unwrap().waiters.is_empty());
    let [_, last] = limits.take_reservations();
    assert_eq!(last.len(), charged);
    sample.check(0, &last, stopping);
    assert_eq!(counts.iter().sum::<u64>(), frozen);
    for (job, &count) in jobs.iter().zip(&counts) {
        assert!(count > 0);
        let snapshot = job.snapshot().unwrap();
        assert_eq!(snapshot.uploaded_bytes, count * u64::from(BLOCK_SIZE));
        let rows = snapshot.peer_rows.unwrap();
        assert_eq!(rows.len(), 1);
        assert_eq!(rows[0].uploaded, snapshot.uploaded_bytes);
        job.disconnect(addr);
        assert_eq!(job.snapshot().unwrap().peers, 0);
    }

    assert_eq!(sample.crossings, ROUNDS * (CYCLE.len() - 1));
    let free = frozen.checked_sub(sample.grants.iter().sum()).unwrap();
    assert!(free >= free_minimum);
    for (i, mbps) in CAPS.iter().enumerate() {
        let sent = f64::from(sample.gaps[i]) * f64::from(BLOCK_SIZE);
        let measured = sent / sample.elapsed[i].as_secs_f64() / 125_000.0;
        println!(
            "live cap={mbps} Mbps grant_rate={measured:.2} Mbps intervals={}",
            sample.gaps[i]
        );
    }
    println!(
        "live upload switches={SWITCHES} crossings={} unlimited={free} per_sender={counts:?} queued_stop={JOBS} stop={stop_time:?}",
        sample.crossings
    );
}

#[test]
#[ignore = "exercise 18 live changes to one shared upload budget"]
fn measure_live_limits() {
    let limits = Arc::new(Limits::default());
    let jobs: Vec<_> = (0..JOBS)
        .map(|_| {
            Arc::new(State::new(
                Scope::Loopback,
                limits.clone(),
                u64::from(BLOCK_SIZE),
            ))
        })
        .collect();
    let workers = jobs.clone();
    let end = Instant::now() + Duration::from_secs(45);
    let runner = thread::spawn(move || run_changes(limits, workers, end));
    while !runner.is_finished() && Instant::now() < end {
        thread::sleep(Duration::from_millis(10));
    }
    // Covers a worker panic or a blocked queue lock as well as a lost wakeup.
    for job in &jobs {
        job.stop.store(true, Ordering::Release);
    }
    assert!(runner.is_finished(), "live rate changes stalled");
    runner.join().unwrap();
}
