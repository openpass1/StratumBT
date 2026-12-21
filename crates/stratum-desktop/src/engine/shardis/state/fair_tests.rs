//! Control the upload clock so thread scheduling cannot decide the winner.
use super::*;
use std::thread::JoinHandle;

fn wait_until(what: &str, ready: impl Fn() -> bool) {
    let end = Instant::now() + Duration::from_secs(5);
    while !ready() {
        assert!(Instant::now() < end, "timed out waiting for {what}");
        thread::sleep(Duration::from_millis(1));
    }
}

fn check(test: impl FnOnce(Arc<Limits>) + Send + 'static) {
    // The outer deadline also covers a regression that holds the upload
    // mutex forever, including inside the setting and permission changes.
    let runner = thread::spawn(move || {
        let limits = Arc::new(Limits::default());
        limits.set(None, NonZeroU32::new(1));
        limits.up.lock().unwrap().budget.charge(60);
        limits.record_reservations();
        test(limits.clone());
        assert!(limits.up.lock().unwrap().waiters.is_empty());
    });
    wait_until("upload test to finish", || runner.is_finished());
    runner.join().unwrap();
}

struct Pending {
    state: Arc<State>,
    worker: JoinHandle<io::Result<()>>,
}

fn wait_for_queue(limits: &Limits, count: usize) {
    wait_until("upload queue length", || {
        limits.up.lock().unwrap().waiters.len() == count
    });
}

fn enqueue(limits: &Arc<Limits>, bytes: u32) -> Pending {
    let count = limits.up.lock().unwrap().waiters.len();
    let state = Arc::new(State::new(Scope::Loopback, limits.clone(), 16384));
    let request = state.clone();
    let worker = thread::spawn(move || request.reserve(bytes));
    wait_for_queue(limits, count + 1);
    Pending { state, worker }
}

impl Pending {
    fn cancel(self) {
        self.state.stop.store(true, Ordering::Release);
        assert_eq!(
            self.worker.join().unwrap().unwrap_err().kind(),
            io::ErrorKind::Interrupted
        );
    }

    fn grant(self) {
        {
            let mut up = self.state.limits.up.lock().unwrap();
            // Each granted block costs at least a minute at this rate.
            // Wake all in reverse order to exercise the FIFO predicate.
            up.budget.debt = None;
            for waiter in up.waiters.iter().rev() {
                waiter.notify_one();
            }
        }
        self.worker.join().unwrap().unwrap();
    }
}

fn charged(limits: &Limits) -> Vec<u32> {
    // Budget records inside the critical section, before any worker returns.
    let [_, upload] = limits.take_reservations();
    upload.into_iter().map(|(_, size)| size).collect()
}

#[test]
fn fifo_preserves_registration_order_when_another_upload_arrives() {
    check(|limits| {
        let a = enqueue(&limits, 101);
        let b = enqueue(&limits, 102);
        let c = enqueue(&limits, 103);
        a.grant();
        let d = enqueue(&limits, 104);
        b.grant();
        c.grant();
        d.grant();
        assert_eq!(charged(&limits), [101, 102, 103, 104]);
    });
}

#[test]
fn stop_removes_middle_and_head_without_spending_their_budget() {
    check(|limits| {
        let a = enqueue(&limits, 101);
        let b = enqueue(&limits, 102);
        let c = enqueue(&limits, 103);
        let d = enqueue(&limits, 104);
        c.cancel();
        wait_for_queue(&limits, 3);
        a.cancel();
        wait_for_queue(&limits, 2);
        b.grant();
        d.grant();
        assert_eq!(charged(&limits), [102, 104]);
    });
}

#[test]
fn waiting_for_seed_permission_yields_to_other_torrents() {
    check(|limits| {
        let paused = enqueue(&limits, 101);
        let b = enqueue(&limits, 102);
        let c = enqueue(&limits, 103);
        paused.state.await_seed_permission();
        wait_for_queue(&limits, 2);
        b.grant();
        assert!(!paused.worker.is_finished());
        paused.state.resume();
        wait_for_queue(&limits, 2);
        c.grant();
        paused.grant();
        assert_eq!(charged(&limits), [102, 103, 101]);
    });
}

#[test]
fn raising_then_removing_the_limit_wakes_existing_waiters() {
    check(|limits| {
        let a = enqueue(&limits, BLOCK_SIZE);
        let b = enqueue(&limits, 102);
        let c = enqueue(&limits, 103);
        // Charge 60 bytes at 1 byte/s, then reprice the balance. The first
        // worker should wake well before the original 60-second deadline.
        limits.set(None, NonZeroU32::new(600));
        a.worker.join().unwrap().unwrap();
        wait_for_queue(&limits, 2);
        limits.set(None, None);
        b.worker.join().unwrap().unwrap();
        c.worker.join().unwrap().unwrap();
        assert_eq!(charged(&limits), [BLOCK_SIZE]);
    });
}

/// Exercise the real session limiter without sockets or disk. This is a
/// measurement of grants, complementary to the TCP test in sustained.rs.
#[test]
#[ignore = "32-second contention measurement for 40 upload workers"]
fn forty_backlogged_senders_share_one_megabit() {
    use std::sync::Barrier;
    const WORKERS: usize = 40;
    let limits = Arc::new(Limits::default());
    limits.set(None, NonZeroU32::new(125_000));
    limits.record_reservations();
    let states: Vec<_> = (0..5)
        .map(|_| State::new(Scope::Loopback, limits.clone(), u64::from(BLOCK_SIZE)))
        .collect();
    let start = Barrier::new(WORKERS + 1);
    let mut counts = Vec::new();
    let mut waits = Vec::new();
    thread::scope(|scope| {
        let workers: Vec<_> = (0..WORKERS)
            .map(|i| {
                let state = &states[i / 8];
                let start = &start;
                scope.spawn(move || {
                    let mut samples = Vec::new();
                    start.wait();
                    loop {
                        let before = Instant::now();
                        if let Err(error) = state.reserve(BLOCK_SIZE) {
                            assert_eq!(error.kind(), io::ErrorKind::Interrupted);
                            return samples;
                        }
                        samples.push(before.elapsed());
                        thread::sleep(Duration::from_millis(1));
                    }
                })
            })
            .collect();
        start.wait();
        thread::sleep(Duration::from_secs(32));
        for state in &states {
            state.stop.store(true, Ordering::Release);
        }
        for worker in workers {
            let samples = worker.join().unwrap();
            counts.push(samples.len());
            waits.extend(samples);
        }
    });
    assert!(!counts.contains(&0), "starved sender: {counts:?}");
    assert!(limits.up.lock().unwrap().waiters.is_empty());
    let [_, grants] = limits.take_reservations();
    assert_eq!(grants.len(), waits.len());
    let interval = Duration::from_secs_f64(f64::from(BLOCK_SIZE) / 125_000.0);
    assert!(grants.windows(2).all(|p| p[1].0 >= p[0].0 + interval));
    waits.sort_unstable();
    println!(
        "Shardis 5 x 8: {} grants, range {}..={}, p95 {:?}, maximum {:?}",
        waits.len(),
        counts.iter().min().unwrap(),
        counts.iter().max().unwrap(),
        waits[(waits.len() * 95 / 100).min(waits.len() - 1)],
        waits.last().unwrap()
    );
}

/// Compare short waits at both automatic rates and a 100 Mbps cap. Measure grants
/// under the shared budget lock so socket and disk delays stay out of scope.
#[test]
#[ignore = "measure short upload intervals for five backlogged senders"]
fn measure_upload_pacing() {
    use std::sync::Barrier;

    const SENDERS: usize = 5;
    const BLOCKS: usize = 64;
    assert_eq!(BLOCK_SIZE, 16 * 1024);
    for mbps in [10, 50, 100] {
        let rate = mbps * 125_000;
        let limits = Arc::new(Limits::default());
        limits.set(None, NonZeroU32::new(rate));
        limits.record_reservations();
        let start = Arc::new(Barrier::new(SENDERS));
        let states: Vec<_> = (0..SENDERS)
            .map(|_| {
                Arc::new(State::new(
                    Scope::Loopback,
                    limits.clone(),
                    BLOCKS as u64 * u64::from(BLOCK_SIZE),
                ))
            })
            .collect();
        let workers: Vec<_> = states
            .iter()
            .map(|state| {
                let state = state.clone();
                let start = start.clone();
                thread::spawn(move || {
                    start.wait();
                    for _ in 0..BLOCKS {
                        state.reserve(BLOCK_SIZE).unwrap();
                    }
                })
            })
            .collect();

        // Allow coarse clocks and busy CI hosts. Only a stuck run times out.
        let end = Instant::now() + Duration::from_secs(60);
        while workers.iter().any(|w| !w.is_finished()) {
            if Instant::now() >= end {
                for state in &states {
                    state.stop.store(true, Ordering::Release);
                }
                panic!("upload workers stalled at {mbps} Mbps");
            }
            thread::sleep(Duration::from_millis(10));
        }
        for worker in workers {
            worker.join().unwrap();
        }
        assert!(limits.up.lock().unwrap().waiters.is_empty());
        let [_, grants] = limits.take_reservations();
        assert_eq!(grants.len(), SENDERS * BLOCKS);
        assert!(grants.iter().all(|&(_, bytes)| bytes == BLOCK_SIZE));

        // Each of these exact periods is an integer number of nanoseconds.
        let period = Duration::from_nanos(u64::from(BLOCK_SIZE) * 1_000_000_000 / u64::from(rate));
        let mut gaps = Vec::with_capacity(grants.len() - 1);
        for (i, pair) in grants.windows(2).enumerate() {
            let gap = pair[1].0 - pair[0].0;
            assert!(
                pair[1].0 >= pair[0].0 + period,
                "cap={mbps} Mbps gap[{i}]={gap:?} minimum={period:?}"
            );
            gaps.push(gap);
        }
        // The first grant is immediate. Count one block per measured gap.
        let elapsed = grants.last().unwrap().0 - grants[0].0;
        let measured =
            gaps.len() as f64 * f64::from(BLOCK_SIZE) / elapsed.as_secs_f64() / 125_000.0;
        gaps.sort_unstable();
        let p50 = gaps[gaps.len() / 2];
        let p95 = gaps[(95 * gaps.len()).div_ceil(100) - 1];
        println!(
            "upload {SENDERS}x{BLOCKS} cap={mbps} Mbps grant_rate={measured:.2} Mbps gap_us min/p50/p95={}/{}/{}",
            gaps[0].as_micros(),
            p50.as_micros(),
            p95.as_micros()
        );
    }
}
