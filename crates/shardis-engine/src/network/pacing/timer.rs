//! On Windows a Tokio timer or a timed condition-variable wait can round a
//! whole block interval up to the next ~16 ms tick. Current Rust uses a
//! high-resolution waitable timer for short thread sleeps where supported.
//! The network executor must stay free to handle CHOKE, disk replies or Stop.
use std::{
    sync::{OnceLock, mpsc},
    thread,
    time::{Duration, Instant},
};

use tokio::sync::oneshot;

// Bound the cost of a cancelled or superseded sleep. Longer waits continue
// to use the executor's normal timer and can be cancelled immediately.
const SHORT: Duration = Duration::from_millis(20);
type Alarm = (Instant, oneshot::Sender<()>);

struct Worker {
    tx: mpsc::SyncSender<Alarm>,
    thread: thread::JoinHandle<()>,
}

impl Worker {
    fn start() -> Option<Self> {
        // One pending wakeup at most, even under rapid cancellation. The
        // thread owns neither the FIFO mutex nor any part of the session.
        let (tx, rx) = mpsc::sync_channel::<Alarm>(1);
        let thread = thread::Builder::new()
            .name("shardis-pacing".into())
            .spawn(move || {
                while let Ok((deadline, wake)) = rx.recv() {
                    if !wake.is_closed() {
                        let left = deadline.saturating_duration_since(Instant::now());
                        if !left.is_zero() {
                            thread::sleep(left.min(SHORT));
                        }
                        let _ = wake.send(());
                    }
                }
            })
            .ok()?;
        Some(Self { tx, thread })
    }
}

/// One lazy sleeper shared by the entire limited download session.
#[derive(Default)]
pub(crate) struct Clock(OnceLock<Option<Worker>>);

impl Clock {
    fn arm(&self, at: Instant) -> Option<oneshot::Receiver<()>> {
        let worker = self.0.get_or_init(Worker::start).as_ref()?;
        let (wake, signal) = oneshot::channel();
        worker.tx.try_send((at, wake)).ok()?;
        Some(signal)
    }
}

impl Drop for Clock {
    fn drop(&mut self) {
        if let Some(Some(Worker { tx, thread })) = self.0.take() {
            drop(tx);
            let _ = thread.join();
        }
    }
}

/// Belongs to the current FIFO owner. Other select branches can interrupt
/// wait() without discarding the armed receiver. A dropped turn cancels it.
pub(crate) struct Deadline {
    pub(super) at: Instant,
    signal: Option<oneshot::Receiver<()>>,
}

impl Deadline {
    pub(super) fn new(at: Instant) -> Self {
        Self { at, signal: None }
    }

    pub(super) fn reset(&mut self, at: Instant) {
        if self.at != at {
            *self = Self::new(at);
        }
    }

    pub(super) async fn wait(&mut self, clock: &Clock) {
        let left = self.at.saturating_duration_since(Instant::now());
        if left.is_zero() {
            return;
        }
        if left <= SHORT && self.signal.is_none() {
            self.signal = clock.arm(self.at);
        }
        if let Some(signal) = &mut self.signal {
            let woke = signal.await.is_ok();
            self.signal = None;
            if woke {
                return;
            }
        }
        // The ordinary timer also covers thread creation failure, a full
        // mailbox, or a closed worker. Waking never reserves bandwidth.
        tokio::time::sleep_until(self.at.into()).await;
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use tokio::time::timeout;

    const LIMIT: Duration = Duration::from_secs(3);

    #[tokio::test]
    async fn an_interrupted_wait_reuses_the_signal_and_reset_revokes_it() {
        let clock = Clock::default();
        let later = Instant::now() + Duration::from_secs(60);
        let mut deadline = Deadline::new(later);
        let (wake, signal) = oneshot::channel();
        // Inject a signal rather than race a running timer under CI load.
        deadline.signal = Some(signal);
        for _ in 0..3 {
            tokio::select! {
                biased;
                _ = deadline.wait(&clock) => panic!("early signal"),
                _ = std::future::ready(()) => {}
            }
            deadline.reset(later);
            assert!(!wake.is_closed());
        }
        deadline.reset(later + Duration::from_secs(1));
        assert!(wake.send(()).is_err());
        let (wake, signal) = oneshot::channel();
        deadline.signal = Some(signal);
        drop(deadline);
        assert!(wake.send(()).is_err());
    }

    #[tokio::test]
    async fn one_worker_rearms_and_does_not_retain_a_cancelled_owner() {
        let clock = Clock::default();
        let start = Instant::now() + Duration::from_millis(1);
        let signal = clock.arm(start).expect("start timer thread");
        timeout(LIMIT, signal).await.unwrap().unwrap();
        assert!(Instant::now() >= start);
        let worker = || {
            clock
                .0
                .get()
                .unwrap()
                .as_ref()
                .unwrap()
                .thread
                .thread()
                .id()
        };
        let id = worker();
        let mut deadline = Deadline::new(Instant::now() + Duration::from_millis(2));
        timeout(LIMIT, deadline.wait(&clock)).await.unwrap();
        assert!(Instant::now() >= deadline.at);
        assert!(deadline.signal.is_none());
        assert_eq!(worker(), id);
        let cancelled = clock.arm(Instant::now() + SHORT).unwrap();
        drop(cancelled);
        drop(clock);
    }

    #[tokio::test]
    async fn unavailable_worker_and_lost_signals_use_the_ordinary_timer() {
        let clock = Clock(OnceLock::from(None));
        assert!(clock.arm(Instant::now()).is_none());
        for closed in [false, true] {
            let mut deadline = Deadline::new(Instant::now() + Duration::from_millis(3));
            if closed {
                let (wake, signal) = oneshot::channel();
                deadline.signal = Some(signal);
                drop(wake);
            }
            timeout(LIMIT, deadline.wait(&clock)).await.unwrap();
            assert!(Instant::now() >= deadline.at);
        }
    }
}
