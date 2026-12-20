use super::{Monitor, RequestQueue, Turn};
use std::{
    sync::Mutex,
    time::{Duration, Instant},
};
use tokio::{task::yield_now, time::timeout};

#[derive(Default)]
struct Budget {
    deadline: Option<Instant>,
    change_on_charge: Option<Instant>,
    charges: Vec<u32>,
}

#[derive(Default)]
struct Host {
    queue: RequestQueue,
    budget: Mutex<Budget>,
}

fn later() -> Instant {
    Instant::now() + Duration::from_secs(3600)
}

impl Host {
    fn set(&self, deadline: Option<Instant>) {
        self.budget.lock().unwrap().deadline = deadline;
    }

    fn charges(&self) -> Vec<u32> {
        self.budget.lock().unwrap().charges.clone()
    }
}

impl Monitor for Host {
    fn request_schedule(&self) -> Option<(&RequestQueue, Instant)> {
        self.budget
            .lock()
            .unwrap()
            .deadline
            .map(|t| (&self.queue, t))
    }

    fn try_reserve_request(&self, bytes: u32) -> bool {
        let mut budget = self.budget.lock().unwrap();
        if let Some(deadline) = budget.change_on_charge.take() {
            // A rate change between reading the hint and acquiring the budget.
            budget.deadline = Some(deadline);
            return false;
        }
        assert!(budget.deadline.is_none_or(|t| t <= Instant::now()));
        budget.charges.push(bytes);
        true
    }
}

// Poll readiness exactly once before a competing event cancels the future.
// Tokio registers a queued lock acquisition on its first poll.
async fn cancel_poll(turn: &mut Turn) {
    assert!(turn.waiting());
    tokio::select! {
        biased;
        _ = turn.ready() => panic!("a blocked turn became ready"),
        _ = std::future::ready(()) => {}
    }
    yield_now().await;
}

async fn enqueue(host: &Host) -> Turn {
    let mut turn = Turn::default();
    assert!(!turn.reserve(host, 16_384));
    cancel_poll(&mut turn).await;
    turn
}

async fn acquire(turn: &mut Turn) {
    timeout(Duration::from_secs(3), turn.ready())
        .await
        .expect("lost request queue handoff");
}

#[tokio::test]
async fn repeated_select_cancellation_keeps_the_original_fifo_position() {
    let host = Host::default();
    host.set(Some(later()));
    let mut a = enqueue(&host).await;
    let mut b = enqueue(&host).await;
    let mut c = enqueue(&host).await;
    for _ in 0..3 {
        assert!(!b.reserve(&host, 8192));
        cancel_poll(&mut b).await;
    }
    host.set(Some(Instant::now()));
    assert!(a.reserve(&host, 11));
    assert!(!a.waiting());

    // A fast coordinator immediately asks for another block. Both older
    // waiters must get their first request before its second one.
    assert!(!a.reserve(&host, 44));
    cancel_poll(&mut a).await;
    for (turn, len) in [(&mut b, 22), (&mut c, 33), (&mut a, 44)] {
        acquire(turn).await;
        assert!(turn.reserve(&host, len));
        assert!(!turn.waiting());
    }
    assert_eq!(host.charges(), [11, 22, 33, 44]);
}

#[tokio::test]
async fn dropping_the_head_middle_and_notified_waiter_releases_the_next_turn() {
    let host = Host::default();
    host.set(Some(later()));
    let head = enqueue(&host).await;
    let notified = enqueue(&host).await;
    let middle = enqueue(&host).await;
    let mut last = enqueue(&host).await;
    drop(middle);
    drop(head);
    // A permit was assigned to this waiter, but it has not polled again.
    drop(notified);
    acquire(&mut last).await;
    assert!(!last.reserve(&host, 123));
    cancel_poll(&mut last).await;
    host.set(Some(Instant::now()));
    assert!(last.reserve(&host, 456));
    assert_eq!(host.charges(), [456]);
}

#[tokio::test]
async fn disabling_the_limit_releases_both_queued_and_head_turns() {
    let host = Host::default();
    host.set(Some(later()));
    let mut head = enqueue(&host).await;
    let mut queued = enqueue(&host).await;
    let mut next = enqueue(&host).await;
    host.set(None);
    assert!(queued.reserve(&host, 50));
    assert!(!queued.waiting());
    assert!(head.reserve(&host, 51));
    assert!(!head.waiting());
    host.set(Some(Instant::now()));
    acquire(&mut next).await;
    assert!(next.reserve(&host, 52));
    assert_eq!(host.charges(), [50, 51, 52]);
}

#[tokio::test]
async fn refused_atomic_charge_keeps_the_turn_and_rechecks_the_new_deadline() {
    let host = Host::default();
    host.set(Some(Instant::now()));
    host.budget.lock().unwrap().change_on_charge = Some(later());
    let mut head = Turn::default();
    assert!(!head.reserve(&host, 101));
    assert!(head.waiting());
    let mut next = enqueue(&host).await;
    assert!(!head.reserve(&host, 102));
    cancel_poll(&mut head).await;
    assert!(host.charges().is_empty());
    host.set(Some(Instant::now()));
    assert!(head.reserve(&host, 103));
    acquire(&mut next).await;
    assert!(next.reserve(&host, 104));
    assert_eq!(host.charges(), [103, 104]);
}

#[tokio::test]
async fn reenabled_limit_can_reject_the_unlimited_path_without_leaking_a_guard() {
    let host = Host::default();
    host.set(Some(later()));
    let mut head = enqueue(&host).await;
    let mut next = enqueue(&host).await;
    host.set(None);
    host.budget.lock().unwrap().change_on_charge = Some(later());
    assert!(!head.reserve(&host, 61));
    assert!(!head.waiting());
    acquire(&mut next).await;
    assert!(!next.reserve(&host, 62));
    host.set(Some(Instant::now()));
    assert!(next.reserve(&host, 63));
    assert_eq!(host.charges(), [63]);
}

#[tokio::test]
async fn refusal_with_an_expired_deadline_releases_the_turn() {
    let host = Host::default();
    host.set(Some(later()));
    let mut head = enqueue(&host).await;
    let mut next = enqueue(&host).await;
    host.set(Some(Instant::now()));
    host.budget.lock().unwrap().change_on_charge = Some(Instant::now());
    assert!(!head.reserve(&host, 123));
    assert!(!head.waiting());
    acquire(&mut next).await;
    assert!(next.reserve(&host, 456));
    assert_eq!(host.charges(), [456]);
}
