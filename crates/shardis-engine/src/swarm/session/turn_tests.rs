use std::sync::{
    Arc,
    atomic::{AtomicBool, Ordering},
};

use super::{Command, Instant, Peer, Picker, Session, SwarmStats, mpsc};
use crate::{
    network::{Monitor, RequestQueue, Turn},
    pieces::{BLOCK_SIZE, Block, Piece},
};

// Each grant allows just one selection per pass.
#[derive(Default)]
struct Gate {
    queue: RequestQueue,
    available: AtomicBool,
}

impl Monitor for Gate {
    fn request_schedule(&self) -> Option<(&RequestQueue, Instant)> {
        let mut deadline = Instant::now();
        if !self.available.load(Ordering::Relaxed) {
            deadline += std::time::Duration::from_secs(60);
        }
        Some((&self.queue, deadline))
    }

    fn try_reserve_request(&self, bytes: u32) -> bool {
        assert_eq!(bytes, BLOCK_SIZE);
        self.available.swap(false, Ordering::Relaxed)
    }
}

struct Pair<'a> {
    session: Session<'a>,
    wires: [mpsc::Receiver<Command>; 2],
    gate: Arc<Gate>,
    turn: Turn,
}

impl<'a> Pair<'a> {
    fn new(have: &'a mut [bool; 1], stats: &'a mut SwarmStats) -> Self {
        let len = 4 * BLOCK_SIZE;
        stats.selected_bytes = u64::from(len);
        let picker = Picker::new(vec![Some(Piece::new(1, 0, len, len).unwrap())]);
        let mut session = Session::new(picker, have, stats);
        let gate = Arc::new(Gate::default());
        session.network.monitor = Some(gate.clone());
        let wires = std::array::from_fn(|id| {
            let (commands, rx) = mpsc::channel(8);
            session.peers.push(Peer {
                commands,
                task: tokio::spawn(async {}),
                have: vec![true],
                advertised: true,
                unchoked: true,
                refusals: 0,
                closed: false,
                connected: true,
            });
            session.picker.update(id, &[true]);
            session.picker.unchoke(id);
            rx
        });
        Self {
            session,
            wires,
            gate,
            turn: Turn::default(),
        }
    }

    fn grant(&mut self, now: u64, expected_peer: usize) -> Block {
        self.gate.available.store(true, Ordering::Relaxed);
        self.session.assign(now, 1_000, &mut self.turn);
        let Ok(Command::Request(block)) = self.wires[expected_peer].try_recv() else {
            panic!("peer {expected_peer} lost its turn");
        };
        assert!(self.wires.iter().all(|rx| rx.is_empty()));
        block
    }

    fn choke(&mut self, id: usize) {
        self.session.choke(id);
    }
}

#[tokio::test]
async fn denied_request_keeps_the_next_peer_in_rotation() {
    let mut have = [false];
    let mut stats = SwarmStats::default();
    let mut pair = Pair::new(&mut have, &mut stats);
    for (i, peer) in [0, 1, 0, 1].into_iter().enumerate() {
        let block = pair.grant(i as u64, peer);
        assert_eq!(block.begin, i as u32 * BLOCK_SIZE);
    }
    assert_eq!(pair.session.picker.in_flight(0), 2);
    assert_eq!(pair.session.picker.in_flight(1), 2);
    assert!(!pair.turn.waiting());
}

#[tokio::test]
async fn choke_moves_work_without_revoking_the_other_peers_flight() {
    let mut have = [false];
    let mut stats = SwarmStats::default();
    let mut pair = Pair::new(&mut have, &mut stats);
    let first = pair.grant(0, 0);
    let neighbor = pair.grant(1, 1);
    assert!(pair.turn.waiting());
    pair.choke(0);
    assert_eq!(pair.grant(2, 1), first);
    assert!(pair.session.picker.accept(0, first).is_none());
    let (ticket, cancel) = pair.session.picker.accept(1, neighbor).unwrap();
    assert_eq!(ticket.block, neighbor);
    assert!(cancel.is_none());
    assert!(pair.turn.waiting());

    pair.choke(1);
    pair.session.assign(3, 1_000, &mut pair.turn);
    assert!(!pair.turn.waiting());
    assert!(pair.session.picker.expired(u64::MAX).is_empty());
}

#[tokio::test]
async fn repeated_refusals_only_cancel_wait_credit_for_the_refusing_peer() {
    let mut have = [false];
    let mut stats = SwarmStats::default();
    let mut pair = Pair::new(&mut have, &mut stats);
    pair.choke(1);
    for refusal in 1..=2 {
        pair.grant(refusal, 0);
        pair.choke(0);
        pair.choke(0); // a redundant CHOKE cancels no additional work
        assert_eq!(pair.session.peers[0].refusals, refusal as u8);
        pair.session.picker.unchoke(0);
        pair.session.peers[0].unchoked = true;
        pair.session.assign(refusal, 1_000, &mut pair.turn);
        assert!(pair.turn.waiting());
        assert_eq!(pair.session.discount_wait(&pair.turn), refusal == 1);
    }
    // A is still unchoked. B must have a useful piece before its
    // presence can protect the slot, then B must get the next grant.
    pair.session.picker.unchoke(1);
    pair.session.peers[1].unchoked = true;
    pair.session.picker.update(1, &[false]);
    pair.session.assign(3, 1_000, &mut pair.turn);
    assert!(!pair.session.discount_wait(&pair.turn));
    pair.session.picker.update(1, &[true]);
    pair.session.assign(4, 1_000, &mut pair.turn);
    assert!(pair.session.discount_wait(&pair.turn));
    pair.grant(5, 1);
}

#[tokio::test]
async fn denied_endgame_request_never_reaches_the_wire_or_extends_the_original() {
    let mut have = [false];
    let mut stats = SwarmStats::default();
    let mut pair = Pair::new(&mut have, &mut stats);
    let first = pair.grant(0, 0);
    pair.grant(1, 1);
    pair.grant(2, 0);
    pair.grant(3, 1);
    assert!(!pair.turn.waiting());

    // Only the first request is old enough. The gate has no credit left.
    let now = crate::picker::ENDGAME_DELAY_MS;
    pair.session.assign(now, 10, &mut pair.turn);
    assert!(pair.turn.waiting());
    assert!(pair.wires.iter().all(|rx| rx.is_empty()));
    let picker = &mut pair.session.picker;
    assert_eq!(picker.in_flight(1), 2);
    assert!(picker.accept(1, first).is_none());
    assert!(picker.expired(999).is_empty());
    assert_eq!(picker.expired(1_000), [0]);
    assert_eq!(picker.accept(0, first).unwrap().1, None);
}

#[tokio::test]
async fn a_full_group_waits_for_maps_flights_and_choked_isolated_sources() {
    let mut have = [false];
    let mut stats = SwarmStats::default();
    let mut pair = Pair::new(&mut have, &mut stats);
    let s = &mut pair.session;
    s.last_block -= std::time::Duration::from_secs(2);
    for _ in s.peers.len()..super::super::MAX_PEERS {
        let (commands, _) = mpsc::channel(1);
        s.peers.push(Peer {
            commands,
            task: tokio::spawn(async {}),
            have: vec![false],
            advertised: false,
            unchoked: false,
            refusals: 0,
            closed: true,
            connected: false,
        });
    }
    assert!(!s.can_replace_group());
    s.picker.next(0, 0, 1000).unwrap();
    s.choke(1);
    for _ in 1..4 {
        s.picker.next(0, 0, 1000).unwrap();
    }
    assert!(!s.can_replace_group(), "outstanding requests");
    s.choke(0);
    assert!(!s.can_replace_group(), "temporary CHOKE");
    s.isolated.insert(0, super::Isolation::default());
    s.refresh_isolated();
    assert!(!s.can_replace_group(), "isolation hides a choked source");
    s.peers[0].have[0] = false;
    s.peers[1].have[0] = false;
    s.refresh_isolated();
    s.peers[1].advertised = false;
    assert!(!s.can_replace_group(), "still waiting for the map");
    s.peers[1].advertised = true;
    assert!(s.can_replace_group());
}
