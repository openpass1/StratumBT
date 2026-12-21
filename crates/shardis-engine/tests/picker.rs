use shardis_engine::{
    picker::{ENDGAME_DELAY_MS, Picker, WINDOW},
    pieces::{BLOCK_SIZE, Block, Piece, State},
};

fn plan(lengths: &[u32]) -> Picker {
    let pieces = lengths
        .iter()
        .enumerate()
        .map(|(i, &len)| (len > 0).then(|| Piece::new(1, i as u32, len, len).unwrap()))
        .collect();
    Picker::new(pieces)
}

fn connect(p: &mut Picker, id: usize, map: &[bool]) {
    p.update(id, map);
    p.unchoke(id);
}

fn finish(p: &mut Picker, id: usize, block: Block) {
    let (ticket, cancel) = p.accept(id, block).unwrap();
    assert_eq!(cancel, None);
    let piece = p.piece_mut(block.index);
    let check = piece.written(ticket).unwrap();
    assert!(piece.checked(check, true));
}

#[test]
fn rarest_first_tracks_have_withdrawals_and_choked_sources() {
    let mut p = plan(&[0, 100, 200, 300, 400]);
    p.update(0, &[true; 5]);
    assert!(p.next(0, 0, 100).is_none());
    p.unchoke(0);
    p.update(1, &[false, true, true, true, false]);
    p.update(2, &[false, true, true, false, false]);
    p.update(2, &[false, true, true, false, false]);
    let rare = p.next(0, 0, 100).unwrap();
    assert_eq!(rare.index, 4);
    finish(&mut p, 0, rare);
    p.update(1, &[false, true, false, true, false]);
    p.disconnect(2);
    p.disconnect(2);
    let now_rare = p.next(0, 0, 100).unwrap();
    assert_eq!(now_rare.index, 2);
    p.update(0, &[true, true, false, true, true]);
    assert_eq!(p.in_flight(0), 0);
    assert!(p.accept(0, now_rare).is_none());
    p.unchoke(3);
    assert!(p.next(3, 0, 100).is_none());
    p.update(3, &[false, false, true, false, false]);
    assert_eq!(p.next(3, 0, 100), Some(now_rare));
}

#[test]
fn partial_selection_local_recheck_and_short_tail_survive_churn() {
    let mut local = Piece::new(1, 0, 12, 12).unwrap();
    let check = local.recheck().unwrap();
    assert!(local.checked(check, true));
    let bridge = Piece::new(1, 2, 3 * BLOCK_SIZE + 1, 5).unwrap();
    let mut p = Picker::new(vec![Some(local), None, Some(bridge)]);
    connect(&mut p, 0, &[true; 3]);
    let mut blocks: Vec<_> = (0..4).map(|_| p.next(0, 0, 100).unwrap()).collect();
    assert!(blocks.iter().all(|b| b.index == 2));
    assert_eq!(blocks[3].len, 1);
    let (stored, _) = p.accept(0, blocks.remove(0)).unwrap();
    assert!(p.piece_mut(2).written(stored).is_none());
    let (writing, _) = p.accept(0, blocks.pop().unwrap()).unwrap();
    p.choke(0);
    p.choke(0);
    assert_eq!(p.in_flight(0), 0);
    assert!(p.accept(0, blocks[0]).is_none());
    assert!(p.next(0, 10, 100).is_none());
    p.unchoke(0);
    let retry = p.next(0, 10, 100).unwrap();
    assert!(blocks.contains(&retry));
    p.disconnect(0);
    assert!(p.next(0, 20, 100).is_none());
    connect(&mut p, 1, &[true; 3]);
    for _ in 0..2 {
        let b = p.next(1, 20, 100).unwrap();
        blocks.remove(blocks.iter().position(|&x| x == b).unwrap());
        let (ticket, _) = p.accept(1, b).unwrap();
        assert!(p.piece_mut(2).written(ticket).is_none());
    }
    assert!(blocks.is_empty());
    assert_eq!(p.piece(2).state(), State::Writing);
    assert!(p.next(1, 80, 100).is_none());
    let check = p.piece_mut(2).written(writing).unwrap();
    assert_eq!(p.piece(2).state(), State::Checking);
    assert_eq!(p.piece(2).progress(), 0);
    assert!(p.piece_mut(2).checked(check, true));
    assert_eq!(p.piece(2).progress(), 5);
    assert_eq!(p.piece(0).progress(), 12);
    assert!(p.next(1, 90, 100).is_none());
}

#[test]
fn window_deadlines_and_disconnect_reclaim_each_range_once() {
    let mut p = plan(&[16 * BLOCK_SIZE]);
    let mut original = vec![];
    for peer in [4, 2] {
        connect(&mut p, peer, &[true]);
        for _ in 0..8 {
            original.push(p.next(peer, 50, 100).unwrap());
        }
        assert_eq!(p.in_flight(peer), WINDOW);
        assert!(p.next(peer, 51, 100).is_none());
    }
    connect(&mut p, 3, &[true]);
    assert!(p.next(3, 149, 100).is_none()); // Too many blocks for endgame.
    assert!(p.expired(149).is_empty());
    assert_eq!(p.expired(150), vec![2, 4]);
    for peer in p.expired(150) {
        p.disconnect(peer);
    }
    for _ in 0..16 {
        let b = p.next(3, 151, 100).unwrap();
        original.remove(original.iter().position(|&x| x == b).unwrap());
        assert!(p.accept(2, b).is_none());
        assert!(p.accept(4, b).is_none());
        let (ticket, _) = p.accept(3, b).unwrap();
        if let Some(check) = p.piece_mut(0).written(ticket) {
            assert!(p.piece_mut(0).checked(check, true));
        }
    }
    assert!(original.is_empty());
    assert!(p.piece(0).verified());
    assert!(p.expired(u64::MAX).is_empty());
}

#[test]
fn endgame_waits_for_available_work_and_commits_only_the_winner() {
    for winner in [0, 1] {
        let mut p = plan(&[1, 2, 3]);
        for id in 0..3 {
            connect(&mut p, id, &[true, false, false]);
        }
        connect(&mut p, 3, &[false, true, false]);
        let block = p.next(0, 10, 1000).unwrap();
        assert!(p.next(1, 10 + ENDGAME_DELAY_MS - 1, 1000).is_none());
        let now = 10 + ENDGAME_DELAY_MS;
        assert!(p.next(1, now, 1000).is_none()); // Peer 3 can do fresh work.
        let other = p.next(3, now, 1000).unwrap();
        finish(&mut p, 3, other);
        assert!(p.next(0, now, 1000).is_none());
        assert_eq!(p.next(1, now, 1000), Some(block)); // No source for piece 2.
        assert!(p.next(2, now + ENDGAME_DELAY_MS, 1000).is_none());
        for malformed in [
            Block {
                index: u32::MAX,
                ..block
            },
            Block { begin: 1, ..block },
            Block { len: 0, ..block },
        ] {
            assert!(p.accept(winner, malformed).is_none());
        }
        assert!(p.accept(2, block).is_none());
        assert_eq!(p.in_flight(0), 1);
        assert_eq!(p.in_flight(1), 1);
        let (ticket, cancel) = p.accept(winner, block).unwrap();
        assert_eq!(ticket.peer, winner as u64);
        assert_eq!(cancel, Some(1 - winner));
        for id in 0..3 {
            assert_eq!(p.in_flight(id), 0);
            assert!(p.accept(id, block).is_none());
        }
        let check = p.piece_mut(0).written(ticket).unwrap();
        assert!(p.piece_mut(0).checked(check, true));
        assert_eq!(p.piece(0).progress(), 1);
        p.update(0, &[true, false, true]);
        assert_eq!(p.next(0, 600, 1000).unwrap().index, 2);
    }
}

#[test]
fn surviving_endgame_copy_has_its_own_deadline_and_can_win_after_a_choke() {
    for dropped in [0, 1] {
        let mut p = plan(&[999]);
        for id in 0..3 {
            connect(&mut p, id, &[true]);
        }
        let block = p.next(0, 0, 100).unwrap();
        assert!(p.next(1, 49, 100).is_none());
        assert_eq!(p.next(1, 50, 100), Some(block));
        p.choke(dropped);
        p.disconnect(dropped);
        assert!(p.accept(dropped, block).is_none());
        let deadline = if dropped == 0 { 150 } else { 100 };
        assert!(p.expired(deadline - 1).is_empty());
        finish(&mut p, 1 - dropped, block);
        assert!(p.expired(deadline).is_empty());
        assert!(p.next(2, 200, 100).is_none());
    }
}

#[test]
fn repeated_timeouts_and_withdrawals_never_orphan_a_shared_reservation() {
    let mut p = plan(&[1]);
    for pair in 0..128 {
        let now = pair as u64 * 200;
        let primary = pair * 2;
        let backup = primary + 1;
        connect(&mut p, primary, &[true]);
        connect(&mut p, backup, &[true]);
        let block = p.next(primary, now, 100).unwrap();
        assert_eq!(p.next(backup, now + 50, 100), Some(block));
        assert_eq!(p.expired(now + 100), vec![primary]);
        p.disconnect(primary);
        assert!(p.accept(primary, block).is_none());
        assert_eq!(p.in_flight(backup), 1);
        if pair % 2 == 0 {
            p.update(backup, &[false]);
            assert!(p.expired(now + 150).is_empty());
        } else {
            assert_eq!(p.expired(now + 150), vec![backup]);
        }
        p.disconnect(backup);
        assert!(p.accept(backup, block).is_none());
        assert_eq!(p.piece(0).state(), State::Needed);
    }
    connect(&mut p, 256, &[true]);
    let block = p.next(256, 26_000, 100).unwrap();
    finish(&mut p, 256, block);
    assert!(p.piece(0).verified());
}

#[test]
fn failed_hash_requeues_every_block_and_rejects_stale_disk_events() {
    let mut p = plan(&[BLOCK_SIZE + 9]);
    connect(&mut p, 0, &[true]);
    let mut previous = vec![];
    for b in [p.next(0, 0, 100).unwrap(), p.next(0, 0, 100).unwrap()] {
        previous.push(p.accept(0, b).unwrap().0);
    }
    assert!(p.piece_mut(0).written(previous[0]).is_none());
    let hash = p.piece_mut(0).written(previous[1]).unwrap();
    assert!(p.next(0, 10, 100).is_none());
    assert!(p.piece_mut(0).checked(hash, false));
    assert_eq!(p.piece(0).progress(), 0);
    for (i, old) in previous.into_iter().enumerate() {
        let b = p.next(0, 20, 100).unwrap();
        assert_eq!(old.block, b);
        let ticket = p.accept(0, b).unwrap().0;
        assert_ne!(old, ticket);
        assert!(p.piece_mut(0).written(old).is_none());
        assert!(!p.piece_mut(0).checked(hash, true));
        if let Some(check) = p.piece_mut(0).written(ticket) {
            assert_eq!(i, 1);
            assert!(p.piece_mut(0).checked(check, true));
        }
    }
    assert!(p.piece(0).verified());
}

#[test]
fn stop_drains_writes_and_checks_but_revokes_both_network_copies() {
    let mut p = plan(&[1, 2, 3]);
    connect(&mut p, 0, &[true; 3]);
    connect(&mut p, 1, &[true; 3]);
    let first = p.next(0, 0, 100).unwrap();
    let second = p.next(0, 0, 100).unwrap();
    let last = p.next(0, 0, 100).unwrap();
    let a = p.accept(0, first).unwrap().0;
    let b = p.accept(0, second).unwrap().0;
    let check = p.piece_mut(0).written(a).unwrap();
    assert_eq!(p.next(1, 50, 100), Some(last));
    p.stop();
    p.stop();
    assert!(p.expired(100).is_empty());
    for id in [0, 1] {
        assert!(p.accept(id, last).is_none());
        assert_eq!(p.in_flight(id), 0);
        connect(&mut p, id, &[true; 3]);
        assert!(p.next(id, 100, 100).is_none());
        assert_eq!(p.piece(id as u32).state(), State::Draining);
    }
    assert!(p.piece_mut(0).checked(check, true));
    assert!(p.piece_mut(1).written(b).is_none());
    for i in 0..3 {
        assert_eq!(p.piece(i).state(), State::Stopped);
        assert_eq!(p.piece(i).progress(), 0);
    }
}

#[test]
fn disjoint_large_maps_do_not_need_a_full_scan_per_block() {
    // A restart from the beginning of the rarity order on every request
    // would visit over half a billion unavailable entries in this trace.
    const N: usize = 1 << 15;
    let mut p = plan(&[1; 2 * N]);
    let mut map = vec![false; 2 * N];
    map[..N].fill(true);
    connect(&mut p, 0, &map);
    map.reverse();
    connect(&mut p, 1, &map);
    for i in N..2 * N {
        let b = p.next(1, i as u64, 100).unwrap();
        assert_eq!(b.index, i as u32);
        finish(&mut p, 1, b);
    }
    assert!(p.next(1, u64::MAX - 1, 100).is_none());
    assert_eq!(p.next(0, u64::MAX - 1, 100).unwrap().index, 0);
    assert!(p.expired(u64::MAX - 1).is_empty());
    assert_eq!(p.expired(u64::MAX), vec![0]);
}

#[test]
fn endgame_follows_choke_changes_without_a_new_bitfield() {
    let mut p = plan(&[1, 1]);
    connect(&mut p, 0, &[true, false]);
    connect(&mut p, 1, &[true, false]);
    p.update(2, &[false, true]); // The only source of piece 1 starts choked.
    let first = p.next(0, 0, 1_000).unwrap();
    let now = ENDGAME_DELAY_MS;
    assert!(p.next(1, now - 1, 1_000).is_none());
    assert_eq!(p.next(1, now, 1_000), Some(first));

    // Release the backup. At the same instant, fresh work takes precedence.
    p.choke(1);
    p.unchoke(1);
    p.unchoke(2);
    assert!(p.next(1, now, 1_000).is_none());
    assert_eq!(p.next(2, now, 1_000).unwrap().index, 1);
    p.choke(2);
    assert_eq!(p.next(1, now, 1_000), Some(first));
}

#[test]
fn choking_a_source_does_not_change_piece_rarity() {
    let mut p = plan(&[1, 1]);
    connect(&mut p, 0, &[true, true]);
    connect(&mut p, 1, &[true, false]);
    p.choke(1);
    // Ignoring the choked source would break the tie in favor of piece 0.
    assert_eq!(p.next(0, 0, 1_000).unwrap().index, 1);
}
