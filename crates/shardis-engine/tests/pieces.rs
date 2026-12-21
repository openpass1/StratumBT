use shardis_engine::pieces::{BLOCK_SIZE, Block, Check, DiskFailure, Error, Piece, Request, State};

fn receive(piece: &mut Piece, peer: u64) -> Request {
    let request = piece.request(peer, 50).unwrap();
    assert!(piece.receive(request, request.block));
    request
}

#[test]
fn reject_bad_ranges_and_count_only_verified_selected_bytes() {
    for (len, selected) in [(0, 0), (12, 0), (12, 13)] {
        assert_eq!(
            Piece::new(1, 0, len, selected).unwrap_err(),
            Error::InvalidSelection
        );
    }

    let mut p = Piece::new(1, 7, BLOCK_SIZE + 1, BLOCK_SIZE - 3).unwrap();
    let a = p.request(1, 30).unwrap();
    let b = p.request(2, 20).unwrap();
    assert_eq!(
        a.block,
        Block {
            index: 7,
            begin: 0,
            len: BLOCK_SIZE
        }
    );
    assert_eq!(
        b.block,
        Block {
            index: 7,
            begin: BLOCK_SIZE,
            len: 1
        }
    );
    assert_eq!(p.state(), State::Downloading);
    assert!(p.request(1, 10).is_none());
    assert!(p.recheck().is_none());
    for wrong in [
        Block {
            index: 8,
            ..a.block
        },
        Block {
            begin: 1,
            ..a.block
        },
        Block {
            begin: u32::MAX,
            ..a.block
        },
        Block {
            len: u32::MAX,
            ..a.block
        },
        Block { len: 0, ..a.block },
        b.block,
    ] {
        assert!(!p.receive(a, wrong));
    }
    let mut other = a;
    other.peer = 2;
    assert!(!p.receive(other, a.block));
    assert!(p.written(a).is_none());
    assert!(p.receive(b, b.block));
    assert!(!p.receive(b, b.block));
    assert!(p.receive(a, a.block));
    assert_eq!(p.state(), State::Writing);
    assert!(p.written(b).is_none());
    assert!(p.written(b).is_none());
    assert_eq!(p.progress(), 0);
    let check = p.written(a).unwrap();
    assert_eq!(check.index(), 7);
    assert_eq!(p.state(), State::Checking);
    assert!(p.request(1, 20).is_none());
    assert_eq!(p.progress(), 0);
    assert!(p.checked(check, true));
    assert!(!p.checked(check, false));
    assert_eq!(p.progress(), BLOCK_SIZE - 3);
    assert!(p.verified());
}

#[test]
fn disconnect_and_deadline_reissue_only_unreceived_blocks() {
    let mut p = Piece::new(1, 0, BLOCK_SIZE * 3, 5).unwrap();
    let first = receive(&mut p, 9);
    let second = p.request(9, 20).unwrap();
    let third = p.request(19, 50).unwrap();
    assert_eq!(p.disconnect(9), 1);
    assert_eq!(p.expire(49), 0);
    let replacement = p.request(19, 100).unwrap();
    assert_eq!(second.block, replacement.block);
    assert!(!p.receive(second, second.block));
    assert_eq!(p.expire(50), 1);
    let retry = p.request(19, 100).unwrap();
    assert_eq!(retry.block, third.block);
    assert_ne!(third, retry);
    assert!(!p.receive(third, third.block));
    assert!(p.receive(retry, retry.block));
    assert!(p.receive(replacement, replacement.block));
    assert_eq!(p.expire(u64::MAX), 0);
    assert!(p.written(first).is_none());
    assert!(p.written(retry).is_none());
    assert!(p.written(replacement).is_some());
}

#[test]
fn earlier_run_cannot_complete_the_same_attempt_in_a_later_run() {
    let mut p = Piece::new(1, 0, 20, 20).unwrap();
    let first_check = p.recheck().unwrap();
    assert!(p.checked(first_check, false));
    let first_request = p.request(1, 70).unwrap();
    p.stop();
    p.resume(2).unwrap();
    let local = p.recheck().unwrap();
    assert!(!p.checked(first_check, true));
    assert!(p.checked(local, false));
    let retry = p.request(1, 70).unwrap();
    assert_eq!(retry.block, first_request.block);
    assert!(!p.receive(first_request, first_request.block));
    assert!(p.receive(retry, retry.block));
    assert!(!p.write_failed(first_request));
    let current = p.written(retry).unwrap();
    assert!(p.checked(current, true));
    assert_eq!(p.progress(), 20);
}

#[test]
fn multiple_timeouts_restore_every_block_exactly_once() {
    let len = 4 * 1024 * 1024;
    let mut p = Piece::new(5, 0, len, len).unwrap();
    let mut old = vec![];
    while let Some(r) = p.request(1, 50) {
        old.push(r);
    }
    assert_eq!(old.len(), (len / BLOCK_SIZE) as usize);
    assert_eq!(p.expire(50), old.len());
    assert_eq!(p.expire(51), 0);
    assert_eq!(p.state(), State::Needed);
    for r in old {
        let next = p.request(1, 100).unwrap();
        assert_eq!(next.block, r.block);
        assert!(!p.receive(r, r.block));
        assert!(p.receive(next, next.block));
        if let Some(check) = p.written(next) {
            assert_eq!(r.block.begin + r.block.len, len);
            assert!(p.checked(check, true));
        }
    }
    assert_eq!(p.progress(), len);
}

#[test]
fn failed_hash_invalidates_the_entire_generation() {
    let mut p = Piece::new(3, 0, 8, 8).unwrap();
    let old = receive(&mut p, 9);
    let hash = p.written(old).unwrap();
    assert!(p.checked(hash, false));
    assert_eq!(p.failure(), None);
    assert_eq!(p.state(), State::Needed);
    let new = receive(&mut p, 9);
    assert!(!p.write_failed(old));
    assert!(p.written(old).is_none());
    let second = p.written(new).unwrap();
    assert!(!p.checked(hash, true));
    assert_eq!(p.state(), State::Checking);
    assert!(p.checked(second, true));
    assert_eq!(p.progress(), 8);

    // A user-triggered check must first revoke permission to seed.
    let verify = p.recheck().unwrap();
    assert!(!p.verified());
    assert!(!p.checked(second, true));
    assert!(p.checked(verify, false));
    assert_eq!(p.progress(), 0);
}

#[test]
fn disk_error_drains_all_other_writes_and_blocks_automatic_retry() {
    let mut p = Piece::new(1, 0, 40_000, 30_000).unwrap();
    let a = receive(&mut p, 2);
    let b = receive(&mut p, 3);
    let pending = p.request(1, 5).unwrap();
    assert!(p.write_failed(a));
    assert!(!p.receive(pending, pending.block));
    assert_eq!(p.failure(), Some(DiskFailure::Write));
    assert_eq!(p.state(), State::Draining);
    assert_eq!(p.resume(2), Err(Error::NotStopped));
    assert!(p.written(b).is_none());
    assert_eq!(p.state(), State::Stopped);
    assert!(p.request(1, 20).is_none());
    p.resume(2).unwrap();
    assert_eq!(p.failure(), None);
    let check = p.recheck().unwrap();
    assert!(p.check_failed(check));
    assert_eq!(p.failure(), Some(DiskFailure::Read));
    assert_eq!(p.state(), State::Stopped);
    assert!(!p.checked(check, true));
    assert!(p.request(1, 10).is_none());
}

#[test]
fn stop_between_last_write_and_check_is_recoverable_without_a_peer() {
    // Reproduce the timing of rqbit #773 without sleeps or a real network.
    let mut p = Piece::new(1, 0, 24_601, 24_601).unwrap();
    let a = receive(&mut p, 1);
    assert!(p.written(a).is_none());
    let b = receive(&mut p, 1);
    let old = p.written(b).unwrap();
    p.stop();
    assert_eq!(p.state(), State::Draining);
    assert_eq!(p.resume(2), Err(Error::NotStopped));
    assert!(p.checked(old, true));
    assert_eq!(p.state(), State::Stopped);
    assert!(!p.verified());
    assert_eq!(p.resume(1), Err(Error::StaleRun));
    p.resume(2).unwrap();
    assert_eq!(p.state(), State::NeedsCheck);
    assert!(p.request(2, 50).is_none());
    let local = p.recheck().unwrap();
    assert!(!p.checked(old, true));
    assert!(p.checked(local, true));
    assert_eq!(p.progress(), 24_601);
}

enum Event {
    Reserve,
    Receive(Request),
    Write(Request),
    Check(Check),
}

fn replay(seed: u32) {
    // Every N-block piece has 3N events and one check. Exercise every
    // interruption point, including just before and just after the check.
    let blocks = seed % 4 + 1;
    let stop_after = seed / 4 % (3 * blocks + 2);
    let len = (blocks - 1) * BLOCK_SIZE + 1 + seed * 31 % BLOCK_SIZE;
    let selected = len.div_ceil(2);
    let mut p = Piece::new(1, 13, len, selected).unwrap();
    let mut disk = vec![0u8; len as usize];
    let mut events: Vec<_> = (0..blocks).map(|_| Event::Reserve).collect();
    let mut rng = seed + 1;
    let mut steps = 0;
    let mut old_requests = vec![];
    let mut old_check = None;
    while !events.is_empty() {
        if steps == stop_after {
            p.stop();
        }
        let stopping = steps >= stop_after;
        if stopping {
            let pending = events
                .iter()
                .any(|e| matches!(e, Event::Write(_) | Event::Check(_)));
            if pending {
                assert_eq!(p.state(), State::Draining);
                assert_eq!(p.resume(2), Err(Error::NotStopped));
            } else {
                assert_eq!(p.state(), State::Stopped);
            }
        }
        rng = rng.wrapping_mul(1_664_525).wrapping_add(1_013_904_223);
        match events.swap_remove((rng >> 8) as usize % events.len()) {
            Event::Reserve => {
                let ticket = p.request(steps as u64, 100);
                assert_eq!(ticket.is_none(), stopping);
                if let Some(r) = ticket {
                    old_requests.push(r);
                    events.push(Event::Receive(r));
                }
            }
            Event::Receive(r) => {
                assert_eq!(p.receive(r, r.block), !stopping);
                assert!(!p.receive(r, r.block));
                if !stopping {
                    events.push(Event::Write(r));
                }
            }
            Event::Write(r) => {
                let start = r.block.begin as usize;
                disk[start..start + r.block.len as usize].fill(42);
                if let Some(check) = p.written(r) {
                    assert!(!stopping);
                    assert!(disk.iter().all(|&b| b == 42));
                    old_check = Some(check);
                    events.push(Event::Check(check));
                }
            }
            Event::Check(check) => {
                assert!(p.checked(check, true));
                assert_eq!(p.verified(), !stopping);
            }
        }
        steps += 1;
    }
    p.stop();
    assert_eq!(p.state(), State::Stopped);
    p.resume(2).unwrap();
    assert_eq!(p.progress(), 0);
    let local = p.recheck().unwrap();
    if let Some(check) = old_check {
        assert!(!p.checked(check, true));
    }
    let complete = disk.iter().all(|&b| b == 42);
    assert!(p.checked(local, complete));
    assert_eq!(p.verified(), complete);
    if !complete {
        assert_eq!(p.state(), State::Needed);
        for i in 0..blocks {
            let r = receive(&mut p, i as u64);
            if let Some(&stale) = old_requests.get(i as usize) {
                assert!(!p.receive(stale, stale.block));
                assert!(p.written(stale).is_none());
            }
            if let Some(check) = p.written(r) {
                assert_eq!(i + 1, blocks);
                assert!(p.checked(check, true));
            }
        }
    }
    assert_eq!(p.progress(), selected);
    assert_eq!(p.state(), State::Verified);
}

#[test]
fn deterministic_stop_and_resume_schedules() {
    for seed in 0..1024 {
        replay(seed);
    }
}
