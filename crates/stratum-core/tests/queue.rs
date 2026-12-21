use std::{num::NonZeroU32, time::Duration};

use stratum_core::{
    Direction, Effect, Entry, Error, Input::*, Queue, Report::*, RunId, Settings, Status, Torrent,
    Transfer,
};

fn add(key: &str) -> stratum_core::Input {
    Add(Torrent::new(key, format!("{key}.torrent")))
}

fn queue(keys: &[&str]) -> Queue {
    let mut q = Queue::open(":memory:").unwrap();
    for key in keys {
        q.apply(0, add(key)).unwrap();
    }
    q
}

fn entry<'a>(q: &'a Queue, key: &str) -> &'a Entry {
    q.entries().iter().find(|e| e.torrent().key == key).unwrap()
}

fn run(q: &Queue, key: &str) -> RunId {
    entry(q, key).run_id().unwrap()
}

fn limit(n: u32) -> stratum_core::Input {
    Configure(Settings {
        max_downloads: NonZeroU32::new(n),
        ..Settings::default()
    })
}

fn started(effects: &[Effect]) -> Vec<&str> {
    effects
        .iter()
        .map(|effect| match effect {
            Effect::Start {
                torrent,
                transfer: Transfer::Download,
                ..
            } => torrent.key.as_str(),
            other => panic!("expected a download, got {other:?}"),
        })
        .collect()
}

#[test]
fn stop_waits_for_ack_resume_goes_last_and_seeds_do_not_take_slots() {
    let mut q = queue(&["a", "b", "c"]);
    let a = run(&q, "a");
    assert_eq!(entry(&q, "b").status(), Status::Queued);
    assert_eq!(
        q.apply(1, Stop("a".into())).unwrap(),
        [Effect::Stop { run: a }]
    );
    assert!(q.apply(2, Tick).unwrap().is_empty());
    assert_eq!(entry(&q, "a").status(), Status::Stopping);
    assert_eq!(started(&q.apply(3, Report(a, Stopped)).unwrap()), ["b"]);
    assert_eq!(entry(&q, "a").status(), Status::Stopped);
    assert!(q.apply(4, Resume("a".into())).unwrap().is_empty());
    let b = run(&q, "b");
    assert_eq!(
        started(
            &q.apply(5, Report(b, Completed { downloaded: 100 }))
                .unwrap()
        ),
        ["c"]
    );
    assert_eq!(entry(&q, "b").status(), Status::Seeding);
    assert_eq!(entry(&q, "a").status(), Status::Queued);
    assert_eq!(
        q.apply(6, Stop("b".into())).unwrap(),
        [Effect::Stop { run: b }]
    );
    q.apply(6, Report(b, Stopped)).unwrap();
    assert!(matches!(
        q.apply(7, Resume("b".into())).unwrap().as_slice(),
        [Effect::Start {
            transfer: Transfer::Seed,
            ..
        }]
    ));
    assert_eq!(entry(&q, "c").status(), Status::Downloading);
}

#[test]
fn five_to_one_drains_all_stops_even_when_reordered() {
    let mut q = queue(&["a", "b", "c", "d", "e", "f"]);
    assert_eq!(
        started(&q.apply(0, limit(5)).unwrap()),
        ["b", "c", "d", "e"]
    );
    assert_eq!(entry(&q, "f").status(), Status::Queued);
    let ids = ["b", "c", "d", "e"].map(|key| run(&q, key));
    assert_eq!(
        q.apply(1, limit(1)).unwrap(),
        ids.map(|run| Effect::Stop { run })
    );
    assert_eq!(entry(&q, "a").status(), Status::Downloading);
    let a = run(&q, "a");
    // Make b the new priority while the old runs are still draining.
    assert_eq!(
        q.apply(2, Move("b".into(), Direction::Up)).unwrap(),
        [Effect::Stop { run: a }]
    );
    for id in [ids[0], a, ids[3], ids[1]] {
        assert!(q.apply(3, Report(id, Stopped)).unwrap().is_empty());
    }
    assert_eq!(
        started(&q.apply(4, Report(ids[2], Stopped)).unwrap()),
        ["b"]
    );
    let new_b = run(&q, "b");
    assert_ne!(ids[0], new_b);
    for stale in [
        Stopped,
        Progress { downloaded: 900 },
        Completed { downloaded: 900 },
        Failed("late".into()),
    ] {
        assert!(q.apply(5, Report(ids[0], stale)).unwrap().is_empty());
    }
    assert_eq!(entry(&q, "b").downloaded(), 0);
    assert_eq!(entry(&q, "b").run_id(), Some(new_b));
    assert_eq!(entry(&q, "a").status(), Status::Queued);
}

#[test]
fn move_skips_stopped_entries_and_unlimited_starts_every_eligible_job() {
    let mut q = queue(&["a", "b", "c", "d"]);
    q.apply(0, Stop("b".into())).unwrap();
    let a = run(&q, "a");
    assert_eq!(
        q.apply(0, Move("a".into(), Direction::Down)).unwrap(),
        [Effect::Stop { run: a }]
    );
    assert_eq!(started(&q.apply(0, Report(a, Stopped)).unwrap()), ["c"]);
    assert_eq!(started(&q.apply(0, limit(0)).unwrap()), ["a", "d"]);
    assert_eq!(entry(&q, "b").status(), Status::Stopped);
    assert!(q.apply(12_000, Tick).unwrap().is_empty());
}

#[test]
fn new_data_resets_idle_timer_but_heartbeats_and_regressions_do_not() {
    let mut q = queue(&["a", "b"]);
    let a = run(&q, "a");
    for (time, bytes) in [(119, 87), (180, 87), (200, 82)] {
        q.apply(time, Report(a, Progress { downloaded: bytes }))
            .unwrap();
    }
    assert_eq!(entry(&q, "a").downloaded(), 87);
    assert!(q.apply(238, Tick).unwrap().is_empty());
    assert_eq!(q.apply(239, Tick).unwrap(), [Effect::Stop { run: a }]);
    assert_eq!(started(&q.apply(240, Report(a, Stopped)).unwrap()), ["b"]);
    assert_eq!(entry(&q, "a").status(), Status::RetryAt(539));
    let b = run(&q, "b");
    assert!(
        q.apply(538, Report(b, Completed { downloaded: 100 }))
            .unwrap()
            .is_empty()
    );
    assert_eq!(started(&q.apply(539, Tick).unwrap()), ["a"]);
    assert_ne!(a, run(&q, "a"));
    assert_eq!(entry(&q, "a").downloaded(), 87);
}

#[test]
fn retry_does_not_displace_a_healthy_transfer_or_jump_the_waiting_queue() {
    let mut q = queue(&["a", "b"]);
    let a = run(&q, "a");
    q.apply(120, Tick).unwrap();
    q.apply(121, Report(a, Stopped)).unwrap();
    let b = run(&q, "b");
    q.apply(122, add("c")).unwrap();
    q.apply(419, Report(b, Progress { downloaded: 1 })).unwrap();
    assert!(q.apply(420, Tick).unwrap().is_empty());
    assert_eq!(entry(&q, "a").status(), Status::Queued);
    assert_eq!(
        started(
            &q.apply(421, Report(b, Completed { downloaded: 2 }))
                .unwrap()
        ),
        ["c"]
    );
    let c = run(&q, "c");
    assert_eq!(
        started(
            &q.apply(422, Report(c, Completed { downloaded: 10 }))
                .unwrap()
        ),
        ["a"]
    );
}

#[test]
fn stalled_jobs_take_turns_without_dropping_the_last_connection() {
    let mut q = queue(&["a"]);
    assert!(q.apply(200, Tick).unwrap().is_empty());
    q.apply(200, add("b")).unwrap();
    let a = run(&q, "a");
    q.apply(200, Tick).unwrap();
    q.apply(200, Report(a, Stopped)).unwrap();
    let b = run(&q, "b");
    assert!(q.apply(499, Tick).unwrap().is_empty());
    assert_eq!(q.apply(500, Tick).unwrap(), [Effect::Stop { run: b }]);
    assert_eq!(started(&q.apply(500, Report(b, Stopped)).unwrap()), ["a"]);
}

#[test]
fn smart_queue_rotates_only_as_many_slots_as_have_replacements() {
    let mut q = queue(&["a", "b", "c", "d"]);
    q.apply(0, limit(3)).unwrap();
    let a = run(&q, "a");
    assert_eq!(q.apply(120, Tick).unwrap(), [Effect::Stop { run: a }]);
    assert!(q.apply(130, Tick).unwrap().is_empty());
    assert_eq!(started(&q.apply(131, Report(a, Stopped)).unwrap()), ["d"]);
    assert!(q.apply(132, Tick).unwrap().is_empty());
}

#[test]
fn strict_queue_and_custom_intervals() {
    let mut q = queue(&["a", "b"]);
    let a = run(&q, "a");
    let mut cfg = Settings {
        smart_queue: false,
        idle_secs: NonZeroU32::new(10).unwrap(),
        retry_secs: NonZeroU32::new(20).unwrap(),
        ..Settings::default()
    };
    q.apply(1, Configure(cfg.clone())).unwrap();
    assert!(q.apply(1000, Tick).unwrap().is_empty());
    cfg.smart_queue = true;
    q.apply(1000, Configure(cfg.clone())).unwrap();
    assert_eq!(q.apply(1000, Tick).unwrap(), [Effect::Stop { run: a }]);
    q.apply(1001, Report(a, Stopped)).unwrap();
    assert_eq!(entry(&q, "a").status(), Status::RetryAt(1020));
    cfg.smart_queue = false;
    q.apply(1002, Configure(cfg)).unwrap();
    assert_eq!(entry(&q, "a").status(), Status::Queued);
    assert_eq!(entry(&q, "b").status(), Status::Downloading);
}

#[test]
fn explicit_stop_during_cooldown_suppresses_retry() {
    let mut q = queue(&["a", "b"]);
    let a = run(&q, "a");
    q.apply(120, Tick).unwrap();
    q.apply(121, Report(a, Stopped)).unwrap();
    q.apply(125, Stop("a".into())).unwrap();
    assert!(q.apply(800, Tick).unwrap().is_empty());
    assert_eq!(entry(&q, "a").status(), Status::Stopped);
}

#[test]
fn stop_racing_with_completion_does_not_restart_the_stopped_torrent() {
    let mut q = queue(&["a", "b"]);
    let a = run(&q, "a");
    q.apply(2, Stop("a".into())).unwrap();
    assert!(
        q.apply(2, Report(a, Completed { downloaded: 50 }))
            .unwrap()
            .is_empty()
    );
    assert_eq!(started(&q.apply(3, Report(a, Stopped)).unwrap()), ["b"]);
    assert!(entry(&q, "a").complete());
    assert_eq!(entry(&q, "a").status(), Status::Stopped);
}

#[test]
fn no_auto_start_or_auto_seed_and_failed_workers_release_their_slot() {
    let mut q = queue(&[]);
    let cfg = Settings {
        auto_start: false,
        seed_after_completion: false,
        ..Settings::default()
    };
    q.apply(0, Configure(cfg)).unwrap();
    for key in ["a", "b"] {
        assert!(q.apply(0, add(key)).unwrap().is_empty());
        q.apply(0, Resume(key.into())).unwrap();
    }
    let a = run(&q, "a");
    assert_eq!(
        started(&q.apply(1, Report(a, Failed("disk".into()))).unwrap()),
        ["b"]
    );
    assert_eq!(entry(&q, "a").status(), Status::Failed("disk"));
    let b = run(&q, "b");
    assert_eq!(
        q.apply(2, Report(b, Completed { downloaded: 100 }))
            .unwrap(),
        [Effect::Stop { run: b }]
    );
    q.apply(2, Report(b, Stopped)).unwrap();
    assert_eq!(entry(&q, "b").status(), Status::Stopped);
    assert!(q.apply(1000, Tick).unwrap().is_empty());
    assert_eq!(started(&q.apply(1000, Resume("a".into())).unwrap()), ["a"]);
}

#[test]
fn invalid_inputs_have_no_effect() {
    let mut q = queue(&["a"]);
    assert!(matches!(q.apply(1, add("a")), Err(Error::Duplicate)));
    assert!(matches!(q.apply(1, add(" ")), Err(Error::Invalid(_))));
    assert!(matches!(q.apply(1, Stop("z".into())), Err(Error::NotFound)));
    assert!(matches!(q.apply(1, Forget("a".into())), Err(Error::Busy)));
    let cfg = Settings {
        default_directory: Some(String::new()),
        ..Settings::default()
    };
    assert!(matches!(q.apply(1, Configure(cfg)), Err(Error::Invalid(_))));
    assert_eq!(q.settings(), &Settings::default());
    assert_eq!(q.entries().len(), 1);
    assert_eq!(entry(&q, "a").status(), Status::Downloading);
}

#[test]
fn checking_is_not_idle_and_a_damaged_seed_must_get_a_slot() {
    let mut q = queue(&["a", "b"]);
    let a = run(&q, "a");
    q.apply(200, Report(a, Checking)).unwrap();
    assert!(q.apply(201, Tick).unwrap().is_empty());
    q.apply(202, Report(a, Completed { downloaded: 100 }))
        .unwrap();
    let b = run(&q, "b");
    let effects = q
        .apply(203, Report(a, VerifiedIncomplete { downloaded: 30 }))
        .unwrap();
    assert!(effects.contains(&Effect::Stop { run: a }));
    assert!(effects.contains(&Effect::Stop { run: b }));
    assert_eq!(entry(&q, "a").downloaded(), 30);
    assert!(q.apply(204, Report(a, Stopped)).unwrap().is_empty());
    assert_eq!(started(&q.apply(205, Report(b, Stopped)).unwrap()), ["a"]);
}

#[test]
fn drag_moves_eligible_jobs_and_waits_for_the_download_slot() {
    let mut q = queue(&["a", "b", "c", "d", "e"]);
    q.apply(0, Stop("b".into())).unwrap();
    let old = run(&q, "a");
    let effects = q
        .apply(
            1,
            Reorder {
                key: "d".into(),
                target: "a".into(),
            },
        )
        .unwrap();
    assert_eq!(effects, [Effect::Stop { run: old }]);
    let keys = |q: &Queue| {
        q.entries()
            .iter()
            .map(|e| e.torrent().key.clone())
            .collect::<Vec<_>>()
    };
    assert_eq!(keys(&q), ["d", "b", "a", "c", "e"]);
    assert_eq!(started(&q.apply(2, Report(old, Stopped)).unwrap()), ["d"]);
    q.apply(
        3,
        Reorder {
            key: "a".into(),
            target: "e".into(),
        },
    )
    .unwrap();
    q.apply(
        4,
        Reorder {
            key: "b".into(),
            target: "d".into(),
        },
    )
    .unwrap();
    assert_eq!(keys(&q), ["d", "b", "c", "e", "a"]);
    assert!(matches!(
        q.apply(
            5,
            Reorder {
                key: "d".into(),
                target: "gone".into()
            }
        ),
        Err(Error::NotFound)
    ));
}

#[test]
fn last_destination_is_committed_with_the_torrent() {
    let mut q = queue(&[]);
    let add_at = |parent: &str, subfolder| AddAt {
        torrent: Torrent::new("x", "x.torrent"),
        parent: parent.to_owned(),
        subfolder,
    };
    q.apply(0, add_at("D:/test", true)).unwrap();
    assert!(q.apply(1, add_at("D:/other", false)).is_err());
    assert_eq!(q.settings().default_directory.as_deref(), Some("D:/test"));
    assert_eq!(q.settings().create_subfolder, Some(true));
}

#[test]
fn blocks_keep_slow_downloads_alive_without_committing_unverified_data() {
    let mut q = queue(&["a", "b", "c"]);
    let a = run(&q, "a");
    q.note_activity(119, a);
    assert!(q.apply(238, Tick).unwrap().is_empty());
    assert_eq!(entry(&q, "a").downloaded(), 0);
    assert_eq!(q.apply(239, Tick).unwrap(), [Effect::Stop { run: a }]);
    q.apply(240, Report(a, Stopped)).unwrap();
    let b = run(&q, "b");
    q.note_activity(350, a);
    assert_eq!(q.apply(360, Tick).unwrap(), [Effect::Stop { run: b }]);
}

#[test]
fn only_time_blocked_by_the_local_limit_is_excluded_from_idle() {
    let mut q = queue(&["a"]);
    let a = run(&q, "a");
    // A new candidate may join the queue after the rate-limited wait.
    // Preserve 119 idle seconds that preceded 25 short scheduling waits.
    for _ in 0..25 {
        q.discount_rate_wait(120, a, Duration::from_millis(60));
    }
    assert!(q.apply(121, add("b")).unwrap().is_empty());
    assert!(q.apply(121, Tick).unwrap().is_empty());
    assert_eq!(entry(&q, "a").downloaded(), 0);
    assert_eq!(q.apply(122, Tick).unwrap(), [Effect::Stop { run: a }]);
    q.discount_rate_wait(122, a, Duration::MAX);
    q.apply(122, Report(a, Stopped)).unwrap();
    let b = run(&q, "b");
    assert!(q.apply(123, add("c")).unwrap().is_empty());
    q.discount_rate_wait(240, a, Duration::MAX);
    assert_eq!(q.apply(242, Tick).unwrap(), [Effect::Stop { run: b }]);
}

#[test]
fn progress_resets_rate_wait_and_a_bad_counter_cannot_buy_future_time() {
    for action in [
        None,
        Some(Checking),
        Some(VerifiedIncomplete { downloaded: 0 }),
        Some(Progress { downloaded: 16384 }),
    ] {
        let mut q = queue(&["a", "b"]);
        let a = run(&q, "a");
        q.discount_rate_wait(119, a, Duration::MAX);
        if let Some(report) = action {
            q.apply(119, Report(a, report)).unwrap();
        } else {
            q.note_activity(119, a);
        }
        // A late wait measurement from before this report must not carry over.
        q.discount_rate_wait(119, a, Duration::from_millis(500));
        assert!(q.apply(238, Tick).unwrap().is_empty());
        assert_eq!(q.apply(239, Tick).unwrap(), [Effect::Stop { run: a }]);
    }

    let mut q = queue(&["a", "b"]);
    let a = run(&q, "a");
    q.discount_rate_wait(1, a, Duration::MAX);
    assert_eq!(q.apply(121, Tick).unwrap(), [Effect::Stop { run: a }]);
}

fn interrupted(run: RunId, downloaded: u64, failure: Option<&str>) -> stratum_core::Input {
    Report(
        run,
        Interrupted {
            downloaded,
            failure: failure.map(str::to_owned),
        },
    )
}

#[test]
fn interrupted_stop_requires_the_current_run_and_respects_a_racing_resume() {
    let mut q = queue(&["a"]);
    let old = run(&q, "a");
    assert!(q.apply(1, interrupted(old, 99, None)).unwrap().is_empty());
    assert_eq!(entry(&q, "a").downloaded(), 0);
    assert_eq!(run(&q, "a"), old);

    q.apply(2, Stop("a".into())).unwrap();
    q.apply(3, Resume("a".into())).unwrap();
    let effects = q.apply(4, interrupted(old, 12, None)).unwrap();
    assert_eq!(started(&effects), ["a"]);
    let current = run(&q, "a");
    assert_ne!(current, old);
    q.apply(5, Stop("a".into())).unwrap();
    for failure in [None, Some("stale")] {
        let effects = q.apply(6, interrupted(old, 99, failure)).unwrap();
        assert!(effects.is_empty());
    }
    assert_eq!(run(&q, "a"), current);
    assert_eq!(entry(&q, "a").downloaded(), 12);
    // The new attempt may have verified fewer bytes than the old one.
    q.apply(7, interrupted(current, 3, Some("late"))).unwrap();
    assert_eq!(entry(&q, "a").status(), Status::Stopped);
    assert_eq!(entry(&q, "a").downloaded(), 3);
}

#[test]
fn interrupted_failure_during_rotation_preserves_retry_and_releases_the_slot() {
    let mut q = queue(&["a", "b"]);
    let a = run(&q, "a");
    q.apply(120, Tick).unwrap();
    let effects = q.apply(121, interrupted(a, 17, Some("late"))).unwrap();
    assert_eq!(started(&effects), ["b"]);
    assert_eq!(entry(&q, "a").status(), Status::RetryAt(420));
    assert_eq!(entry(&q, "a").downloaded(), 17);
}

#[test]
fn interruptions_preserve_selection_bytes_on_completion_seed_and_single_file_repair() {
    let mut q = queue(&["a"]);
    let a = run(&q, "a");
    q.apply(1, Stop("a".into())).unwrap();
    q.apply(2, Report(a, Completed { downloaded: 80 })).unwrap();
    q.apply(3, interrupted(a, 99, None)).unwrap();
    assert!(entry(&q, "a").complete());
    assert_eq!(entry(&q, "a").downloaded(), 80);

    q.apply(4, Resume("a".into())).unwrap();
    let seed = run(&q, "a");
    q.apply(5, Report(seed, VerifiedIncomplete { downloaded: 20 }))
        .unwrap();
    q.apply(6, interrupted(seed, 99, None)).unwrap();
    assert_eq!(entry(&q, "a").downloaded(), 20);
    assert_eq!(entry(&q, "a").status(), Status::Downloading);

    q.apply(7, Report(run(&q, "a"), Failed("disk".into())))
        .unwrap();
    let repair = |file| Repair {
        key: "a".into(),
        file,
    };
    q.apply(8, repair(Some(2))).unwrap();
    assert_eq!(entry(&q, "a").downloaded(), 20);
    assert_eq!(entry(&q, "a").repair_downloaded(), Some(0));
    q.apply(9, interrupted(run(&q, "a"), 99, Some("repair")))
        .unwrap();
    assert_eq!(entry(&q, "a").status(), Status::Failed("repair"));
    assert_eq!(entry(&q, "a").repair_file(), Some(2));
    assert_eq!(entry(&q, "a").repair_downloaded(), Some(99));
    assert_eq!(entry(&q, "a").downloaded(), 20);

    q.apply(10, repair(None)).unwrap();
    assert_eq!(entry(&q, "a").repair_file(), None);
    assert_eq!(entry(&q, "a").repair_downloaded(), None);
    assert_eq!(entry(&q, "a").downloaded(), 0);
}

#[test]
fn only_a_full_check_can_complete_the_selection_after_a_single_file_repair() {
    let mut q = queue(&[]);
    let mut torrent = Torrent::new("a", "a.torrent");
    torrent.files = vec![1, 3];
    q.apply(0, Add(torrent)).unwrap();
    let previous = run(&q, "a");
    assert!(matches!(
        q.apply(
            0,
            CheckFailed {
                key: "a".into(),
                reason: "stale".into(),
            }
        ),
        Err(Error::Busy)
    ));
    q.apply(1, interrupted(previous, 80, Some("missing")))
        .unwrap();
    assert!(matches!(
        q.apply(
            1,
            Repair {
                key: "a".into(),
                file: Some(2),
            }
        ),
        Err(Error::Invalid(_))
    ));
    q.apply(
        2,
        Repair {
            key: "a".into(),
            file: Some(3),
        },
    )
    .unwrap();
    let repair = run(&q, "a");
    q.apply(3, Report(previous, Progress { downloaded: 100 }))
        .unwrap();
    for (report, expected) in [
        (Progress { downloaded: 12 }, 12),
        (Progress { downloaded: 8 }, 12),
        (VerifiedIncomplete { downloaded: 4 }, 4),
        (Progress { downloaded: 7 }, 7),
    ] {
        q.apply(3, Report(repair, report)).unwrap();
        assert_eq!(entry(&q, "a").repair_downloaded(), Some(expected));
        assert_eq!(entry(&q, "a").transfer_downloaded(), expected);
        assert_eq!(entry(&q, "a").downloaded(), 80);
    }
    let effects = q
        .apply(4, Report(repair, Completed { downloaded: 17 }))
        .unwrap();
    assert_eq!(effects, [Effect::Stop { run: repair }]);
    q.apply(5, Report(repair, Stopped)).unwrap();
    let a = entry(&q, "a");
    assert!(!a.complete());
    assert_eq!(a.status(), Status::Stopped);
    assert_eq!(a.downloaded(), 80);
    assert_eq!(a.repair_file(), Some(3));
    assert_eq!(a.repair_downloaded(), Some(17));
    assert_eq!(a.torrent().files, [1, 3]);

    q.apply(
        6,
        Checked {
            key: "a".into(),
            downloaded: 97,
            problem: None,
            seed: true,
        },
    )
    .unwrap();
    let a = entry(&q, "a");
    assert!(a.complete());
    assert_eq!(a.status(), Status::Seeding);
    assert_eq!(a.downloaded(), 97);
    assert_eq!(a.transfer_downloaded(), 97);
    assert_eq!(a.repair_file(), None);
    assert_eq!(a.repair_downloaded(), None);
}

#[test]
fn only_the_current_source_failure_can_revoke_a_seed() {
    let mut q = queue(&["a", "b"]);
    let a = run(&q, "a");
    q.apply(1, Report(a, Completed { downloaded: 100 }))
        .unwrap();
    let b = run(&q, "b");
    q.apply(2, Report(a, Failed("transport".into()))).unwrap();
    assert!(entry(&q, "a").complete());
    assert_eq!(entry(&q, "a").downloaded(), 100);
    q.apply(3, Resume("a".into())).unwrap();
    let seed = run(&q, "a");
    assert_ne!(seed, a);
    q.apply(4, Report(a, Invalidated("stale".into()))).unwrap();
    assert!(entry(&q, "a").complete());
    assert_eq!(run(&q, "a"), seed);
    q.apply(5, Report(seed, Invalidated("changed".into())))
        .unwrap();
    assert!(!entry(&q, "a").complete());
    assert_eq!(entry(&q, "a").downloaded(), 0);
    assert_eq!(entry(&q, "a").status(), Status::Failed("changed"));
    q.apply(6, Resume("a".into())).unwrap();
    assert_eq!(run(&q, "b"), b);
    assert_eq!(entry(&q, "a").status(), Status::Queued);
}

#[test]
fn losing_a_repair_source_only_revokes_the_repair_counter() {
    let mut q = queue(&["a"]);
    let first = run(&q, "a");
    q.apply(1, interrupted(first, 52, Some("pause"))).unwrap();
    q.apply(
        2,
        Repair {
            key: "a".into(),
            file: Some(2),
        },
    )
    .unwrap();
    let repair = run(&q, "a");
    q.apply(3, Report(repair, Progress { downloaded: 20 }))
        .unwrap();
    q.apply(4, Stop("a".into())).unwrap();
    q.apply(5, Report(repair, Invalidated("changed".into())))
        .unwrap();
    let job = entry(&q, "a");
    assert_eq!(job.status(), Status::Stopped);
    assert_eq!(job.downloaded(), 52);
    assert_eq!(job.repair_downloaded(), Some(0));
    assert_eq!(job.repair_file(), Some(2));
    assert!(!job.complete());
}
