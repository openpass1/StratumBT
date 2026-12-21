use std::{num::NonZeroU32, process::Command};

use rusqlite::Connection;
use stratum_core::{
    Direction, Effect, EngineKind, Error, Input::*, Queue, Report::*, Settings, Status, Theme,
    Torrent, Transfer, UpdateChannel, UploadLimit,
};

fn add(key: &str) -> stratum_core::Input {
    Add(Torrent::new(key, format!("C:/Входящие/{key}.torrent")))
}

fn order(q: &Queue) -> Vec<&str> {
    q.entries()
        .iter()
        .map(|e| e.torrent().key.as_str())
        .collect()
}

#[test]
fn restores_five_tasks_with_priority_selection_stops_preferences_and_fresh_runs() {
    let dir = tempfile::tempdir().unwrap();
    let path = dir.path().join("Очередь.sqlite");
    let mut q = Queue::open(&path).unwrap();
    let mut prefs = Settings {
        engine: EngineKind::Rqbit,
        default_directory: Some("D:/Загрузки".into()),
        download_kib_per_sec: NonZeroU32::new(2048),
        upload: UploadLimit::Mbps(NonZeroU32::new(120).unwrap()),
        theme: Theme::Dark,
        columns: [true, false, true, false, true, false, true, true, true],
        update_channel: UpdateChannel::PreRelease,
        check_updates: false,
        animations: false,
        piece_map: false,
        ..Settings::default()
    };
    q.apply(0, Configure(prefs.clone())).unwrap();
    let mut t = Torrent::new("a", "C:/Тест/Образ.torrent");
    t.files = vec![7, 1, 7];
    q.apply(0, Add(t)).unwrap();
    let old = q.entries()[0].run_id().unwrap();
    q.apply(1, Report(old, Progress { downloaded: 87 }))
        .unwrap();
    prefs.default_directory = Some("E:/Новые".into());
    q.apply(2, Configure(prefs.clone())).unwrap();
    for key in ["b", "c", "d", "e"] {
        q.apply(3, add(key)).unwrap();
    }
    q.apply(3, Move("c".into(), Direction::Up)).unwrap();
    q.apply(4, Stop("a".into())).unwrap();
    // Closing before a stop acknowledgement must still honor the user's stop.
    drop(q);

    let mut q = Queue::open(&path).unwrap();
    assert_eq!(q.settings(), &prefs);
    assert_eq!(order(&q), ["a", "c", "b", "d", "e"]);
    assert!(q.entries().iter().all(|e| e.run_id().is_none()));
    let a = &q.entries()[0];
    assert_eq!(a.status(), Status::Stopped);
    assert_eq!(a.torrent().files, [1, 7]);
    assert_eq!(a.torrent().directory.as_deref(), Some("D:/Загрузки"));
    assert_eq!(a.downloaded(), 87);
    assert_eq!(q.entries()[1].torrent().directory, prefs.default_directory);
    let events = q.apply(100, Tick).unwrap();
    assert!(
        matches!(events.as_slice(), [Effect::Start{run,torrent,transfer:Transfer::Download}]
        if *run!=old && torrent.key=="c")
    );
    q.apply(101, Report(old, Completed { downloaded: 90 }))
        .unwrap();
    assert_eq!(q.entries()[1].status(), Status::Downloading);
    assert_eq!(q.entries()[0].downloaded(), 87);
    q.apply(101, Forget("a".into())).unwrap();
    drop(q);
    let q = Queue::open(path).unwrap();
    assert_eq!(order(&q), ["c", "b", "d", "e"]);
}

#[test]
fn new_profiles_use_libtorrent_and_auto_with_decimal_megabits() {
    let dir = tempfile::tempdir().unwrap();
    let q = Queue::open(dir.path().join("rates.sqlite")).unwrap();
    assert_eq!(q.settings().engine, EngineKind::Libtorrent);
    let auto = q.settings().upload;
    assert_eq!(auto, UploadLimit::Auto);
    assert_eq!(auto.bytes_per_second(false), NonZeroU32::new(1_250_000));
    assert_eq!(auto.bytes_per_second(true), NonZeroU32::new(6_250_000));
    for ssd in [true, false] {
        let custom = UploadLimit::Mbps(NonZeroU32::new(100).unwrap());
        assert_eq!(custom.bytes_per_second(ssd), NonZeroU32::new(12_500_000));
        assert_eq!(UploadLimit::Unlimited.bytes_per_second(ssd), None);
    }
}

#[test]
fn old_profile_limits_survive_changes_without_unit_conversion() {
    let dir = tempfile::tempdir().unwrap();
    let path = dir.path().join("upgrade.sqlite");
    drop(Queue::open(&path).unwrap());
    for (json, expected) in [
        (r#"{}"#, UploadLimit::Auto),
        (r#"{"upload_kib_per_sec":null}"#, UploadLimit::Unlimited),
        (
            r#"{"upload_kib_per_sec":37}"#,
            UploadLimit::LegacyKib(NonZeroU32::new(37).unwrap()),
        ),
    ] {
        Connection::open(&path)
            .unwrap()
            .execute("UPDATE profile SET settings = ?1", [json])
            .unwrap();
        let mut q = Queue::open(&path).unwrap();
        assert_eq!(q.settings().engine, EngineKind::Libtorrent);
        assert_eq!(q.settings().upload, expected);
        let mut settings = q.settings().clone();
        settings.engine = EngineKind::Rqbit;
        q.apply(0, Configure(settings.clone())).unwrap();
        drop(q);
        let saved: String = Connection::open(&path)
            .unwrap()
            .query_row("SELECT settings FROM profile", [], |row| row.get(0))
            .unwrap();
        assert!(!saved.contains("upload_kib_per_sec"));
        let restored = Queue::open(&path).unwrap();
        assert_eq!(restored.settings(), &settings);
        if matches!(expected, UploadLimit::LegacyKib(_)) {
            assert_eq!(
                restored.settings().upload.bytes_per_second(true),
                NonZeroU32::new(37 * 1024)
            );
        }
    }
}

#[test]
fn invalid_limits_are_rejected_and_legacy_rates_cannot_overflow() {
    for invalid in [
        r#"{"engine":"Unknown"}"#,
        r#"{"upload_kib_per_sec":0}"#,
        r#"{"upload":{"Mbps":0}}"#,
        r#"{"upload":"Auto","upload_kib_per_sec":null}"#,
    ] {
        assert!(serde_json::from_str::<Settings>(invalid).is_err());
    }
    let legacy: Settings = serde_json::from_str(r#"{"upload_kib_per_sec":4294967295}"#).unwrap();
    assert_eq!(legacy.upload, UploadLimit::LegacyKib(NonZeroU32::MAX));
    assert_eq!(
        legacy.upload.bytes_per_second(false),
        NonZeroU32::new(i32::MAX as u32 - 1)
    );

    let dir = tempfile::tempdir().unwrap();
    let mut q = Queue::open(dir.path().join("limits.sqlite")).unwrap();
    let mut prefs = Settings {
        upload: UploadLimit::Mbps(NonZeroU32::new(UploadLimit::MAX_MBPS).unwrap()),
        ..Settings::default()
    };
    q.apply(0, Configure(prefs.clone())).unwrap();
    let saved = q.settings().clone();
    prefs.upload = UploadLimit::Mbps(NonZeroU32::new(UploadLimit::MAX_MBPS + 1).unwrap());
    assert!(matches!(
        q.apply(0, Configure(prefs)),
        Err(Error::Invalid(_))
    ));
    assert_eq!(q.settings(), &saved);
}

#[test]
fn retry_deadline_and_completed_seeds_survive_restart() {
    let dir = tempfile::tempdir().unwrap();
    let path = dir.path().join("queue.sqlite");
    let mut q = Queue::open(&path).unwrap();
    q.apply(10, add("idle")).unwrap();
    q.apply(10, add("healthy")).unwrap();
    let idle = q.entries()[0].run_id().unwrap();
    q.apply(130, Tick).unwrap();
    q.apply(131, Report(idle, Stopped)).unwrap();
    let healthy = q.entries()[1].run_id().unwrap();
    q.apply(140, Report(healthy, Completed { downloaded: 400 }))
        .unwrap();
    drop(q);
    let mut q = Queue::open(path).unwrap();
    assert_eq!(q.entries()[0].status(), Status::RetryAt(430));
    assert!(matches!(q.apply(429,Tick).unwrap().as_slice(),
        [Effect::Start{transfer:Transfer::Seed,torrent,..}] if torrent.key=="healthy"));
    assert!(matches!(q.apply(430,Tick).unwrap().as_slice(),
        [Effect::Start{transfer:Transfer::Download,torrent,..}] if torrent.key=="idle"));
}

#[test]
fn rollback_preserves_memory_and_disk_when_second_row_fails() {
    let dir = tempfile::tempdir().unwrap();
    let path = dir.path().join("queue.sqlite");
    let mut q = Queue::open(&path).unwrap();
    q.apply(0, add("a")).unwrap();
    q.apply(0, add("b")).unwrap();
    drop(q);
    let db = Connection::open(&path).unwrap();
    db.execute_batch(
        "CREATE TRIGGER reject_update BEFORE UPDATE ON queue
        WHEN OLD.position = 1 BEGIN SELECT RAISE(ABORT, 'write failed'); END;",
    )
    .unwrap();
    drop(db);
    let mut q = Queue::open(&path).unwrap();
    q.apply(5, Tick).unwrap();
    assert!(matches!(
        q.apply(6, Move("b".into(), Direction::Up)),
        Err(Error::Storage(_))
    ));
    assert_eq!(order(&q), ["a", "b"]);
    assert_eq!(q.entries()[0].status(), Status::Downloading);
    drop(q);
    assert_eq!(order(&Queue::open(&path).unwrap()), ["a", "b"]);
}

#[test]
fn refuses_a_second_scheduler_for_the_same_database() {
    let dir = tempfile::tempdir().unwrap();
    let path = dir.path().join("queue.sqlite");
    let first = Queue::open(&path).unwrap();
    assert!(matches!(Queue::open(&path), Err(Error::Storage(_))));
    drop(first);
    Queue::open(&path).unwrap();
}

#[test]
fn invalid_or_newer_profiles_are_not_silently_reset() {
    let dir = tempfile::tempdir().unwrap();
    let path = dir.path().join("queue.sqlite");
    drop(Queue::open(&path).unwrap());
    let db = Connection::open(&path).unwrap();
    db.execute("UPDATE profile SET settings = ?1", [r#"{"idle_secs":0}"#])
        .unwrap();
    drop(db);
    assert!(matches!(Queue::open(&path), Err(Error::Data(_))));
    let db = Connection::open(&path).unwrap();
    let json: String = db
        .query_row("SELECT settings FROM profile", [], |row| row.get(0))
        .unwrap();
    assert_eq!(json, r#"{"idle_secs":0}"#);
    db.pragma_update(None, "user_version", 100).unwrap();
    drop(db);
    assert!(matches!(Queue::open(&path), Err(Error::Schema(100))));
}

#[test]
fn recovery_after_abrupt_exit() {
    const CHILD: &str = "STRATUMBIT_TEST_CHILD_DIR";
    if let Some(dir) = std::env::var_os(CHILD) {
        let path = std::path::Path::new(&dir).join("crash.sqlite");
        assert!(!path.exists());
        let mut q = Queue::open(path).unwrap();
        q.apply(10, add("a")).unwrap();
        q.apply(10, add("b")).unwrap();
        let a = q.entries()[0].run_id().unwrap();
        q.apply(11, Report(a, Progress { downloaded: 4096 }))
            .unwrap();
        q.apply(12, Stop("a".into())).unwrap();
        // Skip all Rust destructors, including SQLite connection cleanup.
        std::process::exit(42);
    }
    let dir = tempfile::tempdir().unwrap();
    let status = Command::new(std::env::current_exe().unwrap())
        .args(["--exact", "recovery_after_abrupt_exit"])
        .env(CHILD, dir.path())
        .status()
        .unwrap();
    assert_eq!(status.code(), Some(42));
    let mut q = Queue::open(dir.path().join("crash.sqlite")).unwrap();
    assert_eq!(q.entries()[0].downloaded(), 4096);
    assert_eq!(q.entries()[0].status(), Status::Stopped);
    assert!(matches!(q.apply(13,Tick).unwrap().as_slice(),
        [Effect::Start{torrent,..}] if torrent.key=="b"));
}

#[test]
fn restores_custom_limits_and_resets_idle_timer_for_new_attempts() {
    let dir = tempfile::tempdir().unwrap();
    let path = dir.path().join("limits.sqlite");
    let prefs = Settings {
        max_downloads: NonZeroU32::new(2),
        idle_secs: NonZeroU32::new(7).unwrap(),
        retry_secs: NonZeroU32::new(30).unwrap(),
        ..Settings::default()
    };
    let mut q = Queue::open(&path).unwrap();
    q.apply(0, Configure(prefs.clone())).unwrap();
    for key in ["a", "b", "c"] {
        q.apply(0, add(key)).unwrap();
    }
    drop(q);
    let mut q = Queue::open(&path).unwrap();
    assert_eq!(q.settings(), &prefs);
    assert_eq!(q.apply(1000, Tick).unwrap().len(), 2);
    assert!(q.apply(1006, Tick).unwrap().is_empty());
    assert!(matches!(
        q.apply(1007, Tick).unwrap().as_slice(),
        [Effect::Stop { .. }]
    ));
}

#[test]
fn interrupted_downloads_hand_off_the_slot_and_restore_final_progress_and_status() {
    let dir = tempfile::tempdir().unwrap();
    let path = dir.path().join("queue.sqlite");
    let mut q = Queue::open(&path).unwrap();
    for key in ["a", "b", "c"] {
        q.apply(0, add(key)).unwrap();
    }
    let a = q.entries()[0].run_id().unwrap();
    let failed = Interrupted {
        downloaded: 31,
        failure: Some("disk".into()),
    };
    let effects = q.apply(1, Report(a, failed.clone())).unwrap();
    assert!(matches!(effects.as_slice(), [Effect::Start { torrent, .. }] if torrent.key == "b"));
    let b = q.entries()[1].run_id().unwrap();
    q.apply(2, Stop("b".into())).unwrap();
    let stopped = Interrupted {
        downloaded: 17,
        failure: None,
    };
    let effects = q.apply(3, Report(b, stopped)).unwrap();
    assert!(matches!(effects.as_slice(), [Effect::Start { torrent, .. }] if torrent.key == "c"));
    drop(q);

    let mut q = Queue::open(path).unwrap();
    q.apply(4, Tick).unwrap();
    assert!(q.apply(5, Report(a, failed)).unwrap().is_empty());
    assert_eq!(q.entries()[2].status(), Status::Downloading);
    assert_eq!(q.entries()[0].status(), Status::Failed("disk"));
    assert_eq!(q.entries()[0].downloaded(), 31);
    assert_eq!(q.entries()[1].status(), Status::Stopped);
    assert_eq!(q.entries()[1].downloaded(), 17);
    assert!(q.entries().iter().all(|e| !e.complete()));
}

#[test]
fn failed_interruption_commit_rolls_back_the_counter_and_slot_handoff() {
    for (failure, active, restored) in [
        (None, Status::Stopping, Status::Stopped),
        (Some("disk"), Status::Downloading, Status::Queued),
    ] {
        let dir = tempfile::tempdir().unwrap();
        let path = dir.path().join("queue.sqlite");
        let mut q = Queue::open(&path).unwrap();
        for key in ["idle", "a", "b"] {
            q.apply(0, add(key)).unwrap();
        }
        let idle = q.entries()[0].run_id().unwrap();
        q.apply(120, Tick).unwrap();
        q.apply(121, Report(idle, Stopped)).unwrap();
        let a = q.entries()[1].run_id().unwrap();
        q.apply(122, Report(a, Progress { downloaded: 7 })).unwrap();
        drop(q);

        // At 420 the retry moves to the tail. Fail that last write after the
        // interrupted job's row so a separately committed checkpoint would leak.
        let db = Connection::open(&path).unwrap();
        db.execute_batch(
            "CREATE TRIGGER reject_tail BEFORE UPDATE ON queue
             WHEN OLD.position = 2 BEGIN SELECT RAISE(ABORT, 'write failed'); END;",
        )
        .unwrap();
        drop(db);
        let mut q = Queue::open(&path).unwrap();
        q.apply(123, Tick).unwrap();
        let a = q.entries()[1].run_id().unwrap();
        if failure.is_none() {
            q.apply(124, Stop("a".into())).unwrap();
        }
        let report = Interrupted {
            downloaded: 23,
            failure: failure.map(str::to_owned),
        };
        assert!(matches!(
            q.apply(420, Report(a, report)),
            Err(Error::Storage(_))
        ));
        assert_eq!(q.entries()[1].run_id(), Some(a));
        assert_eq!(q.entries()[1].status(), active);
        assert_eq!(q.entries()[1].downloaded(), 7);
        assert_eq!(q.entries()[2].status(), Status::Queued);
        drop(q);

        let q = Queue::open(path).unwrap();
        assert_eq!(order(&q), ["idle", "a", "b"]);
        assert_eq!(q.entries()[0].status(), Status::RetryAt(420));
        assert_eq!(q.entries()[1].downloaded(), 7);
        assert_eq!(q.entries()[1].status(), restored);
    }
}

#[test]
fn repair_progress_and_interrupted_stop_persist_both_counters() {
    let dir = tempfile::tempdir().unwrap();
    let path = dir.path().join("repair.sqlite");
    let mut q = Queue::open(&path).unwrap();
    q.apply(0, add("a")).unwrap();
    let original = q.entries()[0].run_id().unwrap();
    q.apply(1, Report(original, Progress { downloaded: 90 }))
        .unwrap();
    q.apply(2, Report(original, Failed("missing".into())))
        .unwrap();
    q.apply(
        3,
        Repair {
            key: "a".into(),
            file: Some(1),
        },
    )
    .unwrap();
    let repair = q.entries()[0].run_id().unwrap();
    q.apply(4, Report(repair, Progress { downloaded: 5 }))
        .unwrap();
    drop(q);

    let mut q = Queue::open(&path).unwrap();
    assert_eq!(q.entries()[0].downloaded(), 90);
    assert_eq!(q.entries()[0].repair_downloaded(), Some(5));
    q.apply(5, Tick).unwrap();
    let resumed = q.entries()[0].run_id().unwrap();
    q.apply(6, Stop("a".into())).unwrap();
    let stopped = Interrupted {
        downloaded: 11,
        failure: None,
    };
    q.apply(7, Report(resumed, stopped)).unwrap();
    drop(q);

    let q = Queue::open(path).unwrap();
    let a = &q.entries()[0];
    assert_eq!(a.status(), Status::Stopped);
    assert_eq!(a.downloaded(), 90);
    assert_eq!(a.repair_file(), Some(1));
    assert_eq!(a.repair_downloaded(), Some(11));
    assert!(!a.complete());
}

#[test]
fn only_legacy_single_file_repairs_move_downloaded_to_the_file_counter() {
    let dir = tempfile::tempdir().unwrap();
    let path = dir.path().join("legacy.sqlite");
    drop(Queue::open(&path).unwrap());
    let db = Connection::open(&path).unwrap();
    for (pos, key) in ["legacy", "ordinary", "current"].into_iter().enumerate() {
        let mut job = serde_json::json!({
            "torrent": Torrent::new(key, "a.torrent"),
            "downloaded": 23,
            "complete": false,
            "intent": "Stopped",
        });
        if key != "ordinary" {
            job["repair_file"] = 0.into();
            // A contradictory legacy flag is never permission to seed.
            job["complete"] = true.into();
        }
        if key == "current" {
            job["repair_downloaded"] = 0.into();
        }
        db.execute(
            "INSERT INTO queue VALUES (?1, ?2)",
            (pos as i64, job.to_string()),
        )
        .unwrap();
    }
    drop(db);
    let q = Queue::open(path).unwrap();
    assert!(q.entries().iter().all(|entry| !entry.complete()));
    let counters = q
        .entries()
        .iter()
        .map(|e| (e.downloaded(), e.repair_file(), e.repair_downloaded()))
        .collect::<Vec<_>>();
    assert_eq!(
        counters,
        [
            (0, Some(0), Some(23)),
            (23, None, None),
            (23, Some(0), Some(0))
        ]
    );
}

#[test]
fn retrying_a_failed_audit_commit_preserves_the_file_and_the_original_selection() {
    let home = tempfile::tempdir().unwrap();
    let path = home.path().join("audit.sqlite");
    let mut q = Queue::open(&path).unwrap();
    q.apply(0, add("a")).unwrap();
    let original = q.entries()[0].run_id().unwrap();
    q.apply(
        1,
        Report(
            original,
            Interrupted {
                downloaded: 80,
                failure: Some("missing".into()),
            },
        ),
    )
    .unwrap();
    q.apply(
        2,
        Repair {
            key: "a".into(),
            file: Some(1),
        },
    )
    .unwrap();
    let repair = q.entries()[0].run_id().unwrap();
    q.apply(3, Stop("a".into())).unwrap();
    q.apply(
        4,
        Report(
            repair,
            Interrupted {
                downloaded: 12,
                failure: None,
            },
        ),
    )
    .unwrap();
    drop(q);

    let db = Connection::open(&path).unwrap();
    db.execute_batch(
        "CREATE TRIGGER reject_audit BEFORE UPDATE ON queue
         BEGIN SELECT RAISE(ABORT, 'write failed'); END;",
    )
    .unwrap();
    drop(db);
    let error = CheckFailed {
        key: "a".into(),
        reason: "unreadable".into(),
    };
    let mut q = Queue::open(&path).unwrap();
    assert!(matches!(q.apply(5, error.clone()), Err(Error::Storage(_))));
    assert_eq!(q.entries()[0].status(), Status::Stopped);
    drop(q);
    let db = Connection::open(&path).unwrap();
    db.execute_batch("DROP TRIGGER reject_audit").unwrap();
    drop(db);
    let mut q = Queue::open(&path).unwrap();
    assert_eq!(q.entries()[0].status(), Status::Stopped);
    assert!(q.apply(6, error).unwrap().is_empty());
    drop(q);
    let q = Queue::open(path).unwrap();
    let entry = &q.entries()[0];
    assert_eq!(entry.status(), Status::Failed("unreadable"));
    assert_eq!(entry.repair_file(), Some(1));
    assert_eq!(entry.repair_downloaded(), Some(12));
    assert_eq!(entry.downloaded(), 80);
    assert!(!entry.complete());
}
