use std::{num::NonZeroU32, process::Command};

use rusqlite::Connection;
use stratum_core::{
    Direction, Effect, Error, Input::*, Queue, Report::*, Settings, Status, Theme, Torrent,
    Transfer, UpdateChannel,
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
        default_directory: Some("D:/Загрузки".into()),
        download_kib_per_sec: NonZeroU32::new(2048),
        upload_kib_per_sec: NonZeroU32::new(120),
        theme: Theme::Dark,
        brand: stratum_core::Brand::Sparsis,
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
