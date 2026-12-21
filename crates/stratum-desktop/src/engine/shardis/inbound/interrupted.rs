//! Interrupt a transfer between the last disk verification and the next UI poll.
use super::*;
use crate::engine::{Running, tests::assert_available};
use std::sync::atomic::Ordering;
use stratum_core::RunId;

const PREFIX: usize = 2;
const VERIFIED: u64 = (PREFIX * BLOCK) as u64;

fn open(home: &Path) -> Result<Engine> {
    Engine::with_backend(
        Queue::open(home.join("queue.sqlite"))?,
        Backend::Shardis(super::super::Session::new(true)),
        home.join("profile/torrents"),
    )
}

fn state(engine: &Engine, run: RunId) -> Arc<super::super::State> {
    let Running::Shardis(task) = &engine.active[&run].handle else {
        unreachable!()
    };
    task.state.clone()
}

#[derive(Clone, Copy)]
enum End {
    Stop,
    Exit,
    PendingRecheckAndExit,
    Fail,
    FailAndExit,
    PendingAndExit,
}

async fn interrupt(engine: &mut Engine, job: &Job, end: End) -> Result<()> {
    let key = engine.queue.entries()[0].torrent().key.clone();
    let id = engine.queue.entries()[0].run_id().unwrap();
    let task = state(engine, id);
    let mut ticks = interval(Duration::from_millis(10));
    while !task.started.load(Ordering::Acquire) {
        ticks.tick().await;
        engine.tick().await?;
        task.snapshot()?;
    }
    let mut map = [0; PIECES / 8];
    map[0] = 0xc0;
    let mut peer = offer_map(job, &map).await?;
    peer.write_all(&[0, 0, 0, 1, 1]).await?;
    let mut requests = Vec::new();
    answer(
        &mut peer,
        &job.data,
        0..PREFIX,
        &mut requests,
        Duration::ZERO,
    )
    .await?;
    // Poll the worker only. No scheduler tick must persist this progress yet.
    while task.snapshot()?.progress_bytes < VERIFIED {
        ticks.tick().await;
    }
    assert_eq!(engine.queue.entries()[0].downloaded(), 0);
    if matches!(end, End::Fail | End::FailAndExit | End::PendingAndExit) {
        // Close only this temporary transfer's storage after the third
        // request. The real disk adapter will reject its pending write.
        peer.write_all(&[0, 0, 0, 5, 4]).await?;
        peer.write_u32(PREFIX as u32).await?;
        assert_eq!(next_request(&mut peer, &mut requests).await?, PREFIX);
        engine.active[&id].handles.close();
        send_piece(
            &mut peer,
            PREFIX as u32,
            &job.data[PREFIX * BLOCK..(PREFIX + 1) * BLOCK],
        )
        .await?;
        // A failed write signals stop before the join has published the
        // underlying error. Exit must still wait for that original cause.
        while !task.stopped() {
            ticks.tick().await;
        }
        assert_eq!(
            task.downloaded.load(Ordering::Acquire),
            VERIFIED + BLOCK as u64
        );
        if !matches!(end, End::FailAndExit) {
            let failure = loop {
                match task.snapshot() {
                    Err(e) => break format!("{e:#}"),
                    Ok(_) => {
                        ticks.tick().await;
                    }
                }
            };
            if matches!(end, End::PendingAndExit) {
                // Leave a terminal report at the head of the retry queue,
                // as would happen if SQLite rejected its first commit.
                engine.end_run(id, Some(failure)).await?;
                assert_eq!(engine.pending.len(), 1);
            } else {
                engine.tick().await?;
            }
        }
        if !matches!(end, End::Fail) {
            engine.shutdown().await?;
            assert!(engine.pending.is_empty());
            assert!(engine.active.is_empty());
        }
    } else if matches!(end, End::PendingRecheckAndExit) {
        // The saved counter and the final verified count coincide, but
        // an uncommitted scan in between found that the data was missing.
        use stratum_core::Report;
        engine.queue.apply(
            crate::engine::now(),
            Input::Report(
                id,
                Report::Progress {
                    downloaded: VERIFIED,
                },
            ),
        )?;
        engine.pending.push_back(Input::Report(
            id,
            Report::VerifiedIncomplete { downloaded: 0 },
        ));
        engine.shutdown().await?;
        assert!(engine.pending.is_empty());
    } else if matches!(end, End::Exit) {
        engine.shutdown().await?;
    } else {
        engine.apply(Input::Stop(key)).await?;
    }
    let entry = &engine.queue.entries()[0];
    if matches!(end, End::Fail | End::FailAndExit | End::PendingAndExit) {
        ensure!(
            matches!(entry.status(), Status::Failed(_)),
            "unexpected status {:?}",
            entry.status()
        );
    } else if matches!(end, End::Stop) {
        assert_eq!(entry.status(), Status::Stopped);
    }
    assert!(!engine.active.contains_key(&id));
    let mut have = vec![false; PIECES];
    have[..PREFIX].fill(true);
    assert_eq!(task.pieces(), have);
    assert_available(&job.path)?;
    assert!(fs::read(&job.path)?.starts_with(&job.data[..PREFIX * BLOCK]));
    assert_eq!(
        entry.downloaded(),
        VERIFIED,
        "last verified bytes were lost"
    );
    assert!(!entry.complete());
    Ok(())
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn stop_and_exit_before_the_next_tick_keep_verified_bytes_and_intent() -> Result<()> {
    for (end, expected) in [
        (End::Stop, Status::Stopped),
        (End::Exit, Status::Queued),
        (End::PendingRecheckAndExit, Status::Queued),
    ] {
        let home = tempfile::tempdir()?;
        let mut engine = open(home.path())?;
        let job = add(&mut engine, home.path(), 0).await?;
        timeout(Duration::from_secs(12), interrupt(&mut engine, &job, end)).await??;
        if matches!(end, End::Stop) {
            engine.shutdown().await?;
        }
        drop(engine);
        let restored = open(home.path())?;
        let entry = &restored.queue.entries()[0];
        assert_eq!(entry.downloaded(), VERIFIED);
        assert_eq!(entry.status(), expected);
    }
    Ok(())
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn quit_preserves_worker_and_pending_failures_without_starting_a_replacement() -> Result<()> {
    for end in [End::FailAndExit, End::PendingAndExit] {
        let home = tempfile::tempdir()?;
        let mut engine = open(home.path())?;
        let job = add(&mut engine, home.path(), 0).await?;
        let _next = add(&mut engine, home.path(), 1).await?;
        assert_eq!(engine.queue.entries()[1].status(), Status::Queued);
        timeout(Duration::from_secs(12), interrupt(&mut engine, &job, end)).await??;
        drop(engine);
        let restored = open(home.path())?;
        let entries = restored.queue.entries();
        assert!(matches!(entries[0].status(), Status::Failed(_)));
        assert_eq!(entries[0].downloaded(), VERIFIED);
        assert_eq!(entries[1].status(), Status::Queued);
    }
    Ok(())
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn stop_after_the_last_piece_cannot_authorize_seeding() -> Result<()> {
    let home = tempfile::tempdir()?;
    let mut engine = open(home.path())?;
    let job = add(&mut engine, home.path(), 0).await?;
    let entry = &engine.queue.entries()[0];
    let task = state(&engine, entry.run_id().unwrap());
    let key = entry.torrent().key.clone();
    timeout(Duration::from_secs(15), async {
        let mut ticks = interval(Duration::from_millis(15));
        while !task.started.load(Ordering::Acquire) {
            ticks.tick().await;
            engine.tick().await?;
            task.snapshot()?;
        }
        let _source = serve(job, Arc::new(Barrier::new(1))).await?;
        while !task.snapshot()?.finished {
            ticks.tick().await;
        }
        assert_eq!(engine.queue.entries()[0].downloaded(), 0);
        engine.apply(Input::Stop(key)).await?;
        engine.shutdown().await
    })
    .await??;
    drop(engine);
    let restored = open(home.path())?;
    let entry = &restored.queue.entries()[0];
    assert_eq!(entry.status(), Status::Stopped);
    assert_eq!(entry.downloaded(), SIZE as u64);
    assert!(!entry.complete());
    Ok(())
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn quit_between_disk_scan_and_tick_can_correct_a_stale_counter_downward() -> Result<()> {
    let home = tempfile::tempdir()?;
    let mut engine = open(home.path())?;
    let _job = add(&mut engine, home.path(), 0).await?;
    let run = engine.queue.entries()[0].run_id().unwrap();
    let task = state(&engine, run);
    // Model a prior session that reported data no longer on disk.
    engine.queue.apply(
        crate::engine::now(),
        Input::Report(
            run,
            stratum_core::Report::Progress {
                downloaded: VERIFIED,
            },
        ),
    )?;
    timeout(Duration::from_secs(5), async {
        let mut ticks = interval(Duration::from_millis(10));
        while task.snapshot()?.phase == crate::engine::Phase::Checking {
            ticks.tick().await;
        }
        assert_eq!(task.snapshot()?.progress_bytes, 0);
        engine.shutdown().await
    })
    .await??;
    drop(engine);
    let restored = open(home.path())?;
    let entry = &restored.queue.entries()[0];
    assert_eq!(entry.status(), Status::Queued);
    assert_eq!(entry.downloaded(), 0);
    Ok(())
}

async fn wait_for_seeds(engine: &mut Engine, count: usize) -> Result<()> {
    let mut ticks = interval(Duration::from_millis(20));
    loop {
        ticks.tick().await;
        engine.tick().await?;
        let completed = engine
            .queue
            .entries()
            .iter()
            .filter(|e| e.status() == Status::Seeding && e.downloaded() == SIZE as u64)
            .count();
        if completed == count {
            return Ok(());
        }
    }
}

async fn recover(home: &Path) -> Result<()> {
    let mut engine = open(home)?;
    let mut settings = engine.queue.settings().clone();
    settings.max_downloads = NonZeroU32::new(2);
    settings.seed_after_completion = true;
    engine.apply(Input::Configure(settings)).await?;
    let first = add(&mut engine, home, 0).await?;
    let second = add(&mut engine, home, 1).await?;
    let third = add(&mut engine, home, 2).await?;
    let other_run = engine.queue.entries()[1].run_id().unwrap();
    assert_eq!(engine.queue.entries()[2].status(), Status::Queued);
    interrupt(&mut engine, &first, End::Fail).await?;
    assert_eq!(engine.queue.entries()[1].run_id(), Some(other_run));
    assert_eq!(engine.queue.entries()[2].status(), Status::Downloading);
    assert_eq!(engine.active.len(), 2);
    let start = Arc::new(Barrier::new(2));
    let (a, b, ()) = tokio::try_join!(
        serve(second, start.clone()),
        serve(third, start),
        wait_for_seeds(&mut engine, 2)
    )?;
    for served in [a, b] {
        assert_eq!(served.requests.len(), PIECES);
        assert_available(&served.path)?;
        ensure!(
            fs::read(&served.path)? == served.data,
            "wrong replacement data"
        );
    }
    let key = engine.queue.entries()[0].torrent().key.clone();
    engine.shutdown().await?;
    drop(engine);

    let mut restored = open(home)?;
    let entry = &restored.queue.entries()[0];
    ensure!(matches!(entry.status(), Status::Failed(_)));
    assert_eq!(entry.downloaded(), VERIFIED);
    // A resume moves the failed job to the end. The same source now
    // advertises every piece, including the ones the client must reuse.
    restored
        .peers
        .insert(key.clone(), vec![first.listener.local_addr()?]);
    restored.apply(Input::Resume(key.clone())).await?;
    let remaining = async {
        let mut peer = offer(&first).await?;
        peer.write_all(&[0, 0, 0, 1, 1]).await?;
        let mut requests = Vec::new();
        answer(
            &mut peer,
            &first.data,
            PREFIX..PIECES,
            &mut requests,
            Duration::ZERO,
        )
        .await?;
        assert_eq!(requests.len(), PIECES - PREFIX);
        Ok::<_, anyhow::Error>(peer)
    };
    let (_source, ()) = tokio::try_join!(remaining, wait_for_seeds(&mut restored, 3))?;
    let run = restored
        .queue
        .entries()
        .iter()
        .find(|e| e.torrent().key == key)
        .and_then(|e| e.run_id())
        .context("resumed job missing")?;
    let received = state(&restored, run).downloaded.load(Ordering::Acquire);
    assert_eq!(received, SIZE as u64 - VERIFIED);
    assert_available(&first.path)?;
    ensure!(fs::read(&first.path)? == first.data, "invalid resumed data");
    println!(
        "write failure: verified={VERIFIED} resumed={received} reused_pieces={PREFIX} total={PIECES}"
    );
    restored.shutdown().await
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn write_failure_preserves_verified_parts_and_frees_a_slot() -> Result<()> {
    let home = tempfile::tempdir()?;
    timeout(Duration::from_secs(20), recover(home.path()))
        .await
        .context("write recovery stalled")?
}
