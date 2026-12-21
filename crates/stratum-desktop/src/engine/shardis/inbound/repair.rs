//! A one-file repair may share a piece with an unselected file. Never
//! substitute the wire count or the repair count for the original selection.
mod handoff;

use super::*;
use crate::engine::{Running, tests::assert_available};
use std::sync::atomic::Ordering;

const SKIP: usize = 37;
const TARGET: usize = 4 * BLOCK - SKIP;
const OTHER: usize = 2 * BLOCK;
const PARTIAL: u64 = (2 * BLOCK - SKIP) as u64;

#[derive(Clone, Copy, Debug)]
enum End {
    Stop,
    Exit,
    Failure,
    CheckError,
    CheckExit,
}

fn open(home: &Path) -> Result<Engine> {
    Engine::with_backend(
        Queue::open(home.join("queue.sqlite"))?,
        Backend::Shardis(super::super::Session::new(true)),
        home.join("profile/torrents"),
    )
}

async fn started(engine: &mut Engine) -> Result<Arc<super::super::State>> {
    let mut ticks = interval(Duration::from_millis(10));
    loop {
        ticks.tick().await;
        engine.tick().await?;
        let entry = &engine.queue.entries()[0];
        let run = entry.run_id().context("repair did not start")?;
        let Running::Shardis(task) = &engine.active[&run].handle else {
            unreachable!()
        };
        if task.state.started.load(Ordering::Acquire) {
            return Ok(task.state.clone());
        }
    }
}

async fn interrupt(engine: &mut Engine, job: &Job, key: &str, end: End) -> Result<()> {
    engine.repair(key.to_owned(), Some(1)).await?;
    let state = started(engine).await?;
    let mut map = [0; PIECES / 8];
    map[0] = 0xc0;
    let mut peer = offer_map(job, &map).await?;
    peer.write_all(&[0, 0, 0, 1, 1]).await?;
    let mut requests = Vec::new();
    answer(&mut peer, &job.data, 0..2, &mut requests, Duration::ZERO).await?;
    // The next engine tick would checkpoint these two pieces. Interrupt
    // before it can run, while both persistent counters are still unchanged.
    let mut ticks = interval(Duration::from_millis(10));
    while state.snapshot()?.progress_bytes < PARTIAL {
        ticks.tick().await;
    }
    let entry = &engine.queue.entries()[0];
    assert_eq!(entry.downloaded(), OTHER as u64);
    assert_eq!(entry.repair_downloaded(), Some(0));
    assert_eq!(state.snapshot()?.file_progress, [0, PARTIAL, 0, 0]);
    match end {
        End::Stop | End::CheckError | End::CheckExit => {
            engine.apply(Input::Stop(key.to_owned())).await?
        }
        End::Exit => {}
        End::Failure => {
            peer.write_all(&[0, 0, 0, 5, 4, 0, 0, 0, 2]).await?;
            assert_eq!(next_request(&mut peer, &mut requests).await?, 2);
            engine.active[&entry.run_id().unwrap()].handles.close();
            send_piece(&mut peer, 2, &job.data[2 * BLOCK..3 * BLOCK]).await?;
            while !state.stopped() {
                ticks.tick().await;
            }
            assert_eq!(state.downloaded.load(Ordering::Acquire), (3 * BLOCK) as u64);
        }
    }
    engine.shutdown().await?;
    assert_available(&job.path)?;
    ensure!(fs::read(&job.path)?.starts_with(&job.data[SKIP..2 * BLOCK]));
    Ok(())
}

fn check_pending_repair(engine: &Engine) {
    let entry = &engine.queue.entries()[0];
    assert!(!entry.complete());
    assert_eq!(entry.torrent().files, [1, 2]);
    assert_eq!(entry.repair_file(), Some(1));
    assert_eq!(entry.downloaded(), OTHER as u64);
    assert_eq!(entry.repair_downloaded(), Some(TARGET as u64));
}

fn check_failed_audit(engine: &Engine) {
    check_pending_repair(engine);
    assert!(matches!(
        engine.queue.entries()[0].status(),
        Status::Failed(_)
    ));
}

async fn prepare(engine: &mut Engine, home: &Path) -> Result<Job> {
    let mut settings = engine.queue.settings().clone();
    settings.engine = engine.running_engine();
    settings.auto_start = false;
    settings.seed_after_completion = true;
    engine.apply(Input::Configure(settings)).await?;
    let info = format!(
        "5:filesld6:lengthi{SKIP}e4:pathl5:a.bineed6:lengthi{TARGET}e4:pathl5:b.binee\
         d6:lengthi{OTHER}e4:pathl5:c.bineed6:lengthi{}e4:pathl5:d.bineee4:name5:scope",
        SIZE - 6 * BLOCK
    );
    let root = home.join("scope");
    let job = add_files(engine, home, 0, info, vec![1, 2], root.join("b.bin")).await?;
    let key = engine.queue.entries()[0].torrent().key.clone();
    fs::write(root.join("a.bin"), b"leave alone")?;
    fs::write(root.join("c.bin"), &job.data[4 * BLOCK..6 * BLOCK])?;
    engine.verify(key.clone()).await?;
    let mut ticks = interval(Duration::from_millis(10));
    while engine.checking(&key) {
        ticks.tick().await;
        engine.tick().await?;
    }
    assert_eq!(engine.queue.entries()[0].downloaded(), OTHER as u64);
    Ok(job)
}

async fn repair(home: &Path, end: End) -> Result<()> {
    let mut engine = open(home)?;
    let job = prepare(&mut engine, home).await?;
    let mut ticks = interval(Duration::from_millis(10));
    let root = home.join("scope");
    let key = engine.queue.entries()[0].torrent().key.clone();
    let mut neighbor = job.data[4 * BLOCK..6 * BLOCK].to_vec();
    interrupt(&mut engine, &job, &key, end).await?;
    drop(engine);

    let mut engine = open(home)?;
    let entry = &engine.queue.entries()[0];
    assert_eq!(entry.torrent().files, [1, 2]);
    assert_eq!(entry.repair_file(), Some(1));
    assert_eq!(entry.repair_downloaded(), Some(PARTIAL));
    assert_eq!(entry.downloaded(), OTHER as u64);
    assert!(!entry.complete());
    match end {
        End::Stop | End::CheckExit => assert_eq!(entry.status(), Status::Stopped),
        End::Exit => assert_eq!(entry.status(), Status::Queued),
        End::CheckError => {
            assert_eq!(entry.status(), Status::Stopped);
            // The target remains writable but a full check cannot open
            // another selected file. This is not a completed negative audit.
            fs::rename(root.join("c.bin"), root.join("c.saved"))?;
            fs::create_dir(root.join("c.bin"))?;
        }
        End::Failure => {
            assert!(matches!(entry.status(), Status::Failed(_)));
            // A different selected file changes during downtime. It must
            // remain untouched and prevent seeding after the scoped repair.
            neighbor[0] ^= 1;
            fs::write(root.join("c.bin"), &neighbor)?;
        }
    }
    engine
        .peers
        .insert(key.clone(), vec![job.listener.local_addr()?]);
    if matches!(end, End::Stop) {
        // Repeat the same menu action. No tick has had a chance to
        // compute the partial byte count from the file yet.
        engine.repair(key.clone(), Some(1)).await?;
        assert_eq!(engine.queue.entries()[0].repair_downloaded(), Some(PARTIAL));
    } else if !matches!(end, End::Exit) {
        engine.apply(Input::Resume(key.clone())).await?;
    }
    let state = started(&mut engine).await?;
    let mut peer = offer(&job).await?;
    peer.write_all(&[0, 0, 0, 1, 1]).await?;
    // All 128 pieces are advertised. Only two belong to the missing range.
    let mut requests = Vec::new();
    answer(&mut peer, &job.data, 2..4, &mut requests, Duration::ZERO).await?;
    while !state.snapshot()?.finished {
        ticks.tick().await;
    }
    assert_eq!(state.downloaded.load(Ordering::Acquire), (2 * BLOCK) as u64);
    engine.tick().await?;
    assert!(engine.checking(&key));
    assert!(engine.active.is_empty());
    check_pending_repair(&engine);
    if matches!(end, End::CheckExit) {
        // Finish the audit but do not let the next tick publish it and start seeding.
        while !engine.check_ready(&key) {
            ticks.tick().await;
        }
        engine.shutdown().await?;
        assert!(!engine.checking(&key));
        assert!(engine.audit(&key).is_none());
        assert!(engine.active.is_empty());
        check_pending_repair(&engine);
        assert_eq!(engine.queue.entries()[0].status(), Status::Stopped);
        assert_available(&job.path)?;
        assert_available(&root.join("c.bin"))?;
        drop(engine);
        drop(peer);
        drop(job.listener);

        // Offline, change a different selected file without changing its size.
        neighbor[0] ^= 1;
        fs::write(root.join("c.bin"), &neighbor)?;
        engine = open(home)?;
        engine.tick().await?;
        assert!(engine.active.is_empty());
        assert!(!engine.checking(&key));
        check_pending_repair(&engine);
        assert_eq!(engine.queue.entries()[0].status(), Status::Stopped);
        assert!(engine.peers.is_empty());
        engine.apply(Input::Resume(key.clone())).await?;
        while !engine.checking(&key) {
            ticks.tick().await;
            engine.tick().await?;
            let entry = &engine.queue.entries()[0];
            assert!(!entry.complete());
            assert!(!matches!(entry.status(), Status::Failed(_)));
        }
        check_pending_repair(&engine);
    }
    while engine.checking(&key) {
        ticks.tick().await;
        engine.tick().await?;
    }
    if matches!(end, End::CheckError) {
        check_failed_audit(&engine);
        engine.shutdown().await?;
        drop(engine);
        engine = open(home)?;
        check_failed_audit(&engine);
        fs::rename(root.join("c.bin"), root.join("aside"))?;
        fs::rename(root.join("c.saved"), root.join("c.bin"))?;
        // Resume without a source. Local verification must suffice.
        engine.apply(Input::Resume(key.clone())).await?;
        while engine.queue.entries()[0].repair_file().is_some() {
            ticks.tick().await;
            engine.tick().await?;
            assert!(!matches!(
                engine.queue.entries()[0].status(),
                Status::Failed(_)
            ));
        }
    }
    let entry = &engine.queue.entries()[0];
    assert_eq!(entry.torrent().files, [1, 2]);
    assert_eq!(entry.repair_file(), None);
    assert_eq!(entry.repair_downloaded(), None);
    if matches!(end, End::Failure | End::CheckExit) {
        assert!(!entry.complete());
        assert!(matches!(entry.status(), Status::Failed(_)));
        assert!(engine.active.is_empty());
        assert!(engine.audit(&key).unwrap().mismatched.contains(&2));
        assert_eq!(entry.downloaded(), (TARGET + OTHER - BLOCK) as u64);
    } else {
        assert!(entry.complete());
        assert_eq!(entry.status(), Status::Seeding);
        assert_eq!(entry.downloaded(), (TARGET + OTHER) as u64);
    }
    engine.shutdown().await?;
    assert_available(&job.path)?;
    ensure!(fs::read(&job.path)? == job.data[SKIP..4 * BLOCK]);
    ensure!(fs::read(root.join("c.bin"))? == neighbor);
    assert_eq!(fs::read(root.join("a.bin"))?, b"leave alone");
    assert!(!root.join("d.bin").try_exists()?);
    println!(
        "repair {end:?}: saved={PARTIAL} received={} selected={}",
        2 * BLOCK,
        TARGET + OTHER
    );
    Ok(())
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn scoped_repair_preserves_both_counters_and_rechecks_the_original_selection() -> Result<()> {
    for end in [
        End::Stop,
        End::Exit,
        End::Failure,
        End::CheckError,
        End::CheckExit,
    ] {
        let home = tempfile::tempdir()?;
        timeout(Duration::from_secs(15), repair(home.path(), end))
            .await
            .with_context(|| format!("repair stalled after {end:?}"))??;
    }
    Ok(())
}
