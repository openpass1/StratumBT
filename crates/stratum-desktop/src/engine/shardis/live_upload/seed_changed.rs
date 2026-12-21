//! A seed can lose its source between queue ticks. A user Stop still wins
//! over a worker failure, but neither action makes the old byte count valid.
use super::*;
use crate::engine::tests::assert_available;
use std::{path::Path, sync::atomic::Ordering};

#[derive(Clone, Copy, Debug)]
enum End {
    Tick,
    Stop,
    Exit,
}

fn open(home: &Path) -> Result<Engine> {
    Engine::with_backend(
        Queue::open(home.join("queue.sqlite"))?,
        Backend::Shardis(super::super::Session::new(true)),
        home.join("profile/torrents"),
    )
}

fn assert_unverified(engine: &Engine, end: End) {
    let entry = &engine.queue.entries()[0];
    assert!(engine.active.is_empty());
    assert_eq!(entry.run_id(), None);
    match end {
        End::Stop => assert_eq!(entry.status(), Status::Stopped),
        End::Tick | End::Exit => assert!(matches!(entry.status(), Status::Failed(_))),
    }
    assert!(!entry.complete(), "stale completion after {end:?}");
    assert_eq!(entry.downloaded(), 0, "stale verified bytes after {end:?}");
}

async fn lose_seed(home: &Path, end: End) -> Result<()> {
    let mut engine = open(home)?;
    let mut settings = engine.queue.settings().clone();
    settings.engine = engine.running_engine();
    settings.auto_start = false;
    settings.seed_after_completion = true;
    engine.apply(Input::Configure(settings)).await?;
    let job = add_fixture(&mut engine, home, "seed.bin", 17).await?;
    engine.peers.remove(&job.key);
    drop(job.listener);
    fs::write(&job.path, &job.data)?;
    engine.apply(Input::Resume(job.key.clone())).await?;
    let mut ticks = interval(Duration::from_millis(10));
    let run = loop {
        ticks.tick().await;
        engine.tick().await?;
        let entry = &engine.queue.entries()[0];
        match entry.status() {
            Status::Failed(reason) => bail!("seed failed: {reason}"),
            Status::Seeding => {
                assert!(entry.complete());
                assert_eq!(entry.downloaded(), job.data.len() as u64);
                break entry.run_id().context("missing seed")?;
            }
            _ => {}
        }
    };
    let Running::Shardis(task) = &engine.active[&run].handle else {
        unreachable!()
    };
    let state = task.state.clone();
    // Establish a successful upload first. A fresh connection cannot reuse
    // the immutable copy of this piece from the first upload.
    let mut good = receiver(task.address, job.hash, 0xc0).await?;
    ask(&mut good, 1, TAIL).await?;
    expect_piece(&mut good, 1, &job.data[BLOCK..]).await?;
    drop(good);
    while state.uploaded.load(Ordering::Acquire) < TAIL as u64 {
        ticks.tick().await;
    }
    assert_available(&job.path)?;
    fs::OpenOptions::new()
        .write(true)
        .open(&job.path)?
        .set_len(1)?;
    let mut peer = receiver(task.address, job.hash, 0xc0).await?;
    ask(&mut peer, 1, TAIL).await?;
    // Observe only the worker. There must be no queue tick between this
    // failure and the action under test.
    while state.failure().is_none() {
        ticks.tick().await;
    }
    assert_eq!(engine.queue.entries()[0].status(), Status::Seeding);
    match end {
        End::Tick => engine.tick().await?,
        End::Stop => engine.apply(Input::Stop(job.key.clone())).await?,
        End::Exit => engine.shutdown().await?,
    }
    assert_unverified(&engine, end);
    assert_available(&job.path)?;
    assert_eq!(fs::read(&job.path)?, &job.data[..1]);
    assert_eq!(state.uploaded.load(Ordering::Acquire), TAIL as u64);
    // Windows may reset the socket instead of delivering EOF. In either
    // case no part of a block message may reach the second peer.
    match peer.read(&mut [0]).await {
        Ok(0) => {}
        Err(e)
            if matches!(
                e.kind(),
                ErrorKind::ConnectionReset | ErrorKind::ConnectionAborted
            ) => {}
        other => bail!("expected a closed peer without a block: {other:?}"),
    }
    if !matches!(end, End::Exit) {
        engine.shutdown().await?;
    }
    drop(engine);
    let mut restored = open(home)?;
    assert_unverified(&restored, end);
    restored.tick().await?;
    assert_unverified(&restored, end);
    assert_available(&job.path)?;
    restored.shutdown().await
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn lost_seed_source_invalidates_completion_on_tick_stop_and_exit() -> Result<()> {
    for end in [End::Tick, End::Stop, End::Exit] {
        let home = tempfile::tempdir()?;
        timeout(Duration::from_secs(12), lose_seed(home.path(), end))
            .await
            .with_context(|| format!("seed stalled on {end:?}"))?
            .with_context(|| format!("lost seed source on {end:?}"))?;
    }
    Ok(())
}
