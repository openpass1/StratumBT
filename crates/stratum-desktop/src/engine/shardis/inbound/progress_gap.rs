//! A burst ending between UI refreshes must survive a silent reconnect.
use super::*;
use crate::engine::{Running, tests::assert_available};
use std::sync::atomic::Ordering;

const VERIFIED: u64 = (2 * BLOCK) as u64;

async fn interrupt(engine: &mut Engine, job: &Job) -> Result<()> {
    let entry = &engine.queue.entries()[0];
    let key = entry.torrent().key.clone();
    let run = entry.run_id().context("missing download")?;
    let Running::Shardis(task) = &engine.active[&run].handle else {
        unreachable!()
    };
    let state = task.state.clone();
    let mut ticks = interval(Duration::from_millis(20));
    while !state.started.load(Ordering::Acquire) {
        ticks.tick().await;
        engine.tick().await?;
        state.snapshot()?;
    }

    let mut prefix = [0; PIECES / 8];
    prefix[0] = 0xc0;
    let mut peer = offer_map(job, &prefix).await?;
    peer.write_all(&[0, 0, 0, 1, 1]).await?;
    // Collect both requests before sending either response. No round trip
    // or timer between the pieces, and no assumptions about picker order.
    let mut requests = Vec::new();
    let mut indices = [0; 2];
    let mut have = [false; PIECES];
    for index in &mut indices {
        let i = next_request(&mut peer, &mut requests).await?;
        ensure!(i < 2 && !have[i], "duplicate or invalid piece");
        *index = i as u32;
        have[i] = true;
    }
    for index in indices {
        let start = index as usize * BLOCK;
        send_piece(&mut peer, index, &job.data[start..start + BLOCK]).await?;
    }
    while state.left.load(Ordering::Acquire) != SIZE as u64 - VERIFIED {
        ticks.tick().await;
        engine.tick().await?;
        state.snapshot()?;
    }
    drop(peer);

    // Keep ticking throughout backoff. The next connection stays choked,
    // so no later block or completion can flush a stale snapshot for us.
    let reconnect = offer(job);
    tokio::pin!(reconnect);
    let _silent_peer = loop {
        tokio::select! {
            result = &mut reconnect => break result?,
            _ = ticks.tick() => {
                engine.tick().await?;
                state.snapshot()?;
            }
        }
    };
    engine.tick().await?;
    let entry = &engine.queue.entries()[0];
    assert_eq!(entry.run_id(), Some(run));
    assert_eq!(entry.status(), Status::Downloading);
    assert_eq!(state.downloaded.load(Ordering::Acquire), VERIFIED);
    assert_eq!(state.left.load(Ordering::Acquire), SIZE as u64 - VERIFIED);
    let snapshot = engine.snapshot(run).context("missing progress")?;
    ensure!(
        snapshot.sources.is_some_and(|s| s.groups >= 2),
        "missing reconnect"
    );
    ensure!(
        snapshot.progress_bytes == VERIFIED
            && snapshot.file_progress == [VERIFIED, 0]
            && entry.downloaded() == VERIFIED,
        "verified {VERIFIED} bytes, published {}, file {:?}, queue {}",
        snapshot.progress_bytes,
        snapshot.file_progress,
        entry.downloaded()
    );
    assert_eq!(state.pieces(), have);
    assert_eq!(engine.pieces(run)?, have);

    // Both pieces belong to the first file. It must be released while
    // the second file is still outstanding, before the manual stop.
    assert_available(&job.path)?;
    ensure!(
        fs::read(&job.path)? == job.data[..VERIFIED as usize],
        "first file changed"
    );
    engine.apply(Input::Stop(key)).await?;
    Ok(())
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn verified_progress_survives_a_silent_reconnect() -> Result<()> {
    let home = tempfile::tempdir()?;
    let folder = home.path().join("files");
    fs::create_dir(&folder)?;
    let db = home.path().join("queue.sqlite");
    let mut engine = Engine::with_backend(
        Queue::open(&db)?,
        Backend::Shardis(super::super::Session::new(true)),
        home.path().join("profile/torrents"),
    )?;
    let info = format!(
        "5:filesld6:lengthi{VERIFIED}e4:pathl5:a.bineed6:lengthi{}e4:pathl5:b.bineee4:name5:burst",
        SIZE - VERIFIED as usize
    );
    let job = add_files(
        &mut engine,
        &folder,
        0,
        info,
        vec![0, 1],
        folder.join("burst/a.bin"),
    )
    .await?;
    let result = timeout(Duration::from_secs(12), interrupt(&mut engine, &job)).await;
    timeout(Duration::from_secs(5), engine.shutdown())
        .await
        .context("shutdown stalled")??;
    result.context("silent reconnect stalled")??;
    // The profile uses exclusive locking. Check the persisted byte count
    // with a fresh SQLite connection once the scheduler has released it.
    drop(engine);
    let queue = Queue::open(db)?;
    let entry = &queue.entries()[0];
    assert_eq!(entry.status(), Status::Stopped);
    assert_eq!(entry.downloaded(), VERIFIED);
    assert!(!entry.complete());
    Ok(())
}
