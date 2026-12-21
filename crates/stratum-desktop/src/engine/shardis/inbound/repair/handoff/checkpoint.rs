//! A normal stop can occur between two UI samples. Wait for disk-verified
//! progress in the backend without publishing it to the queue.
use super::*;
use stratum_core::EngineKind::{Libtorrent, Rqbit, Shardis};

async fn interrupt_without_tick(
    home: &Path,
    kind: EngineKind,
    stop: bool,
    file: Option<u32>,
) -> Result<()> {
    let db = home.join("queue.sqlite");
    let mut queue = Queue::open(&db)?;
    let mut settings = queue.settings().clone();
    settings.engine = kind;
    queue.apply(0, Input::Configure(settings))?;
    let mut engine = receiver(home, queue).await?;
    let job = prepare(&mut engine, home).await?;
    let entry = &engine.queue.entries()[0];
    let key = entry.torrent().key.clone();
    let scratch = Path::new(&entry.torrent().source)
        .with_extension("parts")
        .join("0");
    engine.repair(key.clone(), file).await?;
    let mut ticks = interval(Duration::from_millis(15));
    loop {
        ticks.tick().await;
        engine.tick().await?;
        let entry = &engine.queue.entries()[0];
        if let Status::Failed(reason) = entry.status() {
            bail!("initial verification failed: {reason}");
        }
        if entry
            .run_id()
            .and_then(|id| engine.snapshot(id))
            .is_some_and(|s| s.phase == Phase::Live)
        {
            assert_eq!(entry.downloaded(), OTHER as u64);
            assert_eq!(entry.repair_downloaded(), file.map(|_| 0));
            break;
        }
    }
    let run = engine.queue.entries()[0].run_id().unwrap();
    let mut bits = [0; PIECES / 8];
    bits[0] = 0xc0;
    let peer = supply(&job, bits, &[0, 1]).await?;
    let finish = async move {
        loop {
            ticks.tick().await;
            let stats = engine.active[&run].handle.snapshot()?;
            if stats.phase == Phase::Live && stats.file_progress.get(1) == Some(&PARTIAL) {
                break;
            }
        }
        assert_eq!(engine.queue.entries()[0].downloaded(), OTHER as u64);
        assert_eq!(
            engine.queue.entries()[0].repair_downloaded(),
            file.map(|_| 0)
        );
        if stop {
            engine.apply(Input::Stop(key)).await?;
        }
        let mut settings = engine.queue.settings().clone();
        settings.engine = Shardis;
        engine.apply(Input::Configure(settings)).await?;
        engine.shutdown().await
    };
    tokio::try_join!(no_extra_requests(peer), finish)?;
    check_disk(&job, &scratch, false)?;
    let queue = Queue::open(&db)?;
    let entry = &queue.entries()[0];
    assert_eq!(
        entry.status(),
        if stop {
            Status::Stopped
        } else {
            Status::Queued
        }
    );
    assert!(!entry.complete());
    assert_eq!(entry.torrent().files, [1, 2]);
    assert_eq!(entry.repair_file(), file);
    let whole = if file.is_some() {
        OTHER as u64
    } else {
        OTHER as u64 + PARTIAL
    };
    assert_eq!(entry.downloaded(), whole);
    assert_eq!(entry.repair_downloaded(), file.map(|_| PARTIAL));
    println!("checkpoint {kind:?} stop={stop} file={file:?} selection={whole} verified={PARTIAL}");
    Ok(())
}

async fn check(kind: EngineKind) -> Result<()> {
    for (stop, file) in [
        (false, Some(1)),
        (true, Some(1)),
        (false, None),
        (true, None),
    ] {
        let home = tempfile::tempdir()?;
        timeout(
            Duration::from_secs(20),
            interrupt_without_tick(home.path(), kind, stop, file),
        )
        .await
        .with_context(|| format!("timeout {kind:?} stop={stop} file={file:?}"))??;
    }
    Ok(())
}

#[tokio::test(flavor = "multi_thread", worker_threads = 3)]
async fn libtorrent_checkpoint_before_tick() -> Result<()> {
    check(Libtorrent).await
}

#[tokio::test(flavor = "multi_thread", worker_threads = 3)]
async fn librqbit_checkpoint_before_tick() -> Result<()> {
    check(Rqbit).await
}

#[tokio::test(flavor = "multi_thread", worker_threads = 3)]
async fn shardis_checkpoint_before_tick() -> Result<()> {
    check(Shardis).await
}
