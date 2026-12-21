//! Download and serve five distinct v1 torrents on loopback with one or five slots.
mod churn;
use std::{
    fs,
    num::NonZeroU32,
    sync::atomic::Ordering,
    time::{Duration, Instant},
};

use anyhow::{Context, Result, bail, ensure};
use stratum_core::{Input, Queue, RunId, Status, UploadLimit};
use tokio::{
    task::JoinSet,
    time::{interval, timeout},
};

use super::live_upload::{
    BLOCK, TAIL, add_fixture, ask, ask_tail, expect_piece, offer_repair, prepare, receive_tail,
    receiver, send_piece,
};
use crate::engine::{Backend, Engine, Running, tests::assert_available};

const JOBS: usize = 5;
const DOWN_KIB: u32 = 128;
const UP_BPS: usize = 125_000; // 1 decimal Mbit/s for the entire session.

// Compare actual reservations under the shared lock. Timing the whole
// transfer would hide early requests behind handshakes, queue ticks or I/O.
fn check_intervals(
    direction: &str,
    width: usize,
    events: &[(Instant, u32)],
    rate: usize,
    tails: usize,
) -> Result<()> {
    assert_eq!(events.len(), JOBS + tails);
    assert_eq!(
        events.iter().filter(|e| e.1 as usize == BLOCK).count(),
        JOBS
    );
    assert_eq!(
        events.iter().filter(|e| e.1 as usize == TAIL).count(),
        tails
    );
    let mut minimum = Duration::ZERO;
    for pair in events.windows(2) {
        let (start, bytes) = pair[0];
        let gap = Duration::from_secs_f64(f64::from(bytes) / rate as f64);
        ensure!(
            pair[1].0 >= start + gap,
            "early {direction} reservation after {bytes} bytes"
        );
        minimum += gap;
    }
    let elapsed = events.last().unwrap().0.duration_since(events[0].0);
    println!(
        "Shardis: slots={width}, {direction}, {} reservations, cap {rate} B/s, elapsed {elapsed:?}, minimum {minimum:?}",
        events.len()
    );
    Ok(())
}

fn task(engine: &Engine, run: RunId) -> &super::Task {
    let Running::Shardis(task) = &engine.active[&run].handle else {
        unreachable!()
    };
    task
}

fn check_queue(engine: &Engine, runs: &[RunId], finished: usize) -> Result<()> {
    assert_eq!(engine.queue.entries().len(), JOBS);
    assert_eq!(engine.active.len(), runs.len()); // including seeds
    for (i, entry) in engine.queue.entries().iter().enumerate() {
        if let Status::Failed(reason) = entry.status() {
            bail!("job {i}: {reason}");
        }
        assert_eq!(entry.run_id(), runs.get(i).copied());
        let expected = if i < finished {
            Status::Seeding
        } else if i < runs.len() {
            Status::Downloading
        } else {
            Status::Queued
        };
        assert_eq!(entry.status(), expected, "job {i}");
    }
    Ok(())
}

async fn exercise(engine: &mut Engine, folder: &std::path::Path, width: usize) -> Result<()> {
    let mut settings = engine.queue.settings().clone();
    settings.max_downloads = NonZeroU32::new(width as u32);
    settings.download_kib_per_sec = NonZeroU32::new(DOWN_KIB);
    settings.upload = UploadLimit::Mbps(NonZeroU32::new(1).unwrap());
    settings.seed_after_completion = true;
    engine.apply(Input::Configure(settings)).await?;
    assert_eq!(engine.upload_limit_bps(), NonZeroU32::new(UP_BPS as u32));

    let Backend::Shardis(session) = &engine.backend else {
        unreachable!()
    };
    let limits = session.limits.clone();
    limits.record_reservations();
    let mut jobs = Vec::new();
    for i in 0..JOBS {
        let name = format!("job-{i}.bin");
        jobs.push(add_fixture(engine, folder, &name, 20 + 2 * i as u8).await?);
    }

    let mut runs = Vec::new();
    let mut ticks = interval(Duration::from_millis(20));
    while !jobs.is_empty() {
        let finished = runs.len();
        let mut preparing = JoinSet::new();
        for job in jobs.drain(..width) {
            let i = runs.len();
            let entry = &engine.queue.entries()[i];
            assert_eq!(entry.torrent().key, job.key);
            let run = entry.run_id().context("missing download slot")?;
            runs.push(run);
            let address = task(engine, run).address;
            preparing.spawn(async move {
                let (source, receiver) = prepare(&job, address)
                    .await
                    .with_context(|| format!("preparing {}", job.key))?;
                Ok::<_, anyhow::Error>((i, job, source, receiver))
            });
        }
        check_queue(engine, &runs, finished)?;

        // No peer asks for payload until every download has verified piece
        // zero and every receiver has seen BITFIELD(0x80) and UNCHOKE.
        let mut peers = Vec::new();
        while !preparing.is_empty() {
            tokio::select! {
                result = preparing.join_next() => peers.push(result.unwrap()??),
                _ = ticks.tick() => {
                    engine.tick().await?;
                    check_queue(engine, &runs, finished)?;
                }
            }
        }

        // Start after all initial handshakes. In the five-slot case all
        // requests are in flight before we read a single reply. A one-slot
        // queue must also keep the session budget when switching jobs.
        for (_, _, _, receiver) in &mut peers {
            ask(receiver, 0, BLOCK).await?;
        }
        for (_, job, _, receiver) in &mut peers {
            expect_piece(receiver, 0, &job.data[..BLOCK])
                .await
                .with_context(|| format!("receiving {}", job.key))?;
        }
        // The socket write can win the race with its accounting callback.
        // Hold every tail until all jobs are still downloading and counted.
        loop {
            ticks.tick().await;
            engine.tick().await?;
            check_queue(engine, &runs, finished)?;
            let mut sent = 0;
            for &run in &runs[finished..] {
                let state = &task(engine, run).state;
                assert_eq!(state.downloaded.load(Ordering::Acquire), BLOCK as u64);
                let bytes = engine
                    .snapshot(run)
                    .context("missing stats")?
                    .uploaded_bytes;
                ensure!(bytes <= BLOCK as u64, "double-counted upload");
                sent += bytes;
            }
            if sent == (width * BLOCK) as u64 {
                break;
            }
        }

        for (_, job, source, _) in &mut peers {
            send_piece(source, 1, &job.data[BLOCK..]).await?;
        }
        loop {
            ticks.tick().await;
            engine.tick().await?;
            let active = &engine.queue.entries()[finished..runs.len()];
            for entry in active {
                if let Status::Failed(reason) = entry.status() {
                    bail!("{reason}");
                }
            }
            if active.iter().all(|e| e.status() == Status::Seeding) {
                break;
            }
        }
        for (i, job, _source, mut receiver) in peers {
            let entry = &engine.queue.entries()[i];
            let run = runs[i];
            assert_eq!(entry.torrent().key, job.key);
            assert_eq!(entry.run_id(), Some(run));
            assert_eq!(entry.downloaded(), (BLOCK + TAIL) as u64);
            assert_eq!(engine.pieces(run)?, [true, true]);
            let stats = engine.snapshot(run).context("missing final stats")?;
            assert_eq!(stats.file_progress, [job.data.len() as u64]);
            assert_eq!(stats.uploaded_bytes, BLOCK as u64);
            if i == JOBS - 1 {
                // The queue is now seeding every job. Reuse this peer's
                // original socket and wait for actual tail bytes, not just HAVE.
                ask_tail(&mut receiver).await?;
                receive_tail(receiver, &job.data, &task(engine, run).state).await?;
            }
            assert_available(&job.path)?;
            assert_eq!(fs::read(job.path)?, job.data);
        }
    }
    engine.tick().await?;
    for (i, run) in runs.iter().copied().enumerate() {
        let sent = if i == JOBS - 1 { BLOCK + TAIL } else { BLOCK };
        assert_eq!(engine.snapshot(run).unwrap().uploaded_bytes, sent as u64);
    }
    check_queue(engine, &runs, JOBS)?;
    let [down, up] = limits.take_reservations();
    check_intervals("download", width, &down, DOWN_KIB as usize * 1024, JOBS)?;
    check_intervals("upload", width, &up, UP_BPS, 1)
}

async fn run(width: usize) -> Result<()> {
    let home = tempfile::tempdir()?;
    let folder = home.path().join("files");
    fs::create_dir(&folder)?;
    let mut engine = Engine::with_backend(
        Queue::open(home.path().join("queue.sqlite"))?,
        Backend::Shardis(super::Session::new(true)),
        home.path().join("profile/torrents"),
    )?;
    // Dropping a JoinSet cancels its tasks, including incomplete handshakes.
    let transfer = timeout(
        Duration::from_secs(30),
        exercise(&mut engine, &folder, width),
    )
    .await;
    timeout(Duration::from_secs(5), engine.shutdown())
        .await
        .context("shutdown stalled")??;
    transfer.context("local queue stalled")??;
    drop(engine);
    if width == JOBS {
        reopen(home.path(), &folder).await?;
    }
    Ok(())
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn five_downloads_share_one_queue_slot() -> Result<()> {
    run(1).await
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn five_simultaneous_downloads_share_one_upload_limit() -> Result<()> {
    run(5).await
}

// A persisted "complete" flag must not authorize serving a changed file.
// Alter one byte in a short final piece, reopen the same queue and check
// that all other torrents can seed with no incoming payload.
async fn reopen(home: &std::path::Path, folder: &std::path::Path) -> Result<()> {
    use crate::metainfo::Meta;
    use shardis_engine::metainfo::TorrentFile;
    use std::net::Ipv4Addr;
    use tokio::net::TcpListener;

    const BAD: usize = 2;
    let paths = (0..JOBS)
        .map(|i| folder.join(format!("job-{i}.bin")))
        .collect::<Vec<_>>();
    let expected = paths
        .iter()
        .map(fs::read)
        .collect::<std::io::Result<Vec<_>>>()?;
    let mut damaged = expected[BAD].clone();
    damaged[BLOCK] ^= 1;
    fs::write(&paths[BAD], damaged)?;

    let mut restored = Engine::with_backend(
        Queue::open(home.join("queue.sqlite"))?,
        Backend::Shardis(super::Session::new(true)),
        home.join("profile/torrents"),
    )?;
    assert_eq!(
        restored.queue.settings().max_downloads,
        NonZeroU32::new(JOBS as u32)
    );
    assert_eq!(restored.upload_limit_bps(), NonZeroU32::new(UP_BPS as u32));
    assert_eq!(restored.queue.entries().len(), JOBS);
    let entry = &restored.queue.entries()[BAD];
    assert!(entry.complete());
    let hashes = restored
        .queue
        .entries()
        .iter()
        .map(|entry| -> Result<_> {
            let (_, raw) = Meta::load(entry.torrent())?;
            Ok(TorrentFile::parse(&raw)?.hash)
        })
        .collect::<Result<Vec<_>>>()?;
    let key = entry.torrent().key.clone();
    let listener = TcpListener::bind((Ipv4Addr::LOCALHOST, 0)).await?;
    restored.peers.insert(key, vec![listener.local_addr()?]);
    let serve = offer_repair(&listener, hashes[BAD], &expected[BAD]);
    let Backend::Shardis(session) = &restored.backend else {
        unreachable!()
    };
    let limits = session.limits.clone();
    limits.record_reservations();

    let recover = async {
        let mut ticks = interval(Duration::from_millis(20));
        let mut seen_download = false;
        loop {
            ticks.tick().await;
            restored.tick().await?;
            let mut seeding = 0;
            for (i, entry) in restored.queue.entries().iter().enumerate() {
                match entry.status() {
                    Status::Failed(reason) => bail!("job {i} after restart: {reason}"),
                    Status::Downloading => {
                        ensure!(i == BAD, "clean job {i} was redownloaded");
                        seen_download = true;
                    }
                    Status::Seeding => {
                        let run = entry.run_id().context("missing seed")?;
                        if restored
                            .snapshot(run)
                            .is_some_and(|s| s.phase == super::Phase::Live && s.finished)
                        {
                            let received = task(&restored, run)
                                .state
                                .downloaded
                                .load(Ordering::Acquire);
                            assert_eq!(received, if i == BAD { TAIL as u64 } else { 0 });
                            assert_eq!(restored.pieces(run)?, [true, true]);
                            seeding += 1;
                        }
                    }
                    _ => {}
                }
            }
            if seeding == JOBS {
                ensure!(seen_download, "corrupt job skipped download queue");
                break;
            }
        }
        // Five new peers, one per torrent, must be able to fetch all
        // bytes after recovery, including the corrected short piece.
        let mut readers = JoinSet::new();
        let ready = std::sync::Arc::new(tokio::sync::Barrier::new(JOBS));
        for (i, entry) in restored.queue.entries().iter().enumerate() {
            let job = task(&restored, entry.run_id().unwrap());
            let (addr, state) = (job.address, job.state.clone());
            let (hash, data) = (hashes[i], expected[i].clone());
            let ready = ready.clone();
            readers.spawn(async move {
                let mut peer = receiver(addr, hash, 0xc0).await?;
                ready.wait().await; // all five peers unchoked before the first request
                ask(&mut peer, 0, BLOCK).await?;
                expect_piece(&mut peer, 0, &data[..BLOCK]).await?;
                ask(&mut peer, 1, TAIL).await?;
                receive_tail(peer, &data, &state).await
            });
        }
        while let Some(result) = readers.join_next().await {
            result??;
        }
        let [down, up] = limits.take_reservations();
        assert_eq!(down.len(), 1);
        assert_eq!(down[0].1, TAIL as u32);
        check_intervals("reseed", JOBS, &up, UP_BPS, JOBS)
    };
    let result = timeout(Duration::from_secs(20), async {
        tokio::try_join!(serve, recover)
    })
    .await;
    timeout(Duration::from_secs(5), restored.shutdown())
        .await
        .context("shutdown after recovery stalled")??;
    result.context("repair stalled")??;
    for (path, original) in paths.iter().zip(expected) {
        assert_available(path)?;
        assert_eq!(fs::read(path)?, original);
    }
    Ok(())
}
