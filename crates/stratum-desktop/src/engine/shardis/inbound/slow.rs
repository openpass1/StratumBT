//! A shared download limit must not make a healthy torrent look idle.
use super::*;
use crate::engine::{Running, tests::assert_available};
use shardis_engine::network::Monitor;
use std::{io::ErrorKind, sync::atomic::Ordering};
use stratum_core::RunId;

const SLOTS: usize = 5;
const STOP: usize = SLOTS - 1;
const NEXT: usize = SLOTS;
const SLOW: u32 = 16;
const FASTER: u32 = 128;

fn state(engine: &Engine, run: RunId) -> &super::super::State {
    let Running::Shardis(task) = &engine.active[&run].handle else {
        unreachable!()
    };
    &task.state
}

fn received(engine: &Engine, runs: &[Option<RunId>]) -> u64 {
    runs.iter()
        .flatten()
        .map(|&run| state(engine, run).downloaded.load(Ordering::Acquire))
        .sum()
}

fn check_slots(engine: &Engine, runs: &[Option<RunId>], finishing: bool) -> Result<usize> {
    let mut complete = 0;
    for (i, entry) in engine.queue.entries().iter().enumerate() {
        ensure!(
            entry.run_id() == runs[i],
            "job {i} changed run from {:?} to {:?} ({:?})",
            runs[i],
            entry.run_id(),
            entry.status()
        );
        match (runs[i], entry.status()) {
            (None, Status::Queued) if i == NEXT => {}
            (None, Status::Stopped) if i == STOP => {}
            (Some(_), Status::Downloading) => {}
            (Some(_), Status::Seeding) if finishing => {
                assert_eq!(entry.downloaded(), SIZE as u64);
                complete += 1;
            }
            (_, status) => bail!("job {i} unexpectedly entered {status:?}"),
        }
    }
    assert_eq!(engine.active.len(), SLOTS);
    Ok(complete)
}

async fn pump(
    engine: &mut Engine,
    runs: &[Option<RunId>],
    ready: impl Fn(&Engine) -> bool,
) -> Result<()> {
    let mut ticks = interval(Duration::from_millis(25));
    loop {
        ticks.tick().await;
        engine.tick().await?;
        check_slots(engine, runs, false)?;
        if ready(engine) {
            return Ok(());
        }
    }
}

fn check_rate(kib: u32, grants: &[(Instant, u32)], minimum: usize) -> Result<()> {
    ensure!(grants.len() >= minimum, "too few grants at {kib} KiB/s");
    let gap = Duration::from_secs_f64(BLOCK as f64 / (f64::from(kib) * 1024.0));
    assert!(grants.iter().all(|&(_, bytes)| bytes == BLOCK as u32));
    for pair in grants.windows(2) {
        ensure!(pair[1].0 >= pair[0].0 + gap, "early grant at {kib} KiB/s");
    }
    println!(
        "Shardis {kib} KiB/s, {} grants in {:?}",
        grants.len(),
        grants.last().unwrap().0 - grants[0].0
    );
    Ok(())
}

async fn slow_queue(engine: &mut Engine, folder: &Path) -> Result<()> {
    let mut settings = engine.queue.settings().clone();
    settings.max_downloads = NonZeroU32::new(SLOTS as u32);
    settings.smart_queue = true;
    settings.idle_secs = NonZeroU32::new(3).unwrap();
    settings.seed_after_completion = true;
    settings.download_kib_per_sec = NonZeroU32::new(SLOW);
    engine.apply(Input::Configure(settings)).await?;
    let Backend::Shardis(session) = &engine.backend else {
        unreachable!()
    };
    let limits = session.limits.clone();
    limits.record_reservations();

    let mut seeds = JoinSet::new();
    let mut stopping = JoinSet::new();
    let ready = Arc::new(Barrier::new(SLOTS));
    for i in 0..STOP {
        seeds.spawn(serve(add(engine, folder, i).await?, ready.clone()));
    }
    let fifth = add(engine, folder, STOP).await?;
    let path = fifth.path.clone();
    let original = fifth.data.clone();
    let fifth_server = stopping.spawn(serve(fifth, ready));
    let sixth = add(engine, folder, NEXT).await?;
    let mut runs: Vec<_> = engine.queue.entries().iter().map(|e| e.run_id()).collect();
    check_slots(engine, &runs, false)?;
    let previous = runs[STOP].unwrap();

    // Six full blocks at 16 KiB/s span at least five seconds. Each job
    // spends longer than the three-second idle threshold waiting its turn.
    pump(engine, &runs, |engine| {
        let fifth = state(engine, previous);
        received(engine, &runs) >= 6 * BLOCK as u64
            && runs
                .iter()
                .flatten()
                .all(|&run| state(engine, run).left.load(Ordering::Acquire) < SIZE as u64)
            && fifth.left.load(Ordering::Acquire) + fifth.downloaded.load(Ordering::Acquire)
                == SIZE as u64
            && !fifth.can_request()
    })
    .await?;
    ensure!(
        !fifth_server.is_finished(),
        "fifth seed disconnected before Stop"
    );
    let key = engine.queue.entries()[STOP].torrent().key.clone();
    engine.apply(Input::Stop(key)).await?;
    runs[STOP] = None;
    let replacement = engine.queue.entries()[NEXT]
        .run_id()
        .context("queued job did not start")?;
    ensure!(
        !runs.contains(&Some(replacement)) && replacement != previous,
        "reused run id"
    );
    runs[NEXT] = Some(replacement);
    check_slots(engine, &runs, false)?;
    assert_available(&path)?;
    let partial = fs::read(&path)?;
    // A sparse file may already have its final length. Require at
    // least one correct block, with part of the payload still missing.
    ensure!(
        partial != original
            && partial
                .as_chunks::<BLOCK>()
                .0
                .iter()
                .zip(original.as_chunks::<BLOCK>().0)
                .any(|(a, b)| a == b),
        "expected a partially downloaded file"
    );

    // The sixth source joins independently, without a second five-way barrier.
    seeds.spawn(serve(sixth, Arc::new(Barrier::new(1))));
    pump(engine, &runs, |engine| {
        state(engine, replacement).left.load(Ordering::Acquire) < SIZE as u64
    })
    .await?;
    let [slow, up] = limits.take_reservations();
    assert!(up.is_empty());
    check_rate(SLOW, &slow, 7)?;

    // Trace only grants made after the setting changed. One reservation
    // can race the start of the new trace, so avoid an exact count.
    let mut settings = engine.queue.settings().clone();
    settings.download_kib_per_sec = NonZeroU32::new(FASTER);
    engine.apply(Input::Configure(settings.clone())).await?;
    limits.record_reservations();
    let before = received(engine, &runs);
    pump(engine, &runs, |e| {
        received(e, &runs) >= before + 8 * BLOCK as u64
    })
    .await?;
    let [faster, up] = limits.take_reservations();
    assert!(up.is_empty());
    check_rate(FASTER, &faster, 2)?;

    settings.download_kib_per_sec = None;
    engine.apply(Input::Configure(settings)).await?;
    for &run in runs.iter().flatten() {
        ensure!(
            state(engine, run).request_schedule().is_none(),
            "stale rate limit"
        );
    }
    let mut ticks = interval(Duration::from_millis(25));
    let mut done = Vec::new();
    loop {
        tokio::select! {
            Some(result) = seeds.join_next(), if !seeds.is_empty() => done.push(result??),
            _ = ticks.tick() => {
                engine.tick().await?;
                if check_slots(engine, &runs, true)? == SLOTS && done.len() == SLOTS { break; }
            }
        }
    }

    // Only the stopped peer may encounter EOF or a Winsock reset.
    let ended = stopping
        .join_next()
        .await
        .context("missing fifth server")??;
    let Err(error) = ended else {
        bail!("stopped job requested every piece");
    };
    if !matches!(
        error.downcast_ref::<std::io::Error>().map(|e| e.kind()),
        Some(
            ErrorKind::UnexpectedEof
                | ErrorKind::ConnectionReset
                | ErrorKind::ConnectionAborted
                | ErrorKind::BrokenPipe
                | ErrorKind::NotConnected
        )
    ) {
        return Err(error).context("stopped peer");
    }
    for served in done {
        let run = runs[served.id].context("stopped job completed")?;
        assert_eq!(served.requests.len(), PIECES);
        assert_eq!(
            state(engine, run).downloaded.load(Ordering::Acquire),
            SIZE as u64
        );
        assert_available(&served.path)?;
        ensure!(
            fs::read(served.path)? == served.data,
            "bad file for job {}",
            served.id
        );
    }
    assert_available(&path)?;
    ensure!(fs::read(path)? == partial, "writes after Stop");
    Ok(())
}

async fn unresponsive(engine: &mut Engine, folder: &Path) -> Result<()> {
    let mut settings = engine.queue.settings().clone();
    settings.max_downloads = NonZeroU32::new(1);
    settings.smart_queue = true;
    settings.download_kib_per_sec = NonZeroU32::new(SLOW);
    engine.apply(Input::Configure(settings.clone())).await?;
    let first = add(engine, folder, 0).await?;
    let _second = add(engine, folder, 1).await?;
    let mut ticks = interval(Duration::from_millis(25));
    let offered = offer(&first);
    tokio::pin!(offered);
    let mut socket = loop {
        tokio::select! {
            result = &mut offered => break result?,
            _ = ticks.tick() => engine.tick().await?,
        }
    };
    socket.write_all(&[0, 0, 0, 1, 1]).await?;
    let message = frame(&mut socket).await?;
    ensure!(message.len() == 13 && message[0] == 6, "missing REQUEST");
    // The same limiter keeps delaying the NEXT request. The peer already
    // owes us a block, so that delay cannot protect its slot from rotation.
    settings.idle_secs = NonZeroU32::new(3).unwrap();
    engine.apply(Input::Configure(settings)).await?;
    timeout(Duration::from_secs(7), async {
        loop {
            ticks.tick().await;
            engine.tick().await?;
            let entries = engine.queue.entries();
            if entries[0].status() != Status::Downloading {
                assert!(matches!(entries[0].status(), Status::RetryAt(_)));
                assert_eq!(entries[0].downloaded(), 0);
                assert_eq!(entries[1].status(), Status::Downloading);
                break Ok::<_, anyhow::Error>(());
            }
        }
    })
    .await
    .context("silent peer kept the slot while rate limited")??;
    drop(socket);
    Ok(())
}

async fn run(test: impl AsyncFn(&mut Engine, &Path) -> Result<()>) -> Result<()> {
    let home = tempfile::tempdir()?;
    let folder = home.path().join("files");
    fs::create_dir(&folder)?;
    let mut engine = Engine::with_backend(
        Queue::open(home.path().join("queue.sqlite"))?,
        Backend::Shardis(super::super::Session::new(true)),
        home.path().join("profile/torrents"),
    )?;
    let result = timeout(Duration::from_secs(40), test(&mut engine, &folder)).await;
    timeout(Duration::from_secs(5), engine.shutdown())
        .await
        .context("shutdown stalled")??;
    result.context("slow queue stalled")?
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn shared_rate_wait_preserves_healthy_slots_until_manual_stop() -> Result<()> {
    run(slow_queue).await
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn missing_reply_still_releases_a_rate_limited_slot() -> Result<()> {
    run(unresponsive).await
}
