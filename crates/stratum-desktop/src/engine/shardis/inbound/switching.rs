//! Two sources disappear while three peers keep using the same download budget.
use super::super::{State, state::Discovery};
use super::*;
use crate::engine::{Running, tests::assert_available};
use std::{io::ErrorKind, net::SocketAddr, ops::Range, sync::atomic::Ordering};
use tokio::io::AsyncReadExt;

const JOBS: usize = 5;
const SWITCH: usize = 2;
const PREFIX: usize = 4;
const KIB: u32 = 2048;

// The downloader may send a final HAVE before it drops its connection.
// Winsock can report a reset instead of a zero-length read on close.
async fn closed(peer: TcpStream) -> Result<()> {
    let mut tail = Vec::new();
    let mut reader = peer.take((9 * PIECES + 1) as u64);
    match timeout(Duration::from_secs(3), reader.read_to_end(&mut tail)).await? {
        Ok(_) => {}
        Err(e)
            if matches!(
                e.kind(),
                ErrorKind::ConnectionReset | ErrorKind::ConnectionAborted
            ) => {}
        Err(e) => return Err(e.into()),
    }
    ensure!(tail.len() <= 9 * PIECES, "peer did not close");
    let have = [0, 0, 0, 5, 4];
    let (messages, partial) = tail.as_chunks::<9>();
    ensure!(
        messages.iter().all(|m| m.starts_with(&have))
            && partial.starts_with(&have[..partial.len().min(have.len())]),
        "unexpected request after the last block"
    );
    Ok(())
}

async fn replace(state: &State, address: SocketAddr, fresh: bool) -> Result<()> {
    let mut ticks = interval(Duration::from_millis(10));
    loop {
        ticks.tick().await;
        let snapshot = state.snapshot()?;
        let sources = snapshot.sources.context("missing group counters")?;
        // A busy runner may miss the old peer's entire first backoff.
        // Its listener is still open, so do not hold up the pending accept.
        if sources.retry_in.is_none() {
            if !fresh && sources.groups >= 2 {
                return Ok(());
            }
            continue;
        }
        let verified = (PREFIX * BLOCK) as u64;
        assert_eq!(
            (snapshot.peers, snapshot.seeds, sources.connecting),
            (0, 0, 0)
        );
        assert_eq!(snapshot.progress_bytes, verified);
        assert_eq!(snapshot.file_progress, [verified]);
        assert_eq!(state.downloaded.load(Ordering::Acquire), verified);
        assert_eq!(state.left.load(Ordering::Acquire), SIZE as u64 - verified);
        let mut have = vec![false; PIECES];
        have[..PREFIX].fill(true);
        assert_eq!(state.pieces(), have);
        if fresh {
            // Simulate a delayed tracker reply. Leave a window for the
            // other three downloads to demonstrate progress before it.
            tokio::time::sleep(Duration::from_millis(350)).await;
        }
        state.discovery(Discovery::Tracker, Some(&[address]));
        return Ok(());
    }
}

async fn source(
    mut job: Job,
    ready: Arc<Barrier>,
    state: Arc<State>,
) -> Result<(Served, Option<Range<Instant>>)> {
    if job.id >= SWITCH {
        return Ok((serve(job, ready).await?, None));
    }
    // One peer returns at its previous address. The other is replaced
    // by a new endpoint discovered during the wait.
    let fresh = job.id == 1;
    let mut map = [0; PIECES / 8];
    map[0] = 0xff << (8 - PREFIX);
    let mut peer = offer_map(&job, &map).await?;
    ready.wait().await;
    if fresh {
        job.listener = TcpListener::bind((Ipv4Addr::LOCALHOST, 0)).await?;
    }
    let address = job.listener.local_addr()?;
    let unchoked = Instant::now();
    let mut requests = Vec::with_capacity(PIECES + 1);
    peer.write_all(&[0, 0, 0, 1, 1]).await?;
    answer(
        &mut peer,
        &job.data,
        0..PREFIX,
        &mut requests,
        Duration::ZERO,
    )
    .await?;
    if job.id == 1 {
        // Advertise just one more piece. No other request can race this FIN.
        peer.write_all(&[0, 0, 0, 5, 4]).await?;
        peer.write_u32(PREFIX as u32).await?;
        assert_eq!(next_request(&mut peer, &mut requests).await?, PREFIX);
    }
    let lost = Instant::now();
    peer.shutdown().await?;
    tokio::try_join!(closed(peer), replace(&state, address, fresh))?;

    let mut peer = offer(&job).await?;
    let resumed = Instant::now();
    if !fresh {
        ensure!(
            resumed - lost >= Duration::from_secs(1),
            "known peer skipped backoff"
        );
    }
    assert_eq!(state.snapshot()?.discovered, if fresh { 2 } else { 1 });
    drop(job.listener);
    peer.write_all(&[0, 0, 0, 1, 1]).await?;
    // One replacement takes longer than a nominal five-job round to answer.
    let delay = if job.id == 1 {
        Duration::from_millis(45)
    } else {
        Duration::ZERO
    };
    answer(&mut peer, &job.data, PREFIX..PIECES, &mut requests, delay).await?;
    let served = Served {
        id: job.id,
        path: job.path,
        data: job.data,
        unchoked,
        requests,
        _socket: peer,
    };
    Ok((served, Some(lost..resumed)))
}

async fn exercise_switch(engine: &mut Engine, folder: &Path) -> Result<()> {
    let mut settings = engine.queue.settings().clone();
    settings.max_downloads = NonZeroU32::new(JOBS as u32);
    settings.download_kib_per_sec = NonZeroU32::new(KIB);
    settings.seed_after_completion = true;
    engine.apply(Input::Configure(settings)).await?;
    let Backend::Shardis(session) = &engine.backend else {
        unreachable!()
    };
    let limits = session.limits.clone();
    limits.record_reservations();
    let ready = Arc::new(Barrier::new(JOBS));
    let mut seeds = JoinSet::new();
    let mut runs = Vec::new();
    for id in 0..JOBS {
        let job = add(engine, folder, id).await?;
        let run = engine.queue.entries()[id]
            .run_id()
            .context("missing slot")?;
        let Running::Shardis(task) = &engine.active[&run].handle else {
            unreachable!()
        };
        seeds.spawn(source(job, ready.clone(), task.state.clone()));
        runs.push((run, task.state.clone()));
    }
    let mut done = Vec::new();
    let mut pauses = Vec::new();
    let mut ticks = interval(Duration::from_millis(20));
    loop {
        tokio::select! {
            Some(result) = seeds.join_next(), if !seeds.is_empty() => {
                let (served, pause) = result??;
                done.push(served);
                pauses.extend(pause);
            }
            _ = ticks.tick() => {
                engine.tick().await?;
                let mut finished = 0;
                for (id, entry) in engine.queue.entries().iter().enumerate() {
                    ensure!(entry.run_id() == Some(runs[id].0), "job {id} restarted or stopped");
                    match entry.status() {
                        Status::Downloading => {}
                        Status::Seeding => {
                            assert_eq!(entry.downloaded(), SIZE as u64);
                            finished += 1;
                        }
                        status => bail!("job {id} unexpectedly entered {status:?}"),
                    }
                }
                if finished == JOBS && done.len() == JOBS { break; }
            }
        }
    }
    let [down, up] = limits.take_reservations();
    assert!(up.is_empty());
    assert_eq!(down.len(), JOBS * PIECES + 1);
    measure(KIB, &down, &done)?;
    assert_eq!(pauses.len(), SWITCH);
    for served in done {
        let id = served.id;
        let state = &runs[id].1;
        let sources = state
            .snapshot()?
            .sources
            .context("missing final counters")?;
        if id < SWITCH {
            ensure!(sources.groups >= 2, "source did not reconnect");
        } else {
            assert_eq!(sources.groups, 1);
        }
        assert_eq!((sources.retry_in, sources.quarantined), (None, 0));
        assert_eq!(state.left.load(Ordering::Acquire), 0);
        assert_eq!(state.downloaded.load(Ordering::Acquire), SIZE as u64);
        assert_eq!(served.requests.len(), PIECES + usize::from(id == 1));
        if id >= SWITCH {
            for pause in &pauses {
                ensure!(
                    served.requests.iter().any(|t| pause.contains(t)),
                    "job {id} froze during retry"
                );
            }
        }
        closed(served._socket).await?;
        assert_available(&served.path)?;
        ensure!(
            fs::read(served.path)? == served.data,
            "bad file for job {id}"
        );
    }
    Ok(())
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn two_replacements_preserve_verified_progress_and_the_shared_limit() -> Result<()> {
    let home = tempfile::tempdir()?;
    let folder = home.path().join("files");
    fs::create_dir(&folder)?;
    let mut engine = Engine::with_backend(
        Queue::open(home.path().join("queue.sqlite"))?,
        Backend::Shardis(super::super::Session::new(true)),
        home.path().join("profile/torrents"),
    )?;
    let result = timeout(
        Duration::from_secs(35),
        exercise_switch(&mut engine, &folder),
    )
    .await;
    timeout(Duration::from_secs(5), engine.shutdown())
        .await
        .context("shutdown stalled")??;
    result.context("switching sources stalled")?
}
