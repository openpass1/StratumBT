//! Tracker discovery is the only source of both loopback ports.
mod server;
use super::*;
use crate::engine::{Running, tests::assert_available};
use server::tracker;
use std::sync::atomic::{AtomicBool, Ordering};

const KIB: u32 = 2048;
const PREFIX: usize = 4;
const ACCEPTED: u64 = (PREFIX * BLOCK) as u64;

async fn peers(mut job: Job, new: TcpListener, state: Arc<super::super::State>) -> Result<Vec<u8>> {
    let mut prefix = [0; PIECES / 8];
    prefix[0] = 0xf0;
    let mut initial = offer_map(&job, &prefix).await?;
    job.listener = new;
    let mut requests = Vec::new();
    initial.write_all(&[0, 0, 0, 1, 1]).await?;
    answer(
        &mut initial,
        &job.data,
        0..PREFIX,
        &mut requests,
        Duration::ZERO,
    )
    .await?;
    while state.left.load(Ordering::Acquire) != SIZE as u64 - ACCEPTED {
        state.snapshot()?;
        tokio::time::sleep(Duration::from_millis(15)).await;
    }
    initial.shutdown().await?;
    drop(initial);
    let mut next = offer(&job).await?;
    next.write_all(&[0, 0, 0, 1, 1]).await?;
    answer(
        &mut next,
        &job.data,
        PREFIX..PIECES,
        &mut requests,
        Duration::ZERO,
    )
    .await?;
    assert_eq!(requests.len(), PIECES);
    while state.left.load(Ordering::Acquire) != 0 {
        state.snapshot()?;
        tokio::time::sleep(Duration::from_millis(15)).await;
    }
    Ok(job.data)
}

async fn exercise_tracker(engine: &mut Engine, folder: &Path) -> Result<()> {
    let tracker_listener = TcpListener::bind((Ipv4Addr::LOCALHOST, 0)).await?;
    let server = tracker_listener.local_addr()?;
    let old = TcpListener::bind((Ipv4Addr::LOCALHOST, 0)).await?;
    let new = TcpListener::bind((Ipv4Addr::LOCALHOST, 0)).await?;
    let mut raw = b"d13:announce-listl".to_vec();
    for route in ["primary", "fallback"] {
        let url = format!("http://{server}/{route}");
        raw.extend_from_slice(format!("l{}:{url}e", url.len()).as_bytes());
    }
    raw.extend_from_slice(
        format!(
            "e4:infod6:lengthi{SIZE}e4:name9:trial.bin12:piece lengthi{BLOCK}e6:pieces{}:",
            PIECES * 20
        )
        .as_bytes(),
    );
    let data = payload(&mut raw, 85);
    let hash = TorrentFile::parse(&raw)?.hash;
    let preview = metainfo::preview(raw, vec![], None)?;
    let mut settings = engine.queue.settings().clone();
    settings.download_kib_per_sec = NonZeroU32::new(KIB);
    settings.seed_after_completion = true;
    engine.apply(Input::Configure(settings)).await?;
    let Backend::Shardis(session) = &engine.backend else {
        unreachable!()
    };
    let limits = session.limits.clone();
    limits.record_reservations();
    engine.add(&preview, folder, vec![0]).await?;
    let disconnected = AtomicBool::new(false);
    let server = tracker(
        tracker_listener,
        old.local_addr()?,
        new.local_addr()?,
        SIZE as u64,
        ACCEPTED,
        &disconnected,
    );
    let job = Job {
        id: 0,
        hash,
        path: folder.join("trial.bin"),
        data,
        listener: old,
    };
    tokio::try_join!(server, download(engine, job, new, &disconnected))?;
    let [down, up] = limits.take_reservations();
    assert!(up.is_empty());
    assert_eq!(down.len(), PIECES);
    check_rate(KIB, &down, PIECES)
}

async fn download(
    engine: &mut Engine,
    job: Job,
    new: TcpListener,
    disconnected: &AtomicBool,
) -> Result<()> {
    let entry = &engine.queue.entries()[0];
    let key = entry.torrent().key.clone();
    let run = entry.run_id().context("not started")?;
    let Running::Shardis(task) = &engine.active[&run].handle else {
        unreachable!()
    };
    let state = task.state.clone();
    let path = job.path.clone();
    let transfer = peers(job, new, state.clone());
    tokio::pin!(transfer);
    let mut ticks = interval(Duration::from_millis(20));
    let mut verified = None;
    loop {
        tokio::select! {
            result = &mut transfer, if verified.is_none() => verified = Some(result?),
            _ = ticks.tick() => engine.tick().await?,
        }
        let entry = &engine.queue.entries()[0];
        ensure!(entry.run_id() == Some(run), "lost the download slot");
        let snap = engine.snapshot(run).context("missing snapshot")?;
        let sources = snap.sources.context("missing sources")?;
        if sources.retry_in.is_some() {
            assert_eq!(entry.downloaded(), ACCEPTED);
            disconnected.store(true, Ordering::Release);
        }
        // Wait for the response to Completed before issuing Stop. This
        // count appears only in the fallback tracker's final report.
        if entry.status() == Status::Seeding
            && snap.totals.seeds == Some(3)
            && let Some(data) = &verified
        {
            ensure!(sources.groups >= 2, "missing reconnect");
            assert_eq!(snap.discovered, 2);
            assert_eq!(sources.tracker, Some(1));
            assert!(!sources.tracker_failed);
            assert_eq!(entry.downloaded(), SIZE as u64);
            assert_eq!(state.downloaded.load(Ordering::Acquire), SIZE as u64);
            assert_available(&path)?;
            ensure!(fs::read(&path)? == *data, "payload mismatch");
            println!(
                "tracker groups={}, known={}, verified={}",
                sources.groups,
                snap.discovered,
                entry.downloaded()
            );
            break;
        }
    }
    engine.apply(Input::Stop(key)).await
}

#[tokio::test(flavor = "multi_thread", worker_threads = 3)]
async fn failover_delivers_the_missing_tail_from_a_new_port() -> Result<()> {
    let home = tempfile::tempdir()?;
    let folder = home.path().join("files");
    fs::create_dir(&folder)?;
    let mut engine = Engine::with_backend(
        Queue::open(home.path().join("queue.sqlite"))?,
        Backend::Shardis(super::super::Session::new(true)),
        home.path().join("profile/torrents"),
    )?;
    let outcome = timeout(
        Duration::from_secs(25),
        exercise_tracker(&mut engine, &folder),
    )
    .await;
    timeout(Duration::from_secs(5), engine.shutdown()).await??;
    outcome.context("tracker exchange stalled")?
}
