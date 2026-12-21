//! Five backlogged loopback peers competing for one upload budget.
mod blocked;

use std::{
    fs,
    net::SocketAddr,
    num::NonZeroU32,
    path::Path,
    sync::{Arc, atomic::Ordering},
    time::{Duration, Instant},
};

use anyhow::{Context, Result, bail, ensure};
use librqbit_sha1_wrapper::{ISha1, Sha1};
use shardis_engine::metainfo::TorrentFile;
use stratum_core::{Input, Queue, Status, UploadLimit};
use tokio::{
    task::JoinSet,
    time::{interval, timeout},
};

use super::{
    State,
    live_upload::{BLOCK, ask, expect_piece, receiver},
};
use crate::{
    engine::{Backend, Engine, Running, tests::assert_available},
    metainfo,
};

const JOBS: usize = 5;
const PIECES: usize = 8; // Eight full pieces, one bitfield byte.
const FILE_BYTES: usize = PIECES * BLOCK;
const COUNT: usize = JOBS * PIECES;
const MBPS: u32 = 5;
const BPS: u32 = MBPS * 125_000;

// Existing files must actually pass the desktop recheck before seeding.
// Every piece has a distinct payload, including across different torrents.
async fn seed(engine: &mut Engine, folder: &Path, id: usize) -> Result<([u8; 20], Vec<u8>)> {
    let name = format!("seed-{id}.bin");
    let mut data = vec![0; FILE_BYTES];
    let mut raw = format!(
        "d4:infod6:lengthi{FILE_BYTES}e4:name{}:{name}12:piece lengthi{BLOCK}e6:pieces{}:",
        name.len(),
        PIECES * 20,
    )
    .into_bytes();
    for (index, piece) in data.chunks_mut(BLOCK).enumerate() {
        piece.fill((1 + id * PIECES + index) as u8);
        let mut digest = Sha1::new();
        digest.update(piece);
        raw.extend_from_slice(&digest.finish());
    }
    raw.extend_from_slice(b"ee");
    let hash = TorrentFile::parse(&raw)?.hash;
    fs::write(folder.join(name), &data)?;
    let preview = metainfo::preview(raw, vec![], None)?;
    let plan = engine.plan(&preview, folder, vec![0], false)?;
    engine.commit(&preview, plan).await?;
    Ok((hash, data))
}

// Sample the server-side counters. Socket reads can finish in a different
// order on Windows. The sample can include an extra block after a late wakeup.
async fn observe(states: &[Arc<State>]) -> Result<()> {
    let mut ticks = interval(Duration::from_millis(5));
    let mut sampled = false;
    loop {
        ticks.tick().await;
        let mut blocks = [0; JOBS];
        for (slot, state) in blocks.iter_mut().zip(states) {
            let bytes = state.uploaded.load(Ordering::Acquire);
            ensure!(
                bytes <= FILE_BYTES as u64 && bytes.is_multiple_of(BLOCK as u64),
                "invalid payload count {bytes}"
            );
            *slot = bytes as usize / BLOCK;
        }
        let total = blocks.iter().sum::<usize>();
        if !sampled && total >= COUNT / 2 {
            println!("Shardis midpoint at {total}/{COUNT} sent blocks, per torrent {blocks:?}");
            ensure!(!blocks.contains(&0), "idle torrent at midpoint {blocks:?}");
            sampled = true;
        }
        if total == COUNT {
            return Ok(());
        }
    }
}

fn check_rate(events: &[(Instant, u32)]) -> Result<()> {
    assert_eq!(events.len(), COUNT);
    assert!(events.iter().all(|&(_, bytes)| bytes == BLOCK as u32));
    let gap = Duration::from_secs_f64(BLOCK as f64 / f64::from(BPS));
    // Reservation timestamps come from inside the budget lock. A late
    // worker is fine. No pair can reserve earlier than the shared deadline.
    for pair in events.windows(2) {
        ensure!(
            pair[1].0 >= pair[0].0 + gap,
            "early reservation at {pair:?}"
        );
    }
    let elapsed = events[COUNT - 1].0.duration_since(events[0].0);
    let minimum = gap * (COUNT - 1) as u32;
    let bps = ((COUNT - 1) * BLOCK) as f64 / elapsed.as_secs_f64();
    println!(
        "Shardis {COUNT} x {BLOCK} B, {bps:.0} B/s, cap {BPS} B/s, first to last grant {elapsed:?}, minimum {minimum:?}"
    );
    Ok(())
}

struct Ready {
    address: SocketAddr,
    hash: [u8; 20],
    data: Vec<u8>,
    state: Arc<State>,
}

async fn prepare(
    engine: &mut Engine,
    folder: &Path,
    mbps: u32,
) -> Result<(Arc<super::Limits>, Vec<Ready>)> {
    let mut settings = engine.queue.settings().clone();
    settings.max_downloads = NonZeroU32::new(JOBS as u32);
    // Both budget traces record reservations only when a rate is set.
    settings.download_kib_per_sec = NonZeroU32::new(1024);
    settings.upload = UploadLimit::Mbps(NonZeroU32::new(mbps).unwrap());
    settings.seed_after_completion = true;
    engine.apply(Input::Configure(settings)).await?;
    assert_eq!(engine.upload_limit_bps(), NonZeroU32::new(mbps * 125_000));
    let Backend::Shardis(session) = &engine.backend else {
        unreachable!()
    };
    let limits = session.limits.clone();
    limits.record_reservations();

    let mut files = Vec::new();
    for i in 0..JOBS {
        files.push(seed(engine, folder, i).await?);
    }
    let mut ticks = interval(Duration::from_millis(20));
    loop {
        ticks.tick().await;
        engine.tick().await?;
        let mut ready = 0;
        for entry in engine.queue.entries() {
            match entry.status() {
                Status::Failed(reason) => bail!("{reason}"),
                Status::Seeding => ready += 1,
                _ => {}
            }
        }
        if ready == JOBS {
            break;
        }
    }

    let mut seeds = Vec::new();
    for (entry, (hash, data)) in engine.queue.entries().iter().zip(files) {
        let run = entry.run_id().context("missing seed")?;
        let Running::Shardis(task) = &engine.active[&run].handle else {
            unreachable!()
        };
        assert_eq!(engine.pieces(run)?, [true; PIECES]);
        assert_eq!(entry.downloaded(), FILE_BYTES as u64);
        seeds.push(Ready {
            address: task.address,
            hash,
            data,
            state: task.state.clone(),
        });
    }
    Ok((limits, seeds))
}

async fn exercise(engine: &mut Engine, folder: &Path) -> Result<()> {
    let (limits, seeds) = prepare(engine, folder, MBPS).await?;
    // Complete every handshake before sending any request. Pipeline one
    // request per job per round, without waiting for individual responses.
    let mut peers = Vec::new();
    let mut states = Vec::new();
    for seed in seeds {
        peers.push((receiver(seed.address, seed.hash, 0xff).await?, seed.data));
        states.push(seed.state);
    }
    for index in 0..PIECES {
        for (peer, _) in &mut peers {
            ask(peer, index as u32, BLOCK).await?;
        }
    }

    let mut readers = JoinSet::new();
    for (mut peer, data) in peers {
        readers.spawn(async move {
            for (index, piece) in data.chunks(BLOCK).enumerate() {
                expect_piece(&mut peer, index as u32, piece).await?;
            }
            Ok::<_, anyhow::Error>(())
        });
    }
    let drain = async {
        while let Some(done) = readers.join_next().await {
            done??;
        }
        Ok::<_, anyhow::Error>(())
    };
    tokio::try_join!(drain, observe(&states))?;
    let [down, up] = limits.take_reservations();
    assert!(down.is_empty());
    check_rate(&up)?;
    engine.tick().await?;
    for (i, state) in states.iter().enumerate() {
        let entry = &engine.queue.entries()[i];
        assert_eq!(entry.status(), Status::Seeding);
        assert_eq!(state.downloaded.load(Ordering::Acquire), 0);
        let stats = engine
            .snapshot(entry.run_id().unwrap())
            .context("missing counters")?;
        assert_eq!(stats.uploaded_bytes, FILE_BYTES as u64);
        assert_available(&folder.join(format!("seed-{i}.bin")))?;
    }
    Ok(())
}

async fn run(test: impl AsyncFn(&mut Engine, &Path) -> Result<()>) -> Result<()> {
    let home = tempfile::tempdir()?;
    let folder = home.path().join("files");
    fs::create_dir(&folder)?;
    let mut engine = Engine::with_backend(
        Queue::open(home.path().join("queue.sqlite"))?,
        Backend::Shardis(super::Session::new(true)),
        home.path().join("profile/torrents"),
    )?;
    let result = timeout(Duration::from_secs(15), test(&mut engine, &folder)).await;
    timeout(Duration::from_secs(5), engine.shutdown())
        .await
        .context("shutdown stalled")??;
    result.context("sustained uploads stalled")?
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn five_sustained_uploads_share_one_budget() -> Result<()> {
    run(exercise).await
}
