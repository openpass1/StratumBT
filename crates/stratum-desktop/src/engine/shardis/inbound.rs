//! Optional inbound pacing measurement. All loopback seeds answer immediately.
mod slow;
use std::{
    fs,
    net::Ipv4Addr,
    num::NonZeroU32,
    path::{Path, PathBuf},
    sync::Arc,
    time::{Duration, Instant},
};

use anyhow::{Context, Result, bail, ensure};
use librqbit_sha1_wrapper::{ISha1, Sha1};
use shardis_engine::metainfo::TorrentFile;
use stratum_core::{Input, Queue, Status};
use tokio::{
    io::AsyncWriteExt,
    net::{TcpListener, TcpStream},
    sync::Barrier,
    task::JoinSet,
    time::{interval, timeout},
};

use super::live_upload::{BLOCK, frame, handshake, request, send_piece};
use crate::{
    engine::{Backend, Engine},
    metainfo,
};

const PIECES: usize = 128;
const SIZE: usize = BLOCK * PIECES;

struct Job {
    id: usize,
    hash: [u8; 20],
    path: PathBuf,
    data: Vec<u8>,
    listener: TcpListener,
}

async fn add(engine: &mut Engine, folder: &Path, id: usize) -> Result<Job> {
    let name = format!("inbound-{id}.bin");
    let mut raw = format!(
        "d4:infod6:lengthi{SIZE}e4:name{}:{name}12:piece lengthi{BLOCK}e6:pieces{}:",
        name.len(),
        PIECES * 20,
    )
    .into_bytes();
    let mut data = vec![id as u8 + 1; SIZE];
    for (index, piece) in data.chunks_mut(BLOCK).enumerate() {
        piece[0] = index as u8;
        let mut digest = Sha1::new();
        digest.update(piece);
        raw.extend_from_slice(&digest.finish());
    }
    raw.extend_from_slice(b"ee");
    let hash = TorrentFile::parse(&raw)?.hash;
    let listener = TcpListener::bind((Ipv4Addr::LOCALHOST, 0)).await?;
    let preview = metainfo::preview(raw, vec![listener.local_addr()?], None)?;
    engine.add(&preview, folder, vec![0]).await?;
    Ok(Job {
        id,
        hash,
        path: folder.join(name),
        data,
        listener,
    })
}

struct Served {
    id: usize,
    path: PathBuf,
    data: Vec<u8>,
    unchoked: Instant,
    requests: Vec<Instant>,
    // Keep the connection alive through the downloader's last disk check.
    _socket: TcpStream,
}

async fn offer(job: &Job) -> Result<TcpStream> {
    let (mut peer, _) = job.listener.accept().await?;
    peer.set_nodelay(true)?;
    handshake(&mut peer, job.hash, 11 + job.id as u8).await?;
    assert_eq!(frame(&mut peer).await?, [2]);
    peer.write_u32(1 + PIECES as u32 / 8).await?;
    peer.write_u8(5).await?;
    peer.write_all(&[0xff; PIECES / 8]).await?;
    Ok(peer)
}

async fn serve(job: Job, ready: Arc<Barrier>) -> Result<Served> {
    let mut peer = offer(&job).await?;
    drop(job.listener);
    let mut sent = [false; PIECES];
    let mut requests = Vec::with_capacity(PIECES);
    ready.wait().await;
    let unchoked = Instant::now();
    peer.write_all(&[0, 0, 0, 1, 1]).await?;
    while requests.len() < PIECES {
        let message = frame(&mut peer).await?;
        if matches!(message.as_slice(), [4, _, _, _, _]) {
            continue;
        }
        requests.push(Instant::now());
        ensure!(message.len() == 13 && message[0] == 6, "expected REQUEST");
        let index = u32::from_be_bytes(message[1..5].try_into()?);
        assert_eq!(message, request(index, BLOCK));
        let i = index as usize;
        ensure!(i < PIECES && !sent[i], "duplicate or invalid piece");
        sent[i] = true;
        send_piece(&mut peer, index, &job.data[i * BLOCK..(i + 1) * BLOCK]).await?;
    }
    Ok(Served {
        id: job.id,
        path: job.path,
        data: job.data,
        unchoked,
        requests,
        _socket: peer,
    })
}

fn summary(times: &[Instant]) -> String {
    let mut gaps: Vec<_> = times.windows(2).map(|p| p[1] - p[0]).collect();
    gaps.sort_unstable();
    let elapsed = times[times.len() - 1] - times[0];
    let kib = (gaps.len() * BLOCK) as f64 / 1024.0 / elapsed.as_secs_f64();
    let median = gaps[gaps.len() / 2];
    let p95 = gaps[(95 * gaps.len()).div_ceil(100) - 1];
    format!("span={elapsed:?} rate={kib:.1} KiB/s median={median:?} p95={p95:?}")
}

fn measure(kib: u32, grants: &[(Instant, u32)], done: &[Served]) -> Result<()> {
    let n = done.len();
    assert_eq!(grants.len(), n * PIECES);
    let mut wire = Vec::with_capacity(grants.len());
    let mut longest = vec![Duration::ZERO; n];
    for peer in done {
        // Include the first wait after UNCHOKE, exclude time after completion.
        let mut previous = peer.unchoked;
        for &at in &peer.requests {
            longest[peer.id] = longest[peer.id].max(at - previous);
            previous = at;
            wire.push((at, peer.id));
        }
    }
    wire.sort_unstable();
    let mut first = vec![0usize; n];
    for &(_, id) in wire.iter().take(100) {
        first[id] += 1;
    }
    let issued: Vec<_> = grants.iter().map(|&(t, _)| t).collect();
    let observed: Vec<_> = wire.iter().map(|&(t, _)| t).collect();
    println!(
        "jobs={n} cap={kib} KiB/s blocks={} grants {} requests {} first100={first:?} max_wait={longest:?}",
        wire.len(),
        summary(&issued),
        summary(&observed)
    );
    // Only the grant trace is serialized under the shared limiter. Socket
    // timestamps can be closer together or arrive in a different order.
    let gap = Duration::from_secs_f64(BLOCK as f64 / (f64::from(kib) * 1024.0));
    assert!(grants.iter().all(|&(_, len)| len == BLOCK as u32));
    for pair in issued.windows(2) {
        ensure!(pair[1] >= pair[0] + gap, "shared download limit exceeded");
    }
    Ok(())
}

async fn exercise(engine: &mut Engine, folder: &Path, jobs: usize, kib: u32) -> Result<()> {
    let mut settings = engine.queue.settings().clone();
    settings.max_downloads = NonZeroU32::new(jobs as u32);
    settings.download_kib_per_sec = NonZeroU32::new(kib);
    settings.seed_after_completion = true;
    engine.apply(Input::Configure(settings)).await?;
    let Backend::Shardis(session) = &engine.backend else {
        unreachable!()
    };
    let limits = session.limits.clone();
    limits.record_reservations();
    let ready = Arc::new(Barrier::new(jobs));
    let mut seeds = JoinSet::new();
    for id in 0..jobs {
        let job = add(engine, folder, id).await?;
        seeds.spawn(serve(job, ready.clone()));
    }
    let mut ticks = interval(Duration::from_millis(20));
    let mut done = Vec::with_capacity(jobs);
    loop {
        tokio::select! {
            Some(result) = seeds.join_next(), if !seeds.is_empty() => done.push(result??),
            _ = ticks.tick() => {
                engine.tick().await?;
                let mut complete = 0;
                for entry in engine.queue.entries() {
                    match entry.status() {
                        Status::Failed(_) => bail!("inbound transfer failed"),
                        Status::Seeding => {
                            assert_eq!(entry.downloaded(), SIZE as u64);
                            complete += 1;
                        }
                        _ => {}
                    }
                }
                if complete == jobs && done.len() == jobs {
                    break;
                }
            }
        }
    }
    let [down, up] = limits.take_reservations();
    assert!(up.is_empty());
    measure(kib, &down, &done)?;
    for job in done {
        ensure!(
            fs::read(job.path)? == job.data,
            "payload mismatch for job {}",
            job.id
        );
    }
    Ok(())
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
#[ignore = "local timing experiment with immediate loopback responses"]
async fn measure_inbound_pacing() -> Result<()> {
    for (jobs, kib) in [(1, 2048), (1, 8192), (5, 2048), (5, 8192)] {
        let home = tempfile::tempdir()?;
        let folder = home.path().join("files");
        fs::create_dir(&folder)?;
        let mut engine = Engine::with_backend(
            Queue::open(home.path().join("queue.sqlite"))?,
            Backend::Shardis(super::Session::new(true)),
            home.path().join("profile/torrents"),
        )?;
        let result = timeout(
            Duration::from_secs(30),
            exercise(&mut engine, &folder, jobs, kib),
        )
        .await;
        timeout(Duration::from_secs(5), engine.shutdown())
            .await
            .context("shutdown stalled")??;
        result.with_context(|| format!("timed out for jobs={jobs} cap={kib}"))??;
    }
    Ok(())
}
