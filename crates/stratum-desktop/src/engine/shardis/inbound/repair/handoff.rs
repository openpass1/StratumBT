//! Change the selected backend during a partial, scoped download. Each
//! receiver must verify scratch storage before making its own requests.
mod checkpoint;
mod unclean;

use super::*;
use crate::engine::{Phase, tests::local};
use std::io::ErrorKind;
use stratum_core::EngineKind;
use tokio::io::AsyncReadExt;

async fn receiver(home: &Path, queue: Queue) -> Result<Engine> {
    let backend = match queue.settings().engine {
        EngineKind::Rqbit => Backend::Rqbit(local(home).await?),
        kind => Backend::open(kind, home, true).await?,
    };
    Engine::with_backend(queue, backend, home.join("profile/torrents"))
}

async fn wait_live(engine: &mut Engine, expected: u64) -> Result<()> {
    let mut ticks = interval(Duration::from_millis(20));
    loop {
        ticks.tick().await;
        engine.tick().await?;
        let entry = &engine.queue.entries()[0];
        if let Status::Failed(reason) = entry.status() {
            bail!("scoped download failed: {reason}");
        }
        assert_eq!(entry.repair_file(), Some(1));
        assert_eq!(entry.downloaded(), OTHER as u64);
        assert!(!entry.complete());
        if entry
            .run_id()
            .and_then(|r| engine.snapshot(r))
            .is_some_and(|s| s.phase == Phase::Live && s.file_progress.get(1) == Some(&expected))
            && entry.repair_downloaded() == Some(expected)
        {
            return Ok(());
        }
    }
}

// The three clients send different control messages before their requests.
// Advertise first, then require exactly the missing full blocks in any order.
async fn supply(job: &Job, bits: [u8; PIECES / 8], expected: &[u32]) -> Result<TcpStream> {
    let (mut peer, _) = job.listener.accept().await?;
    peer.set_nodelay(true)?;
    handshake(&mut peer, job.hash, 37).await?;
    peer.write_u32(1 + bits.len() as u32).await?;
    peer.write_u8(5).await?;
    peer.write_all(&bits).await?;
    peer.write_all(&[0, 0, 0, 1, 1]).await?;
    let mut missing = expected.to_vec();
    while !missing.is_empty() {
        let message = frame(&mut peer).await?;
        if matches!(message[0], 0..=5) {
            continue;
        }
        ensure!(message.len() == 13 && message[0] == 6, "expected a request");
        let index = u32::from_be_bytes(message[1..5].try_into()?);
        assert_eq!(message, request(index, BLOCK));
        let pos = missing
            .iter()
            .position(|i| *i == index)
            .with_context(|| format!("unexpected piece {index}, remaining {missing:?}"))?;
        missing.swap_remove(pos);
        let pos = index as usize * BLOCK;
        send_piece(&mut peer, index, &job.data[pos..pos + BLOCK]).await?;
    }
    Ok(peer)
}

// Continue reading while the client verifies the last piece and closes
// the connection. Windows may reset the socket instead of delivering EOF.
async fn no_extra_requests(peer: TcpStream) -> Result<()> {
    let mut tail = Vec::new();
    let mut reader = peer.take((BLOCK + 1) as u64);
    match reader.read_to_end(&mut tail).await {
        Ok(_) => {}
        Err(e)
            if matches!(
                e.kind(),
                ErrorKind::ConnectionReset | ErrorKind::ConnectionAborted
            ) => {}
        Err(e) => return Err(e.into()),
    }
    ensure!(tail.len() <= BLOCK, "excessive trailing data");
    check_frames(&tail)
}

fn check_frames(mut tail: &[u8]) -> Result<()> {
    while let Some((length, body)) = tail.split_first_chunk::<4>() {
        let len = u32::from_be_bytes(*length) as usize;
        ensure!(len <= BLOCK + 9, "invalid trailing frame");
        // A reset can truncate even the last control message. Reject a
        // request as soon as its ID is visible, including a partial one.
        if len > 0 {
            ensure!(body.first() != Some(&6), "unexpected trailing request");
        }
        let Some(next) = body.get(len..) else { break };
        tail = next;
    }
    Ok(())
}

#[test]
fn trailing_control_frames_allow_resets_but_never_a_request_id() -> Result<()> {
    let mut wire = vec![0, 0, 0, 0, 0, 0, 0, 5, 4, 0, 0, 0, 6];
    wire.extend_from_slice(&13u32.to_be_bytes());
    let end = wire.len();
    wire.extend_from_slice(&request(1, BLOCK));
    for n in 0..=wire.len() {
        assert_eq!(check_frames(&wire[..n]).is_ok(), n <= end);
    }
    Ok(())
}

fn check_disk(job: &Job, scratch: &Path, finished: bool) -> Result<()> {
    let root = job.path.parent().unwrap();
    assert_available(&job.path)?;
    assert_available(scratch)?;
    assert_eq!(fs::read(scratch)?, &job.data[..SKIP]);
    let file = fs::read(&job.path)?;
    if finished {
        ensure!(file == job.data[SKIP..4 * BLOCK]);
    } else {
        // Some engines preallocate the remainder before the first block.
        ensure!(file.starts_with(&job.data[SKIP..2 * BLOCK]));
    }
    assert_eq!(fs::read(root.join("a.bin"))?, b"leave alone");
    ensure!(fs::read(root.join("c.bin"))? == job.data[4 * BLOCK..6 * BLOCK]);
    assert!(!root.join("d.bin").try_exists()?);
    Ok(())
}

async fn switch(home: &Path, from: EngineKind, to: EngineKind, damage: bool) -> Result<()> {
    let db = home.join("queue.sqlite");
    let mut queue = Queue::open(&db)?;
    let mut settings = queue.settings().clone();
    settings.engine = from;
    queue.apply(0, Input::Configure(settings))?;
    let mut engine = receiver(home, queue).await?;
    let job = prepare(&mut engine, home).await?;
    let entry = &engine.queue.entries()[0];
    let key = entry.torrent().key.clone();
    engine.repair(key.clone(), Some(1)).await?;
    wait_live(&mut engine, 0).await?;
    let mut bits = [0; PIECES / 8];
    bits[0] = 0xc0;
    let peer = supply(&job, bits, &[0, 1]).await?;
    let stop = async move {
        wait_live(&mut engine, PARTIAL).await?;
        let mut settings = engine.queue.settings().clone();
        settings.engine = to;
        engine.apply(Input::Configure(settings)).await?;
        assert_eq!(engine.running_engine(), from);
        engine.shutdown().await
    };
    tokio::try_join!(no_extra_requests(peer), stop)?;
    resume_and_check(home, job, Queue::open(&db)?, (from, to), damage, PARTIAL).await
}

async fn resume_and_check(
    home: &Path,
    job: Job,
    queue: Queue,
    (from, to): (EngineKind, EngineKind),
    damage: bool,
    saved: u64,
) -> Result<()> {
    assert_eq!(queue.settings().engine, to);
    assert_eq!(queue.entries().len(), 1);
    let entry = &queue.entries()[0];
    let key = entry.torrent().key.clone();
    let scratch = Path::new(&entry.torrent().source)
        .with_extension("parts")
        .join("0");
    check_disk(&job, &scratch, false)?;
    if damage {
        let mut bytes = fs::read(&scratch)?;
        bytes[0] ^= 1;
        fs::write(&scratch, bytes)?;
    }
    assert_eq!(entry.status(), Status::Queued);
    assert!(!entry.complete());
    assert_eq!(entry.torrent().files, [1, 2]);
    assert_eq!(entry.repair_file(), Some(1));
    assert_eq!(entry.repair_downloaded(), Some(saved));
    assert_eq!(entry.downloaded(), OTHER as u64);
    let mut engine = receiver(home, queue).await?;
    assert_eq!(engine.running_engine(), to);
    engine
        .peers
        .insert(key.clone(), vec![job.listener.local_addr()?]);
    let (after_scan, requested): (u64, &[u32]) = if damage {
        (BLOCK as u64, &[0, 2, 3])
    } else {
        (PARTIAL, &[2, 3])
    };
    wait_live(&mut engine, after_scan).await?;
    let repair_run = engine.queue.entries()[0].run_id().unwrap();
    let source = supply(&job, [0xff; PIECES / 8], requested).await?;
    engine.peers.remove(&key);
    let finish = async move {
        let mut ticks = interval(Duration::from_millis(20));
        loop {
            ticks.tick().await;
            engine.tick().await?;
            let entry = &engine.queue.entries()[0];
            if let Status::Failed(reason) = entry.status() {
                bail!("repair failed: {reason}");
            }
            if entry.status() == Status::Seeding {
                assert!(entry.complete());
                assert!(entry.repair_file().is_none());
                assert!(entry.repair_downloaded().is_none());
                assert_eq!(entry.downloaded(), (TARGET + OTHER) as u64);
                assert!(engine.audit(&key).is_some_and(|a| a.problem().is_none()));
                let seed = entry.run_id().unwrap();
                assert_ne!(seed, repair_run);
                if engine
                    .snapshot(seed)
                    .is_some_and(|s| s.phase == Phase::Live && s.finished)
                {
                    break;
                }
            } else {
                assert!(!entry.complete());
            }
        }
        engine.shutdown().await
    };
    tokio::try_join!(no_extra_requests(source), finish)?;
    let queue = Queue::open(home.join("queue.sqlite"))?;
    let restored = &queue.entries()[0];
    assert!(restored.complete());
    assert_eq!(restored.torrent().files, [1, 2]);
    assert_eq!(restored.downloaded(), (TARGET + OTHER) as u64);
    assert!(restored.repair_downloaded().is_none() && restored.repair_file().is_none());
    check_disk(&job, &scratch, true)?;
    println!(
        "scoped {from:?} -> {to:?} damage={damage} verified={after_scan} requested={requested:?}"
    );
    Ok(())
}

#[tokio::test(flavor = "multi_thread", worker_threads = 3)]
#[ignore = "sequential handoff matrix with all three local clients"]
async fn repair_survives_engine_switch() -> Result<()> {
    let engines = [
        EngineKind::Shardis,
        EngineKind::Rqbit,
        EngineKind::Libtorrent,
    ];
    for from in engines {
        for to in engines.into_iter().filter(|kind| *kind != from) {
            for damage in [false, true] {
                let home = tempfile::tempdir()?;
                timeout(
                    Duration::from_secs(25),
                    switch(home.path(), from, to, damage),
                )
                .await
                .with_context(|| format!("timed out {from:?} -> {to:?} damage={damage}"))?
                .with_context(|| format!("switch {from:?} -> {to:?} damage={damage}"))?;
            }
        }
    }
    Ok(())
}
