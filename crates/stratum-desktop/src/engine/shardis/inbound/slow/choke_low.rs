//! A peer that immediately revokes every request delivers no useful data.
use super::*;
use std::sync::atomic::AtomicUsize;

async fn refuse_every_request(mut socket: TcpStream, refused: &AtomicUsize) -> Result<()> {
    let mut requests = Vec::new();
    socket.write_all(&[0, 0, 0, 1, 1]).await?;
    loop {
        next_request(&mut socket, &mut requests).await?;
        // CHOKE cancels the outstanding block. Immediately allow the next
        // request, so the coordinator waits on the rate limit again.
        socket.write_all(&[0, 0, 0, 1, 0, 0, 0, 0, 1, 1]).await?;
        refused.store(requests.len(), Ordering::Relaxed);
    }
}

async fn churning(engine: &mut Engine, folder: &Path) -> Result<()> {
    let mut settings = engine.queue.settings().clone();
    settings.max_downloads = NonZeroU32::new(1);
    settings.smart_queue = true;
    settings.download_kib_per_sec = NonZeroU32::new(SLOW);
    engine.apply(Input::Configure(settings.clone())).await?;
    let first = add(engine, folder, 0).await?;
    let _second = add(engine, folder, 1).await?;
    let run = engine.queue.entries()[0]
        .run_id()
        .context("first job missing")?;
    assert_eq!(engine.queue.entries()[1].status(), Status::Queued);
    let mut ticks = interval(Duration::from_millis(25));
    let handshake = offer(&first);
    tokio::pin!(handshake);
    let socket = loop {
        tokio::select! {
            result = &mut handshake => break result?,
            _ = ticks.tick() => engine.tick().await?,
        }
    };

    // Keep a single reader alive across ticks, including partial TCP frames.
    let refused = AtomicUsize::new(0);
    let peer = refuse_every_request(socket, &refused);
    tokio::pin!(peer);
    let mut armed = false;
    timeout(Duration::from_secs(9), async {
        loop {
            tokio::select! {
                result = &mut peer => return result.context("peer left before slot rotation"),
                _ = ticks.tick() => {}
            }
            // At 16 KiB/s two complete REQUESTs prove that a second grant
            // was issued after the first CHOKE, independently of startup.
            if !armed && refused.load(Ordering::Relaxed) >= 2 {
                settings.idle_secs = NonZeroU32::new(3).unwrap();
                engine.apply(Input::Configure(settings.clone())).await?;
                armed = true;
            }
            engine.tick().await?;
            let entries = engine.queue.entries();
            assert_eq!(entries[0].downloaded(), 0);
            if entries[0].status() == Status::Downloading {
                assert_eq!(entries[0].run_id(), Some(run));
                assert_eq!(state(engine, run).downloaded.load(Ordering::Acquire), 0);
                continue;
            }
            ensure!(armed, "slot rotated before repeated CHOKE");
            assert!(matches!(entries[0].status(), Status::RetryAt(_)));
            assert_eq!(entries[1].status(), Status::Downloading);
            return Ok(());
        }
    })
    .await
    .with_context(|| {
        format!(
            "zero-byte peer kept the only slot after {} immediate CHOKE replies",
            refused.load(Ordering::Relaxed)
        )
    })?
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn repeated_choke_without_data_cannot_keep_a_rate_limited_slot() -> Result<()> {
    run(churning).await
}
