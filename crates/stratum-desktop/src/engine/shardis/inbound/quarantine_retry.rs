//! Automatic queue rotation must not reset the bad-source timer for A.
use super::super::State;
use super::*;
use crate::engine::{Running, now, tests::assert_available};
use shardis_engine::network::Monitor;
use std::sync::atomic::Ordering;
use stratum_core::RunId;

const IDLE: u32 = 30;
const RETRY: u32 = 1;

async fn started(engine: &mut Engine, run: RunId) -> Result<Arc<State>> {
    let mut ticks = interval(Duration::from_millis(10));
    loop {
        ticks.tick().await;
        engine.tick().await?;
        let active = engine.active.get(&run).context("lost download slot")?;
        let Running::Shardis(task) = &active.handle else {
            unreachable!()
        };
        if task.state.started.load(Ordering::Acquire) {
            return Ok(task.state.clone());
        }
    }
}

// Only advance the scheduler's idle clock. Peers, quarantine, storage,
// stop acknowledgements and starts all use the real engine.
async fn rotate(engine: &mut Engine, at: u64) -> Result<RunId> {
    let effects = engine.queue.apply(at, Input::Tick)?;
    engine.effects(effects).await?;
    engine.drain().await?;
    let entries = engine.queue.entries();
    assert_eq!(entries[0].status(), Status::RetryAt(at + u64::from(RETRY)));
    assert_eq!(entries[0].downloaded(), 0);
    assert_eq!(entries[1].status(), Status::Downloading);
    assert_eq!(engine.active.len(), 1);
    entries[1].run_id().context("missing replacement run")
}

async fn request_first(job: &Job) -> Result<TcpStream> {
    let mut map = [0; PIECES / 8];
    map[0] = 0x80;
    let mut peer = offer_map(job, &map).await?;
    peer.write_all(&[0, 0, 0, 1, 1]).await?;
    assert_eq!(next_request(&mut peer, &mut Vec::new()).await?, 0);
    Ok(peer)
}

async fn rotate_twice(engine: &mut Engine, home: &Path) -> Result<()> {
    let mut settings = engine.queue.settings().clone();
    settings.max_downloads = NonZeroU32::new(1);
    settings.smart_queue = true;
    settings.idle_secs = NonZeroU32::new(IDLE).unwrap();
    settings.retry_secs = NonZeroU32::new(RETRY).unwrap();
    engine.apply(Input::Configure(settings)).await?;
    let mut a = add(engine, home, 0).await?;
    let b = add(engine, home, 1).await?;
    let key = engine.queue.entries()[0].torrent().key.clone();
    let first = engine.queue.entries()[0].run_id().context("A missing")?;
    assert_eq!(engine.queue.entries()[1].status(), Status::Queued);
    let original = started(engine, first).await?;
    let bad = a.listener.local_addr()?;
    let mut source = request_first(&a).await?;
    let mut corrupt = a.data[..BLOCK].to_vec();
    corrupt[0] ^= 1;
    send_piece(&mut source, 0, &corrupt).await?;
    let mut ticks = interval(Duration::from_millis(10));
    while original.allows_candidate(bad) {
        ticks.tick().await;
        original.snapshot()?;
    }
    engine.tick().await?; // consume the single received-block activity
    assert_eq!(original.snapshot()?.sources.unwrap().quarantined, 1);
    assert_eq!(engine.queue.entries()[0].downloaded(), 0);
    drop(source);
    let expires = original.quarantine()[&bad];
    drop(original);

    // A yields to B. B accepts the request but never sends its payload.
    // The next idle decision releases A's retry and rotates B out too.
    let at = now() + u64::from(IDLE);
    let second = rotate(engine, at).await?;
    assert_available(&a.path)?;
    assert!(started(engine, second).await?.allows_candidate(bad));
    let _silent = request_first(&b).await?;
    engine.tick().await?;
    let restarted = rotate(engine, at + u64::from(IDLE)).await?;
    assert_ne!(first, restarted);
    assert_eq!(engine.queue.entries()[1].torrent().key, key);
    assert_available(&b.path)?;
    let current = started(engine, restarted).await?;

    // Rediscover the bad address alongside a genuinely fresh source.
    let old = a.listener;
    a.listener = TcpListener::bind((Ipv4Addr::LOCALHOST, 0)).await?;
    current.extend(&[bad, a.listener.local_addr()?]);
    assert!(
        !current.allows_candidate(bad),
        "rotation cleared quarantine"
    );
    assert_eq!(current.snapshot()?.sources.unwrap().quarantined, 1);
    assert_eq!(current.quarantine()[&bad], expires);
    tokio::select! {
        _ = old.accept() => bail!("reconnected to a quarantined source"),
        result = async {
            let mut healthy = request_first(&a).await?;
            send_piece(&mut healthy, 0, &a.data[..BLOCK]).await?;
            while engine.queue.entries()[1].downloaded() == 0 {
                ticks.tick().await;
                engine.tick().await?;
                current.snapshot()?;
            }
            assert_eq!(engine.queue.entries()[1].downloaded(), BLOCK as u64);
            assert_eq!(engine.queue.entries()[1].run_id(), Some(restarted));
            Ok::<_, anyhow::Error>(())
        } => result,
    }?;

    // A manual stop keeps the same expiry. Forgetting A discards the
    // in-memory record along with its other source data.
    engine.apply(Input::Stop(key.clone())).await?;
    let Backend::Shardis(session) = &engine.backend else {
        unreachable!()
    };
    assert_eq!(session.quarantines[&key][&bad], expires);
    engine.remove(key.clone(), false).await?;
    let Backend::Shardis(session) = &engine.backend else {
        unreachable!()
    };
    assert!(!session.quarantines.contains_key(&key));
    assert!(a.path.exists());
    Ok(())
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn short_smart_queue_retry_preserves_corrupt_peer_quarantine() -> Result<()> {
    let home = tempfile::tempdir()?;
    let mut engine = Engine::with_backend(
        Queue::open(home.path().join("queue.sqlite"))?,
        Backend::Shardis(super::super::Session::new(true)),
        home.path().join("profile/torrents"),
    )?;
    let result = timeout(
        Duration::from_secs(12),
        rotate_twice(&mut engine, home.path()),
    )
    .await;
    engine.shutdown().await?;
    result.context("automatic rotation stalled")?
}

#[test]
fn stopped_torrents_drop_expired_addresses_even_without_a_restart() {
    let mut session = super::super::Session::new(true);
    let now = Instant::now();
    let later = now + Duration::from_secs(60);
    let old = std::net::SocketAddr::from((Ipv4Addr::LOCALHOST, 1));
    let live = std::net::SocketAddr::from((Ipv4Addr::LOCALHOST, 2));
    session.quarantines.insert("a".into(), [(old, now)].into());
    session
        .quarantines
        .insert("b".into(), [(old, now), (live, later)].into());
    session.expire_quarantines(now);
    assert_eq!(session.quarantines.len(), 1);
    assert_eq!(session.quarantines["b"], [(live, later)].into());
    session.expire_quarantines(later);
    assert!(session.quarantines.is_empty());
}
