//! Stop an upload with an outstanding socket write without disturbing the
//! other torrents. Keep the slow connection open until Stop returns.
use super::super::live_upload::{frame, handshake, request};
use super::*;
use tokio::{
    io::AsyncWriteExt,
    net::{TcpSocket, TcpStream},
    time::sleep,
};

const REQUESTS: usize = 1024;

async fn stalled_reader(seed: &Ready) -> Result<TcpStream> {
    let socket = TcpSocket::new_v4()?;
    socket.set_recv_buffer_size(4096)?;
    socket.set_send_buffer_size(64 * 1024)?;
    let mut peer = socket.connect(seed.address).await?;
    peer.set_nodelay(true)?;
    handshake(&mut peer, seed.hash, 33).await?;
    assert_eq!(frame(&mut peer).await?, [5, 0xff]);
    peer.write_all(&[0, 0, 0, 1, 2]).await?;
    assert_eq!(frame(&mut peer).await?, [1]);
    ask(&mut peer, 0, BLOCK).await?;
    expect_piece(&mut peer, 0, &seed.data[..BLOCK]).await?;

    // Repeat a single authorized request. The checked piece stays in
    // memory. The server should eventually exhaust its TCP send buffer.
    let mut pipeline = Vec::with_capacity(REQUESTS * 17);
    for _ in 0..REQUESTS {
        pipeline.extend_from_slice(&13u32.to_be_bytes());
        pipeline.extend_from_slice(&request(0, BLOCK));
    }
    peer.write_all(&pipeline).await?;
    Ok(peer)
}

async fn set_mbps(engine: &mut Engine, mbps: u32) -> Result<()> {
    let mut settings = engine.queue.settings().clone();
    settings.upload = UploadLimit::Mbps(NonZeroU32::new(mbps).unwrap());
    engine.apply(Input::Configure(settings)).await?;
    assert_eq!(engine.upload_limit_bps(), NonZeroU32::new(mbps * 125_000));
    Ok(())
}

async fn exercise_blocked(engine: &mut Engine, folder: &Path) -> Result<()> {
    let (limits, seeds) = prepare(engine, folder, 1000).await?;
    let (blocked, others) = seeds.split_first().unwrap();
    let connection = stalled_reader(blocked).await?;
    let state = &blocked.state;
    // Only this peer has requested bytes. Wait for a charged block
    // without a completed write, rather than just a gap between writes.
    let (sent, pending) = timeout(Duration::from_secs(5), async {
        loop {
            let sent = state.uploaded.load(Ordering::Acquire);
            if let Some((at, count)) = limits.last_upload_reservation()
                && at.elapsed() >= Duration::from_millis(300)
                && sent + BLOCK as u64 == (count * BLOCK) as u64
            {
                break (sent, at);
            }
            sleep(Duration::from_millis(20)).await;
        }
    })
    .await
    .context("TCP write did not stall")?;
    let [down, up] = limits.take_reservations();
    assert!(down.is_empty());
    assert!(up.iter().all(|&(_, bytes)| bytes as usize == BLOCK));
    assert_eq!(sent + BLOCK as u64, (up.len() * BLOCK) as u64);
    assert!(sent >= BLOCK as u64 && up.len() <= REQUESTS + 1);
    assert_eq!(pending, up.last().unwrap().0);
    assert_eq!(state.connected().len(), 1);
    let path = folder.join("seed-0.bin");
    assert_available(&path)?;

    // Queue the first half of each copy under a low cap. Every transfer
    // must progress before the blocked torrent receives Stop.
    set_mbps(engine, 1).await?;
    limits.record_reservations();
    let mut readers = Vec::new();
    for seed in others {
        readers.push(receiver(seed.address, seed.hash, 0xff).await?);
    }
    for i in 0..PIECES / 2 {
        for reader in &mut readers {
            ask(reader, i as u32, BLOCK).await?;
        }
    }
    for (reader, seed) in readers.iter_mut().zip(others) {
        expect_piece(reader, 0, &seed.data[..BLOCK]).await?;
    }
    assert_eq!(state.uploaded.load(Ordering::Acquire), sent);
    assert_eq!(state.connected().len(), 1);
    assert_available(&path)?;
    let key = engine.queue.entries()[0].torrent().key.clone();
    let stalled = pending.elapsed();
    ensure!(
        stalled < Duration::from_secs(6),
        "too close to socket timeout"
    );
    let start = Instant::now();
    // The socket idle timeout is ten seconds. A successful Stop must
    // interrupt the write while the peer is still refusing to read.
    timeout(Duration::from_secs(3), engine.apply(Input::Stop(key)))
        .await
        .context("Stop waited for the socket timeout")??;
    assert_available(&path)?;
    let elapsed = start.elapsed();
    assert!(elapsed < Duration::from_secs(3) && pending.elapsed() < Duration::from_secs(9));
    assert!(state.stopped() && state.connected().is_empty());
    assert_eq!(state.snapshot()?.uploaded_bytes, sent);
    assert_eq!(engine.queue.entries()[0].status(), Status::Stopped);
    assert_eq!(fs::read(&path)?, blocked.data);
    drop(connection);

    let change = Instant::now();
    set_mbps(engine, 10).await?;
    let applied = Instant::now();
    // Require every original connection to handle new requests after Stop.
    for i in PIECES / 2..PIECES {
        for reader in &mut readers {
            ask(reader, i as u32, BLOCK).await?;
        }
    }
    for (reader, seed) in readers.iter_mut().zip(others) {
        for (index, piece) in seed.data.as_chunks::<BLOCK>().0.iter().enumerate().skip(1) {
            expect_piece(reader, index as u32, piece).await?;
        }
    }
    // A completed socket read can precede the server-side Sent callback.
    while others
        .iter()
        .any(|s| s.state.uploaded.load(Ordering::Acquire) < FILE_BYTES as u64)
    {
        sleep(Duration::from_millis(5)).await;
    }
    engine.tick().await?;
    let [down, up] = limits.take_reservations();
    assert!(down.is_empty());
    assert_eq!(up.len(), others.len() * PIECES);
    assert!(up.iter().all(|&(_, bytes)| bytes as usize == BLOCK));
    // The actual rate change occurs inside Configure. Assume the earliest
    // possible increase to bound every gap, including a transition in flight.
    assert!(up[others.len() - 1].0 <= change && up.last().unwrap().0 > applied);
    for pair in up.windows(2) {
        let span = pair[1].0 - pair[0].0;
        let slow = change.saturating_duration_since(pair[0].0).min(span);
        let paid = slow.as_nanos() * 125_000 + (span - slow).as_nanos() * 1_250_000;
        assert!(paid >= BLOCK as u128 * 1_000_000_000);
    }
    for (index, seed) in others.iter().enumerate() {
        assert_eq!(seed.state.snapshot()?.uploaded_bytes, FILE_BYTES as u64);
        assert_eq!(engine.queue.entries()[index + 1].status(), Status::Seeding);
        assert_available(&folder.join(format!("seed-{}.bin", index + 1)))?;
    }
    assert_eq!(state.snapshot()?.uploaded_bytes, sent);
    println!(
        "TCP pending={stalled:?} stop_and_file_access={elapsed:?} sent_before_stop={sent} other_copies={} blocks={}",
        others.len(),
        up.len()
    );
    Ok(())
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn stop_with_a_pending_write_preserves_four_other_uploads() -> Result<()> {
    run(exercise_blocked).await
}
