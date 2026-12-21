//! Hold a single incoming connection across the download-to-seed decision.
mod changed;
mod seed_changed;
use std::{
    fs,
    io::ErrorKind,
    net::{Ipv4Addr, SocketAddr},
    time::Duration,
};

use anyhow::{Context, Result, bail, ensure};
use librqbit_sha1_wrapper::{ISha1, Sha1};
use shardis_engine::metainfo::TorrentFile;
use stratum_core::{Input, Queue, RunId, Status};
use tokio::{
    io::{AsyncReadExt, AsyncWriteExt},
    net::{TcpListener, TcpStream},
    time::{interval, timeout},
};

use crate::{
    engine::{Backend, Engine, Running},
    metainfo,
};

pub(super) const BLOCK: usize = 16_384;
pub(super) const TAIL: usize = 37;

pub(super) async fn handshake(peer: &mut TcpStream, hash: [u8; 20], id: u8) -> Result<()> {
    let mut hello = [0; 68];
    hello[..20].copy_from_slice(b"\x13BitTorrent protocol");
    hello[28..48].copy_from_slice(&hash);
    hello[48..].fill(id);
    peer.write_all(&hello).await?;
    let mut reply = [0; 68];
    peer.read_exact(&mut reply).await?;
    ensure!(reply[..20] == hello[..20] && reply[28..48] == hash);
    ensure!(reply[48..] != hello[48..]);
    Ok(())
}

pub(super) async fn frame(peer: &mut TcpStream) -> Result<Vec<u8>> {
    let len = peer.read_u32().await? as usize;
    ensure!((1..=BLOCK + 9).contains(&len));
    let mut message = vec![0; len];
    peer.read_exact(&mut message).await?;
    Ok(message)
}

pub(super) fn request(index: u32, length: usize) -> [u8; 13] {
    let mut message = [0; 13];
    message[0] = 6;
    message[1..5].copy_from_slice(&index.to_be_bytes());
    // Both pieces fit in a single request starting at offset zero.
    message[9..].copy_from_slice(&(length as u32).to_be_bytes());
    message
}

pub(super) async fn send_piece(peer: &mut TcpStream, index: u32, bytes: &[u8]) -> Result<()> {
    peer.write_u32(9 + bytes.len() as u32).await?;
    peer.write_u8(7).await?;
    peer.write_u32(index).await?;
    peer.write_u32(0).await?;
    peer.write_all(bytes).await?;
    Ok(())
}

pub(super) async fn ask(peer: &mut TcpStream, index: u32, length: usize) -> Result<()> {
    let message = request(index, length);
    peer.write_u32(message.len() as u32).await?;
    peer.write_all(&message).await?;
    Ok(())
}

pub(super) async fn expect_piece(peer: &mut TcpStream, index: u32, expected: &[u8]) -> Result<()> {
    let piece = frame(peer).await?;
    ensure!(piece.len() == expected.len() + 9);
    assert_eq!(piece[0], 7);
    assert_eq!(piece[1..5], index.to_be_bytes());
    assert_eq!(piece[5..9], [0; 4]);
    assert_eq!(&piece[9..], expected);
    Ok(())
}

pub(super) struct Fixture {
    pub(super) key: String,
    pub(super) path: std::path::PathBuf,
    pub(super) data: Vec<u8>,
    pub(super) hash: [u8; 20],
    pub(super) listener: TcpListener,
}

pub(super) async fn add_fixture(
    engine: &mut Engine,
    target: &std::path::Path,
    name: &str,
    value: u8,
) -> Result<Fixture> {
    let mut data = vec![value; BLOCK + TAIL];
    data[BLOCK..].fill(value + 1);
    let mut raw = format!(
        "d4:infod6:lengthi{}e4:name{}:{name}12:piece lengthi{BLOCK}e6:pieces40:",
        data.len(),
        name.len()
    )
    .into_bytes();
    for piece in data.chunks(BLOCK) {
        let mut sha = Sha1::new();
        sha.update(piece);
        raw.extend_from_slice(&sha.finish());
    }
    raw.extend_from_slice(b"ee");
    let hash = TorrentFile::parse(&raw)?.hash;
    let listener = TcpListener::bind((Ipv4Addr::LOCALHOST, 0)).await?;
    let preview = metainfo::preview(raw, vec![listener.local_addr()?], None)?;
    engine.add(&preview, target, vec![0]).await?;
    Ok(Fixture {
        key: preview.meta.key.clone(),
        path: target.join(name),
        data,
        hash,
        listener,
    })
}

async fn offer_both(listener: &TcpListener, hash: [u8; 20]) -> Result<TcpStream> {
    let (mut source, _) = listener.accept().await?;
    source.set_nodelay(true)?;
    handshake(&mut source, hash, 11).await?;
    assert_eq!(frame(&mut source).await?, [2]); // interested
    source
        .write_all(&[0, 0, 0, 2, 5, 0xc0, 0, 0, 0, 1, 1])
        .await?; // both pieces, unchoke

    Ok(source)
}

pub(super) async fn offer_repair(
    listener: &TcpListener,
    hash: [u8; 20],
    data: &[u8],
) -> Result<TcpStream> {
    let mut source = offer_both(listener, hash).await?;
    assert_eq!(frame(&mut source).await?, request(1, TAIL));
    send_piece(&mut source, 1, &data[BLOCK..]).await?;
    // Keep the socket alive through verification. No reliance on FIN vs reset.
    Ok(source)
}

pub(super) async fn prepare(job: &Fixture, client: SocketAddr) -> Result<(TcpStream, TcpStream)> {
    let mut source = offer_both(&job.listener, job.hash).await?;
    // Requests can be pipelined in either order. Hold the tail and wait for
    // the client's HAVE, which requires a successful disk hash check.
    let mut sent = false;
    let mut verified = false;
    let mut pending = false;
    while !verified || !pending {
        match frame(&mut source).await?.as_slice() {
            msg if !sent && msg == request(0, BLOCK) => {
                send_piece(&mut source, 0, &job.data[..BLOCK]).await?;
                sent = true;
            }
            msg if !pending && msg == request(1, TAIL) => pending = true,
            [4, 0, 0, 0, 0] if sent && !verified => verified = true,
            other => bail!("unexpected message from downloader: {other:?}"),
        }
    }

    let receiver = receiver(client, job.hash, 0x80).await?; // only piece zero
    Ok((source, receiver))
}

pub(super) async fn receiver(
    client: SocketAddr,
    hash: [u8; 20],
    bitfield: u8,
) -> Result<TcpStream> {
    let mut receiver = TcpStream::connect(client).await?;
    receiver.set_nodelay(true)?;
    handshake(&mut receiver, hash, 22).await?;
    assert_eq!(frame(&mut receiver).await?, [5, bitfield]);
    receiver.write_all(&[0, 0, 0, 1, 2]).await?;
    assert_eq!(frame(&mut receiver).await?, [1]); // unchoked
    Ok(receiver)
}

pub(super) async fn ask_tail(receiver: &mut TcpStream) -> Result<()> {
    assert_eq!(
        frame(receiver).await.context("waiting for final HAVE")?,
        [4, 0, 0, 0, 1]
    );
    ask(receiver, 1, TAIL)
        .await
        .context("requesting the tail")?;
    Ok(())
}

pub(super) async fn receive_tail(
    mut receiver: TcpStream,
    data: &[u8],
    state: &super::State,
) -> Result<()> {
    expect_piece(&mut receiver, 1, &data[BLOCK..])
        .await
        .context("receiving the entire tail on the original connection")?;
    // Once all bytes have been verified, let the client disconnect.
    // Winsock can reset a half-closed socket instead of replying with
    // FIN. Check the server's cleanup and counters independently.
    drop(receiver);
    while !state.connected().is_empty() {
        state.snapshot()?;
        tokio::time::sleep(Duration::from_millis(10)).await;
    }
    assert_eq!(state.snapshot()?.uploaded_bytes, data.len() as u64);
    Ok(())
}

async fn first_piece(job: &Fixture, client: SocketAddr) -> Result<(TcpStream, TcpStream)> {
    let (source, mut receiver) = prepare(job, client).await?;
    let data = &job.data;
    ask(&mut receiver, 0, BLOCK).await?;
    expect_piece(&mut receiver, 0, &data[..BLOCK]).await?;
    Ok((source, receiver))
}

async fn first_upload(engine: &mut Engine, run: RunId) -> Result<()> {
    let mut ticks = interval(Duration::from_millis(20));
    loop {
        ticks.tick().await;
        engine.tick().await?;
        let entry = &engine.queue.entries()[0];
        if let Status::Failed(reason) = entry.status() {
            bail!("{reason}");
        }
        assert_eq!(entry.run_id(), Some(run));
        assert_eq!(entry.status(), Status::Downloading);
        assert!(!entry.complete());
        if let Some(stats) = engine.snapshot(run) {
            ensure!(stats.uploaded_bytes <= BLOCK as u64);
            if stats.uploaded_bytes == BLOCK as u64 {
                return Ok(());
            }
        }
    }
}

async fn transfer(seed: bool) -> Result<()> {
    let home = tempfile::tempdir()?;
    let target = home.path().join("files");
    fs::create_dir(&target)?;
    let mut engine = Engine::with_backend(
        Queue::open(home.path().join("queue.sqlite"))?,
        Backend::Shardis(super::Session::new(true)),
        home.path().join("profile/torrents"),
    )?;
    let mut settings = engine.queue.settings().clone();
    settings.seed_after_completion = seed;
    engine.apply(Input::Configure(settings)).await?;
    let job = add_fixture(&mut engine, &target, "out.bin", 42).await?;
    let data = &job.data;
    let run = engine.queue.entries()[0].run_id().context("missing run")?;
    let Running::Shardis(task) = &engine.active[&run].handle else {
        unreachable!()
    };
    let address = task.address;
    let state = task.state.clone();
    // A single deadline covers accept, every frame and the queue. Dropping
    // the future closes both sockets even after a partial handshake.
    let transfer = timeout(Duration::from_secs(12), async {
        // Release the tail only after the receiving peer and the queue have
        // both observed the first upload during this download run.
        let ((mut source, mut receiver), ()) =
            tokio::try_join!(first_piece(&job, address), first_upload(&mut engine, run))
                .context("exchanging the first piece while downloading")?;
        send_piece(&mut source, 1, &data[BLOCK..])
            .await
            .context("sending the tail upstream")?;

        // No queue ticks here. The final HAVE can precede permission to
        // seed. Queue a real request on this same connection in both cases.
        ask_tail(&mut receiver).await?;
        let mut ticks = interval(Duration::from_millis(20));
        loop {
            ticks.tick().await;
            engine.tick().await?;
            let entry = &engine.queue.entries()[0];
            if let Status::Failed(reason) = entry.status() {
                bail!("{reason}");
            }
            if entry.complete() {
                assert_eq!(entry.downloaded(), data.len() as u64);
                break;
            }
            assert_eq!(entry.run_id(), Some(run));
        }
        let entry = &engine.queue.entries()[0];
        if seed {
            assert_eq!(entry.status(), Status::Seeding);
            assert_eq!(entry.run_id(), Some(run));
            assert_eq!(engine.pieces(run)?, [true, true]);
            receive_tail(receiver, data, &state).await?;
        } else {
            assert_eq!(entry.status(), Status::Stopped);
            assert_eq!(entry.run_id(), None);
            assert!(engine.active.is_empty());
            // A shutdown with an unread request can reset TCP on Windows.
            // Even a single byte of a new frame would be a failure.
            match receiver.read(&mut [0]).await {
                Ok(0) => {}
                Err(e)
                    if matches!(
                        e.kind(),
                        ErrorKind::ConnectionReset | ErrorKind::ConnectionAborted
                    ) => {}
                other => bail!("expected a closed peer without a tail: {other:?}"),
            }
            assert_eq!(state.snapshot()?.uploaded_bytes, BLOCK as u64);
        }
        Ok::<_, anyhow::Error>(())
    })
    .await;
    timeout(Duration::from_secs(5), engine.shutdown())
        .await
        .context("shutdown stalled")??;
    transfer.context("live upload stalled")?.with_context(|| {
        format!(
            "live upload (seed={seed}), server error: {:?}",
            state.snapshot().err()
        )
    })?;
    assert_eq!(fs::read(job.path)?, job.data);
    Ok(())
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn serves_verified_piece_in_the_same_download_run() -> Result<()> {
    transfer(true).await
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn stops_live_upload_on_completion_when_seeding_is_disabled() -> Result<()> {
    transfer(false).await
}
