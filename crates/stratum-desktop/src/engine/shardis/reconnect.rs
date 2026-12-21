//! A real queue run must retain a written block across a dropped connection.
use std::{
    fs,
    io::{self, Write},
    net::{Ipv4Addr, TcpListener},
    thread,
    time::{Duration, Instant},
};

use anyhow::{Result, bail, ensure};
use librqbit_sha1_wrapper::{ISha1, Sha1};
use shardis_engine::metainfo::TorrentFile;
use stratum_core::{Queue, Status};

use crate::{
    engine::{Backend, Engine},
    metainfo,
};

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn same_queue_slot_and_partial_piece_survive_loss_of_every_peer() -> Result<()> {
    let home = tempfile::tempdir()?;
    let target = home.path().join("files");
    fs::create_dir(&target)?;
    let mut engine = Engine::with_backend(
        Queue::open(home.path().join("queue.sqlite"))?,
        Backend::Shardis(super::Session::new(true)),
        home.path().join("profile/torrents"),
    )?;
    let mut data = vec![43u8; 32768];
    data[..16384].fill(42);
    let mut raw =
        b"d4:infod6:lengthi32768e4:name7:out.bin12:piece lengthi32768e6:pieces20:".to_vec();
    let mut hash = Sha1::new();
    hash.update(&data);
    raw.extend_from_slice(&hash.finish());
    raw.extend_from_slice(b"ee");

    let listener = TcpListener::bind((Ipv4Addr::LOCALHOST, 0))?;
    let address = listener.local_addr()?;
    let mut source = tempfile::tempfile()?;
    source.write_all(&data)?;
    let torrent = TorrentFile::parse(&raw)?;
    let seed = tokio::task::spawn_blocking(move || -> io::Result<u64> {
        listener.set_nonblocking(true)?;
        let deadline = Instant::now() + Duration::from_secs(10);
        let accept = || loop {
            match listener.accept() {
                Ok((stream, _)) => {
                    stream.set_nonblocking(false)?;
                    break Ok(stream);
                }
                Err(e) if e.kind() == io::ErrorKind::WouldBlock && Instant::now() < deadline => {
                    thread::sleep(Duration::from_millis(10))
                }
                Err(e) => break Err(e),
            }
        };
        let verified = torrent.info.torrent()?.verify(&mut source)?;
        let mut sent = false;
        let error = verified
            .serve_one_paced(accept()?, |_| {
                if sent {
                    return Err(io::ErrorKind::ConnectionAborted.into());
                }
                sent = true;
                Ok(())
            })
            .unwrap_err();
        assert_eq!(error.kind(), io::ErrorKind::ConnectionAborted);
        verified.serve_one(accept()?)
    });

    let preview = metainfo::preview(raw, vec![address], None)?;
    engine.add(&preview, &target, vec![0]).await?;
    let run = engine.queue.entries()[0].run_id();
    let deadline = Instant::now() + Duration::from_secs(12);
    loop {
        engine.tick().await?;
        let entry = &engine.queue.entries()[0];
        if let Status::Failed(reason) = entry.status() {
            bail!("{reason}");
        }
        assert_eq!(entry.run_id(), run);
        if entry.status() == Status::Seeding {
            break;
        }
        ensure!(Instant::now() < deadline, "no replacement connection");
        tokio::time::sleep(Duration::from_millis(25)).await;
    }
    let snapshot = engine.snapshot(run.unwrap()).unwrap();
    let sources = snapshot.sources.unwrap();
    assert_eq!(snapshot.discovered, 1);
    assert_eq!(snapshot.totals.seeds, None);
    assert_eq!(
        (sources.groups, sources.retry_in, sources.connecting),
        (2, None, 0)
    );
    assert_eq!(seed.await??, 16384);
    assert_eq!(fs::read(target.join("out.bin"))?, data);
    engine.shutdown().await
}
