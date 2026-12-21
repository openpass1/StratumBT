//! Releasing a finished file must not authorize seeding it after a change.
//! Hold the same source connection open, bypassing reconnect validation.
use super::*;
use crate::engine::tests::assert_available;
use std::{path::Path, sync::atomic::Ordering};

#[derive(Debug, Clone, Copy)]
enum Change {
    None,
    Truncate,
    Replace,
    StopBeforeTick,
    ExitBeforeTick,
}

fn open(home: &Path) -> Result<Engine> {
    Engine::with_backend(
        Queue::open(home.join("queue.sqlite"))?,
        Backend::Shardis(super::super::Session::new(true)),
        home.join("profile/torrents"),
    )
}

async fn add_pair(engine: &mut Engine, home: &Path, files: Vec<u32>) -> Result<Fixture> {
    let mut data = vec![42; BLOCK + TAIL];
    data[BLOCK..].fill(43);
    let mut raw = format!(
        "d4:infod5:filesld6:lengthi{BLOCK}e4:pathl5:a.bineed6:lengthi{TAIL}e4:pathl5:b.bineee\
         4:name4:pair12:piece lengthi{BLOCK}e6:pieces40:"
    )
    .into_bytes();
    for piece in data.chunks(BLOCK) {
        let mut hash = Sha1::new();
        hash.update(piece);
        raw.extend_from_slice(&hash.finish());
    }
    raw.extend_from_slice(b"ee");
    let hash = TorrentFile::parse(&raw)?.hash;
    let listener = TcpListener::bind((Ipv4Addr::LOCALHOST, 0)).await?;
    let preview = metainfo::preview(raw, vec![listener.local_addr()?], None)?;
    engine.add(&preview, home, files).await?;
    Ok(Fixture {
        key: preview.meta.key.clone(),
        path: home.join("pair/a.bin"),
        data,
        hash,
        listener,
    })
}

fn assert_failed(engine: &Engine) {
    let entry = &engine.queue.entries()[0];
    assert!(matches!(entry.status(), Status::Failed(_)));
    assert!(!entry.complete());
    assert_eq!(entry.downloaded(), 0);
    assert_eq!(entry.run_id(), None);
    assert!(engine.active.is_empty());
}

async fn finish_pair(home: &Path, change: Change) -> Result<()> {
    let mut engine = open(home)?;
    let mut settings = engine.queue.settings().clone();
    settings.engine = engine.running_engine();
    settings.seed_after_completion = true;
    engine.apply(Input::Configure(settings)).await?;
    let job = add_pair(&mut engine, home, vec![0, 1]).await?;
    let run = engine.queue.entries()[0].run_id().context("missing run")?;
    let Running::Shardis(task) = &engine.active[&run].handle else {
        unreachable!()
    };
    let state = task.state.clone();
    let address = task.address;
    let ((mut source, mut receiver), ()) =
        tokio::try_join!(first_piece(&job, address), first_upload(&mut engine, run))?;
    assert_eq!(
        engine.snapshot(run).unwrap().file_progress,
        [BLOCK as u64, 0]
    );
    assert_available(&job.path)?;
    let second = job.path.with_file_name("b.bin");
    let saved = job.path.with_file_name("saved.bin");
    let mut expected = job.data[..BLOCK].to_vec();
    match change {
        Change::None => {}
        Change::Truncate | Change::StopBeforeTick | Change::ExitBeforeTick => {
            fs::OpenOptions::new()
                .write(true)
                .open(&job.path)?
                .set_len(1)?;
            expected.truncate(1);
        }
        Change::Replace => {
            fs::rename(&job.path, &saved)?;
            expected[0] ^= 1;
            fs::write(&job.path, &expected)?;
        }
    }

    // B is the only outstanding request. No replacement source or new run
    // should be needed to observe that A changed after its first upload.
    send_piece(&mut source, 1, &job.data[BLOCK..]).await?;
    let mut ticks = interval(Duration::from_millis(10));
    if matches!(change, Change::StopBeforeTick | Change::ExitBeforeTick) {
        while !state.snapshot()?.finished {
            ticks.tick().await;
        }
        if matches!(change, Change::StopBeforeTick) {
            engine.apply(Input::Stop(job.key.clone())).await?;
        } else {
            engine.shutdown().await?;
        }
    } else {
        loop {
            ticks.tick().await;
            engine.tick().await?;
            let entry = &engine.queue.entries()[0];
            if matches!(entry.status(), Status::Failed(_) | Status::Seeding) {
                break;
            }
            assert!(!entry.complete());
            assert_eq!(entry.run_id(), Some(run));
        }
    }
    match change {
        Change::StopBeforeTick => {
            let entry = &engine.queue.entries()[0];
            assert_eq!(entry.status(), Status::Stopped);
            assert!(!entry.complete());
            assert_eq!(entry.downloaded(), 0);
        }
        Change::None => {
            let entry = &engine.queue.entries()[0];
            assert_eq!(entry.status(), Status::Seeding);
            assert_eq!(entry.run_id(), Some(run));
            assert!(entry.complete());
            ask_tail(&mut receiver).await?;
            receive_tail(receiver, &job.data, &state).await?;
            engine.apply(Input::Stop(job.key.clone())).await?;
        }
        Change::Truncate | Change::Replace | Change::ExitBeforeTick => {
            assert_failed(&engine);
            assert_eq!(state.uploaded.load(Ordering::Acquire), BLOCK as u64);
        }
    }
    assert_available(&job.path)?;
    assert_available(&second)?;
    ensure!(fs::read(&job.path)? == expected, "A overwritten");
    ensure!(fs::read(&second)? == job.data[BLOCK..], "B incomplete");
    if matches!(change, Change::Replace) {
        ensure!(fs::read(saved)? == job.data[..BLOCK], "moved A overwritten");
    }
    if !matches!(change, Change::ExitBeforeTick) {
        engine.shutdown().await?;
    }
    drop(engine);
    let mut reopened = open(home)?;
    reopened.tick().await?;
    if matches!(change, Change::StopBeforeTick) {
        let entry = &reopened.queue.entries()[0];
        assert_eq!(entry.status(), Status::Stopped);
        assert!(!entry.complete());
        assert_eq!(entry.downloaded(), 0);
    } else if matches!(change, Change::None) {
        let entry = &reopened.queue.entries()[0];
        assert_eq!(entry.status(), Status::Stopped);
        assert!(entry.complete());
    } else {
        assert_failed(&reopened);
    }
    reopened.shutdown().await
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn completion_rechecks_files_released_during_the_same_connection() -> Result<()> {
    for change in [
        Change::None,
        Change::Truncate,
        Change::Replace,
        Change::StopBeforeTick,
        Change::ExitBeforeTick,
    ] {
        let home = tempfile::tempdir()?;
        timeout(Duration::from_secs(15), finish_pair(home.path(), change))
            .await
            .with_context(|| format!("stalled after {change:?}"))?
            .with_context(|| format!("finishing after {change:?}"))?;
    }
    Ok(())
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn rqbit_completion_allows_an_empty_skipped_neighbor() -> Result<()> {
    let home = tempfile::tempdir()?;
    let session = crate::engine::tests::local(home.path()).await?;
    let mut engine = Engine::new(
        Queue::open(home.path().join("queue.sqlite"))?,
        session,
        home.path().join("profile/torrents"),
    );
    let mut settings = engine.queue.settings().clone();
    settings.engine = engine.running_engine();
    settings.auto_start = false;
    settings.seed_after_completion = true;
    engine.apply(Input::Configure(settings)).await?;
    let job = add_pair(&mut engine, home.path(), vec![0]).await?;
    engine.peers.remove(&job.key);
    fs::write(&job.path, &job.data[..BLOCK])?;
    engine.apply(Input::Resume(job.key.clone())).await?;
    let result = timeout(Duration::from_secs(15), async {
        let mut ticks = interval(Duration::from_millis(20));
        loop {
            ticks.tick().await;
            engine.tick().await?;
            let entry = &engine.queue.entries()[0];
            match entry.status() {
                Status::Failed(reason) => bail!("{reason}"),
                Status::Seeding => {
                    assert!(entry.complete());
                    assert_eq!(entry.downloaded(), BLOCK as u64);
                    let scratch = Path::new(&entry.torrent().source)
                        .with_extension("parts")
                        .join("1");
                    assert_eq!(fs::metadata(scratch)?.len(), 0);
                    assert!(!job.path.with_file_name("b.bin").try_exists()?);
                    assert_available(&job.path)?;
                    break Ok::<_, anyhow::Error>(());
                }
                _ => {}
            }
        }
    })
    .await;
    engine.shutdown().await?;
    result?
}
