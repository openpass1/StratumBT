// Use the actual Shardis adapter on loopback. Keep files inside an isolated test directory.
use anyhow::{Context, Result, ensure};
use librqbit::{ListenerOptions, Session, SessionOptions};
use shardis::{
    engine::Engine,
    metainfo::{Source, inspect},
};
use std::{fs, io::Write, path::PathBuf, time::Duration};
use stratum_core::{Input, Queue, Status};
use tokio::time::{sleep, timeout};

async fn finished(e: &mut Engine) -> Result<()> {
    timeout(Duration::from_secs(30), async {
        loop {
            e.tick().await?;
            match e.queue.entries()[0].status() {
                Status::Failed(err) => anyhow::bail!("transfer: {err}"),
                Status::Seeding => return Ok(()),
                _ => sleep(Duration::from_millis(50)).await,
            }
        }
    })
    .await
    .context("waiting for Shardis")?
}
#[tokio::main(flavor = "multi_thread", worker_threads = 4)]
async fn main() -> Result<()> {
    let base = PathBuf::from(std::env::args_os().nth(1).context("temporary directory")?);
    ensure!(base.is_absolute(), "use an absolute temporary directory");
    let port = std::env::args()
        .nth(2)
        .context("loopback port")?
        .parse::<u16>()?;
    let profile = base.join("profile");
    let output = base.join("shardis");
    fs::create_dir(&profile)?;
    fs::create_dir(&output)?;
    fs::write(output.join("skip.bin"), b"private local sentinel")?;
    let session = Session::new_with_opts(
        output.clone(),
        SessionOptions {
            dht: None,
            disable_trackers: true,
            disable_local_service_discovery: true,
            ipv4_only: true,
            listen: Some(ListenerOptions {
                listen_addr: ([127, 0, 0, 1], 0).into(),
                ipv4_only: true,
                ..Default::default()
            }),
            ..Default::default()
        },
    )
    .await?;
    let mut engine = Engine::new(
        Queue::open(profile.join("queue.db"))?,
        session.clone(),
        profile.join("metadata"),
    );
    let preview = inspect(
        session.clone(),
        Source::File(base.join("fixture.torrent")),
        vec![([127, 0, 0, 1], port).into()],
    )
    .await?;
    let key = preview.meta.key.clone();
    let plan = engine.plan(&preview, &output, vec![0], false)?;
    ensure!(
        plan.conflicts(&preview.meta).is_empty(),
        "unexpected conflict"
    );
    engine.commit(&preview, plan).await?;
    finished(&mut engine).await?;
    let selected = engine.queue.entries()[0].downloaded();
    ensure!(
        fs::read(output.join("skip.bin"))? == b"private local sentinel",
        "skipped file changed during transfer"
    );
    engine.apply(Input::Stop(key.clone())).await?;
    ensure!(
        engine.queue.entries()[0].status() == Status::Stopped,
        "stop not acknowledged"
    );
    engine.apply(Input::Resume(key.clone())).await?;
    finished(&mut engine).await?;
    let addr = session.listen_addr().context("missing listener")?;
    println!(
        "READY {} {} {}",
        addr.port(),
        selected,
        engine.queue.entries()[0].downloaded()
    );
    std::io::stdout().flush()?;
    timeout(Duration::from_secs(45), async {
        while !base.join("ok").exists() {
            engine.tick().await?;
            sleep(Duration::from_millis(50)).await;
        }
        Ok::<(), anyhow::Error>(())
    })
    .await??;
    let entry = &engine.queue.entries()[0];
    let sent = engine
        .handle(entry.run_id().unwrap())
        .unwrap()
        .stats()
        .uploaded_bytes;
    ensure!(sent > 0, "nothing uploaded");
    ensure!(
        fs::read(output.join("skip.bin"))? == b"private local sentinel",
        "skipped file changed during upload"
    );
    println!("SENT {sent}");
    engine.remove(key, false).await?;
    session.stop().await;
    Ok(())
}
