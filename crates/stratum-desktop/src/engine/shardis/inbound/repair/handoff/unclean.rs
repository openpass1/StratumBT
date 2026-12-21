//! Only the isolated child skips destructors. The parent owns the temp
//! directory and reopens the real queue after the operating system reaps it.
use super::*;
use std::process::{self, Command};
use stratum_core::EngineKind::Shardis;

const CHILD: &str = "SHARDIS_TEST_REPAIR_CHILD";
const EXIT_CODE: i32 = 42;

async fn leave_without_shutdown(home: &Path, tick: bool) -> Result<()> {
    fs::create_dir(home)?;
    let mut engine = open(home)?;
    let job = prepare(&mut engine, home).await?;
    let key = engine.queue.entries()[0].torrent().key.clone();
    engine.repair(key, Some(1)).await?;
    wait_live(&mut engine, 0).await?;
    let run = engine.queue.entries()[0].run_id().unwrap();
    let mut bits = [0; PIECES / 8];
    bits[0] = 0xc0;
    let _peer = supply(&job, bits, &[0, 1]).await?;
    let mut ticks = interval(Duration::from_millis(10));
    while engine.active[&run].handle.snapshot()?.file_progress[1] != PARTIAL {
        ticks.tick().await;
    }
    assert_eq!(engine.queue.entries()[0].repair_downloaded(), Some(0));
    if tick {
        engine.tick().await?;
        assert_eq!(engine.queue.entries()[0].repair_downloaded(), Some(PARTIAL));
    }
    assert_eq!(engine.queue.entries()[0].status(), Status::Downloading);
    // No Engine::shutdown, no join, no queue close and no peer teardown.
    process::exit(EXIT_CODE)
}

async fn run_child(home: &Path, tick: bool) -> Result<()> {
    let (_, module) = module_path!().split_once("::").unwrap();
    let mut child = Command::new(std::env::current_exe()?)
        .args([
            "--ignored",
            "--exact",
            &format!("{module}::repair_after_unclean_exit"),
        ])
        .env(CHILD, home)
        .env("SHARDIS_TEST_REPAIR_TICK", if tick { "1" } else { "0" })
        .spawn()?;
    let deadline = Instant::now() + Duration::from_secs(30);
    loop {
        if let Some(status) = child.try_wait()? {
            ensure!(
                status.code() == Some(EXIT_CODE),
                "unexpected test child exit {status}"
            );
            return Ok(());
        }
        if Instant::now() >= deadline {
            let _ = child.kill();
            child.wait()?;
            bail!("test child timed out");
        }
        tokio::time::sleep(Duration::from_millis(20)).await;
    }
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
#[ignore = "launch a separate loopback test process for each interruption"]
async fn repair_after_unclean_exit() -> Result<()> {
    if let Some(home) = std::env::var_os(CHILD) {
        let tick = std::env::var("SHARDIS_TEST_REPAIR_TICK")? == "1";
        return leave_without_shutdown(Path::new(&home), tick).await;
    }
    for tick in [false, true] {
        for damage in [false, true] {
            let folder = tempfile::tempdir()?;
            let home = folder.path().join("transfer");
            run_child(&home, tick).await?;
            let queue = Queue::open(home.join("queue.sqlite"))?;
            let entry = &queue.entries()[0];
            let hash = TorrentFile::parse(&fs::read(&entry.torrent().source)?)?.hash;
            let job = Job {
                id: 0,
                hash,
                path: home.join("scope/b.bin"),
                data: payload(&mut Vec::new(), 1),
                listener: TcpListener::bind((Ipv4Addr::LOCALHOST, 0)).await?,
            };
            let saved = if tick { PARTIAL } else { 0 };
            timeout(
                Duration::from_secs(20),
                resume_and_check(&home, job, queue, (Shardis, Shardis), damage, saved),
            )
            .await
            .with_context(|| format!("recovery stalled tick={tick} damage={damage}"))??;
            println!(
                "unclean exit saved={saved} damage={damage} verified={}",
                TARGET + OTHER
            );
        }
    }
    Ok(())
}
