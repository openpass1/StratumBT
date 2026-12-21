// Compare two normal, paused session restores after editing a local test file.
use anyhow::{Context, Result, ensure};
use librqbit::{
    AddTorrent, AddTorrentOptions, CreateTorrentOptions, Session, SessionOptions,
    SessionPersistenceConfig, create_torrent, spawn_utils::BlockingSpawner,
};
use std::{fs, path::Path, sync::Arc};

async fn open(dir: &Path, fastresume: bool) -> Result<Arc<Session>> {
    Session::new_with_opts(
        dir.join("files"),
        SessionOptions {
            dht: None,
            listen: None,
            disable_trackers: true,
            disable_local_service_discovery: true,
            persistence: Some(SessionPersistenceConfig::Json {
                folder: Some(dir.join("session")),
            }),
            fastresume,
            ..Default::default()
        },
    )
    .await
}

#[tokio::main]
async fn main() -> Result<()> {
    println!("attempt,fastresume,changed,disk_equal,progress_bytes,finished");
    for i in 1..=3 {
        for fast in [false, true] {
            for change in [false, true] {
                let dir = tempfile::tempdir()?;
                let path = dir.path().join("files").join("local.bin");
                fs::create_dir(dir.path().join("files"))?;
                let original = vec![12u8; 24601];
                fs::write(&path, &original)?;
                let raw = create_torrent(
                    &path,
                    CreateTorrentOptions {
                        piece_length: Some(32768),
                        ..Default::default()
                    },
                    &BlockingSpawner::new(1),
                )
                .await?
                .as_bytes()?;
                let id = {
                    let session = open(dir.path(), fast).await?;
                    let h = session
                        .add_torrent(
                            AddTorrent::from_bytes(raw.to_vec()),
                            Some(AddTorrentOptions {
                                paused: true,
                                overwrite: true,
                                ..Default::default()
                            }),
                        )
                        .await?
                        .into_handle()
                        .context("missing initial torrent")?;
                    h.wait_until_initialized().await?;
                    ensure!(h.stats().finished, "incomplete initial data");
                    session.stop().await;
                    h.id()
                };
                if change {
                    let mut edited = original.clone();
                    edited[0] = 15;
                    fs::write(&path, edited)?;
                }
                let restored = open(dir.path(), fast).await?;
                let h = restored
                    .get(id.into())
                    .context("missing restored torrent")?;
                h.wait_until_initialized().await?;
                let stats = h.stats();
                let equal = fs::read(&path)? == original;
                ensure!(equal != change, "unexpected file contents");
                if !change || !fast {
                    ensure!(stats.finished == equal, "unexpected control result");
                }
                println!(
                    "{i},{fast},{change},{equal},{},{}",
                    stats.progress_bytes, stats.finished
                );
                restored.stop().await;
            }
        }
    }
    Ok(())
}
