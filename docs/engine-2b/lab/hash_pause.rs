// Loopback-only lab. Artificially delay returning the first read after a write.
// No changes to librqbit or Shardis. Runs in a disposable copy of the workspace.
use anyhow::{Context, Result, ensure};
use librqbit::{
    AddTorrent, AddTorrentOptions, CreateTorrentOptions, ListenerOptions, ManagedTorrent,
    ManagedTorrentShared, Session, SessionOptions, TorrentMetadata,
    storage::{
        BoxStorageFactory, StorageFactory, TorrentStorage, filesystem::FilesystemStorageFactory,
    },
};
use std::{
    fs,
    net::SocketAddr,
    path::Path,
    sync::{
        Arc,
        atomic::{AtomicBool, AtomicU64, Ordering::SeqCst},
    },
    time::{Duration, Instant},
};
use tokio::time::{sleep, timeout};

#[derive(Default)]
struct Gate {
    read_bytes: AtomicU64,
    wrote: AtomicBool,
    reached: AtomicBool,
    release: AtomicBool,
    left: AtomicBool,
}
#[derive(Clone)]
struct Factory(Arc<Gate>);
struct Storage(Box<dyn TorrentStorage>, Arc<Gate>);

impl StorageFactory for Factory {
    type Storage = Box<dyn TorrentStorage>;
    fn create(&self, s: &ManagedTorrentShared, m: &TorrentMetadata) -> Result<Self::Storage> {
        Ok(Box::new(Storage(
            Box::new(FilesystemStorageFactory::default().create(s, m)?),
            self.0.clone(),
        )))
    }
    fn clone_box(&self) -> BoxStorageFactory {
        Box::new(self.clone())
    }
}
impl TorrentStorage for Storage {
    fn init(&mut self, s: &ManagedTorrentShared, m: &TorrentMetadata) -> Result<()> {
        self.0.init(s, m)
    }
    fn pread_exact(&self, id: usize, off: u64, buf: &mut [u8]) -> Result<()> {
        self.0.pread_exact(id, off, buf)?;
        self.1.read_bytes.fetch_add(buf.len() as u64, SeqCst);
        if self.1.wrote.load(SeqCst) && !self.1.reached.swap(true, SeqCst) {
            let at = Instant::now();
            while !self.1.release.load(SeqCst) {
                ensure!(
                    at.elapsed() < Duration::from_secs(8),
                    "timeout waiting for controller"
                );
                std::thread::sleep(Duration::from_millis(1));
            }
            self.1.left.store(true, SeqCst);
        }
        Ok(())
    }
    fn pwrite_all(&self, id: usize, off: u64, buf: &[u8]) -> Result<()> {
        self.0.pwrite_all(id, off, buf)?;
        self.1.wrote.store(true, SeqCst);
        Ok(())
    }
    fn remove_file(&self, _: usize, _: &Path) -> Result<()> {
        anyhow::bail!("unexpected file deletion")
    }
    fn remove_directory_if_empty(&self, _: &Path) -> Result<()> {
        anyhow::bail!("unexpected dir deletion")
    }
    fn ensure_file_length(&self, id: usize, len: u64) -> Result<()> {
        self.0.ensure_file_length(id, len)
    }
    fn take(&self) -> Result<Box<dyn TorrentStorage>> {
        Ok(Box::new(Storage(self.0.take()?, self.1.clone())))
    }
}
async fn local(path: &Path) -> Result<Arc<Session>> {
    fs::create_dir_all(path)?;
    Session::new_with_opts(
        path.into(),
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
    .await
}
async fn add(
    s: &Arc<Session>,
    torrent: &[u8],
    peer: SocketAddr,
    g: &Arc<Gate>,
) -> Result<Arc<ManagedTorrent>> {
    let h = s
        .add_torrent(
            AddTorrent::from_bytes(torrent.to_vec()),
            Some(AddTorrentOptions {
                paused: true,
                overwrite: true,
                initial_peers: Some(vec![peer]),
                storage_factory: Some(Box::new(Factory(g.clone()))),
                ..Default::default()
            }),
        )
        .await?
        .into_handle()
        .context("missing torrent")?;
    h.wait_until_initialized().await?;
    if !h.stats().finished {
        s.unpause(&h).await?;
    }
    Ok(h)
}
async fn wait(flag: &AtomicBool) -> Result<()> {
    timeout(Duration::from_secs(6), async {
        while !flag.load(SeqCst) {
            sleep(Duration::from_millis(2)).await;
        }
    })
    .await?;
    Ok(())
}
// Count logical reads through the storage interface. This is not a disk benchmark.
async fn measure_reads() -> Result<()> {
    use librqbit::{create_torrent, spawn_utils::BlockingSpawner};
    let temp = tempfile::tempdir()?;
    let path = temp.path().join("complete.bin");
    let size = 8 * 1024 * 1024 + 17;
    fs::write(&path, vec![39u8; size])?;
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
    let s = local(temp.path()).await?;
    let g = Arc::new(Gate::default());
    g.release.store(true, SeqCst);
    println!("attempt,mode,file_bytes,read_bytes,verified_bytes");
    for i in 1..=3 {
        let handle = s
            .add_torrent(
                AddTorrent::from_bytes(raw.to_vec()),
                Some(AddTorrentOptions {
                    paused: true,
                    overwrite: true,
                    storage_factory: Some(Box::new(Factory(g.clone()))),
                    ..Default::default()
                }),
            )
            .await?
            .into_handle()
            .context("missing torrent")?;
        handle.wait_until_initialized().await?;
        let stats = handle.stats();
        ensure!(stats.finished, "incomplete existing data");
        let mode = if i == 1 { "initial" } else { "readd" };
        println!(
            "{i},{mode},{size},{},{}",
            g.read_bytes.swap(0, SeqCst),
            stats.progress_bytes
        );
        s.unpause(&handle).await?;
        s.pause(&handle).await?;
        s.unpause(&handle).await?;
        let stats = handle.stats();
        ensure!(stats.finished, "incomplete resumed data");
        println!(
            "{i},live_pause_resume,{size},{},{}",
            g.read_bytes.swap(0, SeqCst),
            stats.progress_bytes
        );
        s.delete(handle.id().into(), false).await?;
    }
    s.stop().await;
    Ok(())
}

#[tokio::main(flavor = "multi_thread", worker_threads = 4)]
async fn main() -> Result<()> {
    if std::env::args().nth(1).as_deref() == Some("reads") {
        return measure_reads().await;
    }
    let tmp = tempfile::tempdir()?;
    let seed_dir = tmp.path().join("seed");
    let seed = local(&seed_dir).await?;
    // A single piece shorter than 32 KiB and longer than a wire block.
    let bytes: Vec<u8> = (0..24601).map(|i| (i % 251) as u8).collect();
    let path = seed_dir.join("sample.bin");
    fs::write(&path, &bytes)?;
    let (meta, h) = seed
        .create_and_serve_torrent(
            &path,
            CreateTorrentOptions {
                piece_length: Some(32768),
                ..Default::default()
            },
        )
        .await?;
    h.wait_until_completed().await?;
    let addr = seed.listen_addr().unwrap();
    let raw = meta.as_bytes()?;
    println!("attempt,mode,disk_equal,progress_bytes,finished,state,error,peer_seen_after_gate");
    for i in 1..=3 {
        for mode in ["control", "pause_resume", "remove_recheck"] {
            let folder = tmp.path().join(format!("case-{mode}-{i}"));
            let s = local(&folder).await?;
            let g = Arc::new(Gate::default());
            let mut handle = add(&s, &raw, addr, &g).await?;
            wait(&g.reached)
                .await
                .context("hash read was not reached")?;
            ensure!(!handle.stats().finished, "gate too late");
            if mode == "pause_resume" {
                s.pause(&handle).await?;
            }
            if mode == "remove_recheck" {
                s.delete(handle.id().into(), false).await?;
            }
            g.release.store(true, SeqCst);
            wait(&g.left).await?;
            sleep(Duration::from_millis(70)).await;
            if mode == "pause_resume" {
                s.unpause(&handle).await?;
            }
            if mode == "remove_recheck" {
                handle = add(&s, &raw, addr, &g).await?;
            }
            let mut connected = false;
            let _ = timeout(Duration::from_secs(20), async {
                while !handle.stats().finished {
                    if handle
                        .stats()
                        .live
                        .is_some_and(|s| s.snapshot.peer_stats.live > 0)
                    {
                        connected = true;
                    }
                    sleep(Duration::from_millis(25)).await;
                }
            })
            .await;
            let st = handle.stats();
            let matches = fs::read(folder.join("sample.bin"))? == bytes;
            println!(
                "{i},{mode},{matches},{},{},{:?},{:?},{connected}",
                st.progress_bytes, st.finished, st.state, st.error
            );
            ensure!(matches, "disk mismatch");
            if mode != "pause_resume" {
                ensure!(st.finished, "control or full recheck did not complete");
            }
            s.stop().await;
        }
    }
    seed.stop().await;
    Ok(())
}
