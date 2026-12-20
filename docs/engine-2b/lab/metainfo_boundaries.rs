// Check only the public generator in librqbit. The Shardis UI imports .torrent files.
use anyhow::Result;
use librqbit::{
    CreateTorrentOptions, create_torrent, spawn_utils::BlockingSpawner, torrent_from_bytes,
};
#[tokio::main]
async fn main() -> Result<()> {
    let dir = tempfile::tempdir()?;
    let path = dir.path().join("x.bin");
    let spawner = BlockingSpawner::new(1);
    let piece = 32768;
    println!("bytes,piece_size,expected_hashes,generated_hashes");
    for n in [1, 32767, 32768, 32769, 65535, 65536, 65537] {
        std::fs::write(&path, vec![42u8; n])?;
        let data = create_torrent(
            &path,
            CreateTorrentOptions {
                piece_length: Some(piece),
                ..Default::default()
            },
            &spawner,
        )
        .await?
        .as_bytes()?;
        let raw = torrent_from_bytes(&data)?;
        let hashes: &[u8] = raw.info.data.pieces.as_ref();
        println!(
            "{n},{piece},{},{}",
            n.div_ceil(piece as usize),
            hashes.len() / 20
        );
    }
    Ok(())
}
