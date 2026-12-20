//! Reuse the desktop's authorized storage plan and handle lifetime barrier.
use std::{
    io,
    sync::{
        Arc,
        atomic::{AtomicBool, Ordering},
    },
};

use shardis_engine::storage::FileIo;

pub(super) struct Disk(
    pub(super) Arc<dyn shardis_libtorrent::Storage>,
    pub(super) Arc<AtomicBool>,
);

fn failure(error: anyhow::Error) -> io::Error {
    // A missing range is recoverable during the initial piece check.
    // Permission, identity and all other failures must abort the run.
    if let Some(e) = error.downcast_ref::<io::Error>() {
        return io::Error::new(e.kind(), format!("{error:#}"));
    }
    io::Error::other(format!("{error:#}"))
}

impl FileIo for Disk {
    fn check_torrent(&self, hash: &str) -> io::Result<()> {
        if !self.0.info_hash().eq_ignore_ascii_case(hash) {
            return Err(io::Error::new(
                io::ErrorKind::InvalidInput,
                "Хранилище принадлежит другой раздаче",
            ));
        }
        Ok(())
    }

    fn validate_cached(&self) -> io::Result<()> {
        self.0.validate_cached(&self.1).map_err(failure)
    }

    fn read(&self, id: u32, offset: u64, buf: &mut [u8]) -> io::Result<()> {
        // A single piece can span many small files. Check between spans
        // to keep shutdown responsive.
        if self.1.load(Ordering::Acquire) {
            return Err(io::ErrorKind::Interrupted.into());
        }
        self.0.read(id, offset, buf).map_err(failure)
    }

    fn write(&self, id: u32, offset: u64, data: &[u8]) -> io::Result<()> {
        if self.1.load(Ordering::Acquire) {
            return Err(io::ErrorKind::Interrupted.into());
        }
        self.0.write(id, offset, data).map_err(failure)
    }
}

#[cfg(test)]
mod tests {
    use std::{collections::HashSet, fs, path::Path};

    use librqbit_sha1_wrapper::{ISha1, Sha1};
    use shardis_engine::{metainfo::TorrentFile, storage::Layout, wire::SwarmOptions};

    use super::*;
    use crate::{files, metainfo};

    #[test]
    fn host_adapter_preserves_authorized_files_and_closes_on_stop() -> anyhow::Result<()> {
        let home = tempfile::tempdir()?;
        let root = home.path();
        let cache = root.join("profile/torrents");
        let mut bytes = concat!(
            "d4:infod5:filesl",
            "d6:lengthi2e4:pathl7:one.datee",
            "d4:attr1:p6:lengthi1e4:pathl3:padee",
            "d6:lengthi4e4:pathl7:two.datee",
            "e4:name4:show12:piece lengthi16384e6:pieces20:",
        )
        .as_bytes()
        .to_vec();
        let mut hash = Sha1::new();
        hash.update(b"ok\0data");
        bytes.extend_from_slice(&hash.finish());
        bytes.extend_from_slice(b"ee");
        let parsed = TorrentFile::parse(&bytes)?;
        let preview = metainfo::preview(bytes, vec![], None)?;
        let untouched = root.join("two.dat");
        fs::write(&untouched, b"mine")?;
        let plan = files::Plan::new(&preview, &cache, root, vec![0], false, &HashSet::new())?;
        plan.reserve(&preview, &cache)?.committed = true;
        let (storage, handles) = files::before_native_start(&plan.torrent, &preview.meta)?;
        let layout = Layout::new(&parsed.info, &storage.layout(), &plan.torrent.files)?;
        let torrent = parsed.info.torrent()?;
        let opts = SwarmOptions::default();
        let disk = Disk(storage, opts.stop.clone());
        assert!(disk.check_torrent(&"0".repeat(40)).is_err());
        disk.validate_cached()?;
        opts.stop.store(true, std::sync::atomic::Ordering::Release);
        assert_eq!(
            disk.validate_cached().unwrap_err().kind(),
            io::ErrorKind::Interrupted
        );
        opts.stop.store(false, std::sync::atomic::Ordering::Release);
        assert_eq!(
            torrent
                .check_storage(&layout, &disk, &opts, |_| {})?
                .stats
                .reused_bytes,
            0
        );
        disk.write(0, 0, b"ok")?;
        assert!(disk.write(1, 0, b"!").is_err());
        disk.write(2, 0, b"data")?;
        disk.validate_cached()?;
        let checked = torrent.check_storage(&layout, &disk, &opts, |_| {})?;
        assert_eq!(checked.stats.reused_bytes, 2);
        handles.finish_verified(true, &[2, 0, 0])?;
        disk.validate_cached()?;
        assert_eq!(fs::read(&untouched)?, b"mine");
        let scratch = Path::new(&plan.torrent.source).with_extension("parts");
        assert_eq!(fs::read(scratch.join("2"))?, b"data");
        let first = root.join("one.dat");
        fs::rename(&first, root.join("saved.dat"))?;
        fs::write(&first, b"my")?;
        assert!(disk.validate_cached().is_err());
        assert!(disk.read(0, 0, &mut [0; 2]).is_err());
        handles.close();
        assert!(disk.validate_cached().is_err());
        assert!(disk.read(2, 0, &mut [0; 4]).is_err());
        Ok(())
    }
}
