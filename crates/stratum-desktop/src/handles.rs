//! Shared stop and completion contract. Each engine controls its own handles.
use std::{
    fs::File,
    io::IoSlice,
    path::{Path, PathBuf},
    sync::{Arc, RwLock},
};

use anyhow::{Context, Result, bail, ensure};
use librqbit::{
    ManagedTorrentShared, TorrentMetadata,
    storage::{
        StorageFactory, TorrentStorage,
        filesystem::{FilesystemStorage, FilesystemStorageFactory, OurFileExt},
    },
};

use crate::files::{Stamp, read_stamp};

pub(crate) trait HandleControl: Send + Sync {
    fn finish_verified(&self, finished: bool, progress: &[u64]) -> Result<()>;
    fn close(&self);
}

pub(crate) type Handles = Arc<dyn HandleControl>;

struct Slot {
    path: PathBuf,
    expected: Stamp,
    size: u64,
    writer: Option<FilesystemStorage>,
}

impl Slot {
    fn writer(&self) -> Result<&FilesystemStorage> {
        self.writer.as_ref().context("Файл уже завершён")
    }

    fn read(&self, offset: u64, buf: &mut [u8]) -> Result<()> {
        if let Some(writer) = &self.writer {
            return writer.pread_exact(0, offset, buf);
        }
        // Never recreate a deleted file or seed a different file which was
        // moved to the same name. Check the actual handle used for this read.
        let reader = File::open(&self.path)?;
        let current = read_stamp(&self.path, &reader.metadata()?, Some(&reader))?;
        ensure!(
            self.expected == current,
            "Файл раздачи изменён после проверки"
        );
        reader.pread_exact(offset, buf)
    }
}

#[derive(Default)]
pub(crate) struct RqbitHandles(RwLock<Vec<Option<Slot>>>);

impl HandleControl for RqbitHandles {
    fn finish_verified(&self, finished: bool, progress: &[u64]) -> Result<()> {
        if !finished && progress.is_empty() {
            return Ok(());
        }
        let mut slots = self.0.write().unwrap();
        for (i, slot) in slots.iter_mut().enumerate() {
            if let Some(slot) = slot
                && slot.writer.is_some()
                && (finished || progress.get(i) == Some(&slot.size))
            {
                // Windows commits the final last-write timestamp on close.
                // Keep the original file ID, but record its verified length
                // and timestamp to reject in-place edits on subsequent reads.
                slot.writer = None;
                slot.expected.update_after_write(&slot.path.metadata()?)?;
            }
        }
        Ok(())
    }

    fn close(&self) {
        self.0.write().unwrap().clear();
    }
}

impl RqbitHandles {
    pub fn open(
        self: &Arc<Self>,
        shared: &ManagedTorrentShared,
        metadata: &TorrentMetadata,
        paths: Vec<Option<(PathBuf, Stamp)>>,
    ) -> Result<Box<dyn TorrentStorage>> {
        ensure!(
            paths.len() == metadata.file_infos.len(),
            "Изменился список файлов"
        );
        let mut one = TorrentMetadata {
            info: metadata.info.clone(),
            file_infos: Vec::with_capacity(1),
            torrent_bytes: metadata.torrent_bytes.clone(),
            info_bytes: metadata.info_bytes.clone(),
        };
        let mut slots = Vec::with_capacity(paths.len());
        for (target, info) in paths.into_iter().zip(&metadata.file_infos) {
            let Some((path, expected)) = target else {
                slots.push(None);
                continue;
            };
            let mut file = info.clone();
            // The upstream backend resolves absolute filenames as-is.
            file.relative_filename = path.clone();
            one.file_infos.clear();
            one.file_infos.push(file);
            let writer = FilesystemStorageFactory::default().create_and_init(shared, &one)?;
            slots.push(Some(Slot {
                path,
                expected,
                size: info.len,
                writer: Some(writer),
            }));
        }
        *self.0.write().unwrap() = slots;
        Ok(Box::new(Storage(RwLock::new(Some(self.clone())))))
    }
}

// take() transfers the storage to the next rqbit state. Old tasks can no
// longer access the files, even if they still hold a reference to that state.
struct Storage(RwLock<Option<Arc<RqbitHandles>>>);

impl Storage {
    fn with<T>(&self, id: usize, f: impl FnOnce(&Slot) -> Result<T>) -> Result<T> {
        let handle = self.0.read().unwrap();
        let slots = handle
            .as_ref()
            .context("Передача остановлена")?
            .0
            .read()
            .unwrap();
        f(slots
            .get(id)
            .and_then(Option::as_ref)
            .context("Файл недоступен")?)
    }
}

impl TorrentStorage for Storage {
    fn init(&mut self, _: &ManagedTorrentShared, _: &TorrentMetadata) -> Result<()> {
        bail!("Хранилище уже открыто")
    }
    fn pread_exact(&self, id: usize, offset: u64, buf: &mut [u8]) -> Result<()> {
        self.with(id, |slot| slot.read(offset, buf))
    }
    fn pwrite_all(&self, id: usize, offset: u64, buf: &[u8]) -> Result<()> {
        self.with(id, |slot| slot.writer()?.pwrite_all(0, offset, buf))
    }
    fn pwrite_all_vectored(&self, id: usize, offset: u64, bufs: [IoSlice<'_>; 2]) -> Result<usize> {
        self.with(id, |slot| {
            slot.writer()?.pwrite_all_vectored(0, offset, bufs)
        })
    }
    fn ensure_file_length(&self, id: usize, len: u64) -> Result<()> {
        self.with(id, |slot| slot.writer()?.ensure_file_length(0, len))
    }
    fn take(&self) -> Result<Box<dyn TorrentStorage>> {
        let handles = self
            .0
            .write()
            .unwrap()
            .take()
            .context("Передача остановлена")?;
        Ok(Box::new(Self(RwLock::new(Some(handles)))))
    }
    fn remove_file(&self, _id: usize, _path: &Path) -> Result<()> {
        bail!("Удаление доступно только через проверку списка файлов")
    }
    fn remove_directory_if_empty(&self, _path: &Path) -> Result<()> {
        Ok(())
    }
}
