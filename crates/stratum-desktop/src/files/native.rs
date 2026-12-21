//! Libtorrent receives indices and lengths only. Shardis owns all path
//! resolution, including storage for the skipped half of a shared piece.
use std::{
    collections::BTreeMap,
    fs::{self, File, OpenOptions},
    io::{Error, ErrorKind},
    path::{Path, PathBuf},
    sync::{
        Arc, Mutex,
        atomic::{AtomicBool, Ordering},
    },
};

use anyhow::{Context, Result, ensure};
use librqbit::storage::filesystem::OurFileExt;
use shardis_libtorrent::Storage;
use stratum_core::Torrent;

use super::{
    Stamp, WriteLog, attributes, check_directory, inspect_file, prepare_storage, read_stamp,
};
use crate::{
    handles::{HandleControl, Handles},
    metainfo::Meta,
};

pub(crate) fn before_native_start(t: &Torrent, meta: &Meta) -> Result<(Arc<dyn Storage>, Handles)> {
    let mut plan = prepare_storage(t, meta)?;
    let mut slots = BTreeMap::new();
    let mut layout = Vec::with_capacity(meta.files.len());
    let scratch_exists = plan.scratch.try_exists()?;
    for f in &meta.files {
        layout.push((f.id, f.size));
        let (path, expected, selected) = match plan.paths.remove(&(f.id as usize)) {
            Some((path, stamp)) => (path, Some(stamp), true),
            None => {
                let path = plan.scratch.join(f.id.to_string());
                let stamp = if scratch_exists {
                    inspect_file(&path)?
                } else {
                    None
                };
                (path, stamp, false)
            }
        };
        slots.insert(
            f.id,
            Slot {
                path,
                expected,
                selected,
                size: f.size,
                access: Access::Idle,
            },
        );
    }
    let storage = Arc::new(Native {
        hash: meta.key.clone(),
        layout,
        files: Mutex::new(Some(Files {
            slots,
            guard: plan.guard,
        })),
    });
    Ok((storage.clone(), storage))
}

struct Native {
    hash: String,
    layout: Vec<(u32, u64)>,
    // The disk worker serializes I/O. Share this barrier with the control
    // thread so finishing/closing waits for an in-progress callback.
    files: Mutex<Option<Files>>,
}

struct Files {
    slots: BTreeMap<u32, Slot>,
    guard: Option<Arc<WriteLog>>,
}

impl Native {
    fn with_files(&self, op: impl FnOnce(&mut Files) -> Result<()>) -> Result<()> {
        let mut files = self
            .files
            .lock()
            .map_err(|_| anyhow::anyhow!("Ошибка дискового потока"))?;
        op(files.as_mut().context("Передача остановлена")?)
    }
}

impl Files {
    fn slot(&mut self, id: u32, offset: u64, len: usize) -> Result<&mut Slot> {
        let slot = self
            .slots
            .get_mut(&id)
            .context("Неизвестный индекс файла")?;
        ensure!(
            offset <= slot.size && len as u64 <= slot.size - offset,
            "Запрос за границей файла"
        );
        Ok(slot)
    }
}

impl Storage for Native {
    fn info_hash(&self) -> String {
        self.hash.clone()
    }
    fn layout(&self) -> Vec<(u32, u64)> {
        self.layout.clone()
    }
    fn validate_cached(&self, stop: &AtomicBool) -> Result<()> {
        // The layout is immutable. Release the close/finish barrier between
        // files, then use the current access mode when reacquiring it.
        for &(id, _) in &self.layout {
            if stop.load(Ordering::Acquire) {
                return Err(Error::from(ErrorKind::Interrupted).into());
            }
            self.with_files(|files| {
                let slot = files.slots.get(&id).context("Неизвестный индекс файла")?;
                slot.validate_cached().with_context(|| {
                    format!(
                        "Не удалось подтвердить состояние файла при смене пиров — {}",
                        slot.path.display()
                    )
                })
            })?;
        }
        Ok(())
    }
    fn read(&self, file: u32, offset: u64, buf: &mut [u8]) -> Result<()> {
        self.with_files(|files| files.slot(file, offset, buf.len())?.read(offset, buf))
    }
    fn write(&self, file: u32, offset: u64, data: &[u8]) -> Result<()> {
        self.with_files(|files| {
            let guard = files.guard.clone();
            let slot = files.slot(file, offset, data.len())?;
            ensure!(
                !matches!(slot.access, Access::Verified),
                "Файл уже завершён"
            );
            if data.is_empty() {
                return Ok(());
            }
            // Re-downloading a shared piece may leave the original intact.
            if let Some(original) = guard.as_ref().and_then(|log| log.original(file as usize))
                && offset + data.len() as u64 <= original.size
            {
                let mut old = vec![0; data.len()];
                slot.read(offset, &mut old)?;
                if old == data {
                    return Ok(());
                }
            }
            slot.write(offset, data)?;
            record(guard.as_deref(), file)
        })
    }
}

fn record(guard: Option<&WriteLog>, id: u32) -> Result<()> {
    if let Some(log) = guard
        && let Some(original) = log.original(id as usize)
    {
        log.record(id as usize, original)?;
    }
    Ok(())
}

impl HandleControl for Native {
    fn validate_released(&self) -> Result<()> {
        let guard = self
            .files
            .lock()
            .map_err(|_| anyhow::anyhow!("Ошибка дискового потока"))?;
        // A failed writer may already have closed its storage. Merely
        // losing the handle set is not evidence of a changed file.
        let Some(files) = guard.as_ref() else {
            return Ok(());
        };
        for slot in files.slots.values() {
            if slot.selected && matches!(slot.access, Access::Verified) {
                slot.validate_cached().with_context(|| {
                    format!(
                        "Не удалось подтвердить готовый файл — {}",
                        slot.path.display()
                    )
                })?;
            }
        }
        Ok(())
    }

    fn finish_verified(&self, finished: bool, progress: &[u64]) -> Result<()> {
        if finished {
            self.validate_released()?;
        }
        self.with_files(|files| {
            for (&id, slot) in &mut files.slots {
                if !matches!(slot.access, Access::Verified)
                    && (finished
                        || (slot.size > 0 && progress.get(id as usize) == Some(&slot.size)))
                {
                    slot.finish(id, files.guard.as_deref())?;
                }
            }
            Ok(())
        })
    }

    fn close(&self) {
        self.files.lock().unwrap_or_else(|e| e.into_inner()).take();
    }
}

struct Slot {
    path: PathBuf,
    // None is permitted only for an unallocated scratch file.
    expected: Option<Stamp>,
    selected: bool,
    size: u64,
    access: Access,
}

enum Access {
    Idle,
    Reading(File),
    Writing { file: File, sparse: bool },
    Verified,
}

// While checking or writing, no external process may edit the earlier
// verified pieces of the same file or rename the target out from under us.
fn active_options(write: bool) -> OpenOptions {
    let mut options = OpenOptions::new();
    options.read(true).write(write);
    #[cfg(windows)]
    {
        use std::os::windows::fs::OpenOptionsExt;
        use windows_sys::Win32::Storage::FileSystem::FILE_SHARE_READ;
        options.share_mode(FILE_SHARE_READ);
    }
    options
}

// Inspect the actual handle. Exclude editors of released files whose
// LastWriteTime Windows may defer until they close the writer.
fn current_stamp(path: &Path, writing: bool) -> Result<Stamp> {
    check_directory(path.parent().context("У файла нет папки")?)?;
    ensure!(
        attributes(path)?.is_some_and(|attr| attr.is_file()),
        "Файл отсутствует"
    );
    let file = if writing {
        // A second read handle must allow our existing Windows writer.
        File::open(path)?
    } else {
        active_options(false).open(path)?
    };
    read_stamp(path, &file.metadata()?, Some(&file))
}

pub(crate) fn released_stamp(path: &Path) -> Result<Stamp> {
    current_stamp(path, false)
        .with_context(|| format!("Не удалось подтвердить готовый файл — {}", path.display()))
}

impl Slot {
    // Called at the reconnect barrier with no outstanding disk operations.
    // Follow the authorized path again, even when a handle is still open:
    // on some systems it may now point to an unlinked file.
    fn validate_cached(&self) -> Result<()> {
        let Some(expected) = &self.expected else {
            // Unallocated scratch contains no cached bytes. Its first write
            // still requires an exclusive create.
            return Ok(());
        };
        let writing = matches!(self.access, Access::Writing { .. });
        let current = current_stamp(&self.path, writing)?;
        let unchanged = if cfg!(windows) && writing {
            // The writer already denies external writes and renames. Windows
            // may defer its own LastWriteTime until this handle is closed.
            expected.same_file(&current) && expected.size == current.size
        } else {
            expected == &current
        };
        ensure!(unchanged, "Файл изменился после проверки");
        Ok(())
    }

    fn checked_open(&self, write: bool) -> Result<File> {
        let file = if matches!(self.access, Access::Verified) {
            File::open(&self.path)?
        } else {
            active_options(write).open(&self.path)?
        };
        let stamp = read_stamp(&self.path, &file.metadata()?, Some(&file))?;
        ensure!(
            self.expected.as_ref() == Some(&stamp),
            "Файл раздачи изменён — {}",
            self.path.display()
        );
        Ok(file)
    }

    fn read(&mut self, offset: u64, buf: &mut [u8]) -> Result<()> {
        // A short read during libtorrent's initial check means a missing
        // piece. Do not invent bytes by sizing a new file to its final length.
        if !matches!(self.access, Access::Writing { .. })
            && self
                .expected
                .as_ref()
                .is_none_or(|s| offset + buf.len() as u64 > s.size)
        {
            return Err(Error::from(ErrorKind::UnexpectedEof).into());
        }
        if matches!(self.access, Access::Idle) {
            self.access = Access::Reading(self.checked_open(false)?);
        }
        match &self.access {
            Access::Reading(file) | Access::Writing { file, .. } => file.pread_exact(offset, buf),
            // Do not keep a handle between requests while seeding.
            Access::Verified => self.checked_open(false)?.pread_exact(offset, buf),
            Access::Idle => unreachable!(),
        }
    }

    fn write(&mut self, offset: u64, data: &[u8]) -> Result<()> {
        let file = self.writer(offset)?;
        file.pwrite_all(offset, data)?;
        #[cfg(not(windows))]
        let modified = file.metadata()?.modified()?;
        let expected = self.expected.as_mut().context("Нет сведений о файле")?;
        // Account for our own successful random writes, including sparse
        // scratch tails. Existing oversized targets are trimmed only at finish.
        expected.size = expected.size.max(offset + data.len() as u64);
        #[cfg(not(windows))]
        {
            expected.modified = modified;
        }
        Ok(())
    }

    fn writer(&mut self, offset: u64) -> Result<&File> {
        if !matches!(self.access, Access::Writing { .. }) {
            // The read handle also denies writes. Release it first and
            // verify the identity again on the newly opened writer.
            self.access = Access::Idle;
            let file = if self.expected.is_some() {
                self.checked_open(true)?
            } else {
                ensure!(!self.selected, "Нет разрешения на создание файла");
                let dir = self.path.parent().context("Не задана служебная папка")?;
                check_directory(dir)?;
                fs::create_dir_all(dir)?;
                check_directory(dir)?;
                let file = active_options(true).create_new(true).open(&self.path)?;
                self.expected = Some(read_stamp(&self.path, &file.metadata()?, Some(&file))?);
                file
            };
            let sparse = mark_sparse(&file);
            self.access = Access::Writing { file, sparse };
        }
        let Access::Writing { file, sparse } = &self.access else {
            unreachable!()
        };
        // A skipped multi-GB file may contribute just a few trailing bytes.
        // Never allocate its entire prefix on a volume without sparse holes.
        ensure!(
            *sparse || self.selected || offset <= file.metadata()?.len(),
            "Файловая система не поддерживает разреженные служебные файлы"
        );
        Ok(file)
    }

    fn finish(&mut self, id: u32, guard: Option<&WriteLog>) -> Result<()> {
        let Some(expected) = &self.expected else {
            self.access = Access::Verified;
            return Ok(());
        };
        // A correct file prefix can pass all hashes even if it has trailing
        // data. Only shorten a selected target after verification.
        if self.selected && expected.size > self.size {
            let size = self.size;
            self.writer(0)?.set_len(size)?;
            record(guard, id)?;
        }
        let wrote = matches!(self.access, Access::Writing { .. });
        self.access = Access::Verified; // Windows finalizes last-write time on close.
        let current = inspect_file(&self.path)?.context("Файл исчез во время загрузки")?;
        let expected = self.expected.as_ref().context("Нет сведений о файле")?;
        ensure!(
            (if wrote {
                expected.same_file(&current)
            } else {
                expected == &current
            }) && (!self.selected || current.size == self.size),
            "Файл изменился во время загрузки — {}",
            self.path.display()
        );
        self.expected = Some(current);
        Ok(())
    }
}

#[cfg(windows)]
#[allow(unsafe_code)]
fn mark_sparse(file: &File) -> bool {
    use std::{
        os::windows::io::AsRawHandle,
        ptr::{null, null_mut},
    };
    use windows_sys::Win32::System::{IO::DeviceIoControl, Ioctl::FSCTL_SET_SPARSE};
    let mut returned = 0;
    // SAFETY: the live File owns this synchronous handle. FSCTL_SET_SPARSE
    // takes no data buffers. The bytes-returned counter is writable.
    let ok = unsafe {
        DeviceIoControl(
            file.as_raw_handle(),
            FSCTL_SET_SPARSE,
            null(),
            0,
            null_mut(),
            0,
            &mut returned,
            null_mut(),
        )
    };
    ok != 0
}

#[cfg(not(windows))]
fn mark_sparse(_file: &File) -> bool {
    true
}

#[cfg(test)]
mod tests {
    use super::*;
    use std::{path::Path, time::Duration};

    fn partial(path: &Path) -> Result<Slot> {
        fs::write(path, b"ab")?;
        Ok(Slot {
            expected: inspect_file(path)?,
            path: path.into(),
            selected: true,
            size: 6,
            access: Access::Idle,
        })
    }

    #[test]
    fn reconnect_accepts_own_partial_writes_then_detects_missing_or_replaced_files() -> Result<()> {
        let home = tempfile::tempdir()?;
        let path = home.path().join("part");
        let mut slot = partial(&path)?;
        slot.read(0, &mut [0; 2])?;
        slot.validate_cached()?;
        slot.write(4, b"ef")?;
        slot.validate_cached()?;
        slot.write(2, b"cd")?;
        slot.validate_cached()?;
        slot.finish(0, None)?;
        slot.validate_cached()?;
        assert_eq!(fs::read(&path)?, b"abcdef");

        // A fresh object can have the same size, contents and write time.
        let modified = path.metadata()?.modified()?;
        fs::rename(&path, home.path().join("old"))?;
        assert!(slot.validate_cached().is_err());
        fs::write(&path, b"abcdef")?;
        OpenOptions::new()
            .write(true)
            .open(&path)?
            .set_modified(modified)?;
        assert!(slot.validate_cached().is_err());
        Ok(())
    }

    #[test]
    fn reconnect_rejects_same_length_edits_to_a_finished_file() -> Result<()> {
        let home = tempfile::tempdir()?;
        let path = home.path().join("part");
        let mut slot = partial(&path)?;
        slot.write(2, b"cdef")?;
        slot.finish(0, None)?;
        slot.validate_cached()?;
        let modified = path.metadata()?.modified()?;
        {
            let editor = OpenOptions::new().write(true).open(&path)?;
            #[cfg(windows)]
            assert!(slot.validate_cached().is_err());
            editor.pwrite_all(0, b"!")?;
            // Remain deterministic on filesystems with coarse timestamps.
            editor.set_modified(modified + Duration::from_secs(60))?;
        }
        assert!(slot.validate_cached().is_err());
        Ok(())
    }

    #[cfg(unix)]
    #[test]
    fn reconnect_checks_paths_even_when_an_old_descriptor_remains_valid() -> Result<()> {
        let home = tempfile::tempdir()?;
        for (i, writer) in [false, true].into_iter().enumerate() {
            let path = home.path().join(format!("part{i}"));
            let mut slot = partial(&path)?;
            if writer {
                slot.write(2, b"cd")?;
            } else {
                slot.read(0, &mut [0; 2])?;
            }
            slot.validate_cached()?;
            fs::rename(&path, home.path().join(format!("saved{i}")))?;
            fs::write(&path, if writer { b"abcd".as_slice() } else { b"ab" })?;
            assert!(slot.validate_cached().is_err());
        }
        Ok(())
    }
}
