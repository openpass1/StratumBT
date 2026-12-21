//! Map a torrent's selected files to a download directory. All disk operations
//! use paths rebuilt from validated metainfo, never strings supplied by a row.
mod audit;
mod native;
pub use audit::Audit;
pub(crate) use audit::verify;
pub(crate) use native::{before_native_start, released_stamp};

use std::{
    collections::{BTreeMap, BTreeSet, HashSet},
    fs,
    io::{ErrorKind, Write},
    path::{Component, Path, PathBuf},
    sync::{
        Arc, Mutex,
        atomic::{AtomicBool, Ordering},
    },
    time::SystemTime,
};

use anyhow::{Context, Result, bail, ensure};
use serde::{Deserialize, Serialize};
use stratum_core::Torrent;

use crate::metainfo::{Meta, Preview};

#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
pub(crate) struct Stamp {
    identity: [u64; 2],
    created: Option<SystemTime>,
    size: u64,
    modified: SystemTime,
}

impl Stamp {
    pub(crate) fn update_after_write(
        &mut self,
        path: &Path,
        required_size: Option<u64>,
    ) -> Result<()> {
        let current = released_stamp(path)?;
        ensure!(
            self.same_file(&current) && required_size.is_none_or(|size| current.size == size),
            "Файл изменился во время загрузки — {}",
            path.display()
        );
        *self = current;
        Ok(())
    }

    pub(crate) fn same_file(&self, other: &Self) -> bool {
        self.identity == other.identity && self.created == other.created
    }
}

pub(crate) fn read_stamp(
    path: &Path,
    attr: &fs::Metadata,
    _handle: Option<&fs::File>,
) -> Result<Stamp> {
    #[cfg(unix)]
    let (identity, links) = {
        use std::os::unix::fs::MetadataExt;
        ([attr.dev(), attr.ino()], attr.nlink())
    };
    #[cfg(windows)]
    let (identity, links) = {
        let temp;
        let file = if let Some(handle) = _handle {
            handle
        } else {
            temp = fs::File::open(path)?;
            &temp
        };
        let info = winapi_util::file::information(file)?;
        (
            [info.volume_serial_number(), info.file_index()],
            info.number_of_links(),
        )
    };
    ensure!(
        links == 1,
        "У файла несколько жёстких ссылок. Выберите другую папку для {}",
        path.display()
    );
    Ok(Stamp {
        identity,
        created: attr.created().ok(),
        size: attr.len(),
        modified: attr.modified()?,
    })
}

fn attributes(path: &Path) -> Result<Option<fs::Metadata>> {
    let attr = match path.symlink_metadata() {
        Ok(attr) => attr,
        Err(e) if e.kind() == ErrorKind::NotFound => return Ok(None),
        Err(e) => {
            return Err(e).with_context(|| format!("Не удалось проверить {}", path.display()));
        }
    };
    #[cfg(windows)]
    {
        use std::os::windows::fs::MetadataExt;
        ensure!(
            attr.file_attributes() & 0x400 == 0,
            "Путь содержит точку повторного анализа"
        );
    }
    ensure!(!attr.is_symlink(), "В пути обнаружена ссылка");
    Ok(Some(attr))
}

fn check_directory(root: &Path) -> Result<()> {
    ensure!(
        root.is_absolute() && !root.components().any(|c| matches!(c, Component::ParentDir)),
        "Укажите полный путь к папке без переходов .."
    );
    let mut path = PathBuf::new();
    for component in root.components() {
        path.push(component);
        if matches!(component, Component::Prefix(_)) {
            continue;
        }
        if let Some(attr) = attributes(&path)? {
            ensure!(attr.is_dir(), "Вместо папки найден файл {}", path.display());
        } else {
            break;
        }
    }
    Ok(())
}

fn inspect_file(path: &Path) -> Result<Option<Stamp>> {
    check_directory(path.parent().context("У файла нет папки")?)?;
    let Some(attr) = attributes(path)? else {
        return Ok(None);
    };
    ensure!(
        attr.is_file(),
        "Вместо файла найдена папка или устройство {}",
        path.display()
    );
    Ok(Some(read_stamp(path, &attr, None)?))
}

pub fn selected(files: &[u32], id: u32) -> bool {
    files.is_empty() || files.binary_search(&id).is_ok()
}

pub fn output(t: &Torrent) -> Result<&Path> {
    Ok(Path::new(
        t.directory.as_deref().context("Не указана папка")?,
    ))
}

fn legacy(t: &Torrent) -> bool {
    Path::new(&t.source)
        .file_name()
        .is_some_and(|name| name == format!("{}.torrent", t.key).as_str())
}

pub fn check_source(t: &Torrent, cache: &Path) -> Result<()> {
    ensure!(
        t.key.len() == 40
            && t.key.bytes().all(|c| c.is_ascii_hexdigit())
            && (Path::new(&t.source) == cache.join(format!("{}.v2.torrent", t.key))
                || Path::new(&t.source) == cache.join(format!("{}.torrent", t.key))),
        "Неверная папка метаданных"
    );
    check_directory(cache)?;
    inspect_file(Path::new(&t.source))?;
    Ok(())
}

fn normalized(path: &Path) -> String {
    path.components()
        .collect::<PathBuf>()
        .to_string_lossy()
        .replace('\\', "/")
        .to_uppercase()
}

pub fn names(t: &Torrent, m: &Meta) -> Result<impl Iterator<Item = String>> {
    let root = output(t)?.to_owned();
    Ok(m.files
        .iter()
        .filter(|f| selected(&t.files, f.id))
        .map(move |f| normalized(&root.join(&f.name))))
}

/// Snapshot of the *specific* files to which an overwrite prompt applies.
#[derive(Debug, PartialEq, Eq)]
pub struct Plan {
    pub(crate) torrent: Torrent,
    pub(crate) parent: String,
    pub(crate) subfolder: bool,
    existing: BTreeMap<u32, Stamp>,
    owns_root: bool,
}

impl Plan {
    pub fn conflicts(&self, meta: &Meta) -> Vec<String> {
        meta.files
            .iter()
            .filter(|f| self.existing.contains_key(&f.id))
            .map(|f| f.name.clone())
            .collect()
    }
    pub fn folder(&self) -> &str {
        self.torrent.directory.as_deref().unwrap_or_default()
    }
    pub fn new(
        preview: &Preview,
        cache: &Path,
        parent: &Path,
        mut files: Vec<u32>,
        subfolder: bool,
        busy: &HashSet<String>,
    ) -> Result<Self> {
        let meta = &preview.meta;
        files.sort_unstable();
        files.dedup();
        ensure!(
            !files.is_empty()
                && meta.selected_size(&files) > 0
                && files
                    .iter()
                    .all(|id| meta.files.binary_search_by_key(id, |f| f.id).is_ok()),
            "Выберите файлы для загрузки"
        );
        check_directory(parent)?;
        ensure!(parent.is_dir(), "Выберите существующую папку");
        let root = if subfolder {
            parent.join(meta.folder_name())
        } else {
            parent.to_owned()
        };
        check_directory(&root)?;
        let owns_root = subfolder && !root.try_exists()?;
        let mut existing = BTreeMap::new();
        let forbidden = cache.parent().context("Нет папки профиля")?;
        let reserved = normalized(forbidden) + "/";
        for f in meta.files.iter().filter(|f| selected(&files, f.id)) {
            let path = root.join(&f.name);
            let name = normalized(&path);
            ensure!(
                !name.starts_with(&reserved),
                "Выберите папку за пределами профиля клиента"
            );
            ensure!(
                !busy.contains(&name),
                "Этот файл уже принадлежит другой раздаче — {}",
                f.name
            );
            if let Some(stamp) = inspect_file(&path)? {
                existing.insert(f.id, stamp);
            }
        }
        let path = cache.join(format!("{}.v2.torrent", meta.key));
        let torrent = Torrent {
            key: meta.key.clone(),
            source: path.to_string_lossy().into_owned(),
            directory: Some(root.to_string_lossy().into_owned()),
            files: if files.len() == meta.files.len() {
                vec![]
            } else {
                files
            },
        };
        Ok(Self {
            torrent,
            parent: parent.to_string_lossy().into_owned(),
            subfolder,
            existing,
            owns_root,
        })
    }

    // Only reserve new names. Existing data stays in place for the engine to
    // verify before overwriting incomplete or corrupt pieces.
    pub fn reserve(&self, preview: &Preview, cache: &Path) -> Result<Reservations> {
        let root = output(&self.torrent)?;
        check_directory(cache)?;
        fs::create_dir_all(cache)?;
        let mut guard = Reservations::default();
        let mut ownership = Ownership {
            owns_root: self.owns_root,
            ..Default::default()
        };
        if self.owns_root {
            fs::create_dir(root)?;
            guard.folders.insert(root.to_owned());
        }
        for f in preview
            .meta
            .files
            .iter()
            .filter(|f| selected(&self.torrent.files, f.id))
        {
            let path = root.join(&f.name);
            let current = inspect_file(&path)?;
            ensure!(
                current.as_ref() == self.existing.get(&f.id),
                "Файлы изменились. Проверьте выбор ещё раз"
            );
            let stamp = if let Some(current) = current {
                ownership.reused.insert(f.id);
                current
            } else {
                let parent = path.parent().context("Не указан каталог файла")?;
                for dir in parent.ancestors().take_while(|d| *d != root) {
                    if dir.try_exists()? {
                        break;
                    }
                    guard.folders.insert(dir.to_owned());
                }
                fs::create_dir_all(parent)?;
                let stamp = create_new(&path)?;
                guard.created.push((path, stamp.clone()));
                stamp
            };
            ownership.files.insert(f.id, stamp);
        }
        atomic_write(Path::new(&self.torrent.source), &preview.bytes)?;
        ownership.save(&self.torrent)?;
        Ok(guard)
    }
}

fn create_new(path: &Path) -> Result<Stamp> {
    let file = fs::File::create_new(path)
        .with_context(|| format!("Не удалось создать {}", path.display()))?;
    drop(file);
    inspect_file(path)?.context("Созданный файл недоступен")
}

fn atomic_write(path: &Path, bytes: &[u8]) -> Result<()> {
    let mut tmp = tempfile::NamedTempFile::new_in(path.parent().context("Нет папки метаданных")?)?;
    tmp.write_all(bytes)?;
    tmp.as_file().sync_all()?;
    tmp.persist(path)?;
    Ok(())
}

#[derive(Default)]
pub struct Reservations {
    created: Vec<(PathBuf, Stamp)>,
    folders: BTreeSet<PathBuf>,
    pub committed: bool,
}

impl Reservations {
    pub(crate) fn created_files(&self) -> bool {
        !self.created.is_empty()
    }
}

impl Drop for Reservations {
    fn drop(&mut self) {
        if !self.committed {
            for (file, stamp) in &self.created {
                if inspect_file(file).ok().flatten().as_ref() == Some(stamp) {
                    let _ = fs::remove_file(file);
                }
            }
            for dir in self.folders.iter().rev() {
                let _ = fs::remove_dir(dir);
            }
        }
    }
}

// File identities are kept out of the frequently written progress row in
// SQLite. A manifest never supplies paths or authorizes additional files.
#[derive(Default, Serialize, Deserialize)]
struct Ownership {
    files: BTreeMap<u32, Stamp>,
    reused: BTreeSet<u32>,
    owns_root: bool,
}

impl Ownership {
    fn path(t: &Torrent) -> PathBuf {
        Path::new(&t.source).with_extension("targets")
    }
    fn load(t: &Torrent) -> Result<Self> {
        inspect_file(&Self::path(t))?;
        match fs::read(Self::path(t)) {
            Ok(raw) => {
                // First line is the original manifest. Subsequent JSON lines
                // record the first real modification of each reused file.
                let mut lines = raw.split(|&byte| byte == b'\n');
                let mut index: Self = serde_json::from_slice(lines.next().unwrap_or_default())?;
                for line in lines.filter(|line| !line.is_empty()) {
                    let [id]: [u32; 1] = serde_json::from_slice(line)?;
                    index.reused.remove(&id);
                }
                ensure!(
                    !index.files.is_empty(),
                    "Пустой список файлов. Данные сохранены"
                );
                Ok(index)
            }
            // Alpha 1 created all files exclusively, before this index existed.
            Err(e) if e.kind() == ErrorKind::NotFound && legacy(t) => Ok(Self::default()),
            Err(e) if e.kind() == ErrorKind::NotFound => {
                bail!("Нет списка файлов для проверки. Данные сохранены")
            }
            Err(e) => Err(e.into()),
        }
    }
    fn save(&self, t: &Torrent) -> Result<()> {
        atomic_write(&Self::path(t), &serde_json::to_vec(self)?)
    }
    fn verify(&self, id: u32, current: &Stamp, path: &Path) -> Result<()> {
        if let Some(old) = self.files.get(&id) {
            ensure!(
                old.same_file(current),
                "Файл подменён после добавления. Операция отменена — {}",
                path.display()
            );
        } else if !self.files.is_empty() {
            bail!("Неизвестный файл раздачи");
        }
        Ok(())
    }
}

/// Only an explicit recovery may replace a missing reservation. Validate the
/// entire scope before creating anything. Existing files are never truncated.
pub(crate) fn reserve_repair(t: &Torrent, meta: &Meta, file: Option<u32>) -> Result<Reservations> {
    let root = output(t)?;
    check_directory(root)?;
    let mut ownership = Ownership::load(t)?;
    let legacy = ownership.files.is_empty();
    let mut guard = Reservations::default();
    ensure!(
        !legacy || file.is_none(),
        "Сначала проверьте всю раздачу старой версии"
    );
    let mut missing = vec![];
    for f in meta
        .files
        .iter()
        .filter(|f| selected(&t.files, f.id) && file.is_none_or(|id| id == f.id))
    {
        let path = root.join(&f.name);
        if let Some(stamp) = inspect_file(&path)? {
            if legacy {
                ownership.files.insert(f.id, stamp);
            } else {
                ownership.verify(f.id, &stamp, &path)?;
                ensure!(
                    !ownership.reused.contains(&f.id) || ownership.files[&f.id] == stamp,
                    "Ранее существовавший файл изменён. Добавьте торрент заново"
                );
            }
        } else {
            ensure!(
                legacy || ownership.files.contains_key(&f.id),
                "Нет разрешения на создание файла"
            );
            missing.push((f.id, path));
        }
    }
    for (id, path) in missing {
        let parent = path.parent().context("Нет папки файла")?;
        fs::create_dir_all(parent)?;
        check_directory(parent)?;
        let stamp = create_new(&path)?;
        guard.created.push((path, stamp.clone()));
        ownership.reused.remove(&id);
        ownership.files.insert(id, stamp);
    }
    ownership.save(t)?;
    Ok(guard)
}

pub(crate) fn missing(
    t: &Torrent,
    meta: &Meta,
    cancelled: impl Fn() -> bool,
) -> Option<BTreeSet<u32>> {
    let mut missing = BTreeSet::new();
    if cancelled() {
        return None;
    }
    if let Ok(root) = output(t) {
        for f in &meta.files {
            if cancelled() {
                return None;
            }
            if selected(&t.files, f.id) && matches!(root.join(&f.name).try_exists(), Ok(false)) {
                missing.insert(f.id);
            }
        }
    }
    Some(missing)
}

/// A checked set of paths shared by both adapters. The download folder never
/// contributes paths for skipped files, even when a piece spans both.
#[derive(Clone)]
struct StoragePlan {
    paths: BTreeMap<usize, (PathBuf, Stamp)>,
    scratch: PathBuf,
    guard: Option<Arc<WriteLog>>,
}

fn prepare_storage(t: &Torrent, meta: &Meta) -> Result<StoragePlan> {
    ensure!(t.key == meta.key, "Изменился хеш раздачи");
    let root = output(t)?;
    check_directory(root)?;
    let scratch = Path::new(&t.source).with_extension("parts");
    check_directory(&scratch)?;
    let mut ownership = Ownership::load(t)?;
    let legacy = ownership.files.is_empty();
    let mut originals = BTreeMap::new();
    let mut paths = BTreeMap::new();
    for f in meta.files.iter().filter(|f| selected(&t.files, f.id)) {
        let path = root.join(&f.name);
        let current = inspect_file(&path)?
            .with_context(|| format!("Нет файла {}. Нажмите «Восстановить»", f.name))?;
        if legacy {
            ownership.files.insert(f.id, current.clone());
        } else {
            ownership.verify(f.id, &current, &path)?;
            if ownership.reused.contains(&f.id) {
                ensure!(
                    ownership.files.get(&f.id) == Some(&current),
                    "Файл изменился после подтверждения. Добавьте торрент заново — {}",
                    path.display()
                );
                originals.insert(
                    f.id as usize,
                    Original {
                        size: current.size,
                        changed: AtomicBool::new(false),
                    },
                );
            }
        }
        paths.insert(f.id as usize, (path, current));
    }
    ensure!(
        !paths.is_empty() && (t.files.is_empty() || t.files.len() == paths.len()),
        "Неверный список выбранных файлов"
    );
    if legacy {
        ownership.save(t)?;
    }
    let guard = if originals.is_empty() {
        None
    } else {
        Some(Arc::new(WriteLog {
            originals,
            log: Mutex::new(
                fs::OpenOptions::new()
                    .append(true)
                    .open(Ownership::path(t))?,
            ),
        }))
    };
    Ok(StoragePlan {
        paths,
        scratch,
        guard,
    })
}

pub(crate) fn before_start(t: &Torrent, meta: &Meta) -> Result<(BoxStorageFactory, Handles)> {
    let handles = Arc::new(RqbitHandles::default());
    Ok((
        Box::new(SelectiveStorage {
            handles: handles.clone(),
            plan: prepare_storage(t, meta)?,
        }),
        handles,
    ))
}

pub fn remove_selected(t: &Torrent, meta: &Meta, busy: &HashSet<String>) -> Result<()> {
    let root = output(t)?;
    check_directory(root)?;
    let ownership = Ownership::load(t)?;
    ensure!(
        !ownership.files.is_empty(),
        "Сначала возобновите раздачу для проверки файлов старой версии"
    );
    let mut victims = vec![];
    let mut dirs = BTreeSet::new();
    // Validate the entire selection before removing even the first file.
    for f in meta.files.iter().filter(|f| selected(&t.files, f.id)) {
        let path = root.join(&f.name);
        ensure!(
            !busy.contains(&normalized(&path)),
            "Файл используется другой раздачей — {}",
            f.name
        );
        let Some(current) = inspect_file(&path)? else {
            continue;
        };
        ownership.verify(f.id, &current, &path)?;
        if ownership.reused.contains(&f.id) {
            continue;
        }
        if ownership.owns_root {
            dirs.extend(
                path.ancestors()
                    .skip(1)
                    .take_while(|p| p.starts_with(root))
                    .map(Path::to_owned),
            );
        }
        victims.push((path, current));
    }
    for (path, expected) in victims {
        ensure!(
            inspect_file(&path)?.as_ref() == Some(&expected),
            "Файлы изменились, удаление остановлено"
        );
        fs::remove_file(&path).with_context(|| format!("Не удалось удалить {}", path.display()))?;
    }
    for dir in dirs.into_iter().rev() {
        let _ = fs::remove_dir(dir);
    }
    Ok(())
}

/// librqbit opens *all* files, because a selected piece can span multiple
/// neighbours. Keep those boundary bytes away from unselected user files.
#[derive(Clone)]
struct SelectiveStorage {
    handles: Arc<RqbitHandles>,
    plan: StoragePlan,
}

use crate::handles::{Handles, RqbitHandles};
use librqbit::{
    ManagedTorrentShared, TorrentMetadata,
    storage::{
        BoxStorageFactory, StorageFactory, TorrentStorage, filesystem::FilesystemStorageFactory,
    },
};

impl StorageFactory for SelectiveStorage {
    type Storage = Box<dyn TorrentStorage>;
    fn create(
        &self,
        shared: &ManagedTorrentShared,
        metadata: &TorrentMetadata,
    ) -> Result<Self::Storage> {
        Ok(Box::new(
            FilesystemStorageFactory::default().create(shared, metadata)?,
        ))
    }
    fn create_and_init(
        &self,
        shared: &ManagedTorrentShared,
        metadata: &TorrentMetadata,
    ) -> Result<Self::Storage> {
        check_directory(&self.plan.scratch)?;
        let mut paths = Vec::with_capacity(metadata.file_infos.len());
        for (i, file) in metadata.file_infos.iter().enumerate() {
            if file.attrs.padding {
                paths.push(None);
            } else if let Some((path, stamp)) = self.plan.paths.get(&i) {
                let current = inspect_file(path)?.context("Файл исчез до начала загрузки")?;
                ensure!(stamp.same_file(&current), "Файл заменён до начала загрузки");
                paths.push(Some((path.clone(), current)));
            } else {
                let path = self.plan.scratch.join(i.to_string());
                let stamp = if let Some(stamp) = inspect_file(&path)? {
                    stamp
                } else {
                    fs::create_dir_all(&self.plan.scratch)?;
                    create_new(&path)?
                };
                paths.push(Some((path, stamp)));
            }
        }
        let storage = self.handles.open(shared, metadata, paths, |id| {
            self.plan.paths.contains_key(&id)
        })?;
        if let Some(log) = self.plan.guard.clone() {
            return Ok(Box::new(CheckedStorage {
                inner: storage,
                log,
            }));
        }
        Ok(storage)
    }
    fn clone_box(&self) -> BoxStorageFactory {
        Box::new(self.clone())
    }
}

// A timestamp is not evidence that the torrent wrote anything. Even
// setting the length to the existing value may update it. Keep a compact
// journal only for files the user already had before adding the torrent.
struct Original {
    size: u64,
    changed: AtomicBool,
}

struct WriteLog {
    originals: BTreeMap<usize, Original>,
    log: Mutex<fs::File>,
}

impl WriteLog {
    fn original(&self, id: usize) -> Option<&Original> {
        self.originals
            .get(&id)
            .filter(|f| !f.changed.load(Ordering::Acquire))
    }

    fn record(&self, id: usize, file: &Original) -> Result<()> {
        let mut log = self
            .log
            .lock()
            .map_err(|_| anyhow::anyhow!("Ошибка журнала файлов"))?;
        if !file.changed.load(Ordering::Relaxed) {
            // A one-element JSON array makes torn records fail closed.
            log.write_all(format!("\n[{id}]").as_bytes())?;
            file.changed.store(true, Ordering::Release);
        }
        Ok(())
    }
}

struct CheckedStorage {
    inner: Box<dyn TorrentStorage>,
    log: Arc<WriteLog>,
}

impl TorrentStorage for CheckedStorage {
    fn init(&mut self, shared: &ManagedTorrentShared, metadata: &TorrentMetadata) -> Result<()> {
        self.inner.init(shared, metadata)
    }
    fn pread_exact(&self, id: usize, offset: u64, buf: &mut [u8]) -> Result<()> {
        self.inner.pread_exact(id, offset, buf)
    }
    fn pwrite_all(&self, id: usize, offset: u64, data: &[u8]) -> Result<()> {
        let Some(file) = self.log.original(id) else {
            return self.inner.pwrite_all(id, offset, data);
        };
        // A missing piece may straddle a complete original and an unselected
        // neighbour. Don't write the original half back if it already matches.
        let mut current = vec![0; data.len()];
        if self.inner.pread_exact(id, offset, &mut current).is_ok() && current == data {
            return Ok(());
        }
        self.inner.pwrite_all(id, offset, data)?;
        self.log.record(id, file)
    }
    fn ensure_file_length(&self, id: usize, len: u64) -> Result<()> {
        let Some(file) = self.log.original(id) else {
            return self.inner.ensure_file_length(id, len);
        };
        if file.size == len {
            return Ok(());
        }
        self.inner.ensure_file_length(id, len)?;
        self.log.record(id, file)
    }
    fn take(&self) -> Result<Box<dyn TorrentStorage>> {
        Ok(Box::new(Self {
            inner: self.inner.take()?,
            log: self.log.clone(),
        }))
    }
    fn remove_file(&self, _id: usize, _path: &Path) -> Result<()> {
        bail!("Удаление доступно только через проверку списка файлов")
    }
    fn remove_directory_if_empty(&self, _path: &Path) -> Result<()> {
        Ok(())
    }
}

pub fn forget(cache: &Path, t: &Torrent, meta: Option<&Meta>) {
    if check_source(t, cache).is_err() {
        return;
    }
    let path = Path::new(&t.source);
    let scratch = path.with_extension("parts");
    if let Some(meta) = meta
        && check_directory(&scratch).is_ok()
        && scratch.is_dir()
    {
        for file in &meta.files {
            let _ = fs::remove_file(scratch.join(file.id.to_string()));
        }
        let _ = fs::remove_dir(&scratch);
    }
    let _ = fs::remove_file(path.with_extension("targets"));
    let _ = fs::remove_file(path);
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::metainfo::File;

    fn preview() -> Preview {
        Preview {
            bytes: vec![],
            peers: vec![],
            selected: vec![0, 1],
            meta: Meta {
                name: "collection".into(),
                key: "a".repeat(40),
                files: vec![
                    File {
                        id: 0,
                        name: "first.dat".into(),
                        size: 2,
                    },
                    File {
                        id: 1,
                        name: "nested/last.dat".into(),
                        size: 4,
                    },
                ],
                multi: true,
                trackers: vec![],
            }
            .into(),
        }
    }

    fn reserve_native(home: &Path, preview: &Preview, ids: Vec<u32>) -> Result<Torrent> {
        let cache = home.join("profile/torrents");
        let plan = Plan::new(preview, &cache, home, ids, false, &HashSet::new())?;
        plan.reserve(preview, &cache)?.committed = true;
        Ok(plan.torrent)
    }

    #[test]
    fn native_keeps_skipped_files_private_and_does_not_claim_unchanged_originals() -> Result<()> {
        let dir = tempfile::tempdir()?;
        let preview = preview();
        let first = dir.path().join("first.dat");
        let last = dir.path().join("nested/last.dat");
        fs::create_dir(dir.path().join("nested"))?;
        fs::write(&first, b"ok")?;
        fs::write(&last, b"mine")?;
        let t = reserve_native(dir.path(), &preview, vec![0])?;
        let (storage, handles) = before_native_start(&t, &preview.meta)?;
        let scratch = Path::new(&t.source).with_extension("parts");
        let mut buf = [0; 4];
        let missing = storage.read(1, 0, &mut buf).unwrap_err();
        assert_eq!(
            missing.downcast_ref::<std::io::Error>().unwrap().kind(),
            ErrorKind::UnexpectedEof
        );
        assert!(!scratch.exists());
        storage.write(0, 0, b"ok")?;
        storage.write(1, 0, b"data")?;
        handles.finish_verified(true, &[2, 4])?;
        storage.read(1, 0, &mut buf)?;
        assert_eq!(&buf, b"data");
        assert_eq!(fs::read(scratch.join("1"))?, b"data");
        handles.close();
        assert!(storage.read(1, 0, &mut buf).is_err());
        let (reopened, handles) = before_native_start(&t, &preview.meta)?;
        reopened.read(1, 0, &mut buf)?;
        assert_eq!(&buf, b"data");
        handles.close();
        remove_selected(&t, &preview.meta, &HashSet::new())?;
        assert_eq!(fs::read(first)?, b"ok");
        assert_eq!(fs::read(last)?, b"mine");
        Ok(())
    }

    #[test]
    fn native_checks_indices_ranges_and_releases_verified_files_individually() -> Result<()> {
        let dir = tempfile::tempdir()?;
        let mut preview = preview();
        let meta = Arc::get_mut(&mut preview.meta).unwrap();
        meta.files[1].id = 2; // The index in between is a padding file.
        let t = reserve_native(dir.path(), &preview, vec![0, 2])?;
        let (storage, handles) = before_native_start(&t, &preview.meta)?;
        assert_eq!(storage.info_hash(), t.key);
        assert_eq!(storage.layout(), [(0, 2), (2, 4)]);
        assert!(storage.write(1, 0, b"!").is_err());
        assert!(storage.read(2, u64::MAX, &mut [0]).is_err());
        assert!(storage.write(0, 1, b"!!").is_err());
        assert!(storage.read(2, 0, &mut [0; 4]).is_err());
        let last = dir.path().join("nested/last.dat");
        assert_eq!(fs::metadata(&last)?.len(), 0);
        storage.write(2, 2, b"cd")?;
        storage.write(2, 0, b"ab")?;
        handles.finish_verified(false, &[0, 0, 4])?;
        assert_eq!(fs::read(&last)?, b"abcd");
        assert!(storage.write(2, 1, b"!").is_err());
        fs::rename(&last, dir.path().join("saved"))?;
        fs::write(&last, b"mine")?;
        assert!(storage.read(2, 0, &mut [0; 4]).is_err());
        storage.write(0, 0, b"ok")?;
        assert!(handles.finish_verified(true, &[2, 0, 4]).is_err());
        handles.close();
        assert!(storage.write(0, 0, b"no").is_err());
        assert!(before_native_start(&t, &preview.meta).is_err());
        assert_eq!(fs::read(last)?, b"mine");
        Ok(())
    }

    #[test]
    fn native_rechecks_the_actual_handle_before_first_write() -> Result<()> {
        let dir = tempfile::tempdir()?;
        let preview = preview();
        let t = reserve_native(dir.path(), &preview, vec![0])?;
        let (storage, handles) = before_native_start(&t, &preview.meta)?;
        let path = dir.path().join("first.dat");
        fs::rename(&path, dir.path().join("saved"))?;
        fs::write(&path, b"my")?;
        assert!(storage.write(0, 0, b"NO").is_err());
        assert_eq!(fs::read(&path)?, b"my");
        fs::remove_file(&path)?;
        assert!(storage.write(0, 0, b"NO").is_err());
        assert!(!path.exists());
        handles.close();
        Ok(())
    }

    #[cfg(windows)]
    #[test]
    fn native_windows_excludes_edits_until_the_file_is_verified() -> Result<()> {
        use std::os::windows::fs::OpenOptionsExt;
        let dir = tempfile::tempdir()?;
        let preview = preview();
        let path = dir.path().join("first.dat");
        fs::write(&path, b"aa")?;
        let t = reserve_native(dir.path(), &preview, vec![0])?;
        let (storage, handles) = before_native_start(&t, &preview.meta)?;
        let external_write = || fs::OpenOptions::new().write(true).open(&path);
        storage.read(0, 0, &mut [0; 2])?;
        assert_eq!(external_write().unwrap_err().raw_os_error(), Some(32));
        storage.write(0, 0, b"ab")?;
        assert_eq!(external_write().unwrap_err().raw_os_error(), Some(32));
        assert_eq!(fs::read(&path)?, b"ab");
        handles.finish_verified(false, &[2])?;
        storage.read(0, 0, &mut [0; 2])?;
        drop(
            fs::OpenOptions::new()
                .write(true)
                .share_mode(0)
                .open(path)?,
        );
        handles.close();
        Ok(())
    }

    #[test]
    fn native_only_truncates_confirmed_oversize_targets_after_verification() -> Result<()> {
        let dir = tempfile::tempdir()?;
        let preview = preview();
        let path = dir.path().join("first.dat");
        fs::write(&path, b"ok-old")?;
        let t = reserve_native(dir.path(), &preview, vec![0])?;
        let (storage, handles) = before_native_start(&t, &preview.meta)?;
        let mut buf = [0; 2];
        storage.read(0, 0, &mut buf)?;
        assert_eq!(&buf, b"ok");
        handles.finish_verified(false, &[1])?;
        assert_eq!(fs::read(&path)?, b"ok-old");
        handles.finish_verified(true, &[2])?;
        assert_eq!(fs::read(&path)?, b"ok");
        handles.close();
        remove_selected(&t, &preview.meta, &HashSet::new())?;
        assert!(!path.exists());
        Ok(())
    }

    #[test]
    fn folder_choices_keep_parent_and_protect_other_paths() -> Result<()> {
        let home = tempfile::tempdir()?;
        let cache = home.path().join("profile/torrents");
        let mut preview = preview();
        let flat = Plan::new(
            &preview,
            &cache,
            home.path(),
            vec![1],
            false,
            &HashSet::new(),
        )?;
        assert_eq!(output(&flat.torrent)?, home.path());
        assert!(!flat.owns_root);
        let meta = Arc::get_mut(&mut preview.meta).unwrap();
        meta.files.truncate(1);
        meta.multi = false;
        for (name, folder) in [
            ("image.iso", "image"),
            ("README", "README - файлы"),
            ("archive.tar.gz", "archive.tar"),
            ("...iso", "...iso - файлы"),
        ] {
            let meta = Arc::get_mut(&mut preview.meta).unwrap();
            meta.name = name.into();
            meta.files[0].name = name.into();
            let nested = Plan::new(
                &preview,
                &cache,
                home.path(),
                vec![0],
                true,
                &HashSet::new(),
            )?;
            assert_eq!(output(&nested.torrent)?, home.path().join(folder));
            assert_eq!(nested.parent, home.path().to_str().unwrap());
            assert!(nested.subfolder && nested.owns_root);
        }
        Ok(())
    }

    #[test]
    fn replacement_or_missing_index_prevents_deleting_any_file() -> Result<()> {
        let home = tempfile::tempdir()?;
        let cache = home.path().join("profile/torrents");
        let preview = preview();
        let plan = Plan::new(
            &preview,
            &cache,
            home.path(),
            vec![0, 1],
            true,
            &HashSet::new(),
        )?;
        plan.reserve(&preview, &cache)?.committed = true;
        let t = &plan.torrent;
        let first = output(t)?.join("first.dat");
        let last = output(t)?.join("nested/last.dat");
        fs::write(&first, b"ok")?;
        fs::rename(&last, home.path().join("saved"))?;
        fs::write(&last, b"mine")?;
        assert!(remove_selected(t, &preview.meta, &HashSet::new()).is_err());
        assert!(before_start(t, &preview.meta).is_err());
        assert_eq!(fs::read(&first)?, b"ok");
        assert_eq!(fs::read(&last)?, b"mine");
        fs::remove_file(Ownership::path(t))?;
        assert!(remove_selected(t, &preview.meta, &HashSet::new()).is_err());
        assert!(before_start(t, &preview.meta).is_err());
        assert!(first.exists() && last.exists());
        Ok(())
    }

    #[test]
    fn paths_are_exclusive_and_unchanged_originals_survive() -> Result<()> {
        let home = tempfile::tempdir()?;
        let cache = home.path().join("profile/torrents");
        let preview = preview();
        let root = home.path().join("collection");
        fs::create_dir(&root)?;
        let first = root.join("first.dat");
        let last = root.join("nested/last.dat");
        fs::write(&first, b"ok")?;
        let plan = Plan::new(
            &preview,
            &cache,
            home.path(),
            vec![1, 0],
            true,
            &HashSet::new(),
        )?;
        assert_eq!(plan.conflicts(&preview.meta), ["first.dat"]);
        assert!(!last.exists());
        let t = &plan.torrent;
        let busy = names(t, &preview.meta)?.collect();
        assert!(Plan::new(&preview, &cache, home.path(), vec![0], true, &busy).is_err());
        plan.reserve(&preview, &cache)?.committed = true;
        fs::write(&last, b"done")?;
        assert!(remove_selected(t, &preview.meta, &busy).is_err());
        assert!(last.exists());
        fs::write(&first, b"edited after confirmation")?;
        assert!(before_start(t, &preview.meta).is_err());
        remove_selected(t, &preview.meta, &HashSet::new())?;
        assert!(!last.exists());
        assert_eq!(fs::read(first)?, b"edited after confirmation");
        Ok(())
    }

    #[test]
    fn late_conflict_rolls_back_new_files_without_touching_originals() -> Result<()> {
        let home = tempfile::tempdir()?;
        let cache = home.path().join("profile/torrents");
        let preview = preview();
        let root = home.path().join("collection");
        fs::create_dir_all(root.join("nested"))?;
        let plan = Plan::new(
            &preview,
            &cache,
            home.path(),
            vec![0, 1],
            true,
            &HashSet::new(),
        )?;
        let last = root.join("nested/last.dat");
        fs::write(&last, b"late")?;
        assert!(plan.reserve(&preview, &cache).is_err());
        assert!(!root.join("first.dat").exists());
        assert_eq!(fs::read(&last)?, b"late");
        fs::hard_link(&last, root.join("first.dat"))?;
        assert!(
            Plan::new(
                &preview,
                &cache,
                home.path(),
                vec![0],
                true,
                &HashSet::new()
            )
            .is_err()
        );
        Ok(())
    }
}
