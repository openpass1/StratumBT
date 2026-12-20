use std::{
    collections::HashSet,
    fs,
    io::{Read, Write},
    net::SocketAddr,
    path::{Path, PathBuf},
    sync::Arc,
    time::Duration,
};

use anyhow::{Context, Result, bail, ensure};
use librqbit::{
    AddTorrent, AddTorrentOptions, AddTorrentResponse, Magnet, Session, torrent_from_bytes,
};
use stratum_core::Torrent;

const MAX_META: u64 = 32 * 1024 * 1024;

#[derive(Debug)]
pub enum Source {
    File(PathBuf),
    Magnet(String),
}

#[derive(Debug)]
pub struct File {
    pub id: u32,
    pub name: String,
    pub size: u64,
}

#[derive(Debug)]
pub struct Meta {
    pub key: String,
    pub name: String,
    pub files: Vec<File>,
    pub trackers: Vec<String>,
    multi: bool,
}

pub struct Preview {
    pub meta: Arc<Meta>,
    pub selected: Vec<u32>,
    pub peers: Vec<SocketAddr>,
    bytes: Vec<u8>,
}

fn read(path: &Path) -> Result<Vec<u8>> {
    let mut bytes = vec![];
    fs::File::open(path)?
        .take(MAX_META + 1)
        .read_to_end(&mut bytes)?;
    ensure!(bytes.len() as u64 <= MAX_META, "Метаданные больше 32 МиБ");
    Ok(bytes)
}

pub async fn inspect(
    session: Arc<Session>,
    source: Source,
    peers: Vec<SocketAddr>,
) -> Result<Preview> {
    let (bytes, peers, only) = match source {
        Source::File(path) => (read(&path)?, peers, None),
        Source::Magnet(url) => {
            ensure!(
                url.starts_with("magnet:?") && url.len() <= 65536,
                "Нужна ссылка magnet:?xt=urn:btih:…"
            );
            let hash = Magnet::parse(&url)?
                .as_id20()
                .context("Нужен magnet с BTIH (v1)")?;
            let opts = AddTorrentOptions {
                list_only: true,
                initial_peers: Some(peers),
                ..Default::default()
            };
            let response = tokio::time::timeout(
                Duration::from_secs(90),
                session.add_torrent(AddTorrent::from_url(url), Some(opts)),
            )
            .await
            .context("Не удалось получить метаданные за 90 с")??;
            let AddTorrentResponse::ListOnly(list) = response else {
                bail!("Торрент уже добавлен")
            };
            ensure!(
                list.info_hash == hash
                    && torrent_from_bytes(&list.torrent_bytes)?.info_hash == hash,
                "Метаданные не соответствуют magnet"
            );
            (
                list.torrent_bytes.to_vec(),
                list.seen_peers,
                list.only_files,
            )
        }
    };
    let meta = Arc::new(Meta::parse(&bytes)?);
    let selected = meta
        .files
        .iter()
        .filter(|f| {
            only.as_ref()
                .is_none_or(|ids| ids.contains(&(f.id as usize)))
        })
        .map(|f| f.id)
        .collect();
    Ok(Preview {
        meta,
        bytes,
        peers,
        selected,
    })
}

fn valid_part(part: &str) -> bool {
    let upper = part
        .split('.')
        .next()
        .unwrap_or("")
        .trim_end()
        .to_ascii_uppercase();
    let reserved = matches!(
        upper.as_str(),
        "CON" | "PRN" | "AUX" | "NUL" | "CONIN$" | "CONOUT$"
    ) || ["COM", "LPT"].iter().any(|prefix| {
        upper
            .strip_prefix(prefix)
            .is_some_and(|s| s.chars().count() == 1 && "0123456789¹²³".contains(s))
    });
    !reserved
        && !part.is_empty()
        && !part.ends_with(['.', ' '])
        && !part
            .chars()
            .any(|c| c.is_control() || r#"<>:"/\|?*"#.contains(c))
}

impl Meta {
    fn parse(bytes: &[u8]) -> Result<Self> {
        ensure!(bytes.len() as u64 <= MAX_META, "Слишком большие метаданные");
        let raw = torrent_from_bytes(bytes).context("Нужен файл .torrent с метаданными v1")?;
        let key = raw.info_hash.as_string();
        let trackers = raw
            .iter_announce()
            .filter_map(|s| {
                let url = reqwest::Url::parse(std::str::from_utf8(s.as_ref()).ok()?).ok()?;
                Some(format!("{}://{}", url.scheme(), url.host_str()?))
            })
            .collect();
        let info = raw.info.data.validate()?;
        ensure!(
            !info.info().private,
            "Приватные раздачи пока не поддерживаются"
        );
        let name = info.name().context("Нет имени раздачи")?.into_owned();
        ensure!(valid_part(&name), "Недопустимое имя для Windows");
        let mut files = vec![];
        let mut paths = HashSet::new();
        for (i, file) in info.iter_file_details().enumerate() {
            if file.attrs().padding {
                continue;
            }
            ensure!(
                !file.attrs().symlink && file.symlink_path.is_none(),
                "Ссылки на файлы запрещены"
            );
            ensure!(
                file.filename.iter_components().all(|s| valid_part(&s)),
                "Недопустимый путь для Windows"
            );
            let name = file.filename.to_vec().join("/");
            ensure!(paths.insert(name.to_uppercase()), "Совпадают имена файлов");
            files.push(File {
                id: i.try_into()?,
                name,
                size: file.len,
            });
        }
        ensure!(!files.is_empty(), "Пустая раздача");
        Ok(Self {
            key,
            name,
            files,
            trackers,
            multi: info.info().files.is_some(),
        })
    }

    pub fn load(t: &Torrent) -> Result<(Self, Vec<u8>)> {
        let bytes = read(Path::new(&t.source))?;
        let meta = Self::parse(&bytes)?;
        ensure!(meta.key == t.key, "Изменился хеш раздачи");
        Ok((meta, bytes))
    }

    pub fn selected_size(&self, files: &[u32]) -> u64 {
        self.files
            .iter()
            .filter(|f| files.is_empty() || files.binary_search(&f.id).is_ok())
            .map(|f| f.size)
            .sum()
    }

    // The library opens all real files, including unselected neighbours
    // of boundary pieces. Check every component before allowing resume.
    pub fn check_paths(&self, root: &Path, fresh: bool) -> Result<()> {
        ensure!(root.is_absolute(), "Укажите полный путь к папке");
        for file in &self.files {
            let mut path = root.to_path_buf();
            for component in std::iter::once("").chain(file.name.split('/')) {
                if !component.is_empty() {
                    path.push(component);
                }
                let attr = match path.symlink_metadata() {
                    Ok(m) => m,
                    Err(e) if e.kind() == std::io::ErrorKind::NotFound => break,
                    Err(e) => return Err(e.into()),
                };
                #[cfg(windows)]
                {
                    use std::os::windows::fs::MetadataExt;
                    ensure!(
                        attr.file_attributes() & 0x400 == 0,
                        "Путь содержит точку повторного анализа"
                    );
                }
                ensure!(!attr.is_symlink(), "Путь содержит ссылку");
                if attr.is_file() {
                    ensure!(!fresh, "Файл уже существует. Выберите другую папку");
                }
            }
        }
        Ok(())
    }
}

impl Preview {
    /// Reserve new names without truncating existing files. The cache and
    /// queue refer only to our own copy, even if the original disappears.
    pub fn prepare(&self, cache: &Path, parent: &Path, mut files: Vec<u32>) -> Result<Torrent> {
        files.sort_unstable();
        files.dedup();
        ensure!(
            !files.is_empty()
                && self.meta.selected_size(&files) > 0
                && files.iter().all(|id| self
                    .meta
                    .files
                    .binary_search_by_key(id, |f| f.id)
                    .is_ok()),
            "Выберите файлы для загрузки"
        );
        ensure!(
            parent.is_absolute() && parent.is_dir(),
            "Выберите существующую папку"
        );
        let root = if self.meta.multi {
            parent.join(&self.meta.name)
        } else {
            parent.to_owned()
        };
        self.meta.check_paths(&root, true)?;
        fs::create_dir_all(cache)?;
        let mut tmp = tempfile::NamedTempFile::new_in(cache)?;
        tmp.write_all(&self.bytes)?;
        tmp.as_file().sync_all()?;
        let path = cache.join(format!("{}.torrent", self.meta.key));
        tmp.persist(&path)?;
        if self.meta.multi {
            fs::create_dir(&root).context("Папка раздачи уже существует или недоступна")?;
        }
        for f in &self.meta.files {
            let file = root.join(&f.name);
            fs::create_dir_all(file.parent().context("Неверный путь")?)?;
            fs::File::create_new(file).context("Имя файла уже занято или недоступно")?;
        }
        Ok(Torrent {
            key: self.meta.key.clone(),
            source: path.to_string_lossy().into_owned(),
            directory: Some(root.to_string_lossy().into_owned()),
            files: if files.len() == self.meta.files.len() {
                vec![]
            } else {
                files
            },
        })
    }
}

#[test]
fn windows_paths_are_restricted_before_disk_access() {
    for s in [
        "",
        ".",
        "..",
        "aux",
        "NUL.txt",
        "a:b",
        "C:\\temp",
        "LPT¹.dat",
        "dir/file",
        "trailing.",
    ] {
        assert!(!valid_part(s), "{s}");
    }
    assert!(valid_part("Тест 01.iso"));
}
