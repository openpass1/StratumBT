use std::{
    collections::HashSet,
    fs,
    io::Read,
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
    pub multi: bool,
}

pub struct Preview {
    pub meta: Arc<Meta>,
    pub selected: Vec<u32>,
    pub peers: Vec<SocketAddr>,
    pub(crate) bytes: Vec<u8>,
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
    preview(bytes, peers, only)
}

pub(crate) fn inspect_file(path: &Path) -> Result<Preview> {
    preview(read(path)?, vec![], None)
}

pub(crate) fn preview(
    bytes: Vec<u8>,
    peers: Vec<SocketAddr>,
    only: Option<Vec<usize>>,
) -> Result<Preview> {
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
    pub fn folder_name(&self) -> String {
        if self.multi {
            return self.name.clone();
        }
        let stem = Path::new(&self.name)
            .file_stem()
            .and_then(|s| s.to_str())
            .unwrap_or_default();
        if stem != self.name && valid_part(stem) {
            stem.to_owned()
        } else {
            format!("{} - файлы", self.name)
        }
    }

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

    pub fn magnet(&self) -> String {
        let mut uri = reqwest::Url::parse(&format!("magnet:?xt=urn:btih:{}", self.key))
            .expect("validated v1 hash");
        uri.query_pairs_mut().append_pair("dn", &self.name);
        uri.to_string()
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
