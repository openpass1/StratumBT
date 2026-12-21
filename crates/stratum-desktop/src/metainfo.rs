use std::{
    collections::HashSet,
    fmt, fs,
    io::Read,
    net::{IpAddr, SocketAddr},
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

pub enum Source {
    File(PathBuf),
    Magnet(String),
}

impl fmt::Debug for Source {
    fn fmt(&self, out: &mut fmt::Formatter<'_>) -> fmt::Result {
        out.write_str(match self {
            Self::File(_) => "File(…)",
            Self::Magnet(_) => "Magnet(…)",
        })
    }
}

/// A display-only tracker origin. Never store the announce URL in a UI row.
#[derive(Clone, Debug, Eq, PartialEq)]
pub struct TrackerLabel(String);

impl TrackerLabel {
    pub fn parse(raw: &str) -> Option<Self> {
        if raw.len() > 2048 || raw.chars().any(|c| c == '\\' || c.is_control()) {
            return None;
        }
        // URL parsing can silently repair an empty authority or decode escapes
        // in HTTP hosts. UDP hosts, by contrast, can contain opaque text.
        let (scheme, rest) = raw.split_once("://")?;
        let authority = rest.split(['/', '?', '#']).next()?.rsplit('@').next()?;
        if authority.is_empty() || authority.contains('%') || authority.ends_with(':') {
            return None;
        }
        let url = reqwest::Url::parse(raw).ok()?;
        let protocol = match url.scheme() {
            "http" => "HTTP",
            "https" => "HTTPS",
            "udp" => "UDP",
            _ => return None,
        };
        if !url.scheme().eq_ignore_ascii_case(scheme) || url.port_or_known_default()? == 0 {
            return None;
        }
        let host = url.host_str()?;
        let host = host.strip_suffix('.').unwrap_or(host);
        let bare = host
            .strip_prefix('[')
            .and_then(|s| s.strip_suffix(']'))
            .unwrap_or(host);
        if bare.parse::<IpAddr>().is_err() && !valid_dns_name(host) {
            return None;
        }
        let host = host.to_ascii_lowercase();
        // Url::port omits the standard HTTP and HTTPS ports.
        Some(Self(match url.port() {
            Some(port) => format!("{protocol} · {host}:{port}"),
            None => format!("{protocol} · {host}"),
        }))
    }

    pub fn as_str(&self) -> &str {
        &self.0
    }
}

fn valid_dns_name(host: &str) -> bool {
    host.len() <= 253
        && (host.contains('.') || host.eq_ignore_ascii_case("localhost"))
        && host
            .rsplit('.')
            .next()
            .is_some_and(|s| s.bytes().any(|b| b.is_ascii_alphabetic()))
        && host.split('.').all(|label| {
            (1..=63).contains(&label.len())
                && !label.starts_with('-')
                && !label.ends_with('-')
                && label
                    .bytes()
                    .all(|b| b.is_ascii_alphanumeric() || b == b'-')
        })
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
    pub trackers: Vec<TrackerLabel>,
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

fn parse_magnet(url: &str) -> Result<Magnet> {
    ensure!(
        url.starts_with("magnet:?") && url.len() <= 65536,
        "Нужна ссылка magnet:?xt=urn:btih:…"
    );
    // librqbit expands each BEP 53 range into a Vec before looking up
    // metadata. Bound the aggregate allocation, including duplicate ranges.
    let parsed =
        reqwest::Url::parse(url).map_err(|_| anyhow::anyhow!("Некорректная magnet-ссылка"))?;
    let mut remaining = 65_536usize;
    for (key, value) in parsed.query_pairs() {
        if key != "so" {
            continue;
        }
        for selection in value.split(',').filter(|v| !v.is_empty()) {
            let (first, last) = selection.split_once('-').unwrap_or((selection, selection));
            let first = first.parse::<usize>().context("Неверный номер файла")?;
            let last = last.parse::<usize>().context("Неверный номер файла")?;
            let count = last
                .checked_sub(first)
                .and_then(|n| n.checked_add(1))
                .context("Неверный диапазон файлов")?;
            remaining = remaining
                .checked_sub(count)
                .context("В magnet можно выбрать до 65 536 файлов")?;
        }
    }
    // librqbit includes the supplied base32 text in some parsing errors.
    Magnet::parse(url).map_err(|_| anyhow::anyhow!("Некорректная magnet-ссылка или BTIH"))
}

pub async fn inspect(
    session: Arc<Session>,
    source: Source,
    peers: Vec<SocketAddr>,
) -> Result<Preview> {
    let (bytes, peers, only) = match source {
        Source::File(path) => (read(&path)?, peers, None),
        Source::Magnet(url) => {
            let hash = parse_magnet(&url)?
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
    let only = only.map(|ids| ids.into_iter().collect::<HashSet<_>>());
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
        let mut trackers = Vec::new();
        for endpoint in raw.iter_announce() {
            if let Ok(text) = std::str::from_utf8(endpoint.as_ref())
                && let Some(label) = TrackerLabel::parse(text)
                && !trackers.contains(&label)
            {
                trackers.push(label);
                if trackers.len() == 32 {
                    break;
                }
            }
        }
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
fn tracker_labels_keep_only_protocol_host_and_non_default_port() {
    for (url, label) in [
        (
            "https://user:pass@Tracker.Example:443/path?key=test#note",
            "HTTPS · tracker.example",
        ),
        (
            "http://tracker.example:80/announce",
            "HTTP · tracker.example",
        ),
        ("http://127.0.0.1:8080/a", "HTTP · 127.0.0.1:8080"),
        ("https://[2001:db8::1]:9443/a", "HTTPS · [2001:db8::1]:9443"),
        (
            "udp://Tracker.Example:6969/announce",
            "UDP · tracker.example:6969",
        ),
    ] {
        assert_eq!(TrackerLabel::parse(url).unwrap().as_str(), label);
    }
}

#[test]
fn tracker_labels_reject_opaque_and_malformed_hosts() {
    for url in [
        "other://tracker.example/announce",
        "https:///tracker.example/announce",
        "https://tracker.example&key=test/announce",
        "udp://tracker.example%3Fkey=test:80/announce",
        "udp://tracker.example%2Ftest:80/announce",
        "udp://test%40tracker.example:80/announce",
        "udp://tracker.example/announce",
        "https://tracker.example:0/announce",
        "https://tracker.\nexample/announce",
        "https://tracker..example/announce",
        "https://-tracker.example/announce",
        "https://tracker-.example/announce",
        "https://tracker_example.org/announce",
        "udp://999.999.999.999:80/announce",
    ] {
        assert!(TrackerLabel::parse(url).is_none());
    }
    let long = format!("https://{}.example/announce", "a".repeat(64));
    assert!(TrackerLabel::parse(&long).is_none());
}

#[test]
fn preview_redacts_tracker_labels_and_keeps_original_metadata() -> Result<()> {
    let urls = [
        "https://tracker.example/announce?key=marker",
        "https://tracker.example/marker",
        "udp://tracker.example%2Fmarker:6969/announce",
    ];
    let mut raw = String::from("d13:announce-listll");
    for url in urls {
        raw.push_str(&format!("{}:{url}", url.len()));
    }
    raw.push_str(
        "ee4:infod6:lengthi1e4:name1:x12:piece lengthi16384e6:pieces20:12345678901234567890ee",
    );
    let p = preview(raw.as_bytes().to_vec(), vec![], None)?;
    assert_eq!(p.bytes, raw.as_bytes());
    assert_eq!(p.meta.trackers.len(), 1);
    assert_eq!(p.meta.trackers[0].as_str(), "HTTPS · tracker.example");
    assert!(!format!("{:?}", p.meta).contains("marker"));
    assert!(!p.meta.magnet().contains("marker"));
    Ok(())
}

#[test]
fn magnet_diagnostics_never_echo_an_invalid_btih_or_tracker() {
    let invalid = "z".repeat(32);
    let uri = format!("magnet:?xt=urn:btih:{invalid}&tr=https://tracker.example/marker");
    let error = parse_magnet(&uri).err().unwrap();
    assert_eq!(format!("{error:#}"), "Некорректная magnet-ссылка или BTIH");
    let debug = format!("{:?}", Source::Magnet(uri));
    assert!(!debug.contains(&invalid));
    assert!(!debug.contains("marker"));
}

#[test]
fn magnet_file_selection_is_bounded_before_expansion() {
    let base = "magnet:?xt=urn:btih:0123456789abcdef0123456789abcdef01234567";
    let parsed = parse_magnet(&format!("{base}&so=2,5-7&%73o=9")).unwrap();
    assert_eq!(parsed.get_select_only().unwrap(), [2, 5, 6, 7, 9]);
    for suffix in ["so=0-65536", "so=0-32767&%73o=0%2D32768", "so=5-1"] {
        assert!(parse_magnet(&format!("{base}&{suffix}")).is_err());
    }
    assert!(parse_magnet(&format!("{base}&so=0-{}", usize::MAX)).is_err());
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
