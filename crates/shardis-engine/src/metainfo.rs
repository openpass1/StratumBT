//! Verified BEP 9 metadata. This module never opens files. The caller must
//! still verify the chosen directory, file identities and overwrite consent.

mod torrent;
pub use torrent::TorrentFile;

use std::{io, str};

use ring::digest::{SHA1_FOR_LEGACY_USE_ONLY, digest};

use crate::{
    bencode::{self, Value},
    wire::V1,
};

/// An entry in v1 byte-stream order. For multi-file torrents, `path` is
/// relative to the torrent root. For a single file it contains its name.
#[derive(Debug, Eq, PartialEq)]
pub struct FileSpec {
    pub len: u64,
    pub path: Vec<String>,
    /// Never materialize or select this name. Supply separate, unselected
    /// scratch storage for each padding entry, even for repeated .pad names.
    pub padding: bool,
}

#[derive(Debug)]
pub struct Info {
    hash: [u8; 20],
    name: String,
    files: Vec<FileSpec>,
    length: u64,
    piece_size: u32,
    hashes: Vec<[u8; 20]>,
}

fn invalid(message: &'static str) -> io::Error {
    io::Error::new(io::ErrorKind::InvalidData, message)
}

impl Info {
    /// `raw` is the complete, original bencoded info dictionary. Hash these
    /// exact bytes before interpreting fields, including any unknown keys.
    pub fn parse(expected: [u8; 20], raw: &[u8]) -> io::Result<Self> {
        if raw.len() > bencode::MAX_BYTES {
            return Err(invalid("metadata exceeds 2 MiB"));
        }
        if digest(&SHA1_FOR_LEGACY_USE_ONLY, raw).as_ref() != expected {
            return Err(invalid("metadata does not match the requested info hash"));
        }
        let info = bencode::parse(raw)?;
        if let Some(private) = info.get(b"private")
            && private.int() != Some(0)
        {
            return Err(invalid("private torrents are unsupported"));
        }
        if info.get(b"meta version").is_some()
            || info.get(b"file tree").is_some()
            || info.get(b"piece layers").is_some()
        {
            return Err(invalid("v2 and hybrid torrents are unsupported"));
        }

        let name = component(field(&info, b"name", b"name.utf-8")?)?;
        let padding = attributes(&info)?;
        let files = match (info.get(b"length"), info.get(b"files")) {
            (Some(_), None) => vec![FileSpec {
                len: file_length(&info)?,
                path: vec![name.clone()],
                padding,
            }],
            (None, Some(entries)) if !padding => {
                let entries = entries.list().ok_or_else(|| invalid("invalid file list"))?;
                let mut files = Vec::with_capacity(entries.len());
                for entry in entries {
                    let path = field(entry, b"path", b"path.utf-8")?
                        .list()
                        .filter(|path| !path.is_empty())
                        .ok_or_else(|| invalid("missing file path"))?;
                    files.push(FileSpec {
                        len: file_length(entry)?,
                        path: path.iter().map(component).collect::<io::Result<_>>()?,
                        padding: attributes(entry)?,
                    });
                }
                check_paths(&name, &files)?;
                files
            }
            _ => return Err(invalid("expected either a length or a file list")),
        };
        if !files.iter().any(|f| !f.padding && f.len > 0) {
            return Err(invalid("no nonempty data files"));
        }
        let length = files.iter().try_fold(0u64, |sum, f| {
            sum.checked_add(f.len)
                .ok_or_else(|| invalid("file length overflow"))
        })?;
        let piece_size = info
            .get(b"piece length")
            .and_then(Value::int)
            .and_then(|n| u32::try_from(n).ok())
            .ok_or_else(|| invalid("missing or invalid piece length"))?;
        let (hashes, tail) = info
            .get(b"pieces")
            .and_then(Value::bytes)
            .ok_or_else(|| invalid("invalid piece hashes"))?
            .as_chunks::<20>();
        if !tail.is_empty() {
            return Err(invalid("truncated piece hash"));
        }
        // Check the same piece size, count and total as the wire engine
        // before copying any hashes or returning paths to the caller.
        V1::new(expected, length, piece_size, hashes)
            .map_err(|_| invalid("invalid v1 piece geometry"))?;
        Ok(Self {
            hash: expected,
            name,
            files,
            length,
            piece_size,
            hashes: hashes.to_vec(),
        })
    }

    pub fn torrent(&self) -> io::Result<V1<'_>> {
        V1::new(self.hash, self.length, self.piece_size, &self.hashes)
    }

    pub fn length(&self) -> u64 {
        self.length
    }

    pub fn name(&self) -> &str {
        &self.name
    }

    pub fn files(&self) -> &[FileSpec] {
        &self.files
    }
}

fn file_length(entry: &Value<'_>) -> io::Result<u64> {
    entry
        .get(b"length")
        .and_then(Value::int)
        .and_then(|n| u64::try_from(n).ok())
        .ok_or_else(|| invalid("missing or invalid file length"))
}

fn attributes(entry: &Value<'_>) -> io::Result<bool> {
    if entry.get(b"pieces root").is_some() {
        return Err(invalid("v2 file entries are unsupported"));
    }
    let attr = match entry.get(b"attr") {
        None => &[][..],
        Some(value) => value
            .bytes()
            .ok_or_else(|| invalid("invalid file attributes"))?,
    };
    if attr.contains(&b'l')
        || entry.get(b"symlink path").is_some()
        || entry.get(b"symlink path.utf-8").is_some()
    {
        return Err(invalid("symbolic links are unsupported"));
    }
    Ok(attr.contains(&b'p'))
}

// Legacy alternate names must agree with the UTF-8 fields we actually use.
fn field<'a, 'b>(entry: &'b Value<'a>, key: &[u8], alternate: &[u8]) -> io::Result<&'b Value<'a>> {
    let value = entry
        .get(key)
        .ok_or_else(|| invalid("missing name or path"))?;
    if entry.get(alternate).is_some_and(|alias| alias != value) {
        return Err(invalid("conflicting names or paths"));
    }
    Ok(value)
}

fn component(value: &Value<'_>) -> io::Result<String> {
    let part = value
        .bytes()
        .and_then(|b| str::from_utf8(b).ok())
        .ok_or_else(|| invalid("expected a UTF-8 path component"))?;
    if part.is_empty()
        || part.ends_with(['.', ' '])
        || part.encode_utf16().count() > 255
        || part
            .chars()
            .any(|c| c.is_control() || r#"<>:"/\|?*"#.contains(c))
    {
        return Err(invalid("invalid Windows path component"));
    }
    let stem = part
        .split('.')
        .next()
        .unwrap_or_default()
        .trim_end()
        .to_ascii_uppercase();
    if matches!(
        stem.as_str(),
        "AUX" | "NUL" | "CON" | "PRN" | "CONIN$" | "CONOUT$"
    ) || ["COM", "LPT"].iter().any(|prefix| {
        stem.strip_prefix(prefix)
            .is_some_and(|suffix| suffix.chars().count() == 1 && "0123456789¹²³".contains(suffix))
    }) {
        return Err(invalid("reserved Windows device name"));
    }
    Ok(part.to_owned())
}

fn check_paths(name: &str, files: &[FileSpec]) -> io::Result<()> {
    // Sort a separate key list. The order of files on the wire is immutable.
    // Equal paths and a file used as a parent are adjacent in component order.
    let root = name.encode_utf16().count();
    let mut keys = Vec::with_capacity(files.len());
    for file in files {
        let path_len = file
            .path
            .iter()
            .map(|s| 1 + s.encode_utf16().count())
            .sum::<usize>();
        if root + path_len >= 32_767 {
            return Err(invalid("torrent path too long"));
        }
        let path = file
            .path
            .iter()
            .map(|s| s.to_uppercase())
            .collect::<Vec<_>>();
        keys.push((path, file.padding));
    }
    keys.sort_unstable();
    for pair in keys.windows(2) {
        let (a, a_pad) = &pair[0];
        let (b, b_pad) = &pair[1];
        if b.starts_with(a) && !(*a_pad && *b_pad && a == b) {
            return Err(invalid("colliding torrent paths"));
        }
    }
    Ok(())
}
