//! Read-only v1 piece checks. A piece can cross selected files, padding and
//! private scratch space. Never read a skipped path in the download folder.
use std::{
    collections::BTreeSet,
    fs::File,
    io::{Read, Seek, SeekFrom},
    path::Path,
    sync::atomic::{AtomicBool, Ordering},
};

use anyhow::{Context, Result, ensure};
use librqbit_sha1_wrapper::{ISha1, Sha1};
use stratum_core::Torrent;

use super::{inspect_file, output, read_stamp, selected};
use crate::metainfo::Meta;

#[derive(Default, Debug)]
pub struct Audit {
    pub missing: BTreeSet<u32>,
    pub mismatched: BTreeSet<u32>,
    pub verified: u64,
}

impl Audit {
    pub fn problem(&self) -> Option<String> {
        if !self.missing.is_empty() {
            Some(format!(
                "Отсутствует файлов · {}. Откройте вкладку «Файлы» или выберите «Восстановить».",
                self.missing.len()
            ))
        } else if !self.mismatched.is_empty() {
            Some(format!(
                "Не прошли проверку · {}. Выберите «Восстановить» для докачки.",
                self.mismatched.len()
            ))
        } else {
            None
        }
    }
}

struct Piece {
    hasher: Sha1,
    readable: bool,
    selected: Vec<u32>,
    bytes: u64,
}

impl Piece {
    fn new() -> Self {
        Self {
            hasher: Sha1::new(),
            readable: true,
            selected: vec![],
            bytes: 0,
        }
    }
}

pub(crate) fn verify(t: &Torrent, cache: &Path, cancel: &AtomicBool) -> Result<Audit> {
    let check_cancel = || -> Result<()> {
        ensure!(!cancel.load(Ordering::Relaxed), "Проверка отменена");
        Ok(())
    };
    check_cancel()?;
    super::check_source(t, cache)?;
    let (meta, bytes) = Meta::load(t)?;
    let info = librqbit::torrent_from_bytes(&bytes)?.info.data.validate()?;
    let size = u64::from(info.info().piece_length);
    let mut wanted = vec![false; info.info().pieces.as_ref().len() / 20];
    for (i, f) in info.iter_file_details_ext().enumerate() {
        check_cancel()?;
        if !f.details.attrs().padding && selected(&t.files, i as u32) && f.details.len > 0 {
            wanted
                .get_mut(f.pieces_usize())
                .context("Неверные границы сегментов")?
                .fill(true);
        }
    }
    let root = output(t)?;
    let scratch = Path::new(&t.source).with_extension("parts");
    let mut result = Audit::default();
    let mut piece = Piece::new();
    let mut buf = vec![0u8; 128 * 1024];
    let mut files = meta.files.iter();
    for (i, f) in info.iter_file_details_ext().enumerate() {
        check_cancel()?;
        let id = i as u32;
        let padding = f.details.attrs().padding;
        let chosen = !padding && selected(&t.files, id);
        let path = if padding {
            None
        } else {
            let item = files.next().context("Нет метаданных файла")?;
            Some(if chosen {
                root.join(&item.name)
            } else {
                scratch.join(i.to_string())
            })
        };
        let end = f.offset + f.details.len;
        let mut reader = None;
        if let Some(path) = &path {
            if !chosen
                && (f.details.len == 0
                    || !wanted
                        .get(f.pieces_usize())
                        .context("Неверные границы сегментов")?
                        .iter()
                        .any(|b| *b))
            {
                continue;
            }
            if let Some(stamp) = inspect_file(path)? {
                let file = File::open(path)?;
                ensure!(
                    stamp == read_stamp(path, &file.metadata()?, Some(&file))?,
                    "Файл изменился во время проверки"
                );
                if chosen && stamp.size != f.details.len {
                    result.mismatched.insert(id);
                }
                reader = Some((file, stamp));
            } else if chosen {
                result.missing.insert(id);
            }
        }
        let mut pos = f.offset;
        while pos < end {
            check_cancel()?;
            let n = (pos / size) as usize;
            let boundary = (n as u64 + 1) * size;
            let next = boundary.min(end);
            if *wanted.get(n).context("Не хватает хешей сегментов")? {
                if chosen {
                    piece.selected.push(id);
                    piece.bytes += next - pos;
                }
                if padding {
                    buf.fill(0);
                } else if let Some((file, stamp)) = reader.as_mut() {
                    if stamp.size < next - f.offset {
                        piece.readable = false;
                    }
                    if piece.readable {
                        file.seek(SeekFrom::Start(pos - f.offset))?;
                    }
                } else {
                    piece.readable = false;
                }
                while piece.readable && pos < next {
                    check_cancel()?;
                    let count = (next - pos).min(buf.len() as u64) as usize;
                    if let Some((file, _)) = &mut reader {
                        file.read_exact(&mut buf[..count])?;
                    }
                    piece.hasher.update(&buf[..count]);
                    pos += count as u64;
                }
                if next == boundary || next == info.lengths().total_length() {
                    if piece.readable
                        && info.info().compare_hash(n as u32, piece.hasher.finish()) == Some(true)
                    {
                        result.verified += piece.bytes;
                    } else {
                        result.mismatched.extend(piece.selected);
                    }
                    piece = Piece::new();
                }
            }
            pos = next;
        }
        if let (Some((file, stamp)), Some(path)) = (reader, path) {
            ensure!(
                stamp == read_stamp(&path, &file.metadata()?, Some(&file))?
                    && inspect_file(&path)?.as_ref() == Some(&stamp),
                "Файл изменился во время проверки"
            );
        }
    }
    ensure!(
        !result.missing.is_empty()
            || !result.mismatched.is_empty()
            || result.verified == meta.selected_size(&t.files),
        "Не удалось проверить все сегменты"
    );
    Ok(result)
}
