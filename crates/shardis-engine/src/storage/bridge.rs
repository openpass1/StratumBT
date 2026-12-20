//! Host-owned files. The engine receives ids and byte ranges only. The host
//! keeps its existing path, identity, overwrite consent and scratch checks.

use std::{io, ops::Range, sync::Arc};

use crate::metainfo::Info;

use super::invalid;

/// File ids are original, zero-based v1 indices, including gaps for padding.
/// The host must route unselected ids to private scratch space and serialize
/// operations with finalization and close. A read fills the complete buffer
/// or returns an error. Only UnexpectedEof means absent data during resume.
pub trait FileIo {
    /// Hosts with an identity-bound storage plan should verify the lowercase
    /// hexadecimal info hash before allowing any I/O.
    fn check_torrent(&self, _hash: &str) -> io::Result<()> {
        Ok(())
    }

    /// Revalidate the identity of previously checked files when replacing
    /// a failed peer group. Hosts that permit external changes must reject
    /// stale data here. This runs on the disk owner with no pending writes.
    fn validate_cached(&self) -> io::Result<()> {
        Ok(())
    }

    fn read(&self, id: u32, offset: u64, buf: &mut [u8]) -> io::Result<()>;
    fn write(&self, id: u32, offset: u64, data: &[u8]) -> io::Result<()>;
}

#[derive(Clone, Debug, Eq, PartialEq)]
struct Entry {
    start: u64,
    end: u64,
    selected: bool,
    padding: bool,
}

/// A checked mapping from the torrent's byte stream to host file ids.
#[derive(Clone, Debug, Eq, PartialEq)]
pub struct Layout {
    hash: [u8; 20],
    length: u64,
    selected: u64,
    entries: Arc<[Entry]>,
}

struct Span {
    id: u32,
    offset: u64,
    selected: bool,
    padding: bool,
    bytes: Range<usize>,
}

impl Layout {
    /// Supply exactly the non-padding (id, length) pairs in original order.
    /// An empty selection means all non-padding entries. Padding contributes
    /// virtual zero bytes to the piece hash, never a request to the host.
    pub fn new(info: &Info, files: &[(u32, u64)], selected: &[u32]) -> io::Result<Self> {
        if info.files().len() > 65_536 || selected.len() > info.files().len() {
            return Err(invalid("too many file ids"));
        }
        let mut requested = selected.to_vec();
        requested.sort_unstable();
        requested.dedup();
        let mut data = files.iter().copied();
        let mut entries = Vec::with_capacity(info.files().len());
        let mut cursor = 0u64;
        let mut useful = 0;
        let mut matched = 0;
        for (i, spec) in info.files().iter().enumerate() {
            let id = i as u32;
            if !spec.padding && data.next() != Some((id, spec.len)) {
                return Err(invalid(
                    "authorized file ids or lengths disagree with metadata",
                ));
            }
            let selected =
                !spec.padding && (requested.is_empty() || requested.binary_search(&id).is_ok());
            if selected {
                matched += 1;
                useful += spec.len;
            }
            // Info has already checked the complete sum and v1 geometry.
            let end = cursor + spec.len;
            entries.push(Entry {
                start: cursor,
                end,
                selected,
                padding: spec.padding,
            });
            cursor = end;
        }
        if data.next().is_some()
            || (!requested.is_empty() && matched != requested.len())
            || useful == 0
        {
            return Err(invalid("invalid file layout or selection"));
        }
        Ok(Self {
            hash: info.torrent()?.info_hash,
            length: cursor,
            selected: useful,
            entries: entries.into(),
        })
    }

    pub(crate) fn validate(&self, hash: [u8; 20], length: u64, io: &dyn FileIo) -> io::Result<()> {
        if self.hash != hash || self.length != length {
            return Err(invalid("file layout belongs to another torrent"));
        }
        io.check_torrent(&data_encoding::HEXLOWER.encode(&self.hash))
    }

    pub fn selected_bytes(&self) -> u64 {
        self.selected
    }

    pub(crate) fn count(&self) -> usize {
        self.entries.len()
    }

    fn spans(&self, offset: u64, len: usize) -> io::Result<impl Iterator<Item = Span>> {
        let end = offset
            .checked_add(len as u64)
            .filter(|&n| n <= self.length)
            .ok_or_else(|| invalid("range outside torrent"))?;
        let first = self.entries.partition_point(|entry| entry.end <= offset);
        Ok(self.entries[first..]
            .iter()
            .enumerate()
            .take_while(move |(_, entry)| entry.start < end)
            .filter(move |(_, entry)| entry.start < entry.end && len != 0)
            .map(move |(i, entry)| {
                let start = offset.max(entry.start);
                let limit = end.min(entry.end);
                Span {
                    id: (first + i) as u32,
                    offset: start - entry.start,
                    selected: entry.selected,
                    padding: entry.padding,
                    bytes: (start - offset) as usize..(limit - offset) as usize,
                }
            }))
    }

    pub(crate) fn selected(
        &self,
        offset: u64,
        len: u32,
        mut visit: impl FnMut(usize, u64),
    ) -> io::Result<u32> {
        let mut selected = 0;
        for span in self.spans(offset, len as usize)?.filter(|s| s.selected) {
            let bytes = span.bytes.len();
            selected += bytes as u32;
            visit(span.id as usize, bytes as u64);
        }
        Ok(selected)
    }

    pub(crate) fn read(&self, io: &dyn FileIo, offset: u64, buf: &mut [u8]) -> io::Result<()> {
        for span in self.spans(offset, buf.len())? {
            let dst = &mut buf[span.bytes];
            if span.padding {
                dst.fill(0);
            } else {
                io.read(span.id, span.offset, dst)?;
            }
        }
        Ok(())
    }

    pub(crate) fn write(&self, io: &dyn FileIo, offset: u64, data: &[u8]) -> io::Result<()> {
        for span in self.spans(offset, data.len())?.filter(|s| !s.padding) {
            io.write(span.id, span.offset, &data[span.bytes])?;
        }
        Ok(())
    }
}
