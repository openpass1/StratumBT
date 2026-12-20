//! A v1 torrent is one byte stream split over ordered, caller-owned files.
//! Opening paths, obtaining overwrite consent and checking file identity
//! belong to the caller. No operation here opens, renames or deletes a path.

mod bridge;
pub use bridge::{FileIo, Layout};

use std::{
    collections::BTreeMap,
    fs::File,
    io::{self, ErrorKind, Read, Seek, SeekFrom, Write},
    ops::Range,
};

/// One already authorized, independent, seekable file, opened for ordinary
/// reads and writes (never append), or read-only for disk seeding and offline
/// checks with `download_to_disk`. For an unselected entry this **must** be
/// dedicated scratch storage. Never pass the user's skipped file.
#[derive(Debug)]
pub struct Part {
    pub len: u64,
    pub selected: bool,
    pub file: File,
}

#[derive(Debug)]
struct Entry {
    start: u64,
    part: Part,
    // Disjoint, nonadjacent file-relative ranges. Successful random writes
    // can extend the physical file without supplying the intervening bytes.
    // These are readable ranges, not evidence that a piece passed its hash.
    present: BTreeMap<u64, u64>,
}

fn invalid(message: &'static str) -> io::Error {
    io::Error::new(ErrorKind::InvalidInput, message)
}

fn incomplete() -> io::Error {
    io::Error::new(ErrorKind::UnexpectedEof, "missing torrent data")
}

// Convert verified torrent ranges into file-relative spans. Keep this lazy
// so reselecting a large torrent never allocates a second piece map.
fn intersections(
    start: u64,
    end: u64,
    verified: &[Range<u64>],
) -> impl Iterator<Item = Range<u64>> {
    let first = verified.partition_point(|range| range.end <= start);
    verified[first..]
        .iter()
        .take_while(move |range| range.start < end)
        .map(move |range| range.start.max(start) - start..range.end.min(end) - start)
        .filter(|range| !range.is_empty())
}

impl Entry {
    fn end(&self) -> u64 {
        // Checked once when constructing the layout.
        self.start + self.part.len
    }

    fn size(&self) -> u64 {
        self.present.last_key_value().map_or(0, |(_, &end)| end)
    }

    fn check_size(&self) -> io::Result<()> {
        let actual = self.part.file.metadata()?.len();
        if actual < self.size() {
            return Err(incomplete());
        }
        if actual > self.size() {
            return Err(io::Error::new(
                ErrorKind::InvalidData,
                "file grew outside storage",
            ));
        }
        Ok(())
    }

    fn contains(&self, start: u64, end: u64) -> bool {
        self.present
            .range(..=start)
            .next_back()
            .is_some_and(|(_, &limit)| end <= limit)
    }

    fn read(&mut self, offset: u64, dst: &mut [u8]) -> io::Result<()> {
        if !self.contains(offset, offset + dst.len() as u64) {
            return Err(incomplete());
        }
        self.part.file.seek(SeekFrom::Start(offset))?;
        self.part.file.read_exact(dst)
    }

    fn write(&mut self, offset: u64, data: &[u8]) -> io::Result<()> {
        self.part.file.seek(SeekFrom::Start(offset))?;
        self.part.file.write_all(data)?;
        let mut end = offset + data.len() as u64;
        // Collapse adjacent blocks as soon as the gap is filled. A sequential
        // download only needs one entry per non-empty file.
        while let Some((&left, &right)) = self.present.range(..=end).next_back() {
            if right < offset {
                break;
            }
            if left <= offset {
                if end > right {
                    self.present.insert(left, end);
                }
                return Ok(());
            }
            self.present.remove(&left);
            end = right.max(end);
        }
        self.present.insert(offset, end);
        Ok(())
    }
}

/// File descriptions must be exclusive to this storage while it is active.
/// On a fresh open all existing bytes are candidates for a full piece check.
#[derive(Debug)]
pub struct Storage {
    total: u64,
    entries: Vec<Entry>,
}

impl Storage {
    /// Validate the complete layout before permitting any writes. Short files
    /// are valid for resume. Surplus bytes are never trimmed automatically.
    pub fn new(total: u64, parts: Vec<Part>) -> io::Result<Self> {
        if total == 0 || parts.is_empty() {
            return Err(invalid("empty torrent layout"));
        }
        let mut cursor = 0u64;
        let mut entries = Vec::with_capacity(parts.len());
        for part in parts {
            let start = cursor;
            cursor = cursor
                .checked_add(part.len)
                .filter(|&end| end <= total && part.len <= i64::MAX as u64)
                .ok_or_else(|| invalid("invalid torrent file length"))?;
            let metadata = part.file.metadata()?;
            if !metadata.is_file() || metadata.len() > part.len {
                return Err(invalid(
                    "expected a regular file within the declared length",
                ));
            }
            let mut present = BTreeMap::new();
            if metadata.len() != 0 {
                present.insert(0, metadata.len());
            }
            entries.push(Entry {
                start,
                part,
                present,
            });
        }
        if cursor != total {
            return Err(invalid("torrent and file lengths disagree"));
        }
        Ok(Self { total, entries })
    }

    pub fn total(&self) -> u64 {
        self.total
    }

    /// Hand off the current layout to a new run, e.g. after `reselect`.
    /// Only descriptors and lengths are transferred. The new owner must
    /// recheck whole pieces before advertising or crediting any data.
    pub fn into_parts(self) -> Vec<Part> {
        self.entries.into_iter().map(|entry| entry.part).collect()
    }

    /// Count useful bytes in a validated piece, excluding scratch ranges.
    /// Invalid or empty intervals contribute no progress.
    pub fn selected(&self, offset: u64, len: u32) -> u32 {
        let Some(end) = offset
            .checked_add(u64::from(len))
            .filter(|&n| n <= self.total)
        else {
            return 0;
        };
        let first = self.entries.partition_point(|entry| entry.end() <= offset);
        self.entries[first..]
            .iter()
            .take_while(|entry| entry.start < end)
            .filter(|entry| entry.part.selected)
            .map(|entry| (end.min(entry.end()) - offset.max(entry.start)) as u32)
            .sum()
    }

    fn visit(
        &mut self,
        offset: u64,
        len: usize,
        mut apply: impl FnMut(&mut Entry, u64, Range<usize>) -> io::Result<()>,
    ) -> io::Result<()> {
        let end = offset
            .checked_add(len as u64)
            .filter(|&n| n <= self.total)
            .ok_or_else(|| invalid("range outside torrent"))?;
        if len == 0 {
            return Ok(());
        }
        let first = self.entries.partition_point(|entry| entry.end() <= offset);
        let last = self.entries.partition_point(|entry| entry.start < end);
        let affected = &mut self.entries[first..last];
        // An invalid destination late in a block must not damage its prefix.
        for entry in affected.iter() {
            entry.check_size()?;
        }
        for entry in affected {
            if entry.part.len == 0 {
                continue;
            }
            let start = entry.start.max(offset);
            let limit = entry.end().min(end);
            // Both differences are bounded by the original slice length.
            let slice = (start - offset) as usize..(limit - offset) as usize;
            apply(entry, start - entry.start, slice)?;
        }
        Ok(())
    }

    /// Read exactly the requested bytes. Reject known gaps even on filesystems
    /// where an unwritten range reads back as zeros.
    pub fn read(&mut self, offset: u64, dst: &mut [u8]) -> io::Result<()> {
        self.visit(offset, dst.len(), |entry, at, slice| {
            entry.read(at, &mut dst[slice])
        })
    }

    /// On any I/O failure a block may be partially written. The owner must
    /// recheck the piece before accounting for it or advertising it.
    pub fn write(&mut self, offset: u64, data: &[u8]) -> io::Result<()> {
        self.visit(offset, data.len(), |entry, at, slice| {
            entry.write(at, &data[slice])
        })
    }

    pub(crate) fn validate_complete(&self) -> io::Result<()> {
        for entry in &self.entries {
            entry.check_size()?;
            if entry.part.selected && entry.part.len != 0 && !entry.contains(0, entry.part.len) {
                return Err(incomplete());
            }
        }
        Ok(())
    }

    /// Synchronize both selected and scratch files. A scratch file may be
    /// sparse or shorter than its logical length. Selected files must be full.
    pub fn finish(&mut self) -> io::Result<()> {
        self.validate_complete()?;
        for entry in &self.entries {
            entry.part.file.sync_all()?;
        }
        Ok(())
    }

    /// Change the selection on the same torrent while no transfer is active.
    /// Provide the full layout, cloning the existing handles for unchanged
    /// entries. Those entries keep their original handles and gap information.
    /// Changed entries require distinct, empty, authorized destinations.
    ///
    /// Only caller-verified absolute ranges are carried over, in sorted,
    /// non-overlapping order. Check the resulting pieces again before use.
    /// On failure the original selection remains active. A failed write may
    /// leave partial data in a newly supplied destination.
    pub fn reselect(&mut self, parts: Vec<Part>, verified: &[Range<u64>]) -> io::Result<()> {
        let mut next = Self::new(self.total, parts)?;
        if next.entries.len() != self.entries.len() {
            return Err(invalid("file count changed"));
        }
        let mut previous = 0;
        for range in verified {
            if range.start < previous || range.start >= range.end || range.end > self.total {
                return Err(invalid("invalid verified ranges"));
            }
            previous = range.end;
        }
        // Check every destination and all known gaps before copying a byte.
        for (old, new) in self.entries.iter().zip(&next.entries) {
            if old.part.len != new.part.len {
                return Err(invalid("file boundaries changed"));
            }
            old.check_size()?;
            if old.part.selected != new.part.selected && new.size() != 0 {
                return Err(io::Error::new(
                    ErrorKind::AlreadyExists,
                    "destination is not empty",
                ));
            }
            if intersections(old.start, old.end(), verified)
                .any(|range| !old.contains(range.start, range.end))
            {
                return Err(incomplete());
            }
        }
        let mut buf = vec![0; 64 * 1024];
        for (old, new) in self.entries.iter_mut().zip(&mut next.entries) {
            if old.part.selected == new.part.selected {
                continue;
            }
            for range in intersections(old.start, old.end(), verified) {
                let mut pos = range.start;
                while pos < range.end {
                    let size = (range.end - pos).min(buf.len() as u64) as usize;
                    old.read(pos, &mut buf[..size])?;
                    new.write(pos, &buf[..size])?;
                    pos += size as u64;
                }
            }
            new.check_size()?;
            new.part.file.sync_all()?;
        }
        for (old, new) in self.entries.iter_mut().zip(next.entries) {
            if old.part.selected != new.part.selected {
                *old = new;
            }
        }
        Ok(())
    }
}
