//! Verified byte counts at each poll and before stopping. Even a full
//! counter remains provisional until the files have been rechecked.
use super::{Engine, Meta, Phase, RunId, Running, Snapshot, files};
use stratum_core::Entry;

impl Engine {
    pub(super) fn integrated_checkpoint(&self, run: RunId, handle: &Running) -> Option<u64> {
        let entry = self
            .queue
            .entries()
            .iter()
            .find(|e| e.run_id() == Some(run))?;
        if entry.complete() {
            return None;
        }
        let meta = self.meta.get(&entry.torrent().key)?;
        // A failed or unavailable snapshot must never prevent Stop.
        selected_bytes(meta, entry, &handle.snapshot().ok()?)
    }
}

pub(super) fn selected_bytes(meta: &Meta, entry: &Entry, stats: &Snapshot) -> Option<u64> {
    let repair = entry.repair_file();
    let ids = repair
        .as_ref()
        .map_or(entry.torrent().files.as_slice(), std::slice::from_ref);
    verified_bytes(meta, ids, stats.phase, &stats.file_progress, stats.finished)
}

fn verified_bytes(
    meta: &Meta,
    selected: &[u32],
    phase: Phase,
    counters: &[u64],
    finished: bool,
) -> Option<u64> {
    // During initialization the engine may be reporting inspected bytes.
    // Whole-piece totals can also include a skipped neighbour or padding.
    if phase == Phase::Checking || counters.is_empty() {
        return None;
    }
    let mut count = 0;
    let mut bytes = 0u64;
    for file in &meta.files {
        if !files::selected(selected, file.id) {
            continue;
        }
        let n = *counters.get(file.id as usize)?;
        if n > file.size {
            return None;
        }
        count += 1;
        // In librqbit the last verified piece can set finished just before
        // the per-file counters catch up. Still require a valid array.
        bytes = bytes.checked_add(if finished { file.size } else { n })?;
    }
    (count != 0 && (selected.is_empty() || count == selected.len())).then_some(bytes)
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::metainfo::File;

    #[test]
    fn checkpoint_excludes_padding_and_rejects_partial_or_inconsistent_snapshots() {
        let meta = Meta {
            name: "test".into(),
            key: "fixture".into(),
            multi: true,
            files: [(0, 37), (2, 200), (3, 0)]
                .into_iter()
                .map(|(id, size)| File {
                    id,
                    size,
                    name: format!("file-{id}"),
                })
                .collect(),
            trackers: vec![],
        };
        let counts = [37, 11, 125, 0];
        let check =
            |ids: &[u32], values: &[u64]| verified_bytes(&meta, ids, Phase::Live, values, false);
        assert_eq!(check(&[], &counts), Some(162));
        assert_eq!(check(&[2], &counts), Some(125));
        assert_eq!(check(&[3], &counts), Some(0));
        assert_eq!(check(&[0, 2], &counts), Some(162));
        assert_eq!(check(&[1, 2], &counts), None);
        assert_eq!(check(&[2], &[]), None);
        assert_eq!(check(&[0, 2], &counts[..2]), None);
        assert_eq!(check(&[2], &[37, 11, 201, 0]), None);
        assert_eq!(
            verified_bytes(&meta, &[2], Phase::Checking, &counts, true),
            None
        );
        assert_eq!(verified_bytes(&meta, &[2], Phase::Live, &[], true), None);
        assert_eq!(
            verified_bytes(&meta, &[], Phase::Live, &counts, true),
            Some(237)
        );
        assert_eq!(
            verified_bytes(&meta, &[2], Phase::Live, &counts, true),
            Some(200)
        );
        assert_eq!(
            verified_bytes(&meta, &[2], Phase::Ready, &counts, false),
            Some(125)
        );
    }
}
