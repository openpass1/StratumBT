//! Queue, preferences and local session state for Shardis.
//!
//! The application owns one [Queue]. Feed it user commands, backend reports
//! and periodic [Input::Tick]s. Execute the returned [Effect]s in order.
//! There is no network, system clock or async runtime in the scheduler.

mod model;
mod scheduler;
mod store;

use std::{path::Path, time::Duration};

pub use model::*;
use scheduler::State;
use store::Store;

#[derive(Debug, thiserror::Error)]
pub enum Error {
    #[error("duplicate torrent key")]
    Duplicate,
    #[error("unknown torrent key")]
    NotFound,
    #[error("stop the transfer before forgetting it")]
    Busy,
    #[error("invalid configuration or torrent: {0}")]
    Invalid(&'static str),
    #[error("unsupported session schema version {0}")]
    Schema(i64),
    #[error("SQLite: {0}")]
    Storage(#[from] rusqlite::Error),
    #[error("invalid session data: {0}")]
    Data(#[from] serde_json::Error),
}

/// Single writer. A database belongs to one open queue at a time.
/// Backend workers must not outlive their owning session.
pub struct Queue {
    state: State,
    store: Store,
}

impl Queue {
    /// Restore settings and the ordered queue before allowing any transfers.
    /// Send a tick once the backend is ready to accept new runs.
    pub fn open(path: impl AsRef<Path>) -> Result<Self, Error> {
        let (store, state) = Store::open(path.as_ref())?;
        Ok(Self { state, store })
    }

    pub fn settings(&self) -> &Settings {
        &self.state.settings
    }

    /// Priority order. Display sorting should be applied to a separate view.
    pub fn entries(&self) -> &[Entry] {
        &self.state.entries
    }

    /// A valid new block keeps a slow transfer alive before a full piece can
    /// be verified. No persistent byte counter changes until verification.
    pub fn note_activity(&mut self, now: u64, id: RunId) {
        if let Some(run) = self.active_download(id) {
            run.idle_since = Duration::from_secs(now);
        }
    }

    /// Exclude only time spent ready to send a request but waiting on a
    /// local rate limit. Report each interval once. Unlike note_activity
    /// this preserves any prior idle time and never updates byte counters.
    pub fn discount_rate_wait(&mut self, now: u64, id: RunId, waited: Duration) {
        if let Some(run) = self.active_download(id) {
            // A progress report may already have reset this timer on the
            // same tick. Never apply an old wait to a future idle interval.
            let elapsed = Duration::from_secs(now).saturating_sub(run.idle_since);
            run.idle_since += waited.min(elapsed);
        }
    }

    fn active_download(&mut self, id: RunId) -> Option<&mut Run> {
        self.state
            .entries
            .iter_mut()
            .filter_map(|e| e.run.as_mut())
            .find(|r| r.id == id && !r.stopping && r.transfer == Transfer::Download)
    }

    /// `now` is Unix time in seconds. Use one clock for ticks and reports.
    /// Backend effects are published only after the state change commits.
    /// A failed write leaves the old state intact, so the input can be retried.
    pub fn apply(&mut self, now: u64, input: Input) -> Result<Vec<Effect>, Error> {
        // The frequent path only touches the reporting task, not the whole queue.
        if let Input::Report(run, Report::Progress { downloaded }) = input {
            if let Some((index, entry)) = self.state.progress(run, downloaded, now) {
                self.store.save_progress(index, &entry.job)?;
                self.state.entries[index] = entry;
            }
            return Ok(vec![]);
        }

        let mut next = self.state.clone();
        let effects = next.step(now, input)?;
        self.store.save(&self.state, &next)?;
        self.state = next;
        Ok(effects)
    }
}
