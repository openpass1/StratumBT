use std::{num::NonZeroU32, sync::Arc, time::Duration};

use serde::{Deserialize, Serialize};

use crate::Error;

#[derive(Clone, Debug, Default, PartialEq, Eq, Serialize, Deserialize)]
pub enum Theme {
    #[default]
    System,
    Light,
    Dark,
}

#[derive(Clone, Copy, Debug, Default, PartialEq, Eq, Serialize, Deserialize)]
pub enum UpdateChannel {
    #[default]
    Stable,
    PreRelease,
}

#[derive(Clone, Copy, Debug, Default, PartialEq, Eq, Serialize, Deserialize)]
pub enum EngineKind {
    #[default]
    Libtorrent,
    Rqbit,
    Shardis,
}

/// One aggregate budget for all uploading torrents in a session. Keep the
/// original unit for migrated profiles to avoid rounding small rates to zero.
#[derive(Clone, Copy, Debug, Default, PartialEq, Eq, Serialize, Deserialize)]
pub enum UploadLimit {
    #[default]
    Auto,
    Unlimited,
    Mbps(NonZeroU32),
    LegacyKib(NonZeroU32),
}

impl UploadLimit {
    const BYTES_PER_MEGABIT: u32 = 1_000_000 / 8;
    // libtorrent reserves INT_MAX for unlimited internal quota.
    const MAX_BYTES_PER_SECOND: u32 = i32::MAX as u32 - 1;
    pub const MAX_MBPS: u32 = Self::MAX_BYTES_PER_SECOND / Self::BYTES_PER_MEGABIT;

    /// Unknown or mixed media use the conservative budget. Libtorrent expects
    /// a signed 32-bit rate in bytes/s. Never let a large legacy value wrap.
    pub fn bytes_per_second(self, all_ssd: bool) -> Option<NonZeroU32> {
        let bytes = match self {
            Self::Auto => (if all_ssd { 50 } else { 10 }) * Self::BYTES_PER_MEGABIT,
            Self::Unlimited => return None,
            Self::Mbps(rate) => rate.get().saturating_mul(Self::BYTES_PER_MEGABIT),
            Self::LegacyKib(rate) => rate.get().saturating_mul(1024),
        };
        NonZeroU32::new(bytes.min(Self::MAX_BYTES_PER_SECOND))
    }

    fn from_profile<'de, D: serde::Deserializer<'de>>(input: D) -> Result<Self, D::Error> {
        #[derive(Deserialize)]
        #[serde(untagged)]
        enum Stored {
            Current(UploadLimit),
            Legacy(Option<NonZeroU32>),
        }
        Ok(match Stored::deserialize(input)? {
            Stored::Current(limit) => limit,
            Stored::Legacy(Some(rate)) => Self::LegacyKib(rate),
            // Explicit null used to mean unlimited. An absent field still
            // falls through to Settings::default and selects Auto.
            Stored::Legacy(None) => Self::Unlimited,
        })
    }
}

#[derive(Clone, Copy, Debug, Default, PartialEq, Eq, Serialize, Deserialize)]
pub enum Palette {
    #[default]
    Ocean,
    Graphite,
    Emerald,
    Indigo,
    Neutral,
}

// Size, progress, state, down, up, ETA, seeds, peers, downloaded.
pub const DEFAULT_COLUMNS: [bool; 9] = [true, true, true, true, true, true, true, true, false];

/// Concurrency and download limits use `None` for unlimited. Timeouts are
/// positive, even while smart queueing is disabled.
#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
#[serde(default)]
pub struct Settings {
    pub engine: EngineKind,
    pub max_downloads: Option<NonZeroU32>,
    pub smart_queue: bool,
    pub idle_secs: NonZeroU32,
    pub retry_secs: NonZeroU32,
    pub auto_start: bool,
    pub seed_after_completion: bool,
    pub download_kib_per_sec: Option<NonZeroU32>,
    #[serde(
        alias = "upload_kib_per_sec",
        deserialize_with = "UploadLimit::from_profile"
    )]
    pub upload: UploadLimit,
    pub default_directory: Option<String>,
    /// None preserves the initial single-file / folder default.
    pub create_subfolder: Option<bool>,
    pub theme: Theme,
    pub palette: Palette,
    pub columns: [bool; 9],
    pub show_card: bool,
    pub minimize_to_tray: bool,
    pub update_channel: UpdateChannel,
    pub check_updates: bool,
    pub animations: bool,
    pub piece_map: bool,
}

impl Default for Settings {
    fn default() -> Self {
        Self {
            engine: EngineKind::default(),
            max_downloads: NonZeroU32::new(1),
            smart_queue: true,
            idle_secs: NonZeroU32::new(120).unwrap(),
            retry_secs: NonZeroU32::new(300).unwrap(),
            auto_start: true,
            seed_after_completion: true,
            download_kib_per_sec: None,
            upload: UploadLimit::default(),
            default_directory: None,
            create_subfolder: None,
            theme: Theme::System,
            palette: Palette::Ocean,
            columns: DEFAULT_COLUMNS,
            show_card: false,
            minimize_to_tray: false,
            update_channel: UpdateChannel::Stable,
            check_updates: true,
            animations: true,
            piece_map: true,
        }
    }
}

fn blank(value: &str) -> bool {
    value.trim().is_empty() || value.contains('\0')
}

impl Settings {
    pub(crate) fn validate(&self) -> Result<(), Error> {
        if matches!(self.upload, UploadLimit::Mbps(n) if n.get() > UploadLimit::MAX_MBPS) {
            return Err(Error::Invalid("upload rate exceeds the engine limit"));
        }
        if self.default_directory.as_deref().is_some_and(blank) {
            return Err(Error::Invalid("empty or invalid default directory"));
        }
        Ok(())
    }
}

/// Opaque inputs for the future adapter. The caller supplies a canonical key
/// (e.g. info hash). An empty file list selects all files.
#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
pub struct Torrent {
    pub key: String,
    pub source: String,
    pub directory: Option<String>,
    pub files: Vec<u32>,
}

impl Torrent {
    pub fn new(key: impl Into<String>, source: impl Into<String>) -> Self {
        Self {
            key: key.into(),
            source: source.into(),
            directory: None,
            files: vec![],
        }
    }

    pub(crate) fn validate(&self) -> Result<(), Error> {
        if blank(&self.key) || blank(&self.source) || self.directory.as_deref().is_some_and(blank) {
            return Err(Error::Invalid(
                "missing or invalid key, source or directory",
            ));
        }
        Ok(())
    }
}

#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
pub(crate) enum Intent {
    Enabled,
    Stopped,
    RetryAt(u64),
    Failed(String),
}

/// The display counter is not a trusted piece map. The backend must verify
/// existing data or load its own validated resume information before use.
#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
pub(crate) struct Job {
    pub torrent: Arc<Torrent>,
    pub downloaded: u64,
    pub complete: bool,
    pub intent: Intent,
    /// Limit a recovery run to one file without losing the original selection.
    #[serde(default)]
    pub repair_file: Option<u32>,
    /// Present only for a single-file recovery. The last total over the
    /// original selection remains unchanged until its next full check.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub repair_downloaded: Option<u64>,
}

impl Job {
    pub fn transfer_counter(&mut self) -> &mut u64 {
        self.repair_downloaded
            .as_mut()
            .unwrap_or(&mut self.downloaded)
    }
}

/// Unique for one attempt within a session database, including across restarts.
#[derive(Clone, Copy, Debug, PartialEq, Eq, Hash)]
pub struct RunId {
    pub(crate) session: i64,
    pub(crate) sequence: u64,
}

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum Transfer {
    Download,
    Seed,
}

#[derive(Clone, Copy, Debug)]
pub(crate) struct Run {
    pub id: RunId,
    pub transfer: Transfer,
    // Effective origin for the idle timeout. Keep fractions of a second
    // across ticks when a transfer reports time blocked by a local limit.
    pub idle_since: Duration,
    pub stopping: bool,
}

#[derive(Clone, Debug)]
pub struct Entry {
    pub(crate) job: Job,
    pub(crate) run: Option<Run>,
}

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum Status<'a> {
    Queued,
    Downloading,
    Seeding,
    Stopping,
    Stopped,
    RetryAt(u64),
    Failed(&'a str),
}

impl Entry {
    pub fn torrent(&self) -> &Torrent {
        &self.job.torrent
    }

    /// Last known byte count for the original selection.
    pub fn downloaded(&self) -> u64 {
        self.job.downloaded
    }

    /// Verified bytes of the file being repaired, excluding adjacent files.
    pub fn repair_downloaded(&self) -> Option<u64> {
        self.job.repair_downloaded
    }

    /// Byte count with the same scope as reports from this transfer.
    pub fn transfer_downloaded(&self) -> u64 {
        self.repair_downloaded().unwrap_or(self.downloaded())
    }

    pub fn repair_file(&self) -> Option<u32> {
        self.job.repair_file
    }

    pub fn complete(&self) -> bool {
        self.job.complete
    }

    pub fn run_id(&self) -> Option<RunId> {
        self.run.map(|run| run.id)
    }

    pub fn status(&self) -> Status<'_> {
        if let Some(run) = self.run {
            return match (run.stopping, run.transfer) {
                (true, _) => Status::Stopping,
                (false, Transfer::Download) => Status::Downloading,
                (false, Transfer::Seed) => Status::Seeding,
            };
        }
        match &self.job.intent {
            Intent::Enabled => Status::Queued,
            Intent::Stopped => Status::Stopped,
            Intent::RetryAt(at) => Status::RetryAt(*at),
            Intent::Failed(message) => Status::Failed(message),
        }
    }
}

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum Direction {
    Up,
    Down,
}

#[derive(Clone, Debug)]
pub enum Input {
    Add(Torrent),
    AddAt {
        torrent: Torrent,
        parent: String,
        subfolder: bool,
    },
    /// Move to the target's slot in queue order, skipping ineligible jobs.
    Reorder {
        key: String,
        target: String,
    },
    /// The adapter has released all handles before publishing this result.
    Checked {
        key: String,
        downloaded: u64,
        problem: Option<String>,
        seed: bool,
    },
    /// No reliable audit result was obtained. Keep both counters and scope.
    CheckFailed {
        key: String,
        reason: String,
    },
    Repair {
        key: String,
        file: Option<u32>,
    },
    Stop(String),
    Resume(String),
    Move(String, Direction),
    /// Remove only the local queue entry, never any files.
    Forget(String),
    Configure(Settings),
    Report(RunId, Report),
    Tick,
}

#[derive(Clone, Debug)]
pub enum Report {
    /// Local verification is outside the network idle timeout.
    Checking,
    /// Reconcile persisted progress with verified, incomplete on-disk data.
    VerifiedIncomplete { downloaded: u64 },
    /// Absolute useful bytes, not a delta or a heartbeat.
    Progress { downloaded: u64 },
    /// Selected files verified. The same run can now seed until stopped.
    Completed { downloaded: u64 },
    /// Stopped (no failure) or failed after an active download. Commit the
    /// verified selected-byte count and the terminal state together.
    Interrupted {
        downloaded: u64,
        failure: Option<String>,
    },
    /// A stop acknowledgement means that the worker has released its resources.
    Stopped,
    /// The worker stopped because its storage could no longer vouch for
    /// previously verified bytes. An ordinary transport error is not enough.
    Invalidated(String),
    /// Terminal failure, including a failed start. No worker remains alive.
    Failed(String),
}

#[derive(Clone, Debug, PartialEq, Eq)]
pub enum Effect {
    Start {
        run: RunId,
        torrent: Arc<Torrent>,
        transfer: Transfer,
    },
    Stop {
        run: RunId,
    },
}
