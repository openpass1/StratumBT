// Shardis extension to librqbit-tracker-comms 9.1.0, Apache-2.0.
// A bounded, non-blocking tap on existing replies. No tracker URL, peer
// address or passkey leaves the transport.
use std::{
    hash::{DefaultHasher, Hash, Hasher},
    sync::LazyLock,
    time::Instant,
};
use tokio::sync::broadcast;

#[derive(Clone, Debug)]
pub struct AnnounceCounts {
    pub info_hash: String,
    pub source: u64,
    pub seeders: Option<u64>,
    pub leechers: Option<u64>,
    pub interval: u64,
    pub received: Instant,
}

static COUNTS: LazyLock<broadcast::Sender<AnnounceCounts>> =
    LazyLock::new(|| broadcast::channel(1024).0);

pub fn subscribe_counts() -> broadcast::Receiver<AnnounceCounts> {
    COUNTS.subscribe()
}

pub(crate) fn report(
    hash: librqbit_core::hash_id::Id20,
    source: impl Hash,
    seeders: Option<u64>,
    leechers: Option<u64>,
    interval: u64,
) {
    let mut hasher = DefaultHasher::new();
    source.hash(&mut hasher);
    let _ = COUNTS.send(AnnounceCounts {
        info_hash: hash.as_string(),
        source: hasher.finish(),
        seeders,
        leechers,
        interval,
        received: Instant::now(),
    });
}
