//! Multiple peers, one owner of piece state and one ordered disk queue.
//! All file handles are released before the result crosses the API boundary.

#[path = "swarm/disk.rs"]
mod disk;
#[path = "swarm/session.rs"]
mod session;

use std::{
    io::{self, ErrorKind},
    net::SocketAddr,
    sync::{
        Arc,
        atomic::{AtomicBool, Ordering},
    },
    time::{Duration, Instant},
};

use crate::{
    picker::Picker,
    pieces::Piece,
    storage::{Part, Storage},
};

use super::{V1, Verified, codec, invalid};

// One contributor bit per connection in Session.
const MAX_PEERS: usize = u32::BITS as usize;

/// Limits for a single loopback transfer. Set `stop` to true to interrupt a
/// running call. Always wait for its return before reusing the files.
#[derive(Clone, Debug)]
pub struct SwarmOptions {
    /// Includes the local check. A blocking disk call may outlast this deadline.
    pub timeout: Duration,
    pub request_timeout: Duration,
    pub stop: Arc<AtomicBool>,
}

impl Default for SwarmOptions {
    fn default() -> Self {
        Self {
            timeout: codec::TRANSFER_LIMIT,
            request_timeout: Duration::from_secs(5),
            stop: Arc::default(),
        }
    }
}

struct Clock<'a> {
    options: &'a SwarmOptions,
    start: Instant,
}

impl Clock<'_> {
    fn check(&self) -> io::Result<()> {
        if self.options.stop.load(Ordering::Acquire) {
            return Err(io::Error::new(ErrorKind::Interrupted, "transfer stopped"));
        }
        if self.start.elapsed() >= self.options.timeout {
            return Err(io::Error::new(
                ErrorKind::TimedOut,
                "transfer deadline expired",
            ));
        }
        Ok(())
    }
}

/// Payload counters exclude protocol headers. Verified useful bytes and
/// bytes received over the wire are deliberately separate.
#[derive(Debug, Default)]
pub struct SwarmStats {
    /// All selected bytes, including locally reused data.
    pub selected_bytes: u64,
    /// Selected intersections that passed the initial full check.
    pub reused_bytes: u64,
    /// Includes boundary bytes, late replies and retries.
    pub network_bytes: u64,
    /// Received payload in the order of the input peer addresses.
    pub by_peer: Vec<u64>,
    pub hash_failures: u32,
    pub peak_disk_jobs: usize,
}

#[derive(Debug)]
pub struct SwarmResult<'a> {
    pub verified: Verified<'a>,
    pub stats: SwarmStats,
}

impl<'a> V1<'a> {
    /// Recheck the selected pieces first, then download only what is missing.
    /// Each unselected file needs separate scratch storage for boundary bytes.
    /// This blocking lab API takes exclusively owned, already authorized files.
    /// Supply at most 32 distinct loopback endpoints, or none for an offline
    /// check. A failed or interrupted run may have partially written files.
    /// They must be checked again before any data is advertised.
    pub fn download_swarm(
        &self,
        peers: &[SocketAddr],
        files: Vec<Part>,
        options: &SwarmOptions,
    ) -> io::Result<SwarmResult<'a>> {
        let clock = Clock {
            options,
            start: Instant::now(),
        };
        clock.check()?;
        if peers.len() > MAX_PEERS || options.request_timeout.is_zero() {
            return Err(io::Error::new(
                ErrorKind::InvalidInput,
                "invalid swarm limits",
            ));
        }
        for (i, &peer) in peers.iter().enumerate() {
            codec::local(peer)?;
            if peer.port() == 0 || peers[..i].contains(&peer) {
                return Err(io::Error::new(
                    ErrorKind::InvalidInput,
                    "invalid or duplicate peer",
                ));
            }
        }
        let mut storage = Storage::new(self.length, files)?;
        let mut stats = SwarmStats {
            by_peer: vec![0; peers.len()],
            ..Default::default()
        };
        let mut bytes = vec![0; self.length as usize];
        let mut pieces = Vec::with_capacity(self.hashes.len());
        let mut have = vec![false; self.hashes.len()];
        for (i, slice) in bytes.chunks_mut(self.piece_size as usize).enumerate() {
            clock.check()?;
            let offset = i as u64 * u64::from(self.piece_size);
            let len = slice.len() as u32;
            let selected = storage.selected(offset, len);
            if selected == 0 {
                pieces.push(None);
                continue;
            }
            stats.selected_bytes += u64::from(selected);
            let mut piece =
                Piece::new(1, i as u32, len, selected).map_err(|_| invalid("invalid selection"))?;
            let check = piece.recheck().expect("new piece has no pending work");
            let valid = match storage.read(offset, slice) {
                Ok(()) => self.matches(i as u32, slice),
                Err(e) if e.kind() == ErrorKind::UnexpectedEof => false,
                Err(e) => return Err(e),
            };
            piece.checked(check, valid);
            have[i] = piece.verified();
            stats.reused_bytes += u64::from(piece.progress());
            pieces.push(Some(piece));
        }
        if stats.selected_bytes == 0 {
            return Err(io::Error::new(
                ErrorKind::InvalidInput,
                "select at least one data file",
            ));
        }
        if stats.reused_bytes < stats.selected_bytes {
            if peers.is_empty() {
                return Err(io::Error::new(
                    ErrorKind::UnexpectedEof,
                    "missing data and no peers",
                ));
            }
            let mut session = session::Session::new(Picker::new(pieces), &mut have, &mut stats);
            disk::run(*self, &clock, peers, &mut session, &mut storage, &mut bytes)?;
        }
        clock.check()?;
        storage.finish()?;
        clock.check()?;
        Ok(SwarmResult {
            verified: Verified {
                meta: *self,
                bytes,
                have,
            },
            stats,
        })
    }
}
