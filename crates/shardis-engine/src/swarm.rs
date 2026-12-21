//! Multiple peers, one owner of piece state and one ordered disk queue.
//! All file handles are released before the result crosses the API boundary.

#[path = "swarm/disk.rs"]
mod disk;
#[path = "swarm/seed.rs"]
mod seed;
#[path = "swarm/session.rs"]
mod session;

pub use seed::{DiskVerified, LiveStorage};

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
    network::Network,
    picker::Picker,
    pieces::Piece,
    storage::{FileIo, Layout, Part, Storage},
};

use super::{V1, Verified, codec, invalid};

// One contributor bit per connection in Session.
const MAX_PEERS: usize = u32::BITS as usize;

// Bound the scan as well as the socket count. A stale, denied or duplicate
// candidate must not consume one of the group's 32 actual connection slots.
fn extend_candidates(
    net: &Network,
    known: &mut Vec<SocketAddr>,
    offers: Vec<SocketAddr>,
    batch: usize,
    deferred: &[SocketAddr],
) {
    let end = (known.len() + batch).min(MAX_PEERS);
    for addr in offers.into_iter().take(256) {
        if known.len() >= end {
            break;
        }
        if net.scope.allows(addr)
            && net
                .monitor
                .as_ref()
                .is_none_or(|m| m.allows_candidate(addr))
            && !known
                .iter()
                .chain(deferred)
                .any(|&old| net.scope.same_peer(old, addr))
        {
            known.push(addr);
        }
    }
}

/// Limits for a single transfer (loopback by default). Set `stop` to true to interrupt a
/// running call. Always wait for its return before reusing the files.
#[derive(Clone, Debug)]
pub struct SwarmOptions {
    /// Includes the local check. A blocking disk call may outlast this deadline.
    pub timeout: Duration,
    pub request_timeout: Duration,
    pub stop: Arc<AtomicBool>,
    pub network: Network,
}

impl Default for SwarmOptions {
    fn default() -> Self {
        Self {
            timeout: codec::TRANSFER_LIMIT,
            request_timeout: Duration::from_secs(5),
            stop: Arc::default(),
            network: Network::default(),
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

/// Live progress measured only in selected bytes. File slots use original
/// torrent indices, including zeroes for padding and skipped files. A bit in
/// `have` requires a successful full-piece checksum, including scratch bytes.
#[derive(Clone, Debug, Default)]
pub struct Progress {
    pub checking: bool,
    pub checked_bytes: u64,
    pub selected_bytes: u64,
    pub verified_bytes: u64,
    /// Full piece lengths, including the unselected part of boundary pieces.
    pub verified_piece_bytes: u64,
    /// For each newly verified piece after the initial scan, its index and
    /// the range of file slots to refresh. Intermediate skipped slots inside
    /// this range stay zero. None for scan updates and the final scan snapshot.
    pub change: Option<(u32, std::ops::Range<usize>)>,
    pub file_progress: Vec<u64>,
    pub have: Vec<bool>,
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
    /// Number of successfully started replacement groups in this run.
    pub reconnections: u32,
    /// Initial addresses and additional peers in the latest group. Keep
    /// this bounded even when a download outlives thousands of connections.
    pub addresses: Vec<SocketAddr>,
    /// Received payload for this group in the order of `addresses`.
    pub by_peer: Vec<u64>,
    pub hash_failures: u32,
    pub peak_disk_jobs: usize,
}

#[derive(Debug)]
pub struct SwarmResult<'a> {
    pub verified: Verified<'a>,
    pub stats: SwarmStats,
}

/// A checked disk layout and counters. No payload data or file handles survive.
#[derive(Debug)]
pub struct DiskResult<'a> {
    pub verified: DiskVerified<'a>,
    pub stats: SwarmStats,
}

// Only the snapshot API retains the contents of every checked piece. Disk
// transfers share one scratch slice between resume checks and the disk queue.
enum Buffer<'a> {
    Snapshot(&'a mut [u8]),
    Disk(&'a mut [u8]),
}

impl Buffer<'_> {
    fn piece(&mut self, meta: V1<'_>, index: u32) -> io::Result<&mut [u8]> {
        let len = meta.piece_len(index)? as usize;
        Ok(match self {
            Self::Snapshot(bytes) => {
                let at = meta.piece_offset(index) as usize;
                &mut bytes[at..at + len]
            }
            Self::Disk(scratch) => &mut scratch[..len],
        })
    }
}

impl<'a> V1<'a> {
    /// Recheck the selected pieces first, then download only what is missing.
    /// Each unselected file needs separate scratch storage for boundary bytes.
    /// This blocking API takes exclusively owned, already authorized files.
    /// Supply at most 32 distinct permitted endpoints, or none for an offline
    /// check. A failed or interrupted run may have partially written files.
    /// They must be checked again before any data is advertised.
    pub fn download_swarm(
        &self,
        peers: &[SocketAddr],
        files: Vec<Part>,
        options: &SwarmOptions,
    ) -> io::Result<SwarmResult<'a>> {
        let mut bytes = vec![0; self.snapshot_len()?];
        let (have, stats) = self.transfer(
            Some(peers),
            disk::Target::Files(Storage::new(self.length, files)?),
            options,
            &mut Buffer::Snapshot(&mut bytes),
        )?;
        Ok(SwarmResult {
            verified: Verified {
                meta: *self,
                bytes,
                have,
            },
            stats,
        })
    }

    /// Check existing data and fetch missing pieces using a single piece
    /// buffer, plus bounded network and disk queues. Same selection, ownership
    /// and cancellation rules as [`Self::download_swarm`]. Passing no peers
    /// allows a read-only check, which fails if any selected piece is missing.
    /// Reopen the authorized files and repeat this call to resume after a stop.
    pub fn download_to_disk(
        &self,
        peers: &[SocketAddr],
        files: Vec<Part>,
        options: &SwarmOptions,
    ) -> io::Result<DiskResult<'a>> {
        let layout = files.iter().map(|p| (p.len, p.selected)).collect();
        let mut scratch = vec![0; self.piece_len(0)? as usize];
        let (have, stats) = self.transfer(
            Some(peers),
            disk::Target::Files(Storage::new(self.length, files)?),
            options,
            &mut Buffer::Disk(&mut scratch),
        )?;
        Ok(DiskResult {
            verified: DiskVerified {
                upload: seed::Uploader::new(*self, options),
                have,
                layout: seed::Source::Files(layout),
            },
            stats,
        })
    }

    /// Recheck all selected pieces without starting a network worker. Missing
    /// data is reported as incomplete, even if no selected piece is present.
    /// Other disk errors are fatal. The caller owns all handle lifetimes.
    pub fn check_storage(
        &self,
        layout: &Layout,
        io: &dyn FileIo,
        options: &SwarmOptions,
        report: impl FnMut(&Progress),
    ) -> io::Result<DiskResult<'a>> {
        self.host_transfer(None, layout, io, options, None, report)
    }

    /// Recheck the authorized files, then fetch only missing pieces. The
    /// borrowed progress view changes after each resume check, at the end of
    /// checking, and on each newly verified piece. Callbacks run on this thread.
    pub fn download_storage(
        &self,
        peers: &[SocketAddr],
        layout: &Layout,
        io: &dyn FileIo,
        options: &SwarmOptions,
        report: impl FnMut(&Progress),
    ) -> io::Result<DiskResult<'a>> {
        self.host_transfer(Some(peers), layout, io, options, None, report)
    }

    fn host_transfer(
        &self,
        peers: Option<&[SocketAddr]>,
        layout: &Layout,
        io: &dyn FileIo,
        options: &SwarmOptions,
        live: Option<&super::PieceLog>,
        mut report: impl FnMut(&Progress),
    ) -> io::Result<DiskResult<'a>> {
        layout.validate(self.info_hash, self.length, io)?;
        let target = disk::Target::Host {
            live,
            layout,
            io,
            progress: Progress {
                checking: true,
                selected_bytes: layout.selected_bytes(),
                file_progress: vec![0; layout.count()],
                have: vec![false; self.hashes.len()],
                ..Default::default()
            },
            report: &mut report,
        };
        let mut scratch = vec![0; self.piece_len(0)? as usize];
        let (have, stats) =
            self.transfer(peers, target, options, &mut Buffer::Disk(&mut scratch))?;
        Ok(DiskResult {
            verified: DiskVerified {
                upload: seed::Uploader::new(*self, options),
                have,
                layout: seed::Source::Host(layout.clone()),
            },
            stats,
        })
    }

    fn transfer(
        &self,
        peers: Option<&[SocketAddr]>,
        mut storage: disk::Target<'_>,
        options: &SwarmOptions,
        buffer: &mut Buffer<'_>,
    ) -> io::Result<(Vec<bool>, SwarmStats)> {
        let clock = Clock {
            options,
            start: Instant::now(),
        };
        clock.check()?;
        let check_only = peers.is_none();
        let peers = peers.unwrap_or_default();
        if peers.len() > MAX_PEERS || options.request_timeout.is_zero() {
            return Err(io::Error::new(
                ErrorKind::InvalidInput,
                "invalid swarm limits",
            ));
        }
        for (i, &peer) in peers.iter().enumerate() {
            options.network.scope.check(peer)?;
            if options
                .network
                .monitor
                .as_ref()
                .is_some_and(|m| !m.allows_candidate(peer))
            {
                return Err(ErrorKind::PermissionDenied.into());
            }
            if peer.port() == 0 || peers[..i].contains(&peer) {
                return Err(io::Error::new(
                    ErrorKind::InvalidInput,
                    "invalid or duplicate peer",
                ));
            }
        }
        let mut stats = SwarmStats {
            by_peer: vec![0; peers.len()],
            addresses: peers.to_vec(),
            ..Default::default()
        };
        let mut pieces = Vec::with_capacity(self.hashes.len());
        let mut have = vec![false; self.hashes.len()];
        for (i, present) in have.iter_mut().enumerate() {
            clock.check()?;
            let offset = self.piece_offset(i as u32);
            let slice = buffer.piece(*self, i as u32)?;
            let len = slice.len() as u32;
            let selected = storage.selected(offset, len)?;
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
            *present = piece.verified();
            clock.check()?;
            storage.checked(*self, i as u32, *present)?;
            stats.reused_bytes += u64::from(piece.progress());
            pieces.push(Some(piece));
        }
        if stats.selected_bytes == 0 {
            return Err(io::Error::new(
                ErrorKind::InvalidInput,
                "select at least one data file",
            ));
        }
        clock.check()?;
        storage.checked_all();
        clock.check()?;
        if !check_only && stats.reused_bytes < stats.selected_bytes {
            let initial;
            // Only download_storage has a discovery phase. Empty address
            // lists in the file APIs are explicitly offline verification.
            let peers = if peers.is_empty()
                && matches!(storage, disk::Target::Host { .. })
                && let Some(monitor) = &options.network.monitor
            {
                initial = {
                    let mut addresses = Vec::new();
                    extend_candidates(
                        &options.network,
                        &mut addresses,
                        monitor.candidates(),
                        MAX_PEERS,
                        &[],
                    );
                    addresses
                };
                &initial[..]
            } else {
                peers
            };
            if peers.is_empty() {
                return Err(io::Error::new(
                    ErrorKind::UnexpectedEof,
                    "missing data and no peers",
                ));
            }
            let mut session = session::Session::new(Picker::new(pieces), &mut have, &mut stats);
            disk::run(*self, &clock, peers, &mut session, &mut storage, buffer)?;
        }
        clock.check()?;
        // Windows cannot flush read-only handles. No writes were possible
        // for an offline disk check.
        storage.finish(peers.is_empty() && matches!(buffer, Buffer::Disk(_)))?;
        clock.check()?;
        Ok((have, stats))
    }
}
