//! One transfer backend per running client. The UI only sees snapshots, and
//! the scheduler receives the same verified-byte reports from all engines.
use std::{net::SocketAddr, num::NonZeroU32, path::Path, sync::Arc};

use anyhow::{Context, Result, bail};
use librqbit::{
    AddTorrent, AddTorrentOptions, AddTorrentResponse, Api, DhtSessionConfig, ListenerOptions,
    ManagedTorrent, Session, SessionOptions, TorrentStatsState,
};
use shardis_libtorrent as lt;
use stratum_core::{EngineKind, Torrent};

use super::shardis;
use crate::{files, handles::Handles, metainfo::Meta, swarm::Totals, update};

pub(super) enum Backend {
    Rqbit(Arc<Session>),
    Libtorrent(lt::Session),
    Shardis(shardis::Session),
}

pub(super) enum Running {
    Rqbit(Arc<Session>, Arc<ManagedTorrent>),
    Libtorrent(lt::Torrent),
    Shardis(shardis::Task),
}

#[derive(Clone, Copy, PartialEq, Eq)]
pub enum Phase {
    Checking,
    Ready,
    Live,
}

/// Counters for one Shardis run. Tracker and DHT counts come from their
/// last successful replies. A later failure leaves those counts intact.
#[derive(Default, Clone, Copy, Debug, PartialEq, Eq)]
pub struct Sources {
    pub connecting: u32,
    pub quarantined: u32,
    /// Network checks rejected during this run, including repeated failures.
    pub hash_failures: u32,
    /// Distinct failed pieces still waiting for a successful full check.
    pub unrecovered_pieces: u32,
    pub groups: u32,
    /// Seconds until another attempt, zero while awaiting new candidates.
    pub retry_in: Option<u64>,
    pub tracker: Option<u32>,
    pub dht: Option<u32>,
    pub pex: u32,
    pub tracker_failed: bool,
    pub dht_failed: bool,
}

#[derive(Clone)]
pub struct Snapshot {
    pub phase: Phase,
    pub progress_bytes: u64,
    pub finished: bool,
    pub file_progress: Vec<u64>,
    pub download_bps: u64,
    pub upload_bps: u64,
    pub uploaded_bytes: u64,
    pub seeds: u32,
    pub peers: u32,
    pub discovered: u32,
    pub sources: Option<Sources>,
    /// Connections sampled together with the counts, if provided by the engine.
    pub peer_rows: Option<Vec<Peer>>,
    pub totals: Totals,
}

#[derive(Clone)]
pub struct Peer {
    pub address: String,
    pub client: String,
    pub downloaded: u64,
    pub uploaded: u64,
}

pub(super) async fn rqbit_session(profile: &Path, metadata_only: bool) -> Result<Arc<Session>> {
    let options = SessionOptions {
        listen: (!metadata_only).then(ListenerOptions::default),
        dht: Some(DhtSessionConfig {
            persistence: None,
            ..Default::default()
        }),
        disable_local_service_discovery: metadata_only,
        client_name_and_version: Some(format!("Shardis {}", update::VERSION)),
        ..Default::default()
    };
    Session::new_with_opts(profile.into(), options).await
}

impl Backend {
    pub async fn open(choice: EngineKind, profile: &Path, local: bool) -> Result<Self> {
        match choice {
            EngineKind::Shardis => Ok(Self::Shardis(shardis::Session::new(local))),
            EngineKind::Rqbit => Ok(Self::Rqbit(rqbit_session(profile, false).await?)),
            EngineKind::Libtorrent => Ok(Self::Libtorrent(
                lt::Session::new(local).context("Не удалось запустить libtorrent")?,
            )),
        }
    }

    pub fn limits(&self, down: Option<NonZeroU32>, up: Option<NonZeroU32>) -> Result<()> {
        match self {
            Self::Rqbit(session) => {
                session.ratelimits.set_download_bps(down);
                session.ratelimits.set_upload_bps(up);
                Ok(())
            }
            Self::Shardis(session) => {
                session.limits(down, up);
                Ok(())
            }
            Self::Libtorrent(session) => session.set_limits(down, up),
        }
    }

    pub async fn start(
        &mut self,
        t: &Torrent,
        meta: &Meta,
        bytes: Vec<u8>,
        peers: &[SocketAddr],
    ) -> Result<(Running, Handles)> {
        let folder = t.directory.as_deref().context("Не указана папка")?;
        match self {
            Self::Shardis(session) => {
                let (task, handles) = session.start(t, meta, &bytes, peers)?;
                Ok((Running::Shardis(task), handles))
            }
            Self::Libtorrent(session) => {
                let (storage, handles) = files::before_native_start(t, meta)?;
                let handle = session.add(&bytes, &t.files, peers, storage)?;
                Ok((Running::Libtorrent(handle), handles))
            }
            Self::Rqbit(session) => {
                let (storage, handles) = files::before_start(t, meta)?;
                let options = AddTorrentOptions {
                    // The queue authorizes network activity after local verification.
                    paused: true,
                    overwrite: true,
                    storage_factory: Some(storage),
                    output_folder: Some(folder.to_owned()),
                    only_files: (!t.files.is_empty())
                        .then(|| t.files.iter().map(|&id| id as usize).collect()),
                    initial_peers: (!peers.is_empty()).then(|| peers.to_vec()),
                    ..Default::default()
                };
                let response = session
                    .add_torrent(AddTorrent::from_bytes(bytes), Some(options))
                    .await?;
                let AddTorrentResponse::Added(_, handle) = response else {
                    bail!("Движок уже обслуживает этот торрент")
                };
                Ok((Running::Rqbit(session.clone(), handle), handles))
            }
        }
    }
}

fn rqbit_peers(stats: &librqbit::TorrentStats) -> (u32, u32, u32) {
    let Some(live) = &stats.live else {
        return (0, 0, 0);
    };
    let p = &live.snapshot.peer_stats;
    let seeds = p.live_seeders.min(p.live);
    // librqbit 9.1 keeps each address in one of these five states. Its
    // cumulative seen counter includes reinsertions after backoff expires.
    let discovered = p
        .queued
        .saturating_add(p.connecting)
        .saturating_add(p.live)
        .saturating_add(p.dead)
        .saturating_add(p.not_needed);
    (seeds, p.live - seeds, discovered)
}

impl Running {
    pub async fn stop(&self) -> Result<()> {
        match self {
            Self::Shardis(t) => t.stop().await,
            Self::Rqbit(s, h) => s.delete(h.id().into(), false).await,
            Self::Libtorrent(t) => t.stop(),
        }
    }

    pub async fn resume(&self) -> Result<()> {
        match self {
            Self::Shardis(t) => t.resume(),
            Self::Rqbit(s, h) => s.unpause(h).await,
            Self::Libtorrent(t) => t.resume(),
        }
    }

    pub fn snapshot(&self) -> Result<Snapshot> {
        match self {
            Self::Shardis(t) => t.snapshot(),
            Self::Rqbit(_, h) => {
                let s = h.stats();
                let phase = match s.state {
                    TorrentStatsState::Initializing { .. } => Phase::Checking,
                    TorrentStatsState::Paused => Phase::Ready,
                    TorrentStatsState::Live => Phase::Live,
                    TorrentStatsState::Error => {
                        bail!("{}", s.error.unwrap_or_else(|| "Ошибка librqbit".into()))
                    }
                };
                let (seeds, peers, discovered) = rqbit_peers(&s);
                Ok(Snapshot {
                    phase,
                    finished: s.finished,
                    progress_bytes: s.progress_bytes,
                    uploaded_bytes: s.uploaded_bytes,
                    file_progress: s.file_progress,
                    download_bps: s.live.as_ref().map_or(0, |l| l.download_speed.as_bytes()),
                    upload_bps: s.live.as_ref().map_or(0, |l| l.upload_speed.as_bytes()),
                    seeds,
                    peers,
                    discovered,
                    sources: None,
                    peer_rows: None,
                    totals: Totals::default(),
                })
            }
            Self::Libtorrent(h) => {
                let s = h.stats()?;
                Ok(Snapshot {
                    phase: if s.checking {
                        Phase::Checking
                    } else if s.paused {
                        Phase::Ready
                    } else {
                        Phase::Live
                    },
                    finished: s.finished,
                    progress_bytes: s.progress_bytes,
                    uploaded_bytes: s.uploaded_bytes,
                    file_progress: s.file_progress,
                    download_bps: s.download_bps,
                    upload_bps: s.upload_bps,
                    seeds: s.seeds,
                    peers: s.peers,
                    discovered: s.discovered,
                    sources: None,
                    peer_rows: None,
                    totals: Totals {
                        seeds: s.total_seeds,
                        peers: s.total_peers,
                    },
                })
            }
        }
    }

    pub fn pieces(&self) -> Result<Vec<bool>> {
        match self {
            Self::Shardis(t) => Ok(t.pieces()),
            Self::Rqbit(s, h) => {
                let (bits, count) = Api::new(s.clone(), None).api_dump_haves(h.id().into())?;
                Ok(bits.iter().by_vals().take(count as usize).collect())
            }
            Self::Libtorrent(t) => t.pieces(),
        }
    }

    pub fn peers(&self) -> Result<Vec<Peer>> {
        match self {
            Self::Shardis(t) => Ok(t.peers()),
            Self::Rqbit(s, h) => {
                let info =
                    Api::new(s.clone(), None).api_peer_stats(h.id().into(), Default::default())?;
                Ok(info
                    .peers
                    .into_iter()
                    .map(|(addr, p)| Peer {
                        address: addr.to_string(),
                        client: p.client_name.unwrap_or_default().to_string(),
                        downloaded: p.counters.fetched_bytes,
                        uploaded: p.counters.uploaded_bytes,
                    })
                    .collect())
            }
            Self::Libtorrent(t) => Ok(t
                .peers()?
                .into_iter()
                .map(|p| Peer {
                    address: p.address,
                    client: p.client,
                    downloaded: p.downloaded,
                    uploaded: p.uploaded,
                })
                .collect()),
        }
    }
}

#[test]
fn rqbit_counts_current_addresses_once_across_peer_states() {
    let mut stats = librqbit::TorrentStats {
        state: TorrentStatsState::Live,
        file_progress: vec![],
        error: None,
        progress_bytes: 0,
        uploaded_bytes: 0,
        total_bytes: 1,
        finished: false,
        live: Some(Default::default()),
    };
    let p = &mut stats.live.as_mut().unwrap().snapshot.peer_stats;
    p.queued = 2;
    p.connecting = 3;
    p.live = 5;
    p.live_seeders = 4;
    p.dead = 7;
    p.not_needed = 11;
    p.seen = 35;
    assert_eq!(rqbit_peers(&stats), (4, 1, 28));
    stats.live.as_mut().unwrap().snapshot.peer_stats.queued = u32::MAX;
    assert_eq!(rqbit_peers(&stats), (4, 1, u32::MAX));
    stats.live = None;
    assert_eq!(rqbit_peers(&stats), (0, 0, 0));
}
