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
    pub totals: Totals,
}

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
        &self,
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
                let peers = s.live.as_ref().map(|l| &l.snapshot.peer_stats);
                let connected = peers.map_or(0, |p| p.live);
                let seeds = peers.map_or(0, |p| p.live_seeders).min(connected);
                Ok(Snapshot {
                    phase,
                    finished: s.finished,
                    progress_bytes: s.progress_bytes,
                    uploaded_bytes: s.uploaded_bytes,
                    file_progress: s.file_progress,
                    download_bps: s.live.as_ref().map_or(0, |l| l.download_speed.as_bytes()),
                    upload_bps: s.live.as_ref().map_or(0, |l| l.upload_speed.as_bytes()),
                    seeds,
                    peers: connected - seeds,
                    discovered: peers.map_or(0, |p| p.seen),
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
