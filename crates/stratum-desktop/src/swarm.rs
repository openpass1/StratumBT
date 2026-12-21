//! Estimates from normal tracker announces. DHT returns addresses, not
//! completeness, so it cannot produce a separate seeder/leecher total.
use std::{
    collections::HashMap,
    time::{Duration, Instant},
};

use librqbit_tracker_comms::{AnnounceCounts, subscribe_counts};
use tokio::sync::broadcast::{Receiver, error::TryRecvError};

#[derive(Clone, Copy, Default, PartialEq, Eq, Debug)]
pub struct Totals {
    pub seeds: Option<u64>,
    pub peers: Option<u64>,
}

#[derive(Default)]
struct Reports(HashMap<u64, (Instant, Totals)>);

impl Reports {
    fn record(&mut self, r: AnnounceCounts) {
        let ttl = Duration::from_secs(r.interval.saturating_mul(2).clamp(120, 7200));
        self.0.insert(
            r.source,
            (
                r.received + ttl,
                Totals {
                    seeds: r.seeders,
                    peers: r.leechers,
                },
            ),
        );
    }

    fn current(&self, now: Instant) -> Totals {
        // A peer can announce to several trackers. Summing the responses
        // would count it several times. A later report may also be lower.
        let mut result = Totals::default();
        for &(expires, totals) in self.0.values() {
            if expires > now {
                result.seeds = result.seeds.max(totals.seeds);
                result.peers = result.peers.max(totals.peers);
            }
        }
        result
    }
}

pub(crate) struct Swarms {
    incoming: Receiver<AnnounceCounts>,
    torrents: HashMap<String, Reports>,
}

impl Swarms {
    pub fn new() -> Self {
        Self {
            incoming: subscribe_counts(),
            torrents: HashMap::new(),
        }
    }

    pub fn refresh(&mut self, known: impl Fn(&str) -> bool) {
        let now = Instant::now();
        self.torrents.retain(|_, reports| {
            reports.0.retain(|_, (expiry, _)| *expiry > now);
            !reports.0.is_empty()
        });
        for _ in 0..1024 {
            match self.incoming.try_recv() {
                Ok(report) if known(&report.info_hash) => {
                    self.torrents
                        .entry(report.info_hash.clone())
                        .or_default()
                        .record(report);
                }
                Ok(_) | Err(TryRecvError::Lagged(_)) => continue,
                Err(_) => break,
            }
        }
    }

    pub fn totals(&self, key: &str) -> Totals {
        self.torrents
            .get(key)
            .map(|r| r.current(Instant::now()))
            .unwrap_or_default()
    }

    pub fn forget(&mut self, key: &str) {
        self.torrents.remove(key);
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    #[test]
    fn totals_expire_can_decrease_and_are_not_added_or_fabricated() {
        let now = Instant::now();
        let reply = |source, seeders, leechers| AnnounceCounts {
            info_hash: "hash".into(),
            source,
            seeders,
            leechers,
            interval: 90,
            received: now,
        };
        let mut reports = Reports::default();
        reports.record(reply(1, Some(12), None));
        assert_eq!(reports.current(now).peers, None);
        reports.record(reply(2, Some(8), Some(0)));
        assert_eq!(
            reports.current(now),
            Totals {
                seeds: Some(12),
                peers: Some(0)
            }
        );
        reports.record(reply(1, Some(3), Some(7)));
        assert_eq!(
            reports.current(now),
            Totals {
                seeds: Some(8),
                peers: Some(7)
            }
        );
        assert_eq!(
            reports.current(now + Duration::from_secs(181)),
            Totals::default()
        );
    }
}
