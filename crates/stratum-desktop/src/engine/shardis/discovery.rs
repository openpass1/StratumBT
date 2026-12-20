//! One serial discovery loop per run. Tracker URLs (including passkeys)
//! and untrusted error messages never leave this worker.

use std::{
    sync::atomic::{AtomicUsize, Ordering},
    thread,
    time::{Duration, Instant},
};

use shardis_engine::{
    dht,
    metainfo::TorrentFile,
    network::Scope,
    tracker::{self, Announce, Event, Reply},
};

use super::State;
use crate::swarm::Totals;

const REQUEST_TIMEOUT: Duration = Duration::from_secs(5);
const STOP_BUDGET: Duration = Duration::from_millis(1200);
const POLL: Duration = Duration::from_millis(150);

// Bound DNS and HTTP work across all active torrents. Leave two slots for
// terminal announces so a busy download queue cannot block every Stop.
static ACTIVE: AtomicUsize = AtomicUsize::new(0);

struct Permit;

impl Permit {
    fn take(stopping: bool) -> Option<Self> {
        let limit = if stopping { 8 } else { 6 };
        ACTIVE
            .try_update(Ordering::Relaxed, Ordering::Relaxed, |n| {
                (n < limit).then_some(n + 1)
            })
            .ok()
            .map(|_| Self)
    }
}

impl Drop for Permit {
    fn drop(&mut self) {
        ACTIVE.fetch_sub(1, Ordering::Relaxed);
    }
}

struct Source {
    index: usize,
    due: Instant,
    tried: bool,
    started: bool,
    completed: bool,
    failures: u8,
    report: Option<(Instant, Totals)>,
}

impl Source {
    fn new(index: usize, now: Instant) -> Self {
        Self {
            index,
            due: now,
            tried: false,
            started: false,
            completed: false,
            failures: 0,
            report: None,
        }
    }

    fn event(&self, now: Instant, finished: bool) -> Option<Event> {
        if self.started && finished && !self.completed {
            Some(Event::Completed)
        } else if now < self.due {
            None
        } else if self.started {
            Some(Event::None)
        } else {
            Some(Event::Started)
        }
    }

    fn success(&mut self, now: Instant, scope: Scope, reply: &Reply) {
        self.started = true;
        self.failures = 0;
        let interval = if scope == Scope::Public {
            reply.interval.max(Duration::from_secs(60))
        } else {
            reply.interval
        };
        self.due = now + interval;
        let ttl = interval
            .saturating_mul(2)
            .clamp(Duration::from_secs(120), Duration::from_secs(7200));
        self.report = Some((
            now + ttl,
            Totals {
                seeds: reply.complete.map(u64::from),
                peers: reply.incomplete.map(u64::from),
            },
        ));
    }

    fn failure(&mut self, now: Instant) {
        // Retry an unconfirmed Started with the same peer ID and key.
        let seconds = (60u64 << self.failures.min(5)).min(1800);
        self.due = self.due.max(now + Duration::from_secs(seconds));
        self.failures = self.failures.saturating_add(1);
    }
}

fn totals(sources: &[Source], now: Instant) -> Totals {
    // The same peer can be listed by multiple trackers. Match the desktop's
    // swarm estimates and expire each report independently, even on errors.
    let mut result = Totals::default();
    for source in sources {
        if let Some((expires, counts)) = source.report
            && expires > now
        {
            result.seeds = result.seeds.max(counts.seeds);
            result.peers = result.peers.max(counts.peers);
        }
    }
    result
}

fn counters(request: &mut Announce, state: &State) {
    request.left = state.left.load(Ordering::Acquire);
    request.downloaded = state.downloaded.load(Ordering::Acquire);
    request.uploaded = state.uploaded.load(Ordering::Acquire);
}

pub(super) fn discover(scope: Scope, torrent: &TorrentFile, mut request: Announce, state: &State) {
    // TorrentFile has already rejected private metadata, before discovery.
    if request.info_hash != torrent.hash || request.port == 0 {
        return;
    }
    let start = Instant::now();
    let mut sources: Vec<_> = torrent
        .trackers
        .iter()
        .enumerate()
        .filter(|(index, url)| {
            tracker::validate_in(scope, url).is_ok() && !torrent.trackers[..*index].contains(url)
        })
        .take(32)
        .map(|(index, _)| Source::new(index, start))
        .collect();
    let mut dht_at = if sources.is_empty() {
        start
    } else {
        start + POLL
    };
    let mut had_left = false;
    let mut previous = None;
    while !state.stop.load(Ordering::Acquire) {
        let now = Instant::now();
        counters(&mut request, state);
        had_left |= request.left > 0;
        let finished = had_left && request.left == 0;
        let current = totals(&sources, now);
        if previous != Some(current) {
            state.totals(current);
            previous = Some(current);
        }
        let next = sources
            .iter_mut()
            .filter_map(|s| s.event(now, finished).map(|event| (s, event)))
            .min_by_key(|(s, event)| (*event != Event::Completed, s.due));
        // DHT only provides outbound candidates. The current seeder accepts
        // incoming requests on IPv4 and never advertises a dual-stack port.
        let query_dht = scope == Scope::Public && request.left > 0 && now >= dht_at;
        if (query_dht || next.is_some())
            && let Some(_slot) = Permit::take(false)
        {
            if query_dht {
                let peers =
                    dht::lookup(scope, torrent.hash, &[], None, REQUEST_TIMEOUT, &state.stop);
                let found = peers.is_ok_and(|peers| {
                    state.extend(&peers);
                    !peers.is_empty()
                });
                dht_at = Instant::now() + Duration::from_secs(if found { 900 } else { 300 });
            } else if let Some((source, event)) = next {
                request.event = event;
                source.tried = true;
                // A lost reply must not keep emitting completion events.
                source.completed |= event == Event::Completed;
                match tracker::announce_in_with_stop(
                    scope,
                    &torrent.trackers[source.index],
                    &request,
                    REQUEST_TIMEOUT,
                    &state.stop,
                ) {
                    Ok(reply) => {
                        source.success(Instant::now(), scope, &reply);
                        state.extend(&reply.peers);
                    }
                    Err(_) => source.failure(Instant::now()),
                }
            }
        }
        if !state.stop.load(Ordering::Acquire) {
            thread::sleep(POLL);
        }
    }
    counters(&mut request, state);
    let finished = had_left && request.left == 0;
    finish(scope, torrent, &mut request, sources, finished);
}

fn finish(
    scope: Scope,
    torrent: &TorrentFile,
    request: &mut Announce,
    mut sources: Vec<Source>,
    finished: bool,
) {
    // One deadline for the entire shutdown, even with 32 silent trackers.
    // Prioritize confirmed sessions and account for a final write racing Stop.
    let deadline = Instant::now() + STOP_BUDGET;
    sources.sort_by_key(|s| !s.started);
    let mut events = Vec::new();
    for source in sources.into_iter().filter(|s| s.tried) {
        if source.started && finished && !source.completed {
            events.push((source.index, Event::Completed));
        }
        events.push((source.index, Event::Stopped));
    }
    request.num_want = 0;
    let count = events.len();
    for (i, (index, event)) in events.into_iter().enumerate() {
        let _slot = loop {
            if Instant::now() >= deadline {
                return;
            }
            if let Some(slot) = Permit::take(true) {
                break slot;
            }
            thread::sleep(Duration::from_millis(10));
        };
        let left = deadline.saturating_duration_since(Instant::now());
        let timeout = left / (count - i) as u32;
        if timeout.is_zero() {
            break;
        }
        request.event = event;
        let _ = tracker::announce_in(scope, &torrent.trackers[index], request, timeout);
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    fn report(interval: u64, complete: Option<u32>, incomplete: Option<u32>) -> Reply {
        Reply {
            interval: Duration::from_secs(interval),
            complete,
            incomplete,
            peers: Vec::new(),
        }
    }

    #[test]
    fn completion_bypasses_the_interval_only_once_and_retries_back_off() {
        let start = Instant::now();
        let mut source = Source::new(0, start);
        assert_eq!(source.event(start, false), Some(Event::Started));
        source.failure(start);
        assert_eq!(source.event(start, false), None);
        let retry = start + Duration::from_secs(60);
        assert_eq!(source.event(retry, false), Some(Event::Started));
        source.failure(retry);
        assert_eq!(source.due - retry, Duration::from_secs(120));

        let now = source.due;
        source.success(now, Scope::Public, &report(1, None, None));
        assert_eq!(source.event(now, false), None);
        assert_eq!(source.event(now, true), Some(Event::Completed));
        source.completed = true;
        source.success(now, Scope::Public, &report(900, None, None));
        assert_eq!(source.event(now, true), None);
        assert_eq!(
            source.event(now + Duration::from_secs(900), true),
            Some(Event::None)
        );
    }

    #[test]
    fn tracker_estimates_can_drop_and_expire_independently() {
        let now = Instant::now();
        let mut list = [Source::new(0, now), Source::new(1, now)];
        list[0].success(now, Scope::Public, &report(60, Some(11), Some(1)));
        list[1].success(now, Scope::Public, &report(300, Some(5), Some(7)));
        assert_eq!(
            totals(&list, now),
            Totals {
                seeds: Some(11),
                peers: Some(7)
            }
        );
        list[0].success(now, Scope::Public, &report(60, Some(8), None));
        assert_eq!(totals(&list, now).seeds, Some(8));
        assert_eq!(totals(&list, now + Duration::from_secs(120)).seeds, Some(5));
        assert_eq!(
            totals(&list, now + Duration::from_secs(600)),
            Totals::default()
        );
    }
}
