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

use super::{State, state::Discovery};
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
            failures: 0,
            report: None,
        }
    }

    fn preferred(&self) -> bool {
        self.started && self.failures == 0
    }

    fn event(&self, now: Instant, completion_pending: bool) -> Option<Event> {
        if self.started && completion_pending {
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

// Keep the successful endpoint at the front for every event. Waiting for
// its interval is not a failure. Only advance after an actual error, skipping
// endpoints whose retry delay has not elapsed.
fn next_tracker(
    sources: &mut [Source],
    now: Instant,
    completion_pending: bool,
) -> Option<(&mut Source, Event)> {
    if !sources.first()?.preferred() {
        let next = sources.iter().position(|source| source.due <= now)?;
        sources.rotate_left(next);
    }
    let active = sources.first_mut()?;
    let event = active.event(now, completion_pending)?;
    Some((active, event))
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
    let mut completed = false;
    let mut previous = None;
    while !state.stop.load(Ordering::Acquire) {
        let now = Instant::now();
        counters(&mut request, state);
        had_left |= request.left > 0;
        let completion_pending = had_left && request.left == 0 && !completed;
        let current = totals(&sources, now);
        if previous != Some(current) {
            state.totals(current);
            previous = Some(current);
        }
        let next = next_tracker(&mut sources, now, completion_pending);
        // DHT only provides outbound candidates. The current seeder accepts
        // incoming requests on IPv4 and never advertises a dual-stack port.
        let query_dht = scope == Scope::Public && request.left > 0 && now >= dht_at;
        if (query_dht || next.is_some())
            && let Some(_slot) = Permit::take(false)
        {
            if query_dht {
                let peers =
                    dht::lookup(scope, torrent.hash, &[], None, REQUEST_TIMEOUT, &state.stop);
                state.discovery(Discovery::Dht, peers.as_deref().ok());
                let found = peers.is_ok_and(|peers| !peers.is_empty());
                dht_at = Instant::now() + Duration::from_secs(if found { 900 } else { 300 });
            } else if let Some((source, event)) = next {
                request.event = event;
                source.tried = true;
                match tracker::announce_in_with_stop(
                    scope,
                    &torrent.trackers[source.index],
                    &request,
                    REQUEST_TIMEOUT,
                    &state.stop,
                ) {
                    Ok(reply) => {
                        source.success(Instant::now(), scope, &reply);
                        completed |= event == Event::Completed;
                        state.discovery(Discovery::Tracker, Some(&reply.peers));
                    }
                    Err(_) => {
                        source.failure(Instant::now());
                        state.discovery(Discovery::Tracker, None);
                    }
                }
            }
        }
        if !state.stop.load(Ordering::Acquire) {
            thread::sleep(POLL);
        }
    }
    counters(&mut request, state);
    let completion_pending = had_left && request.left == 0 && !completed;
    finish(scope, torrent, &mut request, sources, completion_pending);
}

fn finish(
    scope: Scope,
    torrent: &TorrentFile,
    request: &mut Announce,
    mut sources: Vec<Source>,
    completion_pending: bool,
) {
    // One deadline for the entire shutdown, even with 32 silent trackers.
    // Prioritize confirmed sessions and account for a final write racing Stop.
    let deadline = Instant::now() + STOP_BUDGET;
    let mut events = Vec::new();
    if completion_pending && let Some(active) = sources.first().filter(|s| s.preferred()) {
        events.push((active.index, Event::Completed));
    }
    sources.sort_by_key(|s| !s.started);
    for source in sources.into_iter().filter(|s| s.tried) {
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
    use std::{
        io::{BufRead, BufReader, ErrorKind, Write},
        net::{Ipv4Addr, TcpListener},
    };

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
        source.success(now, Scope::Public, &report(900, None, None));
        assert_eq!(source.event(now, false), None);
        assert_eq!(
            source.event(now + Duration::from_secs(900), false),
            Some(Event::None)
        );
    }

    #[test]
    fn a_recovered_primary_does_not_displace_a_working_fallback() {
        let now = Instant::now();
        let mut sources = [Source::new(0, now), Source::new(1, now)];
        sources[0].failure(now);
        let (second, event) = next_tracker(&mut sources, now, false).unwrap();
        assert_eq!((second.index, event), (1, Event::Started));
        second.success(now, Scope::Public, &report(300, None, None));
        let later = now + Duration::from_secs(90);
        assert!(next_tracker(&mut sources, later, false).is_none());
        let (selected, event) = next_tracker(&mut sources, later, true).unwrap();
        assert_eq!((selected.index, event), (1, Event::Completed));
        selected.failure(later);
        let (primary, event) = next_tracker(&mut sources, later, true).unwrap();
        assert_eq!((primary.index, event), (0, Event::Started));
    }

    #[test]
    fn loopback_tracker_fails_over_and_stops_only_contacted_endpoints() {
        let server = TcpListener::bind((Ipv4Addr::LOCALHOST, 0)).unwrap();
        server.set_nonblocking(true).unwrap();
        let listener = TcpListener::bind((Ipv4Addr::LOCALHOST, 0)).unwrap();
        let mut torrent = TorrentFile::parse(
            b"d4:infod4:name1:x6:lengthi8e12:piece lengthi16384e6:pieces20:12345678901234567890ee",
        )
        .unwrap();
        for path in ["first", "second", "unused"] {
            let url = format!("http://{}/{path}", server.local_addr().unwrap());
            torrent.trackers.push(url.parse().unwrap());
        }
        let state = State::new(Scope::Loopback, Default::default(), 8);
        let request =
            Announce::new(torrent.hash, listener.local_addr().unwrap().port(), 8).unwrap();
        let exchange = |path: &str, event: Option<&str>, left: &str, count: Option<u32>| {
            let end = Instant::now() + REQUEST_TIMEOUT;
            let mut socket = loop {
                match server.accept() {
                    Ok((socket, _)) => break socket,
                    Err(e) if e.kind() == ErrorKind::WouldBlock && Instant::now() < end => {
                        thread::sleep(Duration::from_millis(5));
                    }
                    Err(e) => panic!("missing tracker request for {path}: {e}"),
                }
            };
            socket.set_nonblocking(false).unwrap();
            socket.set_read_timeout(Some(REQUEST_TIMEOUT)).unwrap();
            let mut lines = BufReader::new(&socket).lines();
            let line = lines.next().unwrap().unwrap();
            let target = line.split_whitespace().nth(1).unwrap();
            let (endpoint, query) = target.split_once('?').unwrap();
            let field = |key| query.split('&').find_map(|p| p.strip_prefix(key));
            assert_eq!(endpoint, path);
            assert_eq!(field("event="), event);
            assert_eq!(field("left="), Some(left));
            assert!(lines.any(|l| l.unwrap().is_empty()));
            if path == "/second" && event == Some("started") {
                // The fallback is in flight after a failed primary announce.
                let info = state.snapshot().unwrap().sources.unwrap();
                assert_eq!(info.tracker, Some(0));
                assert!(info.tracker_failed);
            }
            let body = match count {
                Some(n) => {
                    // Only the primary needs a short interval. Completion
                    // must reach the fallback without waiting five minutes.
                    let interval = if path == "/first" { 1 } else { 300 };
                    format!("d8:completei{n}e8:intervali{interval}e5:peers0:e")
                }
                None => "d14:failure reason4:busye".to_owned(),
            };
            write!(
                socket,
                "HTTP/1.1 200 OK\r\nConnection: close\r\nContent-Length: {}\r\n\r\n{body}",
                body.len()
            )
            .unwrap();
        };
        thread::scope(|threads| {
            // Drop this before joining the worker, even if an assertion fails.
            let stop = super::super::Cancel(state.stop.clone());
            threads.spawn(|| discover(Scope::Loopback, &torrent, request, &state));
            exchange("/first", Some("started"), "8", Some(1));
            exchange("/first", None, "8", None);
            exchange("/second", Some("started"), "8", Some(2));
            state.downloaded.store(8, Ordering::Release);
            state.left.store(0, Ordering::Release);
            exchange("/second", Some("completed"), "0", Some(3));
            let deadline = Instant::now() + REQUEST_TIMEOUT;
            while state.snapshot().unwrap().totals.seeds != Some(3) {
                assert!(Instant::now() < deadline);
                thread::sleep(Duration::from_millis(5));
            }
            let info = state.snapshot().unwrap().sources.unwrap();
            assert_eq!(info.tracker, Some(0));
            assert!(!info.tracker_failed);
            assert_eq!(info.dht, None);
            drop(stop);
            exchange("/second", Some("stopped"), "0", Some(3));
            exchange("/first", Some("stopped"), "0", Some(1));
        });
        assert_eq!(server.accept().unwrap_err().kind(), ErrorKind::WouldBlock);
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
