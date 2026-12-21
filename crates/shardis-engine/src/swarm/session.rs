//! Only this task can schedule a block or publish a successful piece check.

use std::{
    collections::BTreeMap,
    io::{self, ErrorKind},
    net::SocketAddr,
    time::{Duration, Instant},
};

use tokio::{
    sync::mpsc,
    task::JoinHandle,
    time::{self, MissedTickBehavior},
};

use super::{
    super::{
        invalid,
        net::{self, Command, Event},
    },
    Clock, SwarmStats, V1,
    disk::{self, Done, Queue},
};
use crate::{
    network::{self, Network},
    picker::{Picker, WINDOW},
};

const NETWORK_QUEUE: usize = 32;
const MAX_REQUESTS: usize = 64;

enum Outcome {
    Complete,
    Exhausted(io::Error, Vec<SocketAddr>),
}

// A newly discovered peer may start one early group per wait. Keep
// the previous group off limits for its original delay, including PEX,
// ordinary discovery and any subsequent fast handshake failures.
struct Deferred {
    started: Instant,
    delay: Duration,
    addresses: Vec<SocketAddr>,
}

impl Deferred {
    fn active(&self) -> bool {
        self.started.elapsed() < self.delay
    }
}

struct Peer {
    commands: mpsc::Sender<Command>,
    task: JoinHandle<()>,
    have: Vec<bool>,
    advertised: bool,
    unchoked: bool,
    // Consecutive CHOKEs that actually revoked outstanding requests.
    refusals: u8,
    closed: bool,
    connected: bool,
}

// Keep the replacement for as long as it can serve this piece. On a
// CHOKE or disconnect resume after it, even if an earlier peer returned.
#[derive(Default)]
struct Isolation {
    selected: Option<usize>,
    next: usize,
}

pub(super) struct Session<'a> {
    picker: Picker,
    peers: Vec<Peer>,
    have: &'a mut [bool],
    stats: &'a mut SwarmStats,
    remaining: u64,
    // At most 32 distinct connections per group. A failed hash implicates no
    // individual contributor if more than one supplied blocks of the piece.
    contributors: Vec<u32>,
    // Stored blocks survive a group change, but peer ids do not. Never
    // attribute a mixed-generation checksum failure to one new source.
    prior_sources: Vec<bool>,
    isolated: BTreeMap<u32, Isolation>,
    cursor: usize,
    last_error: Option<io::Error>,
    deferred: Option<Deferred>,
    network: Network,
    changed: bool,
    attempts_changed: bool,
    last_block: Instant,
}

impl<'a> Session<'a> {
    pub fn new(picker: Picker, have: &'a mut [bool], stats: &'a mut SwarmStats) -> Self {
        Self {
            picker,
            peers: Vec::new(),
            contributors: vec![0; have.len()],
            prior_sources: vec![false; have.len()],
            remaining: stats.selected_bytes - stats.reused_bytes,
            have,
            stats,
            isolated: BTreeMap::new(),
            cursor: 0,
            last_error: None,
            deferred: None,
            network: Network::default(),
            changed: false,
            attempts_changed: false,
            last_block: Instant::now(),
        }
    }

    fn attach(&mut self, addr: SocketAddr, meta: &V1<'_>, sender: &mpsc::Sender<(usize, Event)>) {
        let id = self.peers.len();
        let (commands, task) = net::spawn(
            id,
            addr,
            meta,
            sender.clone(),
            self.network.scope,
            self.network.pex,
            self.network.peer_id,
        );
        self.peers.push(Peer {
            commands,
            task,
            have: vec![false; self.have.len()],
            advertised: false,
            unchoked: false,
            refusals: 0,
            closed: false,
            connected: false,
        });
        self.attempts_changed = true;
    }

    fn discover(
        &mut self,
        list: Vec<SocketAddr>,
        meta: &V1<'_>,
        sender: &mpsc::Sender<(usize, Event)>,
    ) -> usize {
        let start = self.stats.addresses.len();
        let deferred = self
            .deferred
            .as_ref()
            .filter(|d| d.active())
            .map_or(&[][..], |d| d.addresses.as_slice());
        super::extend_candidates(&self.network, &mut self.stats.addresses, list, 8, deferred);
        self.stats.by_peer.resize(self.stats.addresses.len(), 0);
        for id in start..self.stats.addresses.len() {
            self.attach(self.stats.addresses[id], meta, sender);
        }
        self.stats.addresses.len() - start
    }

    fn publish(&mut self, periodic: bool) {
        if !self.changed && !periodic && !self.attempts_changed {
            return;
        }
        // Pending or failed handshakes affect the host's counters only.
        if self.network.pex && (self.changed || periodic) {
            let peers: Vec<_> = self
                .peers
                .iter()
                .zip(&self.stats.addresses)
                .filter_map(|(p, a)| p.connected.then_some(*a))
                .collect();
            for peer in self.peers.iter().filter(|p| p.connected) {
                let _ = peer.commands.try_send(Command::Peers(peers.clone()));
            }
        }
        self.changed = false;
        self.attempts_changed = false;
        if let Some(monitor) = &self.network.monitor {
            let report: Vec<_> = self
                .peers
                .iter()
                .enumerate()
                .map(|(id, p)| network::Peer {
                    address: self.stats.addresses[id],
                    connecting: !p.closed && !p.connected,
                    connected: p.connected,
                    seed: p.connected && p.have.iter().all(|&b| b),
                    received: self.stats.by_peer[id],
                })
                .collect();
            monitor.peers(&report);
        }
    }

    pub async fn run(
        &mut self,
        meta: &V1<'_>,
        clock: &Clock<'_>,
        addresses: &[SocketAddr],
        mut disk: Queue,
    ) -> io::Result<()> {
        self.network = clock.options.network.clone();
        let result = self
            .groups(meta, clock, addresses.to_vec(), &mut disk)
            .await;
        self.picker.stop();
        result
    }

    async fn groups(
        &mut self,
        meta: &V1<'_>,
        clock: &Clock<'_>,
        mut addresses: Vec<SocketAddr>,
        disk: &mut Queue,
    ) -> io::Result<()> {
        let mut failures = 0u32;
        // An early group can fail before the original retry deadline.
        // Keep one-shot offers across that attempt, bounded like a group.
        let mut replacements = Vec::new();
        loop {
            let before = self.remaining;
            let (reason, offers) = match self.group(meta, clock, addresses, disk).await? {
                Outcome::Complete => return Ok(()),
                Outcome::Exhausted(reason, replacements) => (reason, replacements),
            };
            clock.check()?;
            let Some(monitor) = self.network.monitor.clone() else {
                return Err(reason);
            };
            monitor.exhausted();
            replacements.retain(|&addr| {
                !self
                    .stats
                    .addresses
                    .iter()
                    .any(|&used| self.network.scope.same_peer(used, addr))
            });
            super::extend_candidates(&self.network, &mut replacements, offers, 8, &[]);
            failures = if self.remaining < before {
                1
            } else {
                failures.saturating_add(1)
            };
            let Some(delay) = monitor.retry_delay(failures) else {
                return Err(reason);
            };

            // A retry only replaces the network. The disk owner, checked
            // pieces, accepted blocks, cancellation flag and deadline live
            // across groups. No old socket can publish into the new channel.
            let started = Instant::now();
            addresses = loop {
                clock.check()?;
                if self.deferred.as_ref().is_some_and(|d| !d.active()) {
                    self.deferred = None;
                }
                let early = started.elapsed() < delay;
                let mut unique = Vec::new();
                if !early {
                    let deferred = self
                        .deferred
                        .as_ref()
                        .map_or(&[][..], |d| d.addresses.as_slice());
                    // A host may report the spare addresses only once.
                    // Recheck policy after waiting, before using the offer.
                    if self.deferred.is_none() && !replacements.is_empty() {
                        super::extend_candidates(
                            &self.network,
                            &mut unique,
                            std::mem::take(&mut replacements),
                            super::MAX_PEERS,
                            deferred,
                        );
                        if !unique.is_empty() {
                            break unique;
                        }
                    }
                    super::extend_candidates(
                        &self.network,
                        &mut unique,
                        monitor.candidates(),
                        super::MAX_PEERS,
                        deferred,
                    );
                } else if self.deferred.is_none() {
                    super::extend_candidates(
                        &self.network,
                        &mut unique,
                        monitor.fresh_candidates(),
                        8,
                        &self.stats.addresses,
                    );
                    if !unique.is_empty() {
                        self.deferred = Some(Deferred {
                            started,
                            delay,
                            addresses: self.stats.addresses.clone(),
                        });
                    }
                }
                if !unique.is_empty() {
                    break unique;
                }
                time::sleep(Duration::from_millis(25)).await;
            };
            clock.check()?;
            disk.revalidate().await?;
            clock.check()?;
            self.stats.reconnections = self.stats.reconnections.saturating_add(1);
        }
    }

    async fn group(
        &mut self,
        meta: &V1<'_>,
        clock: &Clock<'_>,
        addresses: Vec<SocketAddr>,
        disk: &mut Queue,
    ) -> io::Result<Outcome> {
        let (sender, mut events) = mpsc::channel(NETWORK_QUEUE);
        self.stats.addresses = addresses;
        self.stats.by_peer = vec![0; self.stats.addresses.len()];
        self.cursor = 0;
        self.last_block = Instant::now();
        self.last_error = None;
        self.changed = false;
        if let Some(monitor) = &self.network.monitor {
            monitor.group_started();
        }
        for i in 0..self.stats.addresses.len() {
            self.attach(self.stats.addresses[i], meta, &sender);
        }
        let result = self.transfer(clock, disk, &mut events, meta, &sender).await;
        drop(sender);
        drop(events);
        if matches!(result, Ok(Outcome::Complete)) {
            tokio::task::yield_now().await;
        }
        for peer in &self.peers {
            peer.task.abort();
        }
        let rotate = matches!(result, Ok(Outcome::Exhausted(..)));
        for (id, peer) in self.peers.drain(..).enumerate() {
            let _ = peer.task.await;
            if rotate {
                self.picker.disconnect(id);
            }
        }
        if let Some(monitor) = &self.network.monitor {
            monitor.peers(&[]);
        }
        if rotate {
            for (old, mask) in self.prior_sources.iter_mut().zip(&mut self.contributors) {
                *old |= std::mem::take(mask) != 0;
            }
            for source in self.isolated.values_mut() {
                *source = Isolation::default();
            }
        }
        result
    }

    async fn transfer(
        &mut self,
        clock: &Clock<'_>,
        disk: &mut Queue,
        events: &mut mpsc::Receiver<(usize, Event)>,
        meta: &V1<'_>,
        sender: &mpsc::Sender<(usize, Event)>,
    ) -> io::Result<Outcome> {
        let start = Instant::now();
        let mut published = start;
        // Scoped to this group. Errors, completion and reconnect all drop
        // the pending turn before tearing down its network workers.
        let mut turn = network::Turn::default();
        let mut timer_only = false;
        let request_ms = clock
            .options
            .request_timeout
            .as_millis()
            .clamp(1, u64::MAX as u128) as u64;
        let mut timer = time::interval(Duration::from_millis(10));
        timer.set_missed_tick_behavior(MissedTickBehavior::Skip);
        // Check a deadline after the events already queued at that instant.
        // New traffic from one peer must not hide a different peer's timeout.
        let mut expiry: Option<(u64, usize)> = None;
        while self.remaining > 0 {
            clock.check()?;
            if let Some((cutoff, 0)) = expiry {
                expiry = None;
                for id in self.picker.expired(cutoff) {
                    timer_only = false;
                    self.disconnect(
                        id,
                        io::Error::new(ErrorKind::TimedOut, "peer request timed out"),
                    );
                }
            }
            let periodic = published.elapsed() >= Duration::from_millis(500);
            if periodic {
                published = Instant::now();
            }
            let mut active = self.peers.iter().any(|p| !p.closed);
            let pending = disk.pending();
            self.stats.peak_disk_jobs = self.stats.peak_disk_jobs.max(pending);
            // Contributor masks use a unique bit per peer until every disk
            // operation settles. Rotate the whole batch on a prolonged stall
            // instead of recycling bits while an old reply can still arrive.
            let stalled = periodic
                && self.network.scope == network::Scope::Public
                && self.last_block.elapsed() >= Duration::from_secs(90)
                && self
                    .network
                    .monitor
                    .as_ref()
                    .is_some_and(|m| m.request_schedule().is_some() || m.can_request());
            // A whole batch can fail its handshakes before the next periodic
            // discovery tick. Publish those failures, then try unused slots
            // once. After any payload, keep the normal revalidation boundary.
            let refill = !active && pending == 0 && self.stats.by_peer.iter().all(|&n| n == 0);
            if !stalled
                && ((active && periodic) || refill)
                && self.peers.len() < super::MAX_PEERS
                && let Some(monitor) = self.network.monitor.clone()
            {
                if refill {
                    self.publish(false);
                }
                let slots = (super::MAX_PEERS - self.peers.len()).min(8);
                let candidates = match &self.deferred {
                    Some(d) if d.active() => {
                        let mut exclude = self.stats.addresses.clone();
                        exclude.extend_from_slice(&d.addresses);
                        monitor.additional_candidates(&exclude, slots)
                    }
                    _ => monitor.additional_candidates(&self.stats.addresses, slots),
                };
                clock.check()?;
                active |= self.discover(candidates, meta, sender) > 0;
            }
            self.publish(periodic);
            let mut replacements = Vec::new();
            if periodic
                && active
                && !stalled
                && pending == 0
                && !turn.waiting()
                && self.can_replace_group()
                && let Some(monitor) = &self.network.monitor
            {
                let mut exclude = self.stats.addresses.clone();
                if let Some(d) = self.deferred.as_ref().filter(|d| d.active()) {
                    exclude.extend_from_slice(&d.addresses);
                }
                super::extend_candidates(
                    &self.network,
                    &mut replacements,
                    monitor.replacement_candidates(&exclude, 8),
                    8,
                    &exclude,
                );
                clock.check()?;
            }
            if (!active || stalled || !replacements.is_empty()) && pending == 0 {
                let reason = self.last_error.take().unwrap_or_else(|| {
                    io::Error::new(ErrorKind::UnexpectedEof, "no peers left for missing pieces")
                });
                return Ok(Outcome::Exhausted(reason, replacements));
            }
            let can_read = active && pending < disk::CAPACITY;
            let elapsed = start.elapsed().as_millis() as u64;
            // Give other local handshakes a brief chance to publish their maps.
            if !can_read || (elapsed < 20 && self.peers.iter().any(|p| !p.closed && !p.unchoked)) {
                turn = network::Turn::default();
            } else if !timer_only
                || self
                    .network
                    .monitor
                    .as_ref()
                    .is_none_or(|m| turn.retry_on_tick(m.as_ref()))
            {
                self.assign(elapsed, request_ms, &mut turn);
            }

            // The global limit must not hide a stalled peer. Deduct only
            // time spent waiting for our own turn with no outstanding work.
            let waiting_since = (pending == 0 && self.discount_wait(&turn)).then(Instant::now);
            timer_only = false;
            tokio::select! {
                _ = turn.ready(), if turn.waiting() => {}
                report = disk.next(), if pending > 0 => self.completed(report?, disk)?,
                event = events.recv(), if can_read => {
                    let (id, event) = event.ok_or_else(|| io::Error::new(
                        ErrorKind::UnexpectedEof, "network workers stopped"))?;
                    if let Some((_, left)) = &mut expiry {
                        *left -= 1;
                    }
                    if !self.peers[id].closed {
                        match event{
                            Event::Connected=>{
                                self.peers[id].connected=true;
                                self.changed=true;
                                if let Some(m)=&self.network.monitor {
                                    m.peer_connected(self.stats.addresses[id]);
                                }
                            }
                            Event::Peers(list) if self.network.pex => {
                                let added = self.discover(list, meta, sender);
                                if added > 0 && let Some(monitor) = &self.network.monitor {
                                    monitor.pex_added(added);
                                }
                            }
                            other=>self.receive(id,other,disk)?,
                        }
                    }
                }
                _ = timer.tick() => {
                    timer_only = true;
                    if can_read && expiry.is_none() {
                        expiry = Some((start.elapsed().as_millis() as u64, events.len()));
                    }
                }
            }
            if let Some(before) = waiting_since
                && self.last_block <= before
            {
                let waited = before.elapsed();
                self.last_block += waited;
                if let Some(monitor) = &self.network.monitor {
                    monitor.request_waited(waited);
                }
            }
        }
        Ok(Outcome::Complete)
    }

    fn can_replace_group(&mut self) -> bool {
        // Never recycle contributor IDs in place. Wait for all handshakes
        // and initial availability reports, then require a quiet interval.
        self.peers.len() == super::MAX_PEERS
            && self.last_block.elapsed() >= Duration::from_secs(1)
            && self
                .peers
                .iter()
                .all(|p| p.closed || (p.connected && p.advertised))
            && !self.picker.has_requests()
            && !self.picker.has_unrequested_work()
            // Isolation masks temporarily choked sources in the picker.
            // Inspect their original maps before abandoning the group.
            && !self.isolated.keys().any(|&i| self.peers.iter().any(|p| !p.closed && p.have[i as usize]))
    }

    fn discount_wait(&self, turn: &network::Turn) -> bool {
        // A denied reservation leaves the cursor at the selected peer.
        // Allow a normal CHOKE. Repeatedly revoking granted requests with
        // no payload must not turn the next rate wait into endless credit.
        turn.waiting() && !self.picker.has_requests() && self.peers[self.cursor].refusals < 2
    }

    fn choke(&mut self, id: usize) {
        let peer = &mut self.peers[id];
        if self.picker.in_flight(id) != 0 {
            peer.refusals = peer.refusals.saturating_add(1);
        }
        peer.unchoked = false;
        self.picker.choke(id);
    }

    // One reservation per peer per pass. Both the total number of requests
    // and each connection's window are bounded.
    fn assign(&mut self, now: u64, timeout: u64, turn: &mut network::Turn) {
        let n = self.peers.len();
        let in_flight = (0..n).map(|id| self.picker.in_flight(id)).sum::<usize>();
        let mut budget = MAX_REQUESTS.saturating_sub(in_flight);
        // Give useful alternatives the next grant before retrying a peer
        // that repeatedly revoked requests. A handshake or UNCHOKE alone
        // does not qualify. The picker must actually find a usable block.
        let mut retry_refused = false;
        for _ in 0..=WINDOW {
            let before = budget;
            let mut skipped = false;
            for _ in 0..n {
                if budget == 0 {
                    *turn = network::Turn::default();
                    return;
                }
                let id = self.cursor;
                self.cursor = (id + 1) % n;
                let p = &self.peers[id];
                if p.closed || !p.unchoked {
                    continue;
                }
                if !retry_refused && p.refusals >= 2 {
                    skipped = true;
                    continue;
                }
                // Obtain a queue slot before choosing or charging a block.
                // A closed channel is drained through the normal peer events.
                let Ok(slot) = p.commands.try_reserve() else {
                    continue;
                };
                let Some(block) = self.picker.next(id, now, timeout) else {
                    continue;
                };
                if self
                    .network
                    .monitor
                    .as_ref()
                    .is_some_and(|m| !turn.reserve(m.as_ref(), block.len))
                {
                    // Keep our turn, but never leave an unsent flight to expire.
                    self.picker.withdraw(id, block);
                    self.cursor = id; // no request was issued for this peer
                    return;
                }
                slot.send(Command::Request(block));
                budget -= 1;
            }
            if budget == before {
                if !skipped {
                    break;
                }
                // One extra pass allows falling back without reducing
                // the window when there is no alternative.
                retry_refused = true;
            }
        }
        // Choked, no useful pieces, or every window full.
        *turn = network::Turn::default();
    }

    fn disconnect(&mut self, id: usize, reason: io::Error) {
        let peer = &mut self.peers[id];
        self.attempts_changed |= !peer.closed && !peer.connected;
        peer.closed = true;
        self.changed |= peer.connected;
        peer.connected = false;
        peer.task.abort();
        self.picker.disconnect(id);
        self.last_error = Some(reason);
        self.refresh_isolated();
    }

    // After a bad piece with multiple sources, retry it from one available
    // source at a time. Leave all unrelated ranks and requests intact.
    fn refresh_isolated(&mut self) {
        if self.isolated.is_empty() {
            return;
        }
        for (&index, source) in &mut self.isolated {
            let eligible = |p: &Peer| !p.closed && p.unchoked && p.have[index as usize];
            if source.selected.is_some_and(|id| eligible(&self.peers[id])) {
                continue;
            }
            let count = self.peers.len();
            source.selected = (source.next..count)
                .chain(0..source.next.min(count))
                .find(|&id| eligible(&self.peers[id]));
            if let Some(id) = source.selected {
                // Do not wrap until the next search. New peers may join.
                source.next = id + 1;
            }
        }
        for (id, peer) in self.peers.iter().enumerate().filter(|(_, p)| !p.closed) {
            let mut have = peer.have.clone();
            for (&index, source) in &self.isolated {
                have[index as usize] = source.selected == Some(id);
            }
            self.picker.update(id, &have);
        }
    }

    fn receive(&mut self, id: usize, event: Event, disk: &mut Queue) -> io::Result<()> {
        match event {
            Event::Connected | Event::Peers(_) => return Ok(()),
            Event::Closed(error) => {
                self.disconnect(id, error);
                return Ok(());
            }
            Event::Bitfield(map) => {
                self.peers[id].advertised = true;
                self.peers[id].have = map;
            }
            Event::Have(i) => {
                self.peers[id].advertised = true;
                if self.peers[id].have[i as usize] {
                    return Ok(());
                }
                self.peers[id].have[i as usize] = true;
            }
            Event::Choke => self.choke(id),
            Event::Unchoke => {
                self.peers[id].unchoked = true;
                self.picker.unchoke(id);
            }
            Event::Block(b, data) => {
                self.stats.network_bytes += u64::from(b.len);
                self.stats.by_peer[id] += u64::from(b.len);
                if let Some((ticket, cancel)) = self.picker.accept(id, b) {
                    if let Some(other) = cancel {
                        let _ = self.peers[other].commands.try_send(Command::Cancel(b));
                    }
                    self.peers[id].refusals = 0;
                    self.contributors[b.index as usize] |= 1u32 << id;
                    disk.write(ticket, data)?;
                    self.last_block = Instant::now();
                    if let Some(m) = &self.network.monitor {
                        m.downloaded(b);
                    }
                }
                return Ok(());
            }
        }
        if self.isolated.is_empty() {
            self.picker.update(id, &self.peers[id].have);
        } else {
            self.refresh_isolated();
        }
        Ok(())
    }

    fn completed(&mut self, report: Done, disk: &mut Queue) -> io::Result<()> {
        match report {
            Done::Revalidated => return Err(invalid("unexpected reconnect acknowledgement")),
            Done::Written(req) => {
                if let Some(check) = self.picker.piece_mut(req.block.index).written(req) {
                    disk.check(check)?;
                }
            }
            Done::Checked(check, valid) => {
                let index = check.index();
                let piece = self.picker.piece_mut(index);
                if !piece.checked(check, valid) {
                    return Err(invalid("unexpected piece check completion"));
                }
                let sources = std::mem::take(&mut self.contributors[index as usize]);
                let older = std::mem::take(&mut self.prior_sources[index as usize]);
                if !valid {
                    self.stats.hash_failures = self.stats.hash_failures.saturating_add(1);
                    if let Some(monitor) = &self.network.monitor {
                        monitor.hash_failed(index);
                    }
                    if !older && sources.count_ones() == 1 {
                        if let Some(monitor) = &self.network.monitor {
                            monitor
                                .corrupt(self.stats.addresses[sources.trailing_zeros() as usize]);
                        }
                        self.disconnect(
                            sources.trailing_zeros() as usize,
                            invalid("corrupt piece"),
                        );
                    } else {
                        // Keep a replacement selected after a mid-piece CHOKE.
                        // Resetting to the lowest ID can cycle forever.
                        self.isolated.entry(index).or_default();
                        self.refresh_isolated();
                    }
                } else {
                    self.remaining -= u64::from(piece.progress());
                    self.have[index as usize] = true;
                    self.isolated.remove(&index);
                    for p in &self.peers {
                        if !p.closed {
                            let _ = p.commands.try_send(Command::Have(index));
                        }
                    }
                }
            }
        }
        Ok(())
    }
}

#[cfg(test)]
#[path = "session/turn_tests.rs"]
mod turn_tests;
