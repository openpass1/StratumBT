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

struct Peer {
    commands: mpsc::Sender<Command>,
    task: JoinHandle<()>,
    have: Vec<bool>,
    unchoked: bool,
    closed: bool,
    connected: bool,
}

pub(super) struct Session<'a> {
    picker: Picker,
    peers: Vec<Peer>,
    have: &'a mut [bool],
    stats: &'a mut SwarmStats,
    remaining: u64,
    // At most 32 distinct connections per run. A failed hash implicates no
    // individual contributor if more than one supplied blocks of the piece.
    contributors: Vec<u32>,
    isolated: BTreeMap<u32, Option<usize>>,
    cursor: usize,
    last_error: Option<io::Error>,
    network: Network,
    changed: bool,
    last_block: Instant,
}

impl<'a> Session<'a> {
    pub fn new(picker: Picker, have: &'a mut [bool], stats: &'a mut SwarmStats) -> Self {
        Self {
            picker,
            peers: Vec::new(),
            contributors: vec![0; have.len()],
            remaining: stats.selected_bytes - stats.reused_bytes,
            have,
            stats,
            isolated: BTreeMap::new(),
            cursor: 0,
            last_error: None,
            network: Network::default(),
            changed: false,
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
            unchoked: false,
            closed: false,
            connected: false,
        });
    }

    fn discover(
        &mut self,
        list: Vec<SocketAddr>,
        meta: &V1<'_>,
        sender: &mpsc::Sender<(usize, Event)>,
    ) {
        for addr in list.into_iter().take(8) {
            if self.peers.len() >= super::MAX_PEERS {
                break;
            }
            if self.network.scope.allows(addr)
                && self
                    .network
                    .monitor
                    .as_ref()
                    .is_none_or(|m| m.allows_candidate(addr))
                && !self.stats.addresses.iter().any(|old| {
                    *old == addr
                        || (self.network.scope == network::Scope::Public && old.ip() == addr.ip())
                })
            {
                self.stats.addresses.push(addr);
                self.stats.by_peer.push(0);
                self.attach(addr, meta, sender);
            }
        }
    }

    fn publish(&mut self, periodic: bool) {
        if !self.changed && !periodic {
            return;
        }
        if self.network.pex {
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
        if let Some(monitor) = &self.network.monitor {
            let report: Vec<_> = self
                .peers
                .iter()
                .enumerate()
                .map(|(id, p)| network::Peer {
                    address: self.stats.addresses[id],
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
        let (sender, mut events) = mpsc::channel(NETWORK_QUEUE);
        self.network = clock.options.network.clone();
        self.stats.addresses = addresses.to_vec();
        for &addr in addresses {
            self.attach(addr, meta, &sender);
        }
        let result = self
            .transfer(clock, &mut disk, &mut events, meta, &sender)
            .await;
        drop(sender);
        // Don't release the file owner until every socket task is gone.
        self.picker.stop();
        if result.is_ok() {
            tokio::task::yield_now().await;
        }
        for peer in self.peers.drain(..) {
            peer.task.abort();
            let _ = peer.task.await;
        }
        if let Some(monitor) = &self.network.monitor {
            monitor.peers(&[]);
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
    ) -> io::Result<()> {
        let start = Instant::now();
        let mut published = start;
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
                    self.disconnect(
                        id,
                        io::Error::new(ErrorKind::TimedOut, "peer request timed out"),
                    );
                }
            }
            let periodic = published.elapsed() >= Duration::from_millis(500);
            if periodic {
                published = Instant::now();
                if self.peers.len() < super::MAX_PEERS
                    && let Some(monitor) = &self.network.monitor
                {
                    self.discover(monitor.candidates(), meta, sender);
                }
            }
            self.publish(periodic);
            let active = self.peers.iter().any(|p| !p.closed);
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
                    .is_some_and(|m| m.can_request());
            if (!active || stalled) && pending == 0 {
                if let Some(monitor) = &self.network.monitor {
                    monitor.exhausted();
                }
                return Err(self.last_error.take().unwrap_or_else(|| {
                    io::Error::new(ErrorKind::UnexpectedEof, "no peers left for missing pieces")
                }));
            }
            let can_read = active && pending < disk::CAPACITY;
            if can_read {
                let elapsed = start.elapsed().as_millis() as u64;
                // Give other local handshakes a brief chance to publish their
                // maps without waiting indefinitely for a silent endpoint.
                if elapsed >= 20 || self.peers.iter().all(|p| p.closed || p.unchoked) {
                    self.assign(elapsed, request_ms);
                }
            }
            tokio::select! {
                report = disk.next(), if pending > 0 => self.completed(report?, disk)?,
                event = events.recv(), if can_read => {
                    let (id, event) = event.ok_or_else(|| io::Error::new(
                        ErrorKind::UnexpectedEof, "network workers stopped"))?;
                    if let Some((_, left)) = &mut expiry {
                        *left -= 1;
                    }
                    if !self.peers[id].closed {
                        match event{
                            Event::Connected=>{self.peers[id].connected=true;self.changed=true;}
                            Event::Peers(list) if self.network.pex=>{
                                self.discover(list,meta,sender);
                            }
                            other=>self.receive(id,other,disk)?,
                        }
                    }
                }
                _ = timer.tick() => {
                    if can_read && expiry.is_none() {
                        expiry = Some((start.elapsed().as_millis() as u64, events.len()));
                    }
                }
            }
        }
        Ok(())
    }

    // One reservation per peer per pass. Both the total number of requests
    // and each connection's window are bounded.
    fn assign(&mut self, now: u64, timeout: u64) {
        let n = self.peers.len();
        let in_flight = (0..n).map(|id| self.picker.in_flight(id)).sum::<usize>();
        let mut budget = MAX_REQUESTS.saturating_sub(in_flight);
        for _ in 0..WINDOW {
            let before = budget;
            for _ in 0..n {
                if budget == 0
                    || self
                        .network
                        .monitor
                        .as_ref()
                        .is_some_and(|m| !m.can_request())
                {
                    return;
                }
                let id = self.cursor;
                self.cursor = (id + 1) % n;
                let p = &self.peers[id];
                if p.closed || !p.unchoked || p.commands.is_closed() || p.commands.capacity() == 0 {
                    continue;
                }
                if let Some(block) = self.picker.next(id, now, timeout) {
                    if p.commands.try_send(Command::Request(block)).is_err() {
                        self.disconnect(
                            id,
                            io::Error::new(ErrorKind::BrokenPipe, "request channel closed"),
                        );
                    } else {
                        if let Some(m) = &self.network.monitor {
                            m.requested(block.len);
                        }
                        budget -= 1;
                    }
                }
            }
            if budget == before {
                return;
            }
        }
    }

    fn disconnect(&mut self, id: usize, reason: io::Error) {
        let peer = &mut self.peers[id];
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
            if !source.is_some_and(|id| eligible(&self.peers[id])) {
                *source = self.peers.iter().position(eligible);
            }
        }
        for (id, peer) in self.peers.iter().enumerate().filter(|(_, p)| !p.closed) {
            let mut have = peer.have.clone();
            for (&index, &source) in &self.isolated {
                have[index as usize] = source == Some(id);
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
            Event::Bitfield(map) => self.peers[id].have = map,
            Event::Have(i) => {
                if self.peers[id].have[i as usize] {
                    return Ok(());
                }
                self.peers[id].have[i as usize] = true;
            }
            Event::Choke => {
                self.peers[id].unchoked = false;
                self.picker.choke(id);
            }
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
                if !valid {
                    self.stats.hash_failures += 1;
                    if sources.count_ones() == 1 {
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
                        self.isolated.entry(index).or_insert(None);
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
