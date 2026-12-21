//! Per-torrent, deterministic v1 block selection. Connection IDs must be
//! unique while events from an old socket might still arrive. The driver
//! supplies monotonic milliseconds and owns sockets, files and backpressure.

use std::collections::{BTreeMap, BTreeSet, HashSet};

use crate::pieces::{Block, Piece, Request};

pub const WINDOW: usize = 8;
pub const ENDGAME_DELAY_MS: u64 = 250;
const ENDGAME_BLOCKS: usize = 8;

type Rank = (usize, u32); // number of sources, piece index

struct Flight {
    ticket: Request,
    sent: u64,
    deadline: u64,
    // At most one other connection shares this logical block reservation.
    other: Option<usize>,
}

impl Flight {
    fn ready_to_duplicate(&self, now: u64) -> bool {
        let delay = ENDGAME_DELAY_MS.min((self.deadline - self.sent).div_ceil(2));
        self.other.is_none() && now < self.deadline && now.saturating_sub(self.sent) >= delay
    }
}

#[derive(Default)]
struct Peer {
    have: Vec<bool>,
    unchoked: bool,
    flights: Vec<Flight>,
    // No earlier rank is useful to this peer until a rank is inserted.
    cursor: Rank,
}

impl Peer {
    fn next_rank(&mut self, ready: &BTreeSet<Rank>) -> Option<Rank> {
        if !self.unchoked || self.have.is_empty() {
            return None;
        }
        let rank = ready
            .range(self.cursor..)
            .copied()
            .find(|&(_, index)| self.have[index as usize]);
        self.cursor = rank.unwrap_or((usize::MAX, u32::MAX));
        rank
    }

    fn remove(&mut self, block: Block) -> Option<Flight> {
        let i = self.flights.iter().position(|f| f.ticket.block == block)?;
        Some(self.flights.swap_remove(i))
    }
}

pub struct Picker {
    pieces: Vec<Option<Piece>>,
    peers: BTreeMap<usize, Peer>,
    availability: Vec<usize>,
    ready: BTreeSet<Rank>,
    dirty: HashSet<u32>,
    rewind: bool,
    outstanding: usize, // distinct blocks, excluding duplicates and disk writes
    stopped: bool,
}

impl Picker {
    /// Preserve the original torrent indices, including unselected holes.
    /// Each selected piece is freshly made or has undergone a local check.
    pub fn new(pieces: Vec<Option<Piece>>) -> Self {
        for (i, piece) in pieces.iter().enumerate() {
            if let Some(piece) = piece {
                assert_eq!(piece.index() as usize, i, "misindexed piece plan");
            }
        }
        Self {
            availability: vec![0; pieces.len()],
            pieces,
            peers: BTreeMap::new(),
            ready: BTreeSet::new(),
            dirty: HashSet::new(),
            rewind: false,
            outstanding: 0,
            stopped: false,
        }
    }

    /// Access a selected piece by its original torrent index.
    pub fn piece(&self, index: u32) -> &Piece {
        self.pieces[index as usize]
            .as_ref()
            .expect("selected piece")
    }

    /// For disk completions only. Use Picker for all network events. The
    /// next scheduling pass reconciles only pieces touched by the driver.
    /// On a fatal disk error the driver must stop the entire picker.
    pub fn piece_mut(&mut self, index: u32) -> &mut Piece {
        if !self.stopped {
            self.dirty.insert(index);
        }
        self.pieces[index as usize]
            .as_mut()
            .expect("selected piece")
    }

    fn set_source(&mut self, index: usize, present: bool) {
        let Some(piece) = &self.pieces[index] else {
            return;
        };
        let count = &mut self.availability[index];
        self.ready.remove(&(*count, piece.index()));
        if present {
            *count += 1;
        } else {
            *count -= 1;
        }
        if *count > 0 && piece.can_request() {
            self.ready.insert((*count, piece.index()));
            self.rewind = true;
        }
    }

    /// Replace this peer's validated map. Choked peers count as sources,
    /// but can't receive requests. Replaying a map doesn't change rarity.
    pub fn update(&mut self, peer: usize, have: &[bool]) {
        if self.stopped {
            return;
        }
        assert_eq!(have.len(), self.pieces.len(), "invalid peer map");
        let mut p = self.peers.remove(&peer).unwrap_or_default();
        for f in p
            .flights
            .extract_if(.., |f| !have[f.ticket.block.index as usize])
        {
            self.release(f);
        }
        p.have.resize(have.len(), false);
        for (index, (&old, &new)) in p.have.iter().zip(have).enumerate() {
            if old != new {
                self.set_source(index, new);
            }
        }
        p.have.copy_from_slice(have);
        self.peers.insert(peer, p);
    }

    pub fn disconnect(&mut self, peer: usize) {
        let Some(p) = self.peers.remove(&peer) else {
            return;
        };
        for f in p.flights {
            self.release(f);
        }
        for (index, present) in p.have.into_iter().enumerate() {
            if present {
                self.set_source(index, false);
            }
        }
    }

    pub fn choke(&mut self, peer: usize) {
        let Some(p) = self.peers.get_mut(&peer) else {
            return;
        };
        p.unchoked = false;
        for f in std::mem::take(&mut p.flights) {
            self.release(f);
        }
    }

    pub fn unchoke(&mut self, peer: usize) {
        if !self.stopped {
            self.peers.entry(peer).or_default().unchoked = true;
        }
    }

    fn release(&mut self, flight: Flight) {
        if let Some(other) = flight.other {
            // The surviving copy retains its own original deadline.
            let p = self.peers.get_mut(&other).expect("endgame peer");
            let survivor = p.flights.iter_mut().find(|f| f.ticket == flight.ticket);
            survivor.expect("endgame flight").other = None;
        } else {
            self.outstanding -= 1;
            self.piece_mut(flight.ticket.block.index)
                .cancel(flight.ticket);
        }
    }

    fn refresh(&mut self) {
        for index in self.dirty.drain() {
            let count = self.availability[index as usize];
            let piece = self.pieces[index as usize]
                .as_ref()
                .expect("selected piece");
            if count > 0 && piece.can_request() {
                self.rewind |= self.ready.insert((count, index));
            } else {
                self.ready.remove(&(count, index));
            }
        }
        if self.rewind {
            for p in self.peers.values_mut() {
                p.cursor = (0, 0);
            }
            self.rewind = false;
        }
    }

    /// Reserve a block, rarest available piece first. The cursor saves
    /// rescanning large, disjoint maps between blocks of the same piece.
    pub fn next(&mut self, peer: usize, now_ms: u64, timeout_ms: u64) -> Option<Block> {
        self.refresh();
        let p = self.peers.get_mut(&peer)?;
        if !p.unchoked || p.have.is_empty() || p.flights.len() >= WINDOW {
            return None;
        }
        let deadline = now_ms.saturating_add(timeout_ms);
        let rank = p.next_rank(&self.ready);
        let (ticket, other) = if let Some(rank @ (_, index)) = rank {
            let piece = self.pieces[index as usize]
                .as_mut()
                .expect("selected piece");
            let ticket = piece.request(peer as u64, deadline).expect("ready piece");
            if !piece.can_request() {
                self.ready.remove(&rank);
            }
            self.outstanding += 1;
            (ticket, None)
        } else {
            if self.outstanding == 0 || self.outstanding > ENDGAME_BLOCKS {
                return None;
            }
            let (other, ticket) = self.duplicate(peer, now_ms)?;
            (ticket, Some(other))
        };
        self.peers.get_mut(&peer)?.flights.push(Flight {
            ticket,
            sent: now_ms,
            deadline,
            other,
        });
        Some(ticket.block)
    }

    /// Roll back the block just selected by next, before sending REQUEST
    /// or processing another event. No wire CANCEL is needed for this copy.
    pub(crate) fn withdraw(&mut self, peer: usize, block: Block) {
        let flight = self
            .peers
            .get_mut(&peer)
            .and_then(|p| p.remove(block))
            .expect("just selected a block for this peer");
        self.release(flight);
    }

    fn duplicate(&mut self, peer: usize, now: u64) -> Option<(usize, Request)> {
        let have = &self.peers[&peer].have;
        let (other, i, _) = self
            .peers
            .iter()
            .filter(|&(&id, _)| id != peer)
            .flat_map(|(&id, p)| p.flights.iter().enumerate().map(move |(i, f)| (id, i, f)))
            .filter(|(_, _, f)| have[f.ticket.block.index as usize] && f.ready_to_duplicate(now))
            .min_by_key(|(_, _, f)| f.sent)?;
        // A CHOKE does not change rarity. It does mean that a piece
        // available only from choked peers cannot use a fresh request.
        // Probe only after locating an old enough backup candidate, and
        // reuse the same per-peer cursors as normal scheduling.
        if !self.ready.is_empty()
            && self
                .peers
                .values_mut()
                .any(|p| p.next_rank(&self.ready).is_some())
        {
            return None;
        }
        let f = &mut self.peers.get_mut(&other)?.flights[i];
        f.other = Some(peer);
        Some((other, f.ticket))
    }

    /// Authorize exactly one disk write. If a second copy was pending,
    /// return the losing peer to which the caller should send CANCEL.
    /// BEP 3 identifies replies only by connection and range. A reissued
    /// identical request on the same socket still needs a full piece check.
    pub fn accept(&mut self, peer: usize, block: Block) -> Option<(Request, Option<usize>)> {
        let f = self.peers.get_mut(&peer)?.remove(block)?;
        if let Some(other) = f.other {
            self.peers
                .get_mut(&other)?
                .remove(block)
                .expect("endgame flight");
        }
        self.outstanding -= 1;
        let piece = self.pieces[block.index as usize].as_mut()?;
        let winner = piece.receive_from(f.ticket, block, peer as u64)?;
        Some((winner, f.other))
    }

    /// Include choked sources here. A temporary CHOKE should not cause a
    /// whole group to be torn down while its peers have needed pieces.
    pub(crate) fn has_unrequested_work(&mut self) -> bool {
        self.refresh();
        !self.ready.is_empty()
    }

    pub(crate) fn has_requests(&self) -> bool {
        self.outstanding > 0
    }

    pub fn in_flight(&self, peer: usize) -> usize {
        self.peers.get(&peer).map_or(0, |p| p.flights.len())
    }

    /// No implicit reassignment. Disconnect these peers before scheduling
    /// again so that late responses cannot consume the next attempt.
    pub fn expired(&self, now_ms: u64) -> Vec<usize> {
        self.peers
            .iter()
            .filter_map(|(&id, p)| p.flights.iter().any(|f| now_ms >= f.deadline).then_some(id))
            .collect()
    }

    /// Drop network work immediately. Disk operations must still drain.
    pub fn stop(&mut self) {
        self.stopped = true;
        self.peers.clear();
        self.ready.clear();
        self.dirty.clear();
        self.outstanding = 0;
        for piece in self.pieces.iter_mut().flatten() {
            piece.stop();
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::pieces::BLOCK_SIZE;

    fn connected(len: u32) -> Picker {
        let mut picker = Picker::new(vec![Some(Piece::new(1, 0, len, len).unwrap())]);
        for id in 0..2 {
            picker.update(id, &[true]);
            picker.unchoke(id);
        }
        picker
    }

    #[test]
    fn unsent_short_tail_can_be_selected_again_without_disturbing_its_neighbor() {
        let mut picker = connected(BLOCK_SIZE + 13);
        let head = picker.next(0, 0, 1000).unwrap();
        let tail = picker.next(0, 1, 10).unwrap();
        assert_eq!(tail.len, 13);
        picker.withdraw(0, tail);
        assert_eq!(picker.in_flight(0), 1);
        assert!(picker.expired(11).is_empty());
        assert!(picker.accept(0, tail).is_none());
        assert_eq!(picker.next(1, 12, 1000), Some(tail));
        let (first, cancel) = picker.accept(0, head).unwrap();
        assert!(cancel.is_none());
        assert!(picker.piece_mut(0).written(first).is_none());
        let (last, cancel) = picker.accept(1, tail).unwrap();
        assert!(cancel.is_none());
        assert!(picker.piece_mut(0).written(last).is_some());
        assert_eq!(picker.outstanding, 0);
    }

    #[test]
    fn unsent_endgame_copy_preserves_the_original_ticket_and_deadline() {
        let mut picker = connected(BLOCK_SIZE);
        let block = picker.next(0, 0, 1000).unwrap();
        assert_eq!(picker.next(1, ENDGAME_DELAY_MS, 10), Some(block));
        picker.withdraw(1, block);
        assert_eq!(picker.in_flight(1), 0);
        assert_eq!(picker.outstanding, 1);
        assert!(picker.accept(1, block).is_none());
        assert!(picker.expired(999).is_empty());
        assert_eq!(picker.expired(1000), [0]);
        let (ticket, cancel) = picker.accept(0, block).unwrap();
        assert!(cancel.is_none());
        assert!(picker.piece_mut(0).written(ticket).is_some());
        assert_eq!(picker.outstanding, 0);
    }
}
