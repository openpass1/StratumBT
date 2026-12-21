//! One selected v1 piece. The caller owns sockets, buffers, clocks and disk
//! workers. A successful receive authorizes exactly one write. Its completion
//! must be reported even when the caller has requested a stop.

use thiserror::Error;

pub const BLOCK_SIZE: u32 = 16 * 1024;

#[derive(Clone, Copy, Debug, Eq, PartialEq)]
pub struct Block {
    pub index: u32,
    pub begin: u32,
    pub len: u32,
}

/// Retain this ticket with the peer request, then with the disk write.
/// A retry of the same range, even on the same connection, gets a new ticket.
#[derive(Clone, Copy, Debug, Eq, PartialEq)]
pub struct Request {
    pub block: Block,
    pub peer: u64,
    check: Check,
    attempt: u64,
}

/// Authorization to verify the whole piece. Only the matching completion
/// may publish progress or make the piece available for upload.
#[derive(Clone, Copy, Debug, Eq, PartialEq)]
pub struct Check {
    run: u64,
    index: u32,
    generation: u64,
}

impl Check {
    pub fn index(self) -> u32 {
        self.index
    }
}

#[derive(Clone, Copy, Debug, Eq, PartialEq)]
pub enum State {
    Needed,
    Downloading,
    Writing,
    Checking,
    Verified,
    Draining,
    Stopped,
    NeedsCheck,
}

#[derive(Clone, Copy, Debug, Eq, PartialEq)]
pub enum DiskFailure {
    Write,
    Read,
}

#[derive(Debug, Error, Eq, PartialEq)]
pub enum Error {
    #[error("a piece must contain at least one selected byte and at most its length")]
    InvalidSelection,
    #[error("disk work must drain before resuming")]
    NotStopped,
    #[error("a resumed piece needs a newer run ID")]
    StaleRun,
}

#[derive(Debug)]
enum Slot {
    Missing,
    Requested { ticket: Request, deadline: u64 },
    Writing(Request),
    Stored,
}

/// Grow the table on demand. A retry stack and a count of successful writes
/// keep reservation and completion amortized O(1), even for large pieces.
#[derive(Debug, Default)]
struct Blocks {
    slots: Vec<Slot>,
    retry: Vec<usize>,
    stored: usize,
}

#[derive(Debug)]
enum Phase {
    Collecting(Blocks),
    Checking,
    Verified,
    NeedsCheck,
}

#[derive(Debug)]
pub struct Piece {
    key: Check,
    attempt: u64,
    len: u32,
    selected: u32,
    phase: Phase,
    stopping: bool,
    failure: Option<DiskFailure>,
}

impl Piece {
    /// `run` identifies the transfer. Give each new transfer a fresh run ID.
    /// `len` is the actual piece length, including any skipped neighbours.
    /// `selected` is the size of its intersection with the selected files.
    /// Omit entirely unselected pieces from the download plan.
    pub fn new(run: u64, index: u32, len: u32, selected: u32) -> Result<Self, Error> {
        if selected == 0 || selected > len {
            return Err(Error::InvalidSelection);
        }
        Ok(Self {
            key: Check {
                run,
                index,
                generation: 0,
            },
            attempt: 0,
            len,
            selected,
            phase: Phase::Collecting(Blocks::default()),
            stopping: false,
            failure: None,
        })
    }

    pub fn state(&self) -> State {
        if self.stopping {
            return if self.busy() {
                State::Draining
            } else {
                State::Stopped
            };
        }
        match &self.phase {
            Phase::Checking => State::Checking,
            Phase::NeedsCheck => State::NeedsCheck,
            Phase::Verified => State::Verified,
            Phase::Collecting(blocks) => {
                if blocks.slots.len() == blocks.retry.len() {
                    State::Needed
                } else if blocks.slots.len() == self.len.div_ceil(BLOCK_SIZE) as usize
                    && blocks
                        .slots
                        .iter()
                        .all(|s| matches!(s, Slot::Writing(_) | Slot::Stored))
                {
                    State::Writing
                } else {
                    State::Downloading
                }
            }
        }
    }

    fn busy(&self) -> bool {
        match &self.phase {
            Phase::Checking => true,
            Phase::Collecting(blocks) => blocks.slots.iter().any(|s| matches!(s, Slot::Writing(_))),
            _ => false,
        }
    }

    pub fn failure(&self) -> Option<DiskFailure> {
        self.failure
    }

    pub fn verified(&self) -> bool {
        !self.stopping && matches!(self.phase, Phase::Verified)
    }

    /// Absolute useful bytes, independent of wire traffic and retried blocks.
    pub fn progress(&self) -> u32 {
        if self.verified() { self.selected } else { 0 }
    }

    pub(crate) fn index(&self) -> u32 {
        self.key.index
    }

    /// Constant-time eligibility check for the swarm's rarity index.
    pub(crate) fn can_request(&self) -> bool {
        !self.stopping
            && matches!(&self.phase, Phase::Collecting(blocks)
                if !blocks.retry.is_empty()
                    || blocks.slots.len() < self.len.div_ceil(BLOCK_SIZE) as usize)
    }

    /// Times are absolute ticks on the same monotonic clock as `expire`.
    pub fn request(&mut self, peer: u64, deadline: u64) -> Option<Request> {
        let Phase::Collecting(blocks) = &mut self.phase else {
            return None;
        };
        if self.stopping {
            return None;
        }
        let slot = blocks.retry.pop().unwrap_or(blocks.slots.len());
        if slot >= self.len.div_ceil(BLOCK_SIZE) as usize {
            return None;
        }
        let begin = slot as u32 * BLOCK_SIZE;
        self.attempt += 1;
        let ticket = Request {
            block: Block {
                index: self.key.index,
                begin,
                len: BLOCK_SIZE.min(self.len - begin),
            },
            peer,
            check: self.key,
            attempt: self.attempt,
        };
        if slot == blocks.slots.len() {
            blocks.slots.push(Slot::Missing);
        }
        blocks.slots[slot] = Slot::Requested { ticket, deadline };
        Some(ticket)
    }

    fn release(&mut self, cancel: impl Fn(Request, u64) -> bool) -> usize {
        let mut count = 0;
        if let Phase::Collecting(blocks) = &mut self.phase {
            for (index, slot) in blocks.slots.iter_mut().enumerate().rev() {
                if let Slot::Requested { ticket, deadline } = slot
                    && cancel(*ticket, *deadline)
                {
                    *slot = Slot::Missing;
                    blocks.retry.push(index);
                    count += 1;
                }
            }
        }
        count
    }

    /// Neither a disconnect nor a timeout may revoke an authorized write.
    pub fn disconnect(&mut self, peer: u64) -> usize {
        self.release(|ticket, _| ticket.peer == peer)
    }

    pub fn expire(&mut self, now: u64) -> usize {
        self.release(|_, deadline| now >= deadline)
    }

    /// The picker relinquishes a reservation when its *last* source leaves.
    pub(crate) fn cancel(&mut self, request: Request) {
        let Phase::Collecting(blocks) = &mut self.phase else {
            return;
        };
        let index = (request.block.begin / BLOCK_SIZE) as usize;
        if let Some(slot) = blocks.slots.get_mut(index)
            && matches!(slot, Slot::Requested { ticket, .. } if *ticket == request)
        {
            *slot = Slot::Missing;
            blocks.retry.push(index);
        }
    }

    /// Compare the actual wire header and payload size to a live reservation.
    /// A rejected block must be discarded without scheduling any disk work.
    pub fn receive(&mut self, request: Request, block: Block) -> bool {
        self.receive_from(request, block, request.peer).is_some()
    }

    /// In endgame two peers can race on the same live ticket. Only the
    /// picker can authorize a replacement source for that reservation.
    pub(crate) fn receive_from(
        &mut self,
        request: Request,
        block: Block,
        source: u64,
    ) -> Option<Request> {
        let Phase::Collecting(blocks) = &mut self.phase else {
            return None;
        };
        let slot = blocks.slots.get_mut((block.begin / BLOCK_SIZE) as usize)?;
        if block != request.block
            || !matches!(slot, Slot::Requested { ticket, .. } if *ticket == request)
        {
            return None;
        }
        let winner = Request {
            peer: source,
            ..request
        };
        *slot = Slot::Writing(winner);
        Some(winner)
    }

    fn finish_write(&mut self, request: Request, success: bool) -> bool {
        let Phase::Collecting(blocks) = &mut self.phase else {
            return false;
        };
        let Some(slot) = blocks
            .slots
            .get_mut((request.block.begin / BLOCK_SIZE) as usize)
        else {
            return false;
        };
        if !matches!(slot, Slot::Writing(ticket) if *ticket == request) {
            return false;
        }
        if success {
            *slot = Slot::Stored;
            blocks.stored += 1;
        } else {
            *slot = Slot::Missing;
        }
        true
    }

    /// Issue exactly one check after all writes have completed. A stopped
    /// piece gets its own fresh local check when it resumes.
    #[must_use]
    pub fn written(&mut self, request: Request) -> Option<Check> {
        if self.finish_write(request, true)
            && !self.stopping
            && let Phase::Collecting(blocks) = &self.phase
            && blocks.stored == self.len.div_ceil(BLOCK_SIZE) as usize
        {
            self.phase = Phase::Checking;
            return Some(self.key);
        }
        None
    }

    /// Disk failures stop the run. The caller keeps the underlying I/O error
    /// for the user and waits for any other authorized writes to complete.
    pub fn write_failed(&mut self, request: Request) -> bool {
        if !self.finish_write(request, false) {
            return false;
        }
        self.failure = Some(DiskFailure::Write);
        self.stop();
        true
    }

    /// Start a full check of existing bytes before downloading or after a
    /// restart. Never race a verification with outstanding requests or writes.
    #[must_use]
    pub fn recheck(&mut self) -> Option<Check> {
        if self.stopping
            || self.busy()
            || matches!(&self.phase, Phase::Collecting(blocks)
                if blocks.slots.iter().any(|s| matches!(s, Slot::Requested { .. })))
        {
            return None;
        }
        self.key.generation += 1;
        self.phase = Phase::Checking;
        Some(self.key)
    }

    /// Returns true if the check was pending, regardless of its verdict.
    /// Only `verified()` permits announcing or serving this piece.
    pub fn checked(&mut self, check: Check, matches: bool) -> bool {
        if check != self.key || !matches!(self.phase, Phase::Checking) {
            return false;
        }
        self.phase = if self.stopping {
            Phase::NeedsCheck
        } else if matches {
            Phase::Verified
        } else {
            self.key.generation += 1;
            Phase::Collecting(Blocks::default())
        };
        true
    }

    pub fn check_failed(&mut self, check: Check) -> bool {
        if check != self.key || !matches!(self.phase, Phase::Checking) {
            return false;
        }
        self.failure = Some(DiskFailure::Read);
        self.stop();
        self.checked(check, false)
    }

    /// Cancel reservations, then keep every outstanding disk ticket alive.
    /// The owner may close files and acknowledge a stop only after all
    /// pieces reach `Stopped` and the executors have released their handles.
    pub fn stop(&mut self) {
        if self.stopping {
            return;
        }
        self.stopping = true;
        self.release(|_, _| true);
    }

    /// Reopen only under a distinct, increasing run ID. Even a previously
    /// verified piece may have changed on disk while stopped.
    pub fn resume(&mut self, run: u64) -> Result<(), Error> {
        if self.state() != State::Stopped {
            return Err(Error::NotStopped);
        }
        if run <= self.key.run {
            return Err(Error::StaleRun);
        }
        self.key.run = run;
        self.key.generation = 0;
        self.attempt = 0;
        self.stopping = false;
        self.failure = None;
        self.phase = Phase::NeedsCheck;
        Ok(())
    }
}
