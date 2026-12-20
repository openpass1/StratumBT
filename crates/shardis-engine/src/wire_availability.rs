//! An append-only list of verified pieces for one download. Each incoming
//! peer owns its cursor and its advertised set. A slow socket never blocks
//! publication or another peer and needs no unbounded notification queue.

use std::{
    borrow::Cow,
    io::{self, Write},
    sync::Mutex,
};

use super::{Connection, MAX_PIECES, codec, invalid};

const BATCH: usize = 1024;

#[derive(Debug, Default)]
struct Published {
    indices: Vec<u32>,
    finished: bool,
}

#[derive(Debug, Default)]
pub(crate) struct PieceLog(Mutex<Published>);

impl PieceLog {
    // Called only by the verifier, once per successful false -> true change.
    pub(crate) fn push(&self, index: u32) {
        let mut published = self.0.lock().unwrap();
        assert!(!published.finished && published.indices.len() < MAX_PIECES);
        published.indices.push(index);
    }

    pub(crate) fn finish(&self) {
        self.0.lock().unwrap().finished = true;
    }
}

#[derive(Clone, Copy)]
pub(crate) enum Availability<'a> {
    Fixed(&'a [bool]),
    Live(&'a PieceLog),
}

pub(super) struct Advertised<'a> {
    pub(super) have: Cow<'a, [bool]>,
    log: Option<&'a PieceLog>,
    cursor: usize,
    messages: Vec<u8>,
}

impl<'a> Availability<'a> {
    pub(super) fn start(self, count: usize) -> io::Result<Advertised<'a>> {
        let (have, log) = match self {
            Self::Fixed(bits) => (Cow::Borrowed(bits), None),
            Self::Live(log) => (Cow::Owned(vec![false; count]), Some(log)),
        };
        let mut state = Advertised {
            have,
            log,
            cursor: 0,
            messages: Vec::new(),
        };
        // Take the initial bitfield and cursor under the same lock. Any
        // publication during the bitfield write will be a subsequent HAVE.
        state.collect(true)?;
        Ok(state)
    }
}

impl Advertised<'_> {
    pub(super) fn live(&self) -> bool {
        self.log.is_some()
    }

    fn collect(&mut self, initial: bool) -> io::Result<()> {
        let Some(log) = self.log else { return Ok(()) };
        let published = log.0.lock().unwrap();
        let pending = &published.indices[self.cursor..];
        // One bounded write per read attempt, even under constant publication.
        // Drain the tail on subsequent frames or idle ticks before retiring.
        let take = if initial {
            pending.len()
        } else {
            pending.len().min(BATCH)
        };
        for &index in &pending[..take] {
            let bit = self
                .have
                .to_mut()
                .get_mut(index as usize)
                .ok_or_else(|| invalid("invalid verified piece index"))?;
            if !*bit && !initial {
                codec::append_have(&mut self.messages, index);
            }
            *bit = true;
        }
        self.cursor += take;
        if published.finished && self.cursor == published.indices.len() {
            self.log = None;
        }
        Ok(())
    }

    pub(super) fn update(&mut self, peer: &mut Connection) -> io::Result<bool> {
        self.collect(false)?;
        if !self.messages.is_empty() {
            peer.write_all(&self.messages)?;
            self.messages.clear();
        }
        Ok(self.live())
    }
}

#[test]
fn lagging_peer_drains_the_tail_after_the_download_finishes() -> io::Result<()> {
    let log = PieceLog::default();
    let count = BATCH + 2;
    log.push(0);
    let mut early = Availability::Live(&log).start(count)?;
    for index in 1..count as u32 {
        log.push(index);
    }
    log.finish();
    let late = Availability::Live(&log).start(count)?;
    assert!(late.have.iter().all(|&b| b));
    assert!(!late.live() && late.messages.is_empty());

    early.collect(false)?;
    assert!(early.live() && !early.have[count - 1]);
    assert_eq!(early.messages.len(), BATCH * 9);
    assert_eq!(&early.messages[..9], codec::have(1));
    early.messages.clear();
    early.collect(false)?;
    assert_eq!(early.messages, codec::have((count - 1) as u32));
    assert!(!early.live());
    assert_eq!(early.have, late.have);
    Ok(())
}
