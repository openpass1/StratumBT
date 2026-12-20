//! A disk seed owns no handles. A successful check authorizes advertising
//! a piece, but each new copy must be verified before sending any block.

use std::{io, net::TcpStream, time::Duration};

use super::{Part, Storage, V1, invalid};

/// Metadata and availability from a completed disk transfer or offline check.
#[derive(Debug)]
pub struct DiskVerified<'a> {
    pub(super) meta: V1<'a>,
    pub(super) have: Vec<bool>,
    pub(super) layout: Vec<(u64, bool)>,
    pub(super) upload_timeout: Duration,
}

impl DiskVerified<'_> {
    /// Set the total time budget per incoming transfer (default 60 seconds).
    /// The shorter idle timeout still applies to every socket operation.
    pub fn with_upload_timeout(mut self, timeout: Duration) -> io::Result<Self> {
        if timeout.is_zero() || std::time::Instant::now().checked_add(timeout).is_none() {
            return Err(io::Error::new(
                io::ErrorKind::InvalidInput,
                "invalid upload timeout",
            ));
        }
        self.upload_timeout = timeout;
        Ok(self)
    }

    /// Availability at the last full check. The underlying files may change.
    pub fn has_piece(&self, index: u32) -> bool {
        self.have.get(index as usize).copied().unwrap_or(false)
    }

    /// Serve one loopback connection. The caller must reopen only authorized
    /// files, in original order, using dedicated scratch for skipped entries.
    /// Read-only handles suffice. A changed or missing piece aborts the upload.
    pub fn serve_one(
        &self,
        stream: TcpStream,
        open: impl FnMut() -> io::Result<Vec<Part>>,
    ) -> io::Result<u64> {
        self.serve_one_paced(stream, open, |_| Ok(()))
    }

    /// Reserve bandwidth per validated block. No handle is held during
    /// pacing or socket I/O. Consecutive requests for the same piece use
    /// its immutable checked copy even if the original changes meanwhile.
    pub fn serve_one_paced(
        &self,
        stream: TcpStream,
        mut open: impl FnMut() -> io::Result<Vec<Part>>,
        mut reserve: impl FnMut(u32) -> io::Result<()>,
    ) -> io::Result<u64> {
        let mut cached = None;
        let mut piece = Vec::new();
        self.meta
            .serve(stream, &self.have, self.upload_timeout, |peer, block| {
                if cached != Some(block.index) {
                    let parts = open()?;
                    if parts
                        .iter()
                        .map(|p| (p.len, p.selected))
                        .ne(self.layout.iter().copied())
                    {
                        return Err(invalid("seed file layout changed"));
                    }
                    piece.resize(self.meta.piece_len(block.index)? as usize, 0);
                    Storage::new(self.meta.length, parts)?
                        .read(self.meta.piece_offset(block.index), &mut piece)?;
                    if !self.meta.matches(block.index, &piece) {
                        return Err(invalid("seed piece checksum mismatch"));
                    }
                    cached = Some(block.index);
                }
                let begin = block.begin as usize;
                reserve(block.len)?;
                peer.send_block(block, &piece[begin..begin + block.len as usize])
            })
    }
}
