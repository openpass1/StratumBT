//! The seed regenerates arbitrary byte ranges without competing with the
//! receiver for disk reads. Only the receiver needs space on the test volume.
use std::{
    fs::File,
    io::{self, ErrorKind, Read, Seek, Write},
};

use ring::digest::{SHA1_FOR_LEGACY_USE_ONLY, digest};
use shardis_engine::{
    metainfo::Info,
    storage::{FileIo, Layout},
};

use super::PIECE;

pub(super) struct Fixture {
    pub(super) info: Info,
    pub(super) layout: Layout,
    job: u32,
}

// Index the SplitMix64 output by job and absolute word offset. The lab's
// largest allowed file has fewer than 2^32 words. Reads need no prior state.
fn fill(job: u32, mut offset: u64, mut dst: &mut [u8]) {
    while !dst.is_empty() {
        let index = (u64::from(job) << 32) | (offset / 8);
        let mut x = (index + 1).wrapping_mul(0x9e37_79b9_7f4a_7c15);
        x = (x ^ (x >> 30)).wrapping_mul(0xbf58_476d_1ce4_e5b9);
        x = (x ^ (x >> 27)).wrapping_mul(0x94d0_49bb_1331_11eb);
        let bytes = (x ^ (x >> 31)).to_le_bytes();
        let start = (offset % 8) as usize;
        let n = dst.len().min(bytes.len() - start);
        dst[..n].copy_from_slice(&bytes[start..start + n]);
        dst = &mut dst[n..];
        offset += n as u64;
    }
}

impl Fixture {
    pub(super) fn prepare(job: usize, len: u64, file: &mut File) -> io::Result<Self> {
        let job = u32::try_from(job).map_err(|_| ErrorKind::InvalidInput)?;
        let count = len.div_ceil(PIECE as u64);
        if !(1..=65_536).contains(&count) || file.metadata()?.len() != 0 {
            return Err(ErrorKind::InvalidInput.into());
        }
        file.rewind()?;
        let mut raw = format!(
            "d6:lengthi{len}e4:name8:test.bin12:piece lengthi{PIECE}e6:pieces{}:",
            count * 20
        )
        .into_bytes();
        let mut buf = vec![0; PIECE];
        for offset in (0..len).step_by(PIECE) {
            let n = (len - offset).min(PIECE as u64) as usize;
            fill(job, offset, &mut buf[..n]);
            file.write_all(&buf[..n])?;
            raw.extend_from_slice(digest(&SHA1_FOR_LEGACY_USE_ONLY, &buf[..n]).as_ref());
        }
        file.sync_all()?;
        raw.push(b'e');
        let hash = digest(&SHA1_FOR_LEGACY_USE_ONLY, &raw);
        let info = Info::parse(hash.as_ref().try_into().unwrap(), &raw)?;
        let layout = Layout::new(&info, &[(0, len)], &[])?;
        Ok(Self { info, layout, job })
    }

    pub(super) fn compare(&self, file: &mut File) -> io::Result<()> {
        file.rewind()?;
        let mut expected = vec![0; PIECE];
        let mut actual = vec![0; PIECE];
        let len = self.info.length();
        for offset in (0..len).step_by(PIECE) {
            let n = (len - offset).min(PIECE as u64) as usize;
            fill(self.job, offset, &mut expected[..n]);
            file.read_exact(&mut actual[..n])?;
            if expected[..n] != actual[..n] {
                return Err(io::Error::new(ErrorKind::InvalidData, "payload mismatch"));
            }
        }
        if file.metadata()?.len() != len {
            return Err(io::Error::new(ErrorKind::InvalidData, "length mismatch"));
        }
        Ok(())
    }
}

impl FileIo for Fixture {
    fn read(&self, id: u32, offset: u64, buf: &mut [u8]) -> io::Result<()> {
        if id != 0 || offset > self.info.length() {
            return Err(ErrorKind::InvalidInput.into());
        }
        if buf.len() as u64 > self.info.length() - offset {
            return Err(ErrorKind::UnexpectedEof.into());
        }
        fill(self.job, offset, buf);
        Ok(())
    }

    fn write(&self, _: u32, _: u64, _: &[u8]) -> io::Result<()> {
        Err(ErrorKind::PermissionDenied.into())
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use std::io::SeekFrom;

    #[test]
    fn seed_matches_unaligned_reads_and_distinguishes_pieces_and_jobs() -> io::Result<()> {
        let mut file = tempfile::tempfile()?;
        let size = 2 * PIECE + super::super::TAIL;
        let seed = Fixture::prepare(0, size as u64, &mut file)?;
        let mut data = Vec::new();
        file.rewind()?;
        file.read_to_end(&mut data)?;
        let mut other = [0; 16];
        fill(1, 0, &mut other);
        assert_ne!(other, data[..16]);
        assert_ne!(data[..16], data[PIECE..PIECE + 16]);
        assert_ne!(data[..16], data[2 * PIECE..2 * PIECE + 16]);
        for offset in [0, 1, PIECE - 3, size - 16] {
            seed.read(0, offset as u64, &mut other)?;
            assert_eq!(other, data[offset..offset + 16]);
        }
        assert!(seed.read(1, 0, &mut other).is_err());
        assert!(seed.read(0, u64::MAX, &mut other).is_err());
        assert!(seed.read(0, size as u64 - 1, &mut other).is_err());
        assert!(seed.write(0, 0, &other).is_err());
        Ok(())
    }

    #[test]
    fn compare_rejects_damage_and_length_changes() -> io::Result<()> {
        let mut file = tempfile::tempfile()?;
        let len = (PIECE + super::super::TAIL) as u64;
        let seed = Fixture::prepare(2, len, &mut file)?;
        assert!(Fixture::prepare(3, len, &mut file).is_err());
        seed.compare(&mut file)?;
        file.set_len(len + 1)?;
        assert!(seed.compare(&mut file).is_err());
        file.set_len(len)?;
        let mut last = [0];
        seed.read(0, len - 1, &mut last)?;
        file.seek(SeekFrom::End(-1))?;
        file.write_all(&[last[0] ^ 1])?;
        assert!(seed.compare(&mut file).is_err());
        file.set_len(len - 1)?;
        assert!(seed.compare(&mut file).is_err());
        Ok(())
    }
}
