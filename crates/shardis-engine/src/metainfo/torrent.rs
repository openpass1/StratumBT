//! Parse the public tracker lists without re-encoding the info dictionary.
use std::{io, str};

use ring::digest::{SHA1_FOR_LEGACY_USE_ONLY, digest};
use url::Url;

use super::{Info, invalid};
use crate::bencode::{self, Value};

pub struct TorrentFile {
    pub info: Info,
    pub hash: [u8; 20],
    pub trackers: Vec<Url>,
}

impl TorrentFile {
    /// Validate the complete original bytes before trusting any tracker.
    /// Tracker addresses are checked against the selected scope at use time.
    pub fn parse(bytes: &[u8]) -> io::Result<Self> {
        let fields = bencode::parse(bytes)?;
        if !matches!(&fields, Value::Dict(_)) {
            return Err(invalid("expected torrent dictionary"));
        }
        let mut raw = &bytes[1..];
        let mut info_bytes = None;
        while raw.first() != Some(&b'e') {
            let (key, n) = bencode::prefix(raw)?;
            raw = &raw[n..];
            let (_, n) = bencode::prefix(raw)?;
            if key.bytes() == Some(b"info".as_slice()) {
                info_bytes = Some(&raw[..n]);
                break;
            }
            raw = &raw[n..];
        }
        let info_bytes = info_bytes.ok_or_else(|| invalid("missing torrent info"))?;
        let hash = digest(&SHA1_FOR_LEGACY_USE_ONLY, info_bytes)
            .as_ref()
            .try_into()
            .unwrap();
        let info = Info::parse(hash, info_bytes)?;
        let mut trackers = Vec::new();
        let add = |trackers: &mut Vec<Url>, value: &Value<'_>| {
            if trackers.len() >= 32 {
                return;
            }
            if let Some(raw) = value.bytes().filter(|s| s.len() <= 2048)
                && let Ok(raw) = str::from_utf8(raw)
                && let Ok(url) = Url::parse(raw)
                && matches!(url.scheme(), "http" | "https" | "udp")
                && !trackers.contains(&url)
            {
                trackers.push(url);
            }
        };
        if let Some(tiers) = fields.get(b"announce-list").and_then(Value::list) {
            for tier in tiers {
                if let Some(urls) = tier.list() {
                    for url in urls {
                        add(&mut trackers, url);
                    }
                }
            }
        }
        if trackers.is_empty()
            && let Some(url) = fields.get(b"announce")
        {
            add(&mut trackers, url);
        }
        Ok(Self {
            info,
            hash,
            trackers,
        })
    }

    /// Cache an authenticated BEP 9 response as a portable v1 torrent.
    /// Never serialize the magnet's display name, peer hints or web seeds.
    pub fn from_magnet(resolved: &crate::magnet::Resolved) -> io::Result<Vec<u8>> {
        if resolved.trackers.len() > 32 {
            return Err(invalid("too many trackers"));
        }
        let mut data = vec![b'd'];
        let put = |dst: &mut Vec<u8>, url: &Url| {
            let value = url.as_str();
            dst.extend(format!("{}:", value.len()).bytes());
            dst.extend_from_slice(value.as_bytes());
        };
        if let Some(first) = resolved.trackers.first() {
            data.extend_from_slice(b"8:announce");
            put(&mut data, first);
            data.extend_from_slice(b"13:announce-listl");
            for url in &resolved.trackers {
                data.push(b'l');
                put(&mut data, url);
                data.push(b'e');
            }
            data.push(b'e');
        }
        data.extend_from_slice(b"4:info");
        data.extend_from_slice(&resolved.raw_info);
        data.push(b'e');
        let verified = Self::parse(&data)?;
        if verified.hash != resolved.info.hash {
            return Err(invalid("magnet info hash changed"));
        }
        Ok(data)
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    #[test]
    fn hashes_original_bytes_and_rejects_ambiguous_info() {
        let raw = b"d4:name1:x6:lengthi1e12:piece lengthi16384e6:pieces20:12345678901234567890e";
        let hash: [u8; 20] = digest(&SHA1_FOR_LEGACY_USE_ONLY, raw)
            .as_ref()
            .try_into()
            .unwrap();
        let resolved = crate::magnet::Resolved {
            info: Info::parse(hash, raw).unwrap(),
            peers: Vec::new(),
            raw_info: raw.to_vec(),
            trackers: vec![Url::parse("https://tracker.example.com/a?token=x").unwrap()],
        };
        let saved = TorrentFile::from_magnet(&resolved).unwrap();
        let parsed = TorrentFile::parse(&saved).unwrap();
        assert_eq!(parsed.hash, hash);
        assert_eq!(parsed.trackers, resolved.trackers);
        // BEP 12: a stale single announce URL must never see this swarm.
        let mut stale = saved.clone();
        let host = stale.windows(7).position(|w| w == b"tracker").unwrap();
        stale[host..host + 7].copy_from_slice(b"retired");
        assert_eq!(
            TorrentFile::parse(&stale).unwrap().trackers,
            resolved.trackers
        );
        assert!(TorrentFile::parse(b"l4:infodee").is_err());
        assert!(
            TorrentFile::parse(&[b"d4:info".as_slice(), raw, b"4:info", raw, b"e"].concat())
                .is_err()
        );
    }
}
