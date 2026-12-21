//! Ephemeral BEP 42 node identities, independent for IPv4 and IPv6.

use std::net::IpAddr;

use super::Id;

pub(super) struct Identity {
    pub id: Id,
    reports: Vec<(IpAddr, IpAddr)>,
    bound: bool,
}

impl Identity {
    pub fn new(id: Id, local: IpAddr) -> Self {
        // A wildcard bind says nothing about the public address behind NAT.
        let mut this = Self {
            id,
            reports: Vec::new(),
            bound: false,
        };
        if !local.is_unspecified() {
            this.bind(local);
        }
        this
    }

    /// Use the top-level 'ip' field only after two distinct source IPs
    /// agree. Never change identity again during this lookup.
    pub fn observe(&mut self, reporter: IpAddr, observed: IpAddr) {
        if self.bound
            || reporter.is_ipv6() != observed.is_ipv6()
            || self.reports.iter().any(|&(from, _)| from == reporter)
        {
            return;
        }
        if self.reports.iter().any(|&(_, ip)| ip == observed) {
            self.bind(observed);
        } else {
            self.reports.push((reporter, observed));
        }
    }

    fn bind(&mut self, ip: IpAddr) {
        let r = self.id[19] & 7;
        let crc = match ip {
            IpAddr::V4(ip) => {
                let masked = (u32::from(ip) & 0x030f_3fff) | (u32::from(r) << 29);
                crc32c(&masked.to_be_bytes())
            }
            IpAddr::V6(ip) => {
                let high = (u128::from(ip) >> 64) as u64;
                let masked = (high & 0x0103_070f_1f3f_7fff) | (u64::from(r) << 61);
                crc32c(&masked.to_be_bytes())
            }
        }
        .to_be_bytes();
        self.id[..2].copy_from_slice(&crc[..2]);
        self.id[2] = (crc[2] & 0xf8) | (self.id[2] & 7);
        self.bound = true;
    }
}

// Castagnoli CRC for the four or eight masked address bytes in BEP 42.
fn crc32c(bytes: &[u8]) -> u32 {
    let mut crc = !0u32;
    for &byte in bytes {
        crc ^= u32::from(byte);
        for _ in 0..8 {
            crc = if crc & 1 == 1 {
                (crc >> 1) ^ 0x82f6_3b78
            } else {
                crc >> 1
            };
        }
    }
    !crc
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn bep42_vectors_and_consensus() {
        for (ip, r, prefix) in [
            ([124, 31, 75, 21], 1, [0x5f, 0xbf, 0xb8]),
            ([21, 75, 31, 124], 86, [0x5a, 0x3c, 0xe8]),
            ([65, 23, 51, 170], 22, [0xa5, 0xd4, 0x30]),
        ] {
            let mut id = [0; 20];
            id[19] = r;
            let mut identity = Identity::new(id, [0; 4].into());
            for _ in 0..2 {
                identity.observe([192, 0, 2, 1].into(), ip.into());
            }
            assert_eq!(identity.id, id);
            identity.observe([192, 0, 2, 2].into(), ip.into());
            assert_eq!(&identity.id[..3], &prefix);
            assert_eq!(identity.id[19], r);
        }
    }
}
