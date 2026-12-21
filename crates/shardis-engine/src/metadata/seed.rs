use std::{
    io::{self, ErrorKind},
    net::TcpStream,
    time::{Duration, Instant},
};

use ring::rand::{SecureRandom, SystemRandom};

use super::{
    BLOCK, EXTENDED, LOCAL_ID, MAX_FRAME, MAX_MESSAGES, Peer, integer, invalid, parse, prefix,
    remote_id,
};
use crate::{metainfo::Info, network::Scope};

/// Serve authenticated v1 metadata on one accepted loopback connection.
/// A client may fetch a subset, request pieces out of order or retry them.
/// Close after the last distinct block, or when the client finishes first.
pub fn serve_one(
    stream: TcpStream,
    hash: [u8; 20],
    raw: &[u8],
    timeout: Duration,
) -> io::Result<()> {
    let deadline = Instant::now()
        .checked_add(timeout)
        .ok_or(ErrorKind::InvalidInput)?;
    let mut peer = Peer::new(Scope::Loopback, stream, deadline, None)?;
    Info::parse(hash, raw)?;
    let mut id = *b"-SH0001-000000000000";
    SystemRandom::new()
        .fill(&mut id[8..])
        .map_err(|_| io::Error::other("metadata peer ID generation failed"))?;
    peer.handshake(hash, id, Some(raw.len()))?;
    let mut remote = None;
    let mut buffer = vec![0; MAX_FRAME];
    let mut sent = vec![false; raw.len().div_ceil(BLOCK)];
    let mut requests = 0;
    for _ in 0..MAX_MESSAGES {
        let Some(frame) = peer.frame(&mut buffer)? else {
            return Ok(());
        };
        let body = match frame {
            [EXTENDED, 0, body @ ..] => {
                remote = Some(remote_id(&parse(body)?, remote)?);
                continue;
            }
            [EXTENDED, LOCAL_ID, body @ ..] => body,
            _ => continue,
        };
        let id = remote.ok_or_else(|| invalid("request before extension handshake"))?;
        let (header, used) = prefix(body)?;
        if integer(&header, b"msg_type")? != 0 {
            continue;
        }
        requests += 1;
        if used != body.len() || requests > 2 * sent.len() + 2 {
            return Err(invalid("malformed or excessive metadata requests"));
        }
        let piece = integer(&header, b"piece")?;
        if !(0..sent.len() as i64).contains(&piece) {
            peer.send(id, format!("d8:msg_typei2e5:piecei{piece}ee"))?;
            continue;
        }
        let start = piece as usize * BLOCK;
        let data = &raw[start..(start + BLOCK).min(raw.len())];
        let size = raw.len();
        let header = format!("d8:msg_typei1e5:piecei{piece}e10:total_sizei{size}ee");
        peer.send_data(id, &header, data)?;
        sent[piece as usize] = true;
        if sent.iter().all(|&done| done) {
            return Ok(());
        }
    }
    Err(invalid("too many messages during metadata exchange"))
}
