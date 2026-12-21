//! A and B can keep trading a bad piece by choking after its first block.
//! C stays unchoked. Accept any selection order that gives it a turn.
use super::{
    Duration, ErrorKind, Instant, LIMIT, NamedTempFile, Peer, Read, SIZE, UNCHOKE, Write,
    download_with_piece_size, io, mpsc, options, run, thread,
};
use shardis_engine::network::Monitor;
use std::sync::Arc;

const CHOKE: &[u8] = &[0, 0, 0, 1, 0];
const GOOD: &[u8] = &[3; SIZE];
const BAD: &[u8] = &[9; SIZE];
const VERIFIED: [u8; 9] = [0, 0, 0, 5, 4, 0, 0, 0, 0];

struct Mixed;

impl Monitor for Mixed {
    fn corrupt(&self, _: std::net::SocketAddr) {
        panic!("a mixed failure cannot identify the corrupt source");
    }
}

// Until piece 0 passes, each peer has one other outstanding request
// that only it can satisfy. Its reissue proves that the coordinator
// processed CHOKE and UNCHOKE before the other peer answers the tail.
fn prefix(peer: &mut Peer, id: usize) -> io::Result<()> {
    peer.block(0, if id == 0 { BAD } else { GOOD })?;
    peer.socket.write_all(CHOKE)?;
    peer.socket.write_all(UNCHOKE)?;
    peer.expect_range(6, id as u32 + 1, SIZE, SIZE)
}

// No other pieces can complete yet. Peek only for readiness and use
// blocking reads with a deadline for frames split over multiple packets.
fn next(peers: &mut [Peer]) -> io::Result<Option<(usize, usize)>> {
    let until = Instant::now() + LIMIT;
    while Instant::now() < until {
        for id in 0..peers.len() {
            let socket = &mut peers[id].socket;
            socket.set_nonblocking(true)?;
            let result = socket.peek(&mut [0]);
            socket.set_nonblocking(false)?;
            match result {
                Err(e) if e.kind() == ErrorKind::WouldBlock => continue,
                Err(e) => return Err(e),
                Ok(0) => return Err(ErrorKind::UnexpectedEof.into()),
                Ok(_) => (),
            }
            let mut header = [0; 9];
            socket.read_exact(&mut header)?;
            if header == VERIFIED {
                for (other, peer) in peers.iter_mut().enumerate() {
                    if id != other {
                        peer.socket.read_exact(&mut header)?;
                        assert_eq!(header, VERIFIED);
                    }
                }
                return Ok(None);
            }
            assert_eq!(header, [0, 0, 0, 13, 6, 0, 0, 0, 0]);
            let mut field = [0; 4];
            socket.read_exact(&mut field)?;
            let begin = u32::from_be_bytes(field);
            socket.read_exact(&mut field)?;
            assert_eq!(u32::from_be_bytes(field), SIZE as u32);
            return Ok(Some((id, begin as usize)));
        }
        thread::sleep(Duration::from_millis(1));
    }
    Err(ErrorKind::TimedOut.into())
}

fn exchange(mut peers: [Peer; 3]) -> io::Result<()> {
    let [a, b, c] = &mut peers;
    c.advertise(0x10)?;
    b.advertise(0x80)?;
    a.advertise(0x80)?;
    a.request(0, SIZE)?;
    a.expect_range(6, 0, SIZE, SIZE)?;
    a.block(0, BAD)?;
    a.socket.write_all(CHOKE)?;
    b.socket.write_all(UNCHOKE)?;
    b.expect_range(6, 0, SIZE, SIZE)?;
    b.block_at(0, SIZE, GOOD)?;

    // The first mixed failure selects B, the only unchoked source.
    b.expect_range(6, 0, 0, SIZE)?;
    b.expect_range(6, 0, SIZE, SIZE)?;
    b.socket.write_all(&[0, 0, 0, 5, 4, 0, 0, 0, 2])?;
    b.expect_range(6, 2, 0, SIZE)?;
    b.expect_range(6, 2, SIZE, SIZE)?;
    b.block(2, GOOD)?;
    a.socket.write_all(&[0, 0, 0, 5, 4, 0, 0, 0, 1])?;
    a.request(1, SIZE)?;
    a.expect_range(6, 1, SIZE, SIZE)?;
    a.block(1, GOOD)?;
    c.socket.write_all(&VERIFIED)?; // C now also has piece 0.
    c.request(3, 1)?;
    prefix(b, 1)?;

    // A corrupts either half it sends. B always sends good bytes. C
    // can repair a clean prefix or serve both blocks of another attempt.
    let mut requests = 0;
    while let Some((id, begin)) = next(&mut peers)? {
        requests += 1;
        assert!(
            requests <= 12,
            "two churning peers starved a ready third peer"
        );
        let p = &mut peers[id];
        if begin == 0 {
            p.expect_range(6, 0, SIZE, SIZE)?;
            if id == 2 {
                p.block(0, GOOD)?;
                p.block_at(0, SIZE, GOOD)?;
            } else {
                prefix(p, id)?;
            }
        } else {
            assert_eq!(begin, SIZE);
            p.block_at(0, SIZE, if id == 0 { BAD } else { GOOD })?;
        }
    }
    peers[0].block_at(1, SIZE, GOOD)?;
    peers[1].block_at(2, SIZE, GOOD)?;
    peers[2].block(3, &[3])?;
    for peer in &mut peers {
        peer.wait_closed()?;
    }
    Ok(())
}

#[test]
fn alternating_chokes_do_not_starve_a_third_source_after_mixed_corruption() -> io::Result<()> {
    let output = NamedTempFile::new()?;
    let data = vec![3; 6 * SIZE + 1];
    let mut config = options();
    config.network.monitor = Some(Arc::new(Mixed));
    let (send_b, recv_b) = mpsc::channel();
    let (send_c, recv_c) = mpsc::channel();
    let stats = run(
        vec![
            Box::new(move |a| {
                let b = recv_b.recv_timeout(LIMIT).unwrap();
                let c = recv_c.recv_timeout(LIMIT).unwrap();
                exchange([a, b, c])
            }),
            Box::new(move |b| {
                send_b.send(b).unwrap();
                Ok(())
            }),
            Box::new(move |c| {
                send_c.send(c).unwrap();
                Ok(())
            }),
        ],
        |addresses| download_with_piece_size(addresses, &data, &output, &config, 2 * SIZE),
    )?;
    assert!(stats.hash_failures > 0);
    assert!(stats.by_peer[2] > 1, "C only served its one-byte marker");
    Ok(())
}
