//! One bounded, outbound BEP 3 connection per swarm peer.
//! Request ownership, per-block deadlines and retries live in the scheduler.

use std::{io, net::SocketAddr};

use tokio::{
    io::{AsyncReadExt, AsyncWriteExt},
    net::{TcpStream, tcp::ReadHalf, tcp::WriteHalf},
    sync::mpsc,
    task::JoinHandle,
    time::{Instant, timeout},
};

use super::{
    Block, V1,
    codec::{self, FRAME_CAPACITY, Geometry, IDLE},
    invalid,
};
use crate::{network::Scope, pex};

#[derive(Debug, Clone)]
pub(super) enum Command {
    Request(Block),
    Cancel(Block),
    Have(u32),
    /// Full snapshot of successfully handshaken peers, never raw hints.
    Peers(Vec<SocketAddr>),
}

#[derive(Debug)]
pub(super) enum Event {
    Connected,
    Peers(Vec<SocketAddr>),
    Bitfield(Vec<bool>),
    Have(u32),
    Choke,
    Unchoke,
    Block(Block, Vec<u8>),
    Closed(io::Error),
}

type Events = mpsc::Sender<(usize, Event)>;
type Exchange = (pex::Receiver, pex::Publisher);

pub(super) fn spawn(
    id: usize,
    addr: SocketAddr,
    meta: &V1<'_>,
    events: Events,
    scope: Scope,
    pex: bool,
    peer_id: Option<[u8; 20]>,
) -> (mpsc::Sender<Command>, JoinHandle<()>) {
    let geometry = Geometry::from(meta);
    let (sender, commands) = mpsc::channel(64);
    let task = tokio::spawn(async move {
        let result = tokio::select! {
            _ = events.closed() => return,
            result = async {
                let (socket, exchange) = timeout(IDLE, connect(addr, geometry, scope, pex, peer_id)).await??;
                if events.send((id, Event::Connected)).await.is_err() {
                    return Ok(());
                }
                session(id, socket, geometry, &events, commands, exchange, scope).await
            } => result,
        };
        if let Err(error) = result {
            let _ = events.send((id, Event::Closed(error))).await;
        }
    });
    (sender, task)
}

async fn connect(
    addr: SocketAddr,
    geometry: Geometry,
    scope: Scope,
    pex: bool,
    peer_id: Option<[u8; 20]>,
) -> io::Result<(TcpStream, Option<Exchange>)> {
    scope.check(addr)?;
    let mut socket = TcpStream::connect(addr).await?;
    let local = socket.local_addr()?;
    let remote_addr = socket.peer_addr()?;
    codec::endpoints(scope, local, remote_addr)?;
    if addr != remote_addr {
        return Err(invalid("unexpected TCP endpoint"));
    }
    socket.set_nodelay(true)?;
    let mut hello = geometry.handshake(peer_id)?;
    if pex {
        hello[25] = 0x10;
    }
    let mut remote = [0; 68];
    socket.write_all(&hello).await?;
    socket.read_exact(&mut remote).await?;
    codec::check_handshake(&hello, &remote)?;
    let exchange = if pex && remote[25] & 0x10 != 0 {
        socket
            .write_all(&codec::extension(0, pex::HANDSHAKE))
            .await?;
        Some(pex::channel(scope, local, remote_addr))
    } else {
        None
    };
    socket.write_all(codec::INTERESTED).await?;
    Ok((socket, exchange))
}

async fn session(
    id: usize,
    mut socket: TcpStream,
    geometry: Geometry,
    events: &Events,
    commands: mpsc::Receiver<Command>,
    exchange: Option<Exchange>,
    scope: Scope,
) -> io::Result<()> {
    let (receiver, publisher) = exchange.unzip();
    let (reader, writer) = socket.split();
    // Keep a single continuous reader. Selecting on each read_exact separately
    // would lose a partial prefix or payload when a command becomes ready.
    let incoming = receive(reader, geometry, id, events, receiver, scope);
    tokio::pin!(incoming);
    tokio::select! {
        result = &mut incoming => result,
        result = transmit(writer, geometry, commands, publisher) => {
            // A seed may close right after its last block. A subsequent HAVE
            // can fail before that block gets through the bounded event queue.
            // Preserve read order up to EOF before reporting the write error.
            if let Err(error) = &result && !matches!(
                error.kind(), io::ErrorKind::InvalidData | io::ErrorKind::TimedOut
            ) {
                let _ = timeout(IDLE, incoming).await;
            }
            result
        },
    }
}

async fn receive(
    mut reader: ReadHalf<'_>,
    geometry: Geometry,
    id: usize,
    events: &Events,
    mut pex: Option<pex::Receiver>,
    scope: Scope,
) -> io::Result<()> {
    let mut buffer = vec![0; FRAME_CAPACITY];
    let mut first = true;
    loop {
        // A rate-limited public connection may wait for a keepalive. Once a
        // frame starts, a single short deadline covers its remaining bytes.
        let mut prefix = [0; 4];
        let offset = if scope == Scope::Public {
            timeout(codec::PUBLIC_IDLE, reader.read_exact(&mut prefix[..1])).await??;
            1
        } else {
            0
        };
        let len = timeout(IDLE, async {
            reader.read_exact(&mut prefix[offset..]).await?;
            let len = u32::from_be_bytes(prefix) as usize;
            reader
                .read_exact(codec::frame_slice(&mut buffer, len)?)
                .await?;
            Ok::<_, io::Error>(len)
        })
        .await??;
        // An extended handshake may precede the initial bitfield. It must
        // not consume the optional first BEP 3 message slot.
        if let [20, data @ ..] = &buffer[..len]
            && let Some(receiver) = &mut pex
        {
            let peers = receiver.receive(data, Instant::now())?;
            if !peers.is_empty() && events.send((id, Event::Peers(peers))).await.is_err() {
                return Ok(());
            }
            continue;
        }
        let event = match geometry.decode(&mut first, &buffer[..len])? {
            codec::Event::Bitfield(bits) => Event::Bitfield(bits),
            codec::Event::Have(index) => Event::Have(index),
            codec::Event::Choke => Event::Choke,
            codec::Event::Unchoke => Event::Unchoke,
            codec::Event::Block(b, data) => Event::Block(b, data.to_vec()),
            // This outbound connection has never unchoked the remote peer.
            codec::Event::Request(_) => return Err(invalid("request from a choked peer")),
            _ => continue,
        };
        if events.send((id, event)).await.is_err() {
            return Ok(());
        }
    }
}

async fn transmit(
    mut writer: WriteHalf<'_>,
    geometry: Geometry,
    mut commands: mpsc::Receiver<Command>,
    mut pex: Option<pex::Publisher>,
) -> io::Result<()> {
    loop {
        let command = if let Some(publisher) = &mut pex {
            tokio::select! {
                command = commands.recv() => command,
                (id, body) = publisher.next() => {
                    timeout(IDLE, writer.write_all(&codec::extension(id, &body))).await??;
                    continue;
                }
            }
        } else {
            commands.recv().await
        };
        let Some(command) = command else {
            return Ok(());
        };
        let data = match command {
            Command::Request(b) => {
                geometry.validate_block(b)?;
                codec::request(b)
            }
            Command::Cancel(b) => {
                geometry.validate_block(b)?;
                codec::cancel(b)
            }
            Command::Have(index) => {
                geometry.validate_piece(index)?;
                codec::have(index)
            }
            Command::Peers(peers) => {
                if let Some(publisher) = &mut pex {
                    publisher.replace(peers);
                }
                continue;
            }
        };
        timeout(IDLE, writer.write_all(&data)).await??;
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use std::{io::ErrorKind, net::Ipv4Addr, time::Duration};
    use tokio::net::TcpListener;

    struct Pair {
        peer: TcpStream,
        commands: mpsc::Sender<Command>,
        events: mpsc::Receiver<(usize, Event)>,
        task: JoinHandle<()>,
    }

    impl Pair {
        async fn open() -> io::Result<Self> {
            let listener = TcpListener::bind((Ipv4Addr::LOCALHOST, 0)).await?;
            let hashes = [[1; 20], [2; 20]];
            let spec = V1::new([3; 20], 16386, 16384, &hashes)?;
            let (sender, mut events) = mpsc::channel(1);
            let (commands, task) = spawn(
                7,
                listener.local_addr()?,
                &spec,
                sender,
                Scope::Loopback,
                false,
                None,
            );
            let (mut peer, _) = listener.accept().await?;
            let mut hello = [0; 68];
            peer.read_exact(&mut hello).await?;
            assert_eq!(hello[28..48], [3; 20]);
            assert_eq!(hello[20..28], [0; 8]);
            hello[48..].fill(4);
            peer.write_all(&hello[..7]).await?;
            peer.write_all(&hello[7..]).await?;
            let mut interested = [0; 5];
            peer.read_exact(&mut interested).await?;
            assert_eq!(interested, [0, 0, 0, 1, 2]);
            assert!(matches!(events.recv().await, Some((7, Event::Connected))));
            Ok(Self {
                peer,
                commands,
                events,
                task,
            })
        }

        async fn event(&mut self) -> Event {
            let (id, value) = self.events.recv().await.expect("event before task exit");
            assert_eq!(id, 7);
            value
        }
    }

    #[tokio::test]
    async fn commands_do_not_discard_partial_prefix_or_payload() -> io::Result<()> {
        timeout(Duration::from_secs(5), async {
            let mut pair = Pair::open().await?;
            // Fragments of a keepalive, bitfield, unchoke and a late HAVE.
            pair.peer.write_all(&[0, 0, 0, 0, 0, 0, 0, 2, 5, 0x80, 0, 0, 0, 1, 1, 0, 0]).await?;
            assert!(matches!(pair.event().await, Event::Bitfield(b) if b == [true, false]));
            assert!(matches!(pair.event().await, Event::Unchoke));
            pair.commands.send(Command::Have(0)).await.unwrap();
            let mut have = [0; 9];
            pair.peer.read_exact(&mut have).await?;
            assert_eq!(have, [0, 0, 0, 5, 4, 0, 0, 0, 0]);
            pair.peer.write_all(&[0, 5, 4, 0, 0, 0, 1]).await?;
            assert!(matches!(pair.event().await, Event::Have(1)));
            let b = Block { index: 1, begin: 0, len: 2 };
            pair.commands.send(Command::Request(b)).await.unwrap();
            let mut request = [0; 17];
            pair.peer.read_exact(&mut request).await?;
            assert_eq!(request, [0,0,0,13,6,0,0,0,1,0,0,0,0,0,0,0,2]);
            pair.peer.write_all(&[0,0,0,11,7,0,0,0,1,0,0,0,0,42]).await?;
            tokio::task::yield_now().await;
            pair.commands.send(Command::Cancel(b)).await.unwrap();
            let mut cancel = [0; 17];
            pair.peer.read_exact(&mut cancel).await?;
            request[4] = 8;
            assert_eq!(cancel, request);
            pair.peer.write_all(&[24,0,0,0,1,0,0,0]).await?;
            assert!(matches!(pair.event().await, Event::Block(x, bytes) if b == x && bytes == [42,24]));
            assert!(matches!(pair.event().await, Event::Choke));
            pair.peer.shutdown().await?;
            assert!(matches!(pair.event().await, Event::Closed(e) if e.kind() == ErrorKind::UnexpectedEof));
            pair.task.await.unwrap();
            Ok(())
        }).await?
    }

    #[tokio::test]
    async fn invalid_frame_is_terminal_before_any_block_event() -> io::Result<()> {
        timeout(Duration::from_secs(5), async {
            for frame in [
                &u32::MAX.to_be_bytes()[..],
                &[0,0,0,2,5,0x81],
                &[0,0,0,5,4,0,0,0,2],
                &[0,0,0,11,7,0,0,0,1,0,0,0,1,42,24],
            ] {
                let mut pair = Pair::open().await?;
                pair.peer.write_all(frame).await?;
                assert!(matches!(pair.event().await, Event::Closed(e) if e.kind() == ErrorKind::InvalidData));
                pair.task.await.unwrap();
                assert!(pair.events.recv().await.is_none());
            }
            Ok(())
        }).await?
    }

    #[tokio::test]
    async fn event_backpressure_does_not_block_writer_or_shutdown() -> io::Result<()> {
        timeout(Duration::from_secs(5), async {
            let mut pair = Pair::open().await?;
            pair.peer.write_all(&[0, 0, 0, 1, 1, 0, 0, 0, 1, 0]).await?;
            while pair.events.is_empty() {
                tokio::task::yield_now().await;
            }
            pair.commands.send(Command::Have(1)).await.unwrap();
            let mut have = [0; 9];
            pair.peer.read_exact(&mut have).await?;
            assert_eq!(have, [0, 0, 0, 5, 4, 0, 0, 0, 1]);
            pair.events.close();
            pair.task.await.unwrap();
            assert!(pair.commands.is_closed());
            Ok(())
        })
        .await?
    }

    #[tokio::test]
    async fn failed_have_cannot_discard_the_last_incoming_block() -> io::Result<()> {
        timeout(Duration::from_secs(5), async {
            let listener = TcpListener::bind((Ipv4Addr::LOCALHOST, 0)).await?;
            let mut peer = TcpStream::connect(listener.local_addr()?).await?;
            let (mut local, _) = listener.accept().await?;
            // Force EPIPE even on platforms where the first write after a
            // remote FIN is successful. The inbound half remains readable.
            local.shutdown().await?;
            let hashes = [[1; 20], [2; 20]];
            let spec = V1::new([3; 20], 16386, 16384, &hashes)?;
            let geometry = Geometry::from(&spec);
            let (sender, mut events) = mpsc::channel(1);
            let (commands, receiver) = mpsc::channel(1);
            let task = tokio::spawn(async move {
                session(7, local, geometry, &sender, receiver, None, Scope::Loopback).await
            });
            peer.write_all(&[0, 0, 0, 1, 1]).await?;
            peer.write_all(&[0, 0, 0, 11, 7, 0, 0, 0, 1, 0, 0, 0, 0, 42, 24])
                .await?;
            peer.shutdown().await?;
            while events.is_empty() {
                tokio::task::yield_now().await;
            }
            commands.send(Command::Have(0)).await.unwrap();
            commands.closed().await;
            assert!(matches!(events.recv().await, Some((7, Event::Unchoke))));
            assert!(
                matches!(events.recv().await, Some((7, Event::Block(b, bytes)))
                if b.index == 1 && bytes == [42, 24])
            );
            assert!(task.await.unwrap().is_err());
            Ok(())
        })
        .await?
    }
}
