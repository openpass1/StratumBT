//! Exercise the actual tracker transports, including a nonempty swarm
//! with no connected sockets. Both trackers and the payload are local.
use std::{fs, time::Duration};

use anyhow::Result;
use librqbit::{CreateTorrentOptions, Session, SessionOptions};
use shardis::{
    engine::Engine,
    metainfo::{Source, inspect},
    swarm::Totals,
};
use stratum_core::Queue;
use tokio::{
    io::{AsyncReadExt, AsyncWriteExt},
    net::{TcpListener, UdpSocket},
};

async fn http_tracker(listener: TcpListener) -> Result<()> {
    let (mut stream, _) = listener.accept().await?;
    let mut request = [0; 2048];
    let length = stream.read(&mut request).await?;
    assert!(request[..length].starts_with(b"GET /announce?"));
    let body = "d8:completei153e10:incompletei2e8:intervali600e5:peers0:e";
    stream
        .write_all(
            format!(
                "HTTP/1.1 200 OK\r\nContent-Length: {}\r\nConnection: close\r\n\r\n{body}",
                body.len()
            )
            .as_bytes(),
        )
        .await?;
    Ok(())
}

async fn udp_tracker(socket: UdpSocket) -> Result<()> {
    let mut request = [0; 2048];
    for action in 0..=1u32 {
        let (size, from) = socket.recv_from(&mut request).await?;
        assert!(size >= 16);
        assert_eq!(&request[8..12], &action.to_be_bytes());
        let mut reply = request[8..16].to_vec();
        if action == 0 {
            reply.extend(74u64.to_be_bytes());
        } else {
            // BEP 15 interval, leechers, seeders.
            for field in [600u32, 26, 7] {
                reply.extend(field.to_be_bytes());
            }
        }
        socket.send_to(&reply, from).await?;
    }
    Ok(())
}

#[tokio::test(flavor = "multi_thread", worker_threads = 3)]
async fn counts_arrive_on_http_and_udp_announces_without_peers() -> Result<()> {
    let http = TcpListener::bind("127.0.0.1:0").await?;
    let udp = UdpSocket::bind("127.0.0.1:0").await?;
    let root = tempfile::tempdir()?;
    let folder = root.path().join("download");
    fs::create_dir(&folder)?;
    let seed = root.path().join("local.dat");
    fs::write(&seed, b"local payload for tracker integration")?;
    let settings = || SessionOptions {
        dht: None,
        disable_local_service_discovery: true,
        ipv4_only: true,
        ..Default::default()
    };
    let source = Session::new_with_opts(
        root.path().to_owned(),
        SessionOptions {
            disable_trackers: true,
            ..settings()
        },
    )
    .await?;
    let (torrent, _) = source
        .create_and_serve_torrent(&seed, CreateTorrentOptions::default())
        .await?;
    let file = root.path().join("local.torrent");
    fs::write(&file, torrent.as_bytes()?)?;
    let client = Session::new_with_opts(
        folder.clone(),
        SessionOptions {
            trackers: [
                format!("http://{}/announce", http.local_addr()?).parse()?,
                format!("udp://{}/announce", udp.local_addr()?).parse()?,
            ]
            .into_iter()
            .collect(),
            ..settings()
        },
    )
    .await?;
    let preview = inspect(client.clone(), Source::File(file), vec![]).await?;
    let key = preview.meta.key.clone();
    let mut engine = Engine::new(
        Queue::open(root.path().join("queue.db"))?,
        client.clone(),
        root.path().join("profile/torrents"),
    );
    let plan = engine.plan(&preview, &folder, vec![0], false)?;
    engine.commit(&preview, plan).await?;
    let receive = async {
        loop {
            engine.tick().await?;
            if engine.totals(&key)
                == (Totals {
                    seeds: Some(153),
                    peers: Some(26),
                })
            {
                break;
            }
            tokio::time::sleep(Duration::from_millis(40)).await;
        }
        Ok::<(), anyhow::Error>(())
    };
    tokio::time::timeout(Duration::from_secs(15), async {
        tokio::try_join!(http_tracker(http), udp_tracker(udp), receive)
    })
    .await??;
    engine.remove(key.clone(), true).await?;
    assert_eq!(engine.totals(&key), Totals::default());
    client.stop().await;
    source.stop().await;
    Ok(())
}
