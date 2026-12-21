use std::{
    io::{self, ErrorKind},
    net::{Ipv4Addr, TcpListener},
    thread,
    time::{Duration, Instant},
};

use data_encoding::{BASE32_NOPAD, HEXLOWER};
use ring::digest::{SHA1_FOR_LEGACY_USE_ONLY, digest};
use shardis_engine::{magnet::Magnet, metadata, network::Scope};

fn reference() -> (&'static [u8], [u8; 20], String) {
    let raw = b"d6:lengthi1e4:name8:test.bin12:piece lengthi16384e6:pieces20:12345678901234567890e";
    let hash: [u8; 20] = digest(&SHA1_FOR_LEGACY_USE_ONLY, raw)
        .as_ref()
        .try_into()
        .unwrap();
    (
        raw,
        hash,
        format!("magnet:?xt=urn:btih:{}", HEXLOWER.encode(&hash)),
    )
}

#[test]
fn accepts_both_btih_encodings_and_never_formats_tokens() -> io::Result<()> {
    let (_, hash, uri) = reference();
    let base32 = BASE32_NOPAD.encode(&hash).to_ascii_lowercase();
    for input in [
        uri.to_uppercase(),
        format!("magnet:?xt=urn%3Abtih%3A{base32}"),
        format!("{uri}&xt=urn:btih:{base32}"),
    ] {
        let link = Magnet::parse(&format!(
            "{input}&tr=http%3A%2F%2F127.0.0.1%2Fannounce%3Ftoken%3Dsecret"
        ))?;
        assert_eq!(link.info_hash(), hash);
        assert!(!format!("{link:?}").contains("secret"));
    }
    let link = Magnet::parse(&uri)?;
    assert_eq!(
        link.resolve(1, Duration::from_secs(3)).unwrap_err().kind(),
        ErrorKind::NotFound
    );
    Ok(())
}

#[test]
fn public_magnets_validate_hints_without_dns_or_early_dht() -> io::Result<()> {
    let (_, hash, uri) = reference();
    for suffix in [
        "&tr=https://tracker.example.org/announce?token=secret",
        "&tr=udp://tracker.example.org:80/announce",
        "&x.pe=peer.example.org:6881",
        "&x.pe=1.1.1.1:6881",
        "&x.pe=[2606:4700:4700::1111]:6881",
    ] {
        let input = format!("{uri}{suffix}");
        let magnet = Magnet::parse_in(Scope::Public, &input)?;
        assert_eq!(magnet.info_hash(), hash);
        assert!(!format!("{magnet:?}").contains("secret"));
        assert!(Magnet::parse(&input).is_err());
    }
    for suffix in [
        "&tr=http://127.0.0.1/secret",
        "&tr=udp://[::1]:80/secret",
        "&tr=https://tracker.local/secret",
        "&x.pe=192.168.10.1:6881",
        "&x.pe=[::ffff:127.0.0.1]:6881",
        "&x.pe=peer.example.org:+80",
        "&x.pe=peer.example.org:0",
        "&x.pe=[peer.example.org]:80",
        "&x.pe=secret@peer.example.org:80",
        "&x.pe=peer.example.org:80%2Fsecret",
    ] {
        let err = Magnet::parse_in(Scope::Public, &format!("{uri}{suffix}")).unwrap_err();
        assert!(!format!("{err:?}").contains("secret"));
    }
    let missing = Magnet::parse_in(Scope::Public, &uri)?
        .resolve(6881, Duration::from_secs(3))
        .unwrap_err();
    assert_eq!(missing.kind(), ErrorKind::NotFound);
    assert!(missing.to_string().contains("DHT"));
    assert!(missing.to_string().contains("private"));
    Ok(())
}

#[test]
fn rejects_malformed_ambiguous_or_unapproved_sources_before_io() {
    let (_, _, uri) = reference();
    for suffix in [
        "&xt=urn:btmh:1220deadbeef",
        "&xt=urn:btih:0000000000000000000000000000000000000000",
        "&tr=https://secret.invalid/announce",
        "&tr=udp://192.0.2.1:8000/",
        "&tr=http%3A%2F%2F127.0.0.1%2Fa%3F%2569nfo_hash%3Dsecret",
        "&tr=http%3A%2F%2F127.0.0.1%2F%0Asecret",
        "&x.pe=127.0.0.1:0",
        "&x.pe=192.0.2.1:2222",
        "&x.pe=localhost:22",
        "&x.pe=%FF",
        "&x.pe=[::1%253]:1",
        "#bad",
        "&tr=%x",
    ] {
        let error = Magnet::parse(&format!("{uri}{suffix}")).unwrap_err();
        assert!(!format!("{error:?}").contains("secret"));
    }
    for raw in [
        "magnet:?dn=file",
        "magnet:?xt=urn:btih:xx",
        "magnet:?xt=urn:btih:00000000000000000000000000000000",
        "magnet:?xt=urn:btih:zzzzzzzzzzzzzzzzzzzzzzzzzzzzzzzzzzzzzzzz",
        "https://127.0.0.1/",
        "magnet:?xt=urn:btmh:deadbeef",
    ] {
        assert!(Magnet::parse(raw).is_err());
    }
    let mut many = uri.clone();
    for port in 1..=33 {
        many.push_str(&format!("&x.pe=127.0.0.1:{port}"));
    }
    assert!(Magnet::parse(&many).is_err());
    let mut many = uri;
    for port in 1..=17 {
        many.push_str(&format!("&tr=http://127.0.0.1:{port}/"));
    }
    assert!(Magnet::parse(&many).is_err());
}

#[test]
fn a_silent_peer_leaves_time_for_the_next_peer_and_name_comes_from_info() -> io::Result<()> {
    let (raw, hash, uri) = reference();
    let stalled = TcpListener::bind((Ipv4Addr::LOCALHOST, 0))?;
    let real = TcpListener::bind((Ipv4Addr::LOCALHOST, 0))?;
    real.set_nonblocking(true)?;
    let first = stalled.local_addr()?;
    let second = real.local_addr()?;
    let tracker = TcpListener::bind((Ipv4Addr::LOCALHOST, 0))?;
    tracker.set_nonblocking(true)?;
    let address = format!("http://{}/announce?passkey=secret", tracker.local_addr()?);
    let uri = format!(
        "{uri}&dn=untrusted.exe&x.pe={first}&x.pe={first}&x.pe={second}&tr={address}&tr={address}"
    );
    let link = Magnet::parse(&uri)?;
    thread::scope(|s| -> io::Result<()> {
        let deadline = Instant::now() + Duration::from_secs(5);
        let seed = s.spawn(move || {
            loop {
                match real.accept() {
                    Ok((socket, _)) => {
                        break metadata::serve_one(socket, hash, raw, Duration::from_secs(2));
                    }
                    Err(e) if e.kind() == ErrorKind::WouldBlock && Instant::now() < deadline => {
                        thread::sleep(Duration::from_millis(2))
                    }
                    Err(e) => break Err(e),
                }
            }
        });
        let result = link.resolve(12345, Duration::from_secs(3))?;
        seed.join().unwrap()?;
        assert_eq!(result.info.name(), "test.bin");
        assert_eq!(result.raw_info, raw);
        assert_eq!(result.trackers.len(), 1);
        assert_eq!(result.trackers[0].as_str(), address);
        assert!(!format!("{result:?}").contains("secret"));
        assert_eq!(tracker.accept().unwrap_err().kind(), ErrorKind::WouldBlock);
        assert_eq!(result.peers, [first, second]);
        Ok(())
    })
}
