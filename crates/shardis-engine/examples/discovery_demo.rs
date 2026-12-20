//! End-to-end loopback demo. The receiver starts with a magnet only.
//! A one-torrent UDP tracker and an independent seed run on temporary ports.

use std::{
    fs::File,
    io::{self, Read, Seek, SeekFrom, Write},
    net::{Ipv4Addr, TcpListener, TcpStream, UdpSocket},
    path::Path,
    process::ExitCode,
    thread,
    time::{Duration, Instant},
};

use data_encoding::HEXLOWER;
use ring::digest::{SHA1_FOR_LEGACY_USE_ONLY, digest};
use shardis_engine::{
    magnet::{Magnet, Resolved},
    metadata,
    metainfo::Info,
    storage::Part,
    wire::{DiskVerified, SwarmOptions},
};

const TAIL: u64 = 12_345;
const WAIT: Duration = Duration::from_secs(12);
const TRANSFER: Duration = Duration::from_secs(120);

fn check(ok: bool) -> io::Result<()> {
    if ok {
        Ok(())
    } else {
        Err(io::Error::other(
            "Результат проверки отличается от ожидаемого",
        ))
    }
}

fn hash(bytes: &[u8]) -> [u8; 20] {
    digest(&SHA1_FOR_LEGACY_USE_ONLY, bytes)
        .as_ref()
        .try_into()
        .unwrap()
}

fn prepare(path: &Path, length: u64, piece: usize) -> io::Result<Vec<u8>> {
    let mut file = File::create_new(path)?;
    let count = length.div_ceil(piece as u64);
    let mut raw = format!(
        "d6:lengthi{length}e4:name8:test.bin12:piece lengthi{piece}e6:pieces{}:",
        count * 20
    )
    .into_bytes();
    let mut buffer = vec![0; piece];
    for index in 0..count {
        let n = (length - index * piece as u64).min(piece as u64) as usize;
        for (i, b) in buffer[..n].iter_mut().enumerate() {
            *b = ((i * 41 + index as usize * 53) % 251) as u8;
        }
        file.write_all(&buffer[..n])?;
        raw.extend(hash(&buffer[..n]));
    }
    raw.push(b'e');
    Ok(raw)
}

fn files(path: &Path, write: bool, length: u64) -> io::Result<Vec<Part>> {
    Ok(vec![Part {
        file: File::options().read(true).write(write).open(path)?,
        len: length,
        selected: true,
    }])
}

fn accept(listener: &TcpListener, timeout: Duration) -> io::Result<TcpStream> {
    listener.set_nonblocking(true)?;
    let deadline = Instant::now() + timeout;
    loop {
        match listener.accept() {
            Ok((socket, remote)) if remote.ip().is_loopback() => {
                socket.set_nonblocking(false)?;
                return Ok(socket);
            }
            Ok(_) => continue,
            Err(e) if e.kind() == io::ErrorKind::WouldBlock && Instant::now() < deadline => {
                thread::sleep(Duration::from_millis(2));
            }
            Err(e) => return Err(e),
        }
    }
}

fn join<T>(worker: thread::ScopedJoinHandle<'_, io::Result<T>>) -> io::Result<T> {
    worker
        .join()
        .map_err(|_| io::Error::other("Ошибка локального сервера"))?
}

// This fixture implements just the four BEP 15 exchanges used by the demo.
fn tracker(socket: UdpSocket, seed_port: u16, info_hash: [u8; 20]) -> io::Result<()> {
    socket.set_read_timeout(Some(WAIT))?;
    let mut buf = [0; 512];
    let id = 0x5a17_u64.to_be_bytes();
    for event in [2_u32, 3] {
        let (n, from) = socket.recv_from(&mut buf)?;
        check(n == 16 && buf[..8] == 0x41727101980_u64.to_be_bytes() && buf[8..12] == [0; 4])?;
        let mut reply = buf[8..16].to_vec();
        reply.extend(id);
        socket.send_to(&reply, from)?;
        let (n, addr) = socket.recv_from(&mut buf)?;
        check(
            n >= 98
                && addr == from
                && buf[..8] == id
                && buf[8..12] == 1u32.to_be_bytes()
                && buf[16..36] == info_hash
                && buf[80..84] == event.to_be_bytes(),
        )?;
        let mut reply = buf[8..16].to_vec();
        for field in [60_u32, 0, 1] {
            reply.extend(field.to_be_bytes());
        }
        if event == 2 {
            reply.extend(Ipv4Addr::LOCALHOST.octets());
            reply.extend(seed_port.to_be_bytes());
        }
        socket.send_to(&reply, addr)?;
    }
    Ok(())
}

fn discover(seed: &TcpListener, raw: &[u8]) -> io::Result<Resolved> {
    let hash = hash(raw);
    let address = seed.local_addr()?;
    let udp = UdpSocket::bind((Ipv4Addr::LOCALHOST, 0))?;
    let uri = format!(
        "magnet:?xt=urn:btih:{}&tr=udp://{}/announce",
        HEXLOWER.encode(&hash),
        udp.local_addr()?
    );
    let listener = TcpListener::bind((Ipv4Addr::LOCALHOST, 0))?;
    thread::scope(|s| {
        let server = s.spawn(move || tracker(udp, address.port(), hash));
        let peer = s.spawn(|| metadata::serve_one(accept(seed, WAIT)?, hash, raw, WAIT));
        let result = Magnet::parse(&uri)?.resolve(listener.local_addr()?.port(), WAIT)?;
        join(server)?;
        join(peer)?;
        check(result.peers == [address])?;
        Ok(result)
    })
}

fn transfer(
    listener: &TcpListener,
    seed: &DiskVerified<'_>,
    source: &Path,
    dest: &Path,
    resolved: &Resolved,
    expected: u64,
) -> io::Result<()> {
    thread::scope(|s| {
        let length = resolved.info.length();
        let server = s.spawn(move || {
            seed.serve_one(accept(listener, TRANSFER)?, || files(source, false, length))
        });
        let torrent = resolved.info.torrent()?;
        let result = torrent.download_to_disk(
            &resolved.peers,
            files(dest, true, length)?,
            &SwarmOptions {
                timeout: TRANSFER,
                request_timeout: WAIT,
                ..Default::default()
            },
        )?;
        check(
            join(server)? == expected
                && result.stats.network_bytes == expected
                && result.stats.reused_bytes == length - expected
                && result.stats.hash_failures == 0,
        )
    })
}

fn compare(source: &Path, dest: &Path, length: u64) -> io::Result<()> {
    let mut a = File::open(source)?;
    let mut b = File::open(dest)?;
    check(a.metadata()?.len() == length && b.metadata()?.len() == length)?;
    let mut left = vec![0; 64 * 1024];
    let mut right = vec![0; left.len()];
    loop {
        let n = a.read(&mut left)?;
        if n == 0 {
            break;
        }
        b.read_exact(&mut right[..n])?;
        check(left[..n] == right[..n])?;
    }
    Ok(())
}

fn run() -> io::Result<()> {
    println!("Shardis · Проверка magnet и загрузки на диск");
    let mut args = std::env::args_os().skip(1);
    let mib = match (args.next(), args.next()) {
        (None, None) => 64_u64,
        (Some(flag), None) if flag == "--large" => 1024,
        _ => {
            return Err(io::Error::new(
                io::ErrorKind::InvalidInput,
                "Используйте discovery_demo.exe или discovery_demo.exe --large",
            ));
        }
    };
    let length = mib * 1024 * 1024 + TAIL;
    let piece = mib as usize * 1024;
    println!(
        "Только 127.0.0.1. Потребуется около {} МиБ во временной папке.",
        mib * 2 + 2
    );
    let options = SwarmOptions {
        timeout: TRANSFER,
        request_timeout: WAIT,
        ..Default::default()
    };
    let dir = tempfile::tempdir()?;
    let source = dir.path().join("source");
    let dest = dir.path().join("copy");
    let raw = prepare(&source, length, piece)?;
    let info = Info::parse(hash(&raw), &raw)?;
    let seed = info
        .torrent()?
        .download_to_disk(&[], files(&source, false, length)?, &options)?
        .verified
        .with_upload_timeout(TRANSFER)?;
    let listener = TcpListener::bind((Ipv4Addr::LOCALHOST, 0))?;
    let result = discover(&listener, &raw)?;
    check(result.info.length() == length)?;
    println!("1. По magnet найден пир через UDP-трекер. Метаданные получены и проверены.");
    File::create_new(&dest)?;
    transfer(&listener, &seed, &source, &dest, &result, length)?;
    println!("2. Получено {length} байт. Размер одной части для проверки — {mib} КиБ.");
    let torrent = result.info.torrent()?;
    let offline = || torrent.download_to_disk(&[], files(&dest, false, length)?, &options);
    check(offline()?.stats.reused_bytes == length)?;
    println!("3. Проверка без сети подтвердила 100% файла.");
    {
        let mut file = File::options().write(true).open(&dest)?;
        file.seek(SeekFrom::End(-1))?;
        file.write_all(&[255])?;
    }
    check(matches!(offline(),Err(e) if e.kind()==io::ErrorKind::UnexpectedEof))?;
    transfer(&listener, &seed, &source, &dest, &result, TAIL)?;
    println!(
        "4. Обнаружено изменение одного байта. Заново получена только последняя часть — {TAIL} байт."
    );
    compare(&source, &dest, length)?;
    dir.close()?;
    println!("Файлы совпали побайтно. Временные данные удалены.");
    Ok(())
}

fn main() -> ExitCode {
    let status = match run() {
        Ok(()) => ExitCode::SUCCESS,
        Err(e) => {
            eprintln!("Не удалось завершить проверку. {e}");
            ExitCode::FAILURE
        }
    };
    #[cfg(windows)]
    {
        use io::IsTerminal;
        if std::env::var_os("CI").is_none()
            && io::stdin().is_terminal()
            && io::stdout().is_terminal()
        {
            println!("Нажмите Enter для выхода.");
            let _ = io::stdin().read_line(&mut String::new());
        }
    }
    status
}
