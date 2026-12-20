//! A self-contained, loopback-only check of the experimental engine.
use std::{
    fs,
    io::{self, ErrorKind, Write},
    net::{Ipv4Addr, TcpListener},
    process::ExitCode,
    sync::Barrier,
    thread,
    time::{Duration, Instant},
};

use ring::digest::{SHA1_FOR_LEGACY_USE_ONLY, digest};
use shardis_engine::{
    storage::Part,
    wire::{SwarmOptions, V1, Verified},
};
use tempfile::{NamedTempFile, tempfile};

const PIECE: usize = 64 * 1024;
const HALF: usize = 4 * PIECE;
const TOTAL: usize = 2 * HALF;
const TIMEOUT: Duration = Duration::from_secs(20);

fn sha1(data: &[u8]) -> [u8; 20] {
    digest(&SHA1_FOR_LEGACY_USE_ONLY, data)
        .as_ref()
        .try_into()
        .unwrap()
}

fn torrent(hashes: &[[u8; 20]]) -> io::Result<V1<'_>> {
    let mut info = b"d5:filesl".to_vec();
    for name in ["a", "b"] {
        write!(info, "d6:lengthi{HALF}e4:pathl1:{name}ee")?;
    }
    write!(
        info,
        "e4:name5:batch12:piece lengthi{PIECE}e6:pieces{}:",
        hashes.len() * 20
    )?;
    info.extend_from_slice(hashes.as_flattened());
    info.push(b'e');
    V1::new(sha1(&info), TOTAL as u64, PIECE as u32, hashes)
}

// Each peer has exactly four pieces. No single peer can complete the copy.
fn source<'a>(meta: V1<'a>, data: &[u8], side: usize) -> io::Result<Verified<'a>> {
    let mut files = Vec::new();
    for (index, half) in data.chunks(HALF).enumerate() {
        let mut file = tempfile()?;
        let selected = index == side;
        if selected {
            file.write_all(half)?;
        }
        files.push(Part {
            file,
            len: HALF as u64,
            selected,
        });
    }
    let seed = meta
        .download_swarm(&[], files, &SwarmOptions::default())?
        .verified;
    for index in 0..TOTAL / PIECE {
        if seed.has_piece(index as u32) != (index * PIECE / HALF == side) {
            return Err(io::Error::other("Неверная карта частей источника"));
        }
    }
    Ok(seed)
}

fn serve(listener: TcpListener, seed: Verified<'_>) -> io::Result<u64> {
    listener.set_nonblocking(true)?;
    let deadline = Instant::now() + TIMEOUT;
    loop {
        match listener.accept() {
            Ok((socket, _)) => {
                socket.set_nonblocking(false)?;
                // serve_one enforces an idle timeout and a total deadline.
                return seed.serve_one(socket);
            }
            Err(e) if e.kind() == ErrorKind::WouldBlock => {
                if Instant::now() >= deadline {
                    return Err(io::Error::new(ErrorKind::TimedOut, "Нет подключения"));
                }
                thread::sleep(Duration::from_millis(2));
            }
            Err(e) => return Err(e),
        }
    }
}

fn join<T>(job: thread::ScopedJoinHandle<'_, io::Result<T>>) -> io::Result<T> {
    job.join()
        .map_err(|_| io::Error::other("Ошибка рабочего потока"))?
}

fn task(id: usize, start: &Barrier) -> io::Result<String> {
    let bytes: Vec<_> = (0..TOTAL).map(|i| ((i + id * 17) % 251) as u8).collect();
    let hashes: Vec<_> = bytes.chunks(PIECE).map(sha1).collect();
    // Reach the barrier even if preparation failed on one worker.
    let prepared = (|| -> io::Result<_> {
        let meta = torrent(&hashes)?;
        let bind = || TcpListener::bind((Ipv4Addr::LOCALHOST, 0));
        Ok((
            meta,
            [source(meta, &bytes, 0)?, source(meta, &bytes, 1)?],
            [bind()?, bind()?],
            [NamedTempFile::new()?, NamedTempFile::new()?],
        ))
    })();
    start.wait();
    let (meta, [a, b], [left, right], files) = prepared?;
    let addresses = [left.local_addr()?, right.local_addr()?];
    let open = || {
        files
            .iter()
            .map(|tmp| {
                Ok(Part {
                    file: tmp.reopen()?,
                    len: HALF as u64,
                    selected: true,
                })
            })
            .collect::<io::Result<Vec<_>>>()
    };
    let options = SwarmOptions {
        timeout: TIMEOUT,
        ..SwarmOptions::default()
    };
    let started = Instant::now();
    let stats = thread::scope(|scope| -> io::Result<_> {
        let one = scope.spawn(|| serve(left, a));
        let two = scope.spawn(|| serve(right, b));
        let stats = meta.download_swarm(&addresses, open()?, &options)?.stats;
        let sent = [join(one)?, join(two)?];
        if sent != [HALF as u64; 2]
            || stats.by_peer != sent
            || stats.hash_failures != 0
            || stats.network_bytes != TOTAL as u64
            || stats.peak_disk_jobs > 16
        {
            return Err(io::Error::other("Проверка передачи не пройдена"));
        }
        Ok(stats)
    })?;
    // No peers are available on restart. The receiver must verify both files.
    let restart = meta.download_swarm(&[], open()?, &options)?.stats;
    if restart.network_bytes != 0 || restart.reused_bytes != TOTAL as u64 {
        return Err(io::Error::other(
            "При перезапуске потребовалась повторная загрузка",
        ));
    }
    for (file, expected) in files.iter().zip(bytes.chunks(HALF)) {
        if fs::read(file.path())? != expected {
            return Err(io::Error::other("Копия отличается от оригинала"));
        }
    }
    Ok(format!(
        " {id:>2}  {:>10}  {:>10}  {:>6}%  {:>3}  {:>9}  совпали",
        stats.by_peer[0] / 1024,
        stats.by_peer[1] / 1024,
        restart.reused_bytes * 100 / TOTAL as u64,
        stats.peak_disk_jobs,
        started.elapsed().as_millis()
    ))
}

fn run() -> io::Result<()> {
    println!("Shardis · Проверка собственного ядра BitTorrent v1");
    println!("Только TCP на 127.0.0.1. У каждого пира своя половина данных.");
    println!("После перезапуска файлы проверяются без сети.");
    println!("Пик — максимум операций в очереди диска. Предел — 16.");
    for count in [1, 5] {
        println!(
            "\nОдновременно запущено задач — {count}. В каждой {} КиБ.",
            TOTAL / 1024
        );
        let start = Barrier::new(count);
        thread::scope(|scope| -> io::Result<()> {
            let start = &start;
            let tasks: Vec<_> = (1..=count)
                .map(|id| scope.spawn(move || task(id, start)))
                .collect();
            println!("  №  Пир 1, КиБ  Пир 2, КиБ  С диска  Пик  Всего, мс  Данные");
            for worker in tasks {
                println!("{}", join(worker)?);
            }
            Ok(())
        })?;
        println!("Завершено {count} из {count}.");
    }
    Ok(())
}

fn main() -> ExitCode {
    if let Err(error) = run() {
        eprintln!("Проверка не завершена. {error}");
        return ExitCode::FAILURE;
    }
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
    ExitCode::SUCCESS
}
