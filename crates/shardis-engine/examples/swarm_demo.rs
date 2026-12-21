//! A self-contained, loopback-only check of the experimental engine.
use std::{
    fs,
    io::{self, ErrorKind, Write},
    net::{Ipv4Addr, TcpListener},
    process::ExitCode,
    sync::{Barrier, Mutex},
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
const BYTES_PER_SECOND: u64 = 10_000_000 / 8;

// All seeds compete for one uplink. Reservations are first-come, first-served.
// The task ID only labels the measurement, it never influences scheduling.
struct Link {
    next: Instant,
    scheduled: usize,
    first_half: Vec<usize>,
}

impl Link {
    fn new(count: usize) -> Self {
        Self {
            next: Instant::now(),
            scheduled: 0,
            first_half: vec![0; count],
        }
    }

    fn reserve(&mut self, now: Instant, task: usize, len: u32) -> Instant {
        let midpoint = self.first_half.len() * TOTAL / 2;
        self.first_half[task] += midpoint.saturating_sub(self.scheduled).min(len as usize);
        self.scheduled += len as usize;
        let nanos = (u64::from(len) * 1_000_000_000).div_ceil(BYTES_PER_SECOND);
        self.next = now.max(self.next) + Duration::from_nanos(nanos);
        self.next
    }

    fn report(self) -> io::Result<()> {
        let count = self.first_half.len();
        let midpoint = count * TOTAL / 2;
        if self.scheduled != count * TOTAL || self.first_half.iter().sum::<usize>() != midpoint {
            return Err(io::Error::other("Объём передачи не совпал с ожидаемым"));
        }
        let shares = self
            .first_half
            .iter()
            .map(|&bytes| {
                format!("{:.2}%", 100.0 * bytes as f64 / midpoint as f64).replace('.', ",")
            })
            .collect::<Vec<_>>()
            .join(" · ");
        println!("Доли задач в первой половине передачи — {shares}.");
        if self.first_half.contains(&0) {
            return Err(io::Error::other(
                "Одна из задач не получила ни одного блока к середине передачи",
            ));
        }
        Ok(())
    }
}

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

fn serve(
    listener: TcpListener,
    seed: Verified<'_>,
    link: &Mutex<Link>,
    id: usize,
) -> io::Result<u64> {
    listener.set_nonblocking(true)?;
    let deadline = Instant::now() + TIMEOUT;
    loop {
        match listener.accept() {
            Ok((socket, _)) => {
                socket.set_nonblocking(false)?;
                return seed.serve_one_paced(socket, |len| {
                    // Release the lock before waiting for this block's slot.
                    let at = link.lock().unwrap().reserve(Instant::now(), id - 1, len);
                    thread::sleep(at.saturating_duration_since(Instant::now()));
                    Ok(())
                });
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

fn task(id: usize, start: &Barrier, link: &Mutex<Link>) -> io::Result<String> {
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
        let one = scope.spawn(|| serve(left, a, link, id));
        let two = scope.spawn(|| serve(right, b, link, id));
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
    println!("Общий лимит отдачи всех источников — 10 Мбит/с.");
    println!("После перезапуска файлы проверяются без сети.");
    println!("Пик — максимум операций в очереди диска. Предел — 16.");
    for count in [1, 5] {
        println!(
            "\nОдновременно запущено задач — {count}. В каждой {} КиБ.",
            TOTAL / 1024
        );
        let start = Barrier::new(count);
        let link = Mutex::new(Link::new(count));
        thread::scope(|scope| -> io::Result<()> {
            let start = &start;
            let link = &link;
            let tasks: Vec<_> = (1..=count)
                .map(|id| scope.spawn(move || task(id, start, link)))
                .collect();
            println!("  №  Пир 1, КиБ  Пир 2, КиБ  С диска  Пик  Всего, мс  Данные");
            for worker in tasks {
                println!("{}", join(worker)?);
            }
            Ok(())
        })?;
        link.into_inner().unwrap().report()?;
        println!("Завершено {count} из {count}.");
    }
    Ok(())
}

#[test]
fn shared_budget_counts_all_sources_without_assigning_equal_shares() {
    let mut link = Link::new(2);
    let start = link.next;
    for i in 0..64 {
        let task = usize::from((24..56).contains(&i));
        let deadline = link.reserve(start, task, 16_384);
        assert_eq!(deadline - start, Duration::from_nanos((i + 1) * 13_107_200));
    }
    assert_eq!(link.first_half, [24 * 16_384, 8 * 16_384]);
    link.report().unwrap();
}

#[test]
fn detects_starvation_even_if_every_task_finishes() {
    let mut link = Link::new(2);
    for task in 0..2 {
        for _ in 0..32 {
            link.reserve(link.next, task, 16_384);
        }
    }
    assert_eq!(link.scheduled, TOTAL * 2);
    assert!(link.report().is_err());
}

fn main() -> ExitCode {
    let status = match run() {
        Ok(()) => ExitCode::SUCCESS,
        Err(error) => {
            eprintln!("Проверка не завершена. {error}");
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
