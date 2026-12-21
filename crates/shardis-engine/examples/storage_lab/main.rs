//! Reproducible storage experiment for the experimental v1 engine.
//! No client profile, public discovery, arbitrary input files or cache control.
mod fixture;
mod repair;

use std::{
    cell::Cell,
    env,
    ffi::OsString,
    fs::File,
    io::{self, ErrorKind, Read, Seek, SeekFrom, Write},
    path::{Path, PathBuf},
    process::ExitCode,
    sync::atomic::{AtomicBool, Ordering},
    thread,
    time::{Duration, Instant},
};

use fixture::Fixture;
use shardis_engine::{storage::FileIo, wire::SwarmOptions};
use tempfile::TempPath;

const PIECE: usize = 256 * 1024;
const TAIL: usize = 12_345;
const MIB: u64 = 1024 * 1024;
const TIMEOUT: Duration = Duration::from_secs(300);
const USAGE: &str = "storage_lab.exe [--dir FOLDER] [--jobs 1|5] [--mib 8|32|128|1024]";

struct Options {
    dir: PathBuf,
    jobs: usize,
    mib: u64,
}

impl Options {
    fn parse(mut args: impl Iterator<Item = OsString>) -> io::Result<Self> {
        let invalid = || io::Error::new(ErrorKind::InvalidInput, USAGE);
        let (mut dir, mut jobs, mut mib) = (None, None, None);
        while let Some(key) = args.next() {
            let value = args.next().ok_or_else(invalid)?;
            match key.to_str() {
                Some("--dir") if dir.is_none() && !value.is_empty() => {
                    dir = Some(PathBuf::from(value))
                }
                Some("--jobs") if jobs.is_none() => {
                    jobs = Some(
                        value
                            .to_str()
                            .ok_or_else(invalid)?
                            .parse()
                            .map_err(|_| invalid())?,
                    );
                }
                Some("--mib") if mib.is_none() => {
                    mib = Some(
                        value
                            .to_str()
                            .ok_or_else(invalid)?
                            .parse()
                            .map_err(|_| invalid())?,
                    );
                }
                _ => return Err(invalid()),
            }
        }
        let jobs = jobs.unwrap_or(1);
        let mib = mib.unwrap_or(32);
        if !matches!(jobs, 1 | 5) || !matches!(mib, 8 | 32 | 128 | 1024) || jobs == 5 && mib == 1024
        {
            return Err(invalid());
        }
        let dir = dir.unwrap_or_else(env::temp_dir);
        if !dir.is_dir() {
            return Err(io::Error::new(
                ErrorKind::InvalidInput,
                "Нужна существующая папка",
            ));
        }
        Ok(Self { dir, jobs, mib })
    }
}

fn require(ok: bool, message: &'static str) -> io::Result<()> {
    if ok {
        Ok(())
    } else {
        Err(io::Error::new(ErrorKind::InvalidData, message))
    }
}

fn options() -> SwarmOptions {
    SwarmOptions {
        timeout: TIMEOUT,
        request_timeout: Duration::from_secs(30),
        ..SwarmOptions::default()
    }
}

struct Job {
    fixture: Fixture,
    // Drop the exclusive handle before the temporary path on error.
    file: File,
    path: TempPath,
}

// This host only has one authorized file and a single disk owner.
struct Disk<'a>(&'a File);

impl FileIo for Disk<'_> {
    fn read(&self, id: u32, offset: u64, buf: &mut [u8]) -> io::Result<()> {
        require(id == 0, "unexpected file index")?;
        let mut file = self.0;
        file.seek(SeekFrom::Start(offset))?;
        file.read_exact(buf)
    }

    fn write(&self, id: u32, offset: u64, buf: &[u8]) -> io::Result<()> {
        require(id == 0, "unexpected file index")?;
        let mut file = self.0;
        file.seek(SeekFrom::Start(offset))?;
        file.write_all(buf)
    }
}

impl Job {
    fn prepare(dir: &Path, id: usize, len: u64) -> io::Result<Self> {
        // Use ordinary disk files even on Windows (no FILE_ATTRIBUTE_TEMPORARY).
        let mut open = File::options();
        #[cfg(windows)]
        {
            use std::os::windows::fs::OpenOptionsExt;
            open.share_mode(0);
        }
        let (mut file, path) = tempfile::Builder::new()
            .prefix("part-")
            .make_in(dir, |path| {
                open.read(true).write(true).create_new(true).open(path)
            })?
            .into_parts();
        let result = Fixture::prepare(id, len, &mut file);
        match result {
            Ok(fixture) => Ok(Self {
                fixture,
                file,
                path,
            }),
            Err(e) => {
                drop(file);
                Err(e)
            }
        }
    }

    fn scan(&self) -> io::Result<Duration> {
        let started = Instant::now();
        let f = &self.fixture;
        let checked =
            f.info
                .torrent()?
                .check_storage(&f.layout, &Disk(&self.file), &options(), |_| {})?;
        let elapsed = started.elapsed();
        require(
            checked.stats.reused_bytes == f.info.length() && checked.stats.network_bytes == 0,
            "не все части прошли проверку",
        )?;
        Ok(elapsed)
    }

    fn stop(self) -> io::Result<Duration> {
        let opts = options();
        let f = &self.fixture;
        let disk = Interrupt {
            disk: Disk(&self.file),
            stop: &opts.stop,
            when: Cell::new(None),
        };
        let result = f
            .info
            .torrent()?
            .check_storage(&f.layout, &disk, &opts, |_| {});
        let when = disk
            .when
            .get()
            .ok_or_else(|| io::Error::other("нет отмены"))?;
        require(
            matches!(result, Err(e) if e.kind() == ErrorKind::Interrupted),
            "не удалось остановить проверку",
        )?;
        // If opening or comparing the name fails, never unlink a possible
        // replacement. An explicit close below removes only the verified copy.
        let mut path = self.path;
        path.disable_cleanup(true);
        drop(self.file);
        let mut file = reopen(&path)?;
        let elapsed = when.elapsed();
        f.compare(&mut file)?;
        drop(file);
        path.close()?;
        Ok(elapsed)
    }
}

// Signal Stop after entering the second read. The disk owner still has to
// finish that operation before the engine can observe cancellation.
struct Interrupt<'a> {
    disk: Disk<'a>,
    stop: &'a AtomicBool,
    when: Cell<Option<Instant>>,
}

impl FileIo for Interrupt<'_> {
    fn read(&self, id: u32, offset: u64, buf: &mut [u8]) -> io::Result<()> {
        require(self.when.get().is_none(), "чтение после отмены")?;
        if offset == PIECE as u64 {
            self.when.set(Some(Instant::now()));
            self.stop.store(true, Ordering::Release);
        }
        self.disk.read(id, offset, buf)
    }
    fn write(&self, _: u32, _: u64, _: &[u8]) -> io::Result<()> {
        Err(ErrorKind::PermissionDenied.into())
    }
}

fn reopen(path: &Path) -> io::Result<File> {
    let mut open = File::options();
    #[cfg(windows)]
    {
        use std::os::windows::fs::OpenOptionsExt;
        open.share_mode(0);
    }
    #[cfg(target_os = "linux")]
    {
        let target = path.canonicalize()?;
        for entry in std::fs::read_dir("/proc/self/fd")? {
            require(
                std::fs::read_link(entry?.path()).as_ref().ok() != Some(&target),
                "файл остался открыт",
            )?;
        }
    }
    open.read(true).open(path)
}

fn parallel<T: Send, U: Send>(
    items: Vec<T>,
    work: impl Fn(T) -> io::Result<U> + Sync,
) -> io::Result<Vec<U>> {
    thread::scope(|scope| {
        let tasks = items
            .into_iter()
            .map(|item| thread::Builder::new().spawn_scoped(scope, || work(item)))
            .collect::<io::Result<Vec<_>>>()?;
        tasks
            .into_iter()
            .map(|task| task.join().map_err(|_| io::Error::other("ошибка потока"))?)
            .collect()
    })
}

fn run(mut opts: Options) -> io::Result<()> {
    let mut folder = tempfile::Builder::new();
    #[cfg(unix)]
    {
        use std::os::unix::fs::PermissionsExt;
        folder.permissions(std::fs::Permissions::from_mode(0o700));
    }
    // Never remove a directory recursively, even if a new file appears.
    let root = folder.prefix("shardis-lab-").tempdir_in(&opts.dir)?.keep();
    opts.dir = root.clone();
    let result = measure(opts);
    let cleanup = std::fs::remove_dir(&root);
    result?;
    cleanup?;
    println!("Все файлы совпали побайтно. Временные файлы удалены.");
    Ok(())
}

fn measure(opts: Options) -> io::Result<()> {
    let len = opts.mib * MIB + TAIL as u64;
    println!("Shardis · тест диска. Временные файлы, только локальные соединения.");
    println!(
        "jobs={} bytes_per_job={len} piece_bytes={PIECE} total_bytes={}",
        opts.jobs,
        len * opts.jobs as u64
    );
    let jobs = (0..opts.jobs)
        .map(|id| Job::prepare(&opts.dir, id, len))
        .collect::<io::Result<Vec<_>>>()?;
    for pass in ["first", "repeat"] {
        let start = Instant::now();
        let times = parallel(jobs.iter().collect(), Job::scan)?;
        let wall = start.elapsed();
        for (id, elapsed) in times.iter().enumerate() {
            println!("scan={pass} job={} us={}", id + 1, elapsed.as_micros());
        }
        println!(
            "scan={pass} jobs={} wall_us={}",
            jobs.len(),
            wall.as_micros()
        );
    }
    repair::batch(&jobs)?;
    let times = parallel(jobs, Job::stop)?;
    for (id, elapsed) in times.iter().enumerate() {
        println!("stop job={} access_us={}", id + 1, elapsed.as_micros());
    }
    Ok(())
}

fn main() -> ExitCode {
    let result = Options::parse(env::args_os().skip(1)).and_then(run);
    let exit = if let Err(e) = result {
        if e.kind() == ErrorKind::InvalidInput {
            eprintln!("{USAGE}");
        }
        // Keep host paths and addresses out of shared transcripts.
        eprintln!("Проверка не завершена ({:?}).", e.kind());
        ExitCode::FAILURE
    } else {
        ExitCode::SUCCESS
    };
    #[cfg(windows)]
    {
        use io::IsTerminal;
        if env::var_os("CI").is_none() && io::stdin().is_terminal() && io::stdout().is_terminal() {
            println!("Нажмите Enter для выхода.");
            let _ = io::stdin().read_line(&mut String::new());
        }
    }
    exit
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn rejects_accidental_large_runs_and_ambiguous_arguments() {
        for args in [
            vec!["--mib", "0"],
            vec!["--jobs", "3"],
            vec!["--jobs", "5", "--mib", "1024"],
            vec!["--dir"],
            vec!["--dir", ""],
            vec!["--jobs", "1", "--jobs", "5"],
        ] {
            assert!(Options::parse(args.into_iter().map(OsString::from)).is_err());
        }
    }

    #[cfg(unix)]
    #[test]
    fn never_unlink_an_unexpected_replacement_on_reopen() -> io::Result<()> {
        let dir = tempfile::tempdir()?;
        let job = Job::prepare(dir.path(), 0, MIB)?;
        let path = job.path.to_path_buf();
        std::fs::rename(&path, dir.path().join("moved"))?;
        std::fs::write(&path, b"keep")?;
        assert!(job.stop().is_err());
        assert_eq!(std::fs::read(&path)?, b"keep");
        Ok(())
    }

    #[test]
    fn stop_repair_and_cleanup_are_scoped_to_our_files() -> io::Result<()> {
        let dir = tempfile::tempdir()?;
        let original = dir.path().join("shardis-lab-keep");
        std::fs::write(&original, b"keep")?;
        for count in [1, 5] {
            run(Options {
                dir: dir.path().into(),
                jobs: count,
                mib: 1,
            })?;
            assert_eq!(std::fs::read_dir(dir.path())?.count(), 1);
            assert_eq!(std::fs::read(&original)?, b"keep");
        }
        Ok(())
    }
}
