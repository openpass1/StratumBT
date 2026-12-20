//! A libtorrent 2.0 session that never opens user paths. The caller owns the
//! file layout, approval of overwrites, handle lifetime and persisted queue.
//! Disk callbacks run on a worker thread. All other results are owned copies.

mod ffi;
#[cfg(test)]
mod tests;

use std::{
    ffi::{CStr, c_int, c_void},
    net::SocketAddr,
    num::NonZeroU32,
    panic::{AssertUnwindSafe, catch_unwind},
    ptr::{self, NonNull},
    slice,
    sync::{Arc, Mutex, MutexGuard, atomic::AtomicBool},
};

use anyhow::{Context, Result, bail, ensure};

/// File indices are from the original torrent and may have gaps at padding
/// files. Include unselected files in the layout. Their boundary bytes go to
/// scratch storage. Never call back into the session from a disk operation.
pub trait Storage: Send + Sync + 'static {
    /// Hexadecimal BTIH expected by the caller.
    fn info_hash(&self) -> String;
    /// (File index, length) of each non-padding file in torrent order.
    fn layout(&self) -> Vec<(u32, u64)>;
    /// Validate cached piece identities before a host resumes with new peers.
    /// The libtorrent adapter does not reuse this host-side piece cache.
    fn validate_cached(&self, _stop: &AtomicBool) -> Result<()> {
        Ok(())
    }
    /// Must fill the exact range or return an error.
    fn read(&self, file: u32, offset: u64, buf: &mut [u8]) -> Result<()>;
    /// Must write the exact range or return an error.
    fn write(&self, file: u32, offset: u64, data: &[u8]) -> Result<()>;
}

#[derive(Debug, Default, Clone)]
pub struct Stats {
    pub checking: bool,
    pub paused: bool,
    pub finished: bool,
    /// Verified bytes in the selected files only.
    pub progress_bytes: u64,
    pub uploaded_bytes: u64,
    /// Bytes in verified pieces per original file index, including boundaries.
    pub file_progress: Vec<u64>,
    pub download_bps: u64,
    pub upload_bps: u64,
    pub seeds: u32,
    /// Connected non-seeders.
    pub peers: u32,
    pub total_seeds: Option<u64>,
    pub total_peers: Option<u64>,
    pub discovered: u32,
}

#[derive(Debug)]
pub struct Peer {
    pub address: String,
    pub client: String,
    pub downloaded: u64,
    pub uploaded: u64,
}

pub fn version() -> String {
    // SAFETY: libtorrent returns a static, null-terminated version string.
    unsafe { CStr::from_ptr(ffi::shardis_lt_version()) }
        .to_string_lossy()
        .into_owned()
}

/// Validate the same metadata and non-padding layout used at startup, before
/// the application reserves files. No session, network or disk access needed.
pub fn validate(metadata: &[u8], info_hash: &str, layout: Vec<(u32, u64)>) -> Result<()> {
    let hash = parse_hash(info_hash)?;
    let files = selection(layout, &[])?;
    let info = ffi::Metadata::new(metadata, &hash, &files)?;
    // SAFETY: prepare only inspects the borrowed data during this call.
    ffi::call(|e| unsafe { ffi::shardis_lt_validate(&info, e) })
}

// Recover poisoned locks so Drop always unregisters native callbacks. No
// public operation mutates the native pointer until the handoff to stop.
fn lock<T>(mutex: &Mutex<T>) -> MutexGuard<'_, T> {
    mutex.lock().unwrap_or_else(|e| e.into_inner())
}

struct Io {
    storage: Arc<dyn Storage>,
    failure: Mutex<Option<String>>,
}

impl Io {
    fn run(&self, read: bool, op: impl FnOnce(&dyn Storage) -> Result<()>) -> c_int {
        // Contain application errors and panics on this side of the ABI.
        // A short read during the initial check means a missing piece.
        match catch_unwind(AssertUnwindSafe(|| {
            if let Err(e) = op(&*self.storage) {
                if read
                    && e.downcast_ref::<std::io::Error>()
                        .is_some_and(|e| e.kind() == std::io::ErrorKind::UnexpectedEof)
                {
                    return 1;
                }
                lock(&self.failure).get_or_insert_with(|| format!("{e:#}"));
                return 2;
            }
            0
        })) {
            Ok(code) => code,
            Err(_) => {
                *lock(&self.failure) = Some("Ошибка обработчика файлов libtorrent".into());
                2
            }
        }
    }

    fn check(&self) -> Result<()> {
        if let Some(message) = &*lock(&self.failure) {
            bail!("{message}");
        }
        Ok(())
    }
}

unsafe extern "C" fn read(
    context: *const c_void,
    index: u32,
    offset: u64,
    data: *mut u8,
    len: usize,
) -> c_int {
    // SAFETY: the active registration owns a strong Io reference. disk.cpp
    // grants exclusive access to a nonempty output buffer until we return.
    let (io, buf) = unsafe {
        data.write_bytes(0, len);
        (&*context.cast::<Io>(), slice::from_raw_parts_mut(data, len))
    };
    io.run(true, |s| s.read(index, offset, buf))
}

unsafe extern "C" fn write(
    context: *const c_void,
    index: u32,
    offset: u64,
    data: *const u8,
    len: usize,
) -> c_int {
    // SAFETY: same lifetime rule as read. The initialized block is borrowed
    // immutably and is never retained by the Rust adapter.
    let (io, buf) = unsafe { (&*context.cast::<Io>(), slice::from_raw_parts(data, len)) };
    io.run(false, |s| s.write(index, offset, buf))
}

struct NativeSession(NonNull<c_void>);

// SAFETY: libtorrent manages its own threads. Access from the application
// is serialized by the session mutex, including destruction of transfers.
unsafe impl Send for NativeSession {}

impl Drop for NativeSession {
    fn drop(&mut self) {
        // SAFETY: the last Session reference is gone, including all torrents.
        unsafe { ffi::shardis_lt_close(self.0.as_ptr()) }
    }
}

#[derive(Clone)]
pub struct Session(Arc<Mutex<NativeSession>>);

impl Session {
    /// Loopback sessions have no trackers, DHT, PEX or LAN discovery. Only
    /// local IPv4 peers can be specified in this mode.
    pub fn new(loopback: bool) -> Result<Self> {
        let mut ptr = ptr::null_mut();
        // SAFETY: open initializes the output pointer on success.
        ffi::call(|e| unsafe { ffi::shardis_lt_open(loopback.into(), &mut ptr, e) })?;
        let handle = NativeSession(NonNull::new(ptr).context("libtorrent session unavailable")?);
        Ok(Self(Arc::new(Mutex::new(handle))))
    }

    /// Zero if the session has not yet bound a port.
    pub fn listen_port(&self) -> u16 {
        // SAFETY: the mutex guard keeps this native session live during the call.
        unsafe { ffi::shardis_lt_port(lock(&self.0).0.as_ptr()) }
    }

    /// Session-wide limits in bytes/s, covering LAN and loopback as well.
    pub fn set_limits(
        &self,
        download_bps: Option<NonZeroU32>,
        upload_bps: Option<NonZeroU32>,
    ) -> Result<()> {
        // libtorrent reserves INT_MAX for its internal unlimited sentinel.
        let limit =
            |v: Option<NonZeroU32>| v.map_or(0, |v| v.get().min(i32::MAX as u32 - 1) as i32);
        // SAFETY: the settings call copies both rates, retaining no Rust data.
        ffi::call(|e| unsafe {
            ffi::shardis_lt_limits(
                lock(&self.0).0.as_ptr(),
                limit(download_bps),
                limit(upload_bps),
                e,
            )
        })
    }

    /// Rates currently applied to the global peer class (download, upload).
    /// A zero means unlimited.
    pub fn limits(&self) -> Result<(u32, u32)> {
        let (mut download, mut upload) = (0, 0);
        // SAFETY: the two output arguments are independently writable until return.
        ffi::call(|e| unsafe {
            ffi::shardis_lt_get_limits(lock(&self.0).0.as_ptr(), &mut download, &mut upload, e)
        })?;
        Ok((download, upload))
    }

    /// Check locally, then hold the transfer paused until resume(). Empty
    /// selection means every ordinary file. No resume bitmap is trusted.
    pub fn add(
        &self,
        metadata: &[u8],
        selected: &[u32],
        peers: &[SocketAddr],
        storage: Arc<dyn Storage>,
    ) -> Result<Torrent> {
        let hash = parse_hash(&storage.info_hash())?;
        let files = selection(storage.layout(), selected)?;
        let peers: Vec<_> = peers.iter().map(ffi::Endpoint::from).collect();
        let io = Arc::new(Io {
            storage,
            failure: Mutex::new(None),
        });
        let request = ffi::Request {
            info: ffi::Metadata::new(metadata, &hash, &files)?,
            peers: peers.as_ptr(),
            num_peers: peers.len(),
            callbacks: ffi::DiskCallbacks {
                context: Arc::as_ptr(&io).cast(),
                read,
                write,
            },
        };
        let mut ptr = ptr::null_mut();
        let mut shape = ffi::Shape::default();
        // SAFETY: metadata, digest, layout and endpoints are borrowed for
        // this call only. The callback context remains allocated until stop
        // revokes its registration. An unsuccessful add unregisters in C++.
        ffi::call(|e| unsafe {
            ffi::shardis_lt_add(lock(&self.0).0.as_ptr(), &request, &mut ptr, &mut shape, e)
        })?;
        let raw = NonNull::new(ptr).context("libtorrent handle unavailable")?;
        Ok(Torrent {
            session: self.clone(),
            active: Mutex::new(Some(Active { raw, shape, io })),
        })
    }
}

fn parse_hash(text: &str) -> Result<[u8; 20]> {
    ensure!(
        text.len() == 40 && text.as_bytes().iter().all(u8::is_ascii_hexdigit),
        "Неверный BTIH"
    );
    let mut hash = [0; 20];
    for (i, dst) in hash.iter_mut().enumerate() {
        *dst = u8::from_str_radix(&text[i * 2..i * 2 + 2], 16).context("Неверный BTIH")?;
    }
    Ok(hash)
}

fn selection(layout: Vec<(u32, u64)>, selected: &[u32]) -> Result<Vec<ffi::File>> {
    let mut requested = selected.to_vec();
    requested.sort_unstable();
    requested.dedup();
    let files: Vec<_> = layout
        .into_iter()
        .map(|(index, size)| ffi::File {
            index,
            size,
            selected: (requested.is_empty() || requested.binary_search(&index).is_ok()).into(),
        })
        .collect();
    ensure!(
        requested.is_empty() || files.iter().filter(|f| f.selected != 0).count() == requested.len(),
        "Файл отсутствует в раздаче"
    );
    Ok(files)
}

struct Active {
    raw: NonNull<c_void>,
    shape: ffi::Shape,
    io: Arc<Io>,
}

// SAFETY: only accessed while holding the transfer and session locks.
unsafe impl Send for Active {}

pub struct Torrent {
    session: Session,
    active: Mutex<Option<Active>>,
}

impl Torrent {
    fn with<T>(&self, f: impl FnOnce(*mut c_void, &ffi::Shape) -> Result<T>) -> Result<T> {
        let lock_active = lock(&self.active);
        let active = lock_active.as_ref().context("Торрент остановлен")?;
        let _session = lock(&self.session.0);
        active.io.check()?;
        let result = f(active.raw.as_ptr(), &active.shape);
        active.io.check()?;
        result
    }

    /// Remove from the session without deleting data. Wait for in-flight
    /// storage callbacks and revoke pending jobs, even on a native error.
    pub fn stop(&self) -> Result<()> {
        let mut guard = lock(&self.active);
        let Some(active) = guard.take() else {
            return Ok(());
        };
        let _session = lock(&self.session.0);
        // SAFETY: stop consumes the only native transfer handle exactly once.
        // The context in active.io remains live until unregister has returned.
        ffi::call(|e| unsafe { ffi::shardis_lt_stop(active.raw.as_ptr(), e) })
    }

    pub fn resume(&self) -> Result<()> {
        self.with(|ptr, _| {
            // SAFETY: with() guards this live transfer for the entire call.
            ffi::call(|e| unsafe { ffi::shardis_lt_resume(ptr, e) })
        })
    }

    pub fn stats(&self) -> Result<Stats> {
        self.with(|ptr, shape| {
            let mut s = ffi::Stats::default();
            let mut progress = vec![0; shape.num_files];
            // SAFETY: unique output buffers with explicit capacity, valid
            // until the native status call returns.
            ffi::call(|e| unsafe {
                ffi::shardis_lt_stats(ptr, &mut s, progress.as_mut_ptr(), progress.len(), e)
            })?;
            Ok(Stats {
                checking: s.checking != 0,
                paused: s.paused != 0,
                finished: s.finished != 0,
                progress_bytes: s.downloaded,
                uploaded_bytes: s.uploaded,
                file_progress: progress,
                download_bps: s.down.max(0) as u64,
                upload_bps: s.up.max(0) as u64,
                seeds: s.seeds.max(0) as u32,
                peers: s.peers.max(0) as u32,
                total_seeds: s.complete.try_into().ok(),
                total_peers: s.incomplete.try_into().ok(),
                discovered: s.discovered.max(0) as u32,
            })
        })
    }

    pub fn pieces(&self) -> Result<Vec<bool>> {
        self.with(|ptr, shape| {
            let mut bits = vec![0u8; shape.num_pieces];
            // SAFETY: only 0/1 bytes are copied into this bounded output.
            ffi::call(|e| unsafe {
                ffi::shardis_lt_pieces(ptr, bits.as_mut_ptr(), bits.len(), e)
            })?;
            Ok(bits.into_iter().map(|b| b != 0).collect())
        })
    }

    pub fn peers(&self) -> Result<Vec<Peer>> {
        self.with(|ptr, _| {
            let mut peers = Vec::new();
            // SAFETY: callbacks occur synchronously, one at a time, before
            // the vector is read or its stack slot goes out of scope.
            ffi::call(|e| unsafe {
                ffi::shardis_lt_peers(ptr, ptr::from_mut(&mut peers).cast(), append_peer, e)
            })?;
            Ok(peers)
        })
    }
}

impl Drop for Torrent {
    fn drop(&mut self) {
        let _ = self.stop();
    }
}

unsafe extern "C" fn append_peer(
    context: *mut c_void,
    address: *const u8,
    address_len: usize,
    client: *const u8,
    client_len: usize,
    downloaded: u64,
    uploaded: u64,
) -> c_int {
    let append = || {
        // SAFETY: shardis_lt_peers passes the borrowed vector context and two
        // contiguous string views for this callback. Neither is retained.
        let (peers, addr, name) = unsafe {
            (
                &mut *context.cast::<Vec<Peer>>(),
                slice::from_raw_parts(address, address_len),
                slice::from_raw_parts(client, client_len),
            )
        };
        peers.push(Peer {
            address: String::from_utf8_lossy(addr).into_owned(),
            client: String::from_utf8_lossy(name)
                .chars()
                .filter(|c| !c.is_control())
                .take(96)
                .collect(),
            downloaded,
            uploaded,
        });
    };
    catch_unwind(AssertUnwindSafe(append)).is_err().into()
}
