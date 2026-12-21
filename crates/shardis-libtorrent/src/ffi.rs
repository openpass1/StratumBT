//! Private C ABI. See native.cpp for the matching layouts and failure paths.
use std::{
    ffi::{c_char, c_int, c_void},
    marker::PhantomData,
    net::SocketAddr,
};

use anyhow::{Result, ensure};

#[repr(C)]
pub struct Error {
    message: [u8; 512],
}

pub fn call(f: impl FnOnce(*mut Error) -> c_int) -> Result<()> {
    let mut error = Error { message: [0; 512] };
    let status = f(&mut error);
    ensure!(status == 0, "libtorrent · {}", {
        let bytes = error.message.split(|&v| v == 0).next().unwrap_or_default();
        String::from_utf8_lossy(bytes)
    });
    Ok(())
}

#[repr(C)]
pub struct File {
    pub index: u32,
    pub selected: u32,
    pub size: u64,
}

#[repr(C)]
pub struct Endpoint {
    ip: [u8; 16],
    port: u16,
    family: u16,
    scope: u32,
}

impl From<&SocketAddr> for Endpoint {
    fn from(addr: &SocketAddr) -> Self {
        match addr {
            SocketAddr::V4(v4) => {
                let mut ip = [0; 16];
                ip[..4].copy_from_slice(&v4.ip().octets());
                Self {
                    ip,
                    port: v4.port(),
                    family: 4,
                    scope: 0,
                }
            }
            SocketAddr::V6(v6) => Self {
                ip: v6.ip().octets(),
                port: v6.port(),
                family: 6,
                scope: v6.scope_id(),
            },
        }
    }
}

#[repr(C)]
pub struct DiskCallbacks {
    pub context: *const c_void,
    pub read: unsafe extern "C" fn(*const c_void, u32, u64, *mut u8, usize) -> c_int,
    pub write: unsafe extern "C" fn(*const c_void, u32, u64, *const u8, usize) -> c_int,
}

#[repr(C)]
pub struct Metadata<'a> {
    metadata: *const u8,
    length: usize,
    hash: *const u8,
    files: *const File,
    num_files: usize,
    borrowed: PhantomData<&'a ()>,
}

impl<'a> Metadata<'a> {
    pub fn new(bytes: &'a [u8], hash: &'a [u8; 20], files: &'a [File]) -> Result<Self> {
        ensure!(
            !bytes.is_empty() && bytes.len() <= 32 * 1024 * 1024,
            "Недопустимый размер метаданных"
        );
        Ok(Self {
            metadata: bytes.as_ptr(),
            length: bytes.len(),
            hash: hash.as_ptr(),
            files: files.as_ptr(),
            num_files: files.len(),
            borrowed: PhantomData,
        })
    }
}

#[repr(C)]
pub struct Request<'a> {
    pub info: Metadata<'a>,
    pub peers: *const Endpoint,
    pub num_peers: usize,
    pub callbacks: DiskCallbacks,
}

#[derive(Default)]
#[repr(C)]
pub struct Shape {
    pub num_files: usize,
    pub num_pieces: usize,
}

#[derive(Default)]
#[repr(C)]
pub struct Stats {
    pub downloaded: u64,
    pub uploaded: u64,
    pub down: i32,
    pub up: i32,
    pub seeds: i32,
    pub peers: i32,
    pub complete: i32,
    pub incomplete: i32,
    pub discovered: i32,
    pub checking: u8,
    pub paused: u8,
    pub finished: u8,
}

pub type PeerCallback =
    unsafe extern "C" fn(*mut c_void, *const u8, usize, *const u8, usize, u64, u64) -> c_int;

unsafe extern "C" {
    pub fn shardis_lt_version() -> *const c_char;
    pub fn shardis_lt_validate(metadata: *const Metadata<'_>, error: *mut Error) -> c_int;
    pub fn shardis_lt_open(local: c_int, session: *mut *mut c_void, error: *mut Error) -> c_int;
    pub fn shardis_lt_close(session: *mut c_void);
    pub fn shardis_lt_port(session: *mut c_void) -> u16;
    pub fn shardis_lt_limits(
        session: *mut c_void,
        download: c_int,
        upload: c_int,
        error: *mut Error,
    ) -> c_int;
    pub fn shardis_lt_get_limits(
        session: *mut c_void,
        download: *mut u32,
        upload: *mut u32,
        error: *mut Error,
    ) -> c_int;
    pub fn shardis_lt_add(
        session: *mut c_void,
        request: *const Request<'_>,
        torrent: *mut *mut c_void,
        shape: *mut Shape,
        error: *mut Error,
    ) -> c_int;
    pub fn shardis_lt_stop(torrent: *mut c_void, error: *mut Error) -> c_int;
    pub fn shardis_lt_resume(torrent: *mut c_void, error: *mut Error) -> c_int;
    pub fn shardis_lt_stats(
        torrent: *mut c_void,
        stats: *mut Stats,
        progress: *mut u64,
        count: usize,
        error: *mut Error,
    ) -> c_int;
    pub fn shardis_lt_pieces(
        torrent: *mut c_void,
        result: *mut u8,
        count: usize,
        error: *mut Error,
    ) -> c_int;
    pub fn shardis_lt_peers(
        torrent: *mut c_void,
        context: *mut c_void,
        append: PeerCallback,
        error: *mut Error,
    ) -> c_int;
}
