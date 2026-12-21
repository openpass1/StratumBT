//! Pick the higher automatic upload budget only on a fixed local volume
//! whose storage driver explicitly reports no seek penalty. Unsupported
//! media and failed queries keep the conservative budget.
use std::path::Path;

/// An idle session reflects the default folder. Once any transfer starts,
/// its actual destination takes precedence over that preference.
pub(crate) fn all_ssd(default_ssd: bool, mut active: impl ExactSizeIterator<Item = bool>) -> bool {
    if active.len() == 0 {
        default_ssd
    } else {
        active.all(|ssd| ssd)
    }
}

#[test]
fn slowest_active_destination_controls_the_shared_limit() {
    assert!(all_ssd(true, [].into_iter()));
    assert!(!all_ssd(false, [].into_iter()));
    assert!(all_ssd(false, [true, true].into_iter()));
    assert!(!all_ssd(true, [false].into_iter()));
    assert!(!all_ssd(true, [true, false].into_iter()));
    assert!(!all_ssd(false, [false, true].into_iter()));
}

#[cfg(not(windows))]
pub(crate) fn is_ssd(_path: &Path) -> bool {
    false
}

#[cfg(windows)]
pub(crate) fn is_ssd(path: &Path) -> bool {
    volume_without_seek_penalty(path).unwrap_or(false)
}

#[cfg(windows)]
#[allow(unsafe_code)]
fn volume_without_seek_penalty(path: &Path) -> Option<bool> {
    use std::{
        ffi::OsString,
        fs::OpenOptions,
        os::windows::{
            ffi::{OsStrExt, OsStringExt},
            fs::OpenOptionsExt,
            io::AsRawHandle,
        },
        path::{Component, Prefix},
        ptr::{from_mut, from_ref, null_mut},
    };
    use windows_sys::Win32::{
        Storage::FileSystem::{
            GetDriveTypeW, GetVolumeNameForVolumeMountPointW, GetVolumePathNameW,
        },
        System::{
            IO::DeviceIoControl,
            Ioctl::{
                DEVICE_SEEK_PENALTY_DESCRIPTOR, IOCTL_STORAGE_QUERY_PROPERTY,
                PropertyStandardQuery, STORAGE_PROPERTY_QUERY, StorageDeviceSeekPenaltyProperty,
            },
            WindowsProgramming::DRIVE_FIXED,
        },
    };

    // Do not probe a network share or resolve a relative path against the
    // program directory. Both ordinary DOS paths and canonical paths work.
    let Component::Prefix(prefix) = path.components().next()? else {
        return None;
    };
    if !path.is_absolute() || !matches!(prefix.kind(), Prefix::Disk(_) | Prefix::VerbatimDisk(_)) {
        return None;
    }
    let mut name: Vec<_> = path.as_os_str().encode_wide().collect();
    if name.contains(&0) {
        return None;
    }
    name.push(0);

    // A directory on C: can itself be the mount point of a different disk.
    // Ask Windows for the full mount path and then the volume GUID.
    let mut mount = vec![0u16; 32_768];
    let mut guid = [0u16; 50];
    // SAFETY: name is NUL terminated. Both writable buffers remain live and
    // use lengths in wide characters. Successful calls produce terminated paths.
    unsafe {
        if GetVolumePathNameW(name.as_ptr(), mount.as_mut_ptr(), mount.len() as u32) == 0
            || GetDriveTypeW(mount.as_ptr()) != DRIVE_FIXED
            || GetVolumeNameForVolumeMountPointW(
                mount.as_ptr(),
                guid.as_mut_ptr(),
                guid.len() as u32,
            ) == 0
        {
            return None;
        }
    }
    // Open the volume itself (no trailing slash). Request no read/write
    // access, just the metadata query, and close the handle on return.
    let end = guid.iter().position(|&c| c == 0)?;
    let device = OsString::from_wide(guid[..end].strip_suffix(&[b'\\' as u16])?);
    let volume = OpenOptions::new().access_mode(0).open(device).ok()?;
    let query = STORAGE_PROPERTY_QUERY {
        PropertyId: StorageDeviceSeekPenaltyProperty,
        QueryType: PropertyStandardQuery,
        ..Default::default()
    };
    // Use bytes for the output so an invalid driver BOOLEAN can never be
    // interpreted as a Rust bool. An incomplete response is inconclusive.
    let mut data = [0xffu8; size_of::<DEVICE_SEEK_PENALTY_DESCRIPTOR>()];
    let mut received = 0;
    // SAFETY: the File owns the live handle. The synchronous query uses
    // disjoint input and output buffers with their exact sizes in bytes.
    let ok = unsafe {
        DeviceIoControl(
            volume.as_raw_handle(),
            IOCTL_STORAGE_QUERY_PROPERTY,
            from_ref(&query).cast(),
            size_of_val(&query) as u32,
            data.as_mut_ptr().cast(),
            data.len() as u32,
            from_mut(&mut received),
            null_mut(),
        )
    };
    if ok == 0 || received as usize != data.len() {
        return None;
    }
    Some(reports_no_seek_penalty(&data))
}

// DEVICE_SEEK_PENALTY_DESCRIPTOR starts with two ULONG byte counts
// (Version and Size), followed by the single-byte IncursSeekPenalty.
#[cfg(any(windows, test))]
fn reports_no_seek_penalty(data: &[u8]) -> bool {
    let size = (data.len() as u32).to_le_bytes();
    data.starts_with(&size) && data.get(4..8) == Some(&size[..]) && data.get(8) == Some(&0)
}

#[test]
fn only_a_complete_no_penalty_descriptor_raises_the_limit() {
    let mut descriptor = [12, 0, 0, 0, 12, 0, 0, 0, 0, 0, 0, 0];
    assert!(reports_no_seek_penalty(&descriptor));
    assert!(!reports_no_seek_penalty(&descriptor[..8]));
    assert!(!reports_no_seek_penalty(&[0; 12]));
    descriptor[8] = 1;
    assert!(!reports_no_seek_penalty(&descriptor));
    descriptor[8] = 0xff;
    assert!(!reports_no_seek_penalty(&descriptor));
}

#[test]
fn unknown_paths_never_raise_the_limit() {
    for path in ["", "relative", r"\\server\share\folder", "C:\\bad\0folder"] {
        assert!(!is_ssd(Path::new(path)));
    }
}
