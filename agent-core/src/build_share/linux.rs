//! Linux shares blocks in place: the kernel locks both files, compares them,
//! and shares the blocks only if they match. No path, inode, or timestamp
//! changes, so programs using the file never notice.
//!
//! ponytail: files shared by an earlier pass are compared again when their
//! folder changes; ask `FS_IOC_FIEMAP` first if that reading ever matters.

use super::directory::{Directory, Stamp};
use super::walk::{Outcome, Shared};
use std::ffi::CStr;
use std::io::{Error, Result};
use std::os::fd::AsRawFd as _;
use std::path::Path;

/// `<linux/fs.h>`; not exported by the `libc` crate for every target.
const FIDEDUPERANGE: u64 = 0xC018_9436;
const FILE_DEDUPE_RANGE_DIFFERS: i32 = 1;
/// Largest range every supporting filesystem accepts in one call.
const MAX_RANGE_BYTES: u64 = 16 * 1024 * 1024;

#[repr(C)]
struct DedupeRange {
    source_offset: u64,
    source_length: u64,
    destination_count: u16,
    reserved1: u16,
    reserved2: u32,
    destination_fd: i64,
    destination_offset: u64,
    bytes_deduped: u64,
    status: i32,
    reserved3: u32,
}

/// Sharing in place needs no staging folder.
pub(super) struct Staging;

impl Staging {
    #[allow(clippy::unnecessary_wraps)] // Same signature as the macOS backend.
    pub fn open(_state: &Path) -> Result<Self> {
        Ok(Self)
    }
}

#[derive(Default)]
pub(super) struct Sharer {
    shared: Shared,
}

impl Sharer {
    pub fn new(_root: &Directory, _staging: &Staging) -> Self {
        Self::default()
    }

    pub fn share(
        &mut self,
        source: &Directory,
        directory: &Directory,
        _relative: &Path,
        name: &CStr,
        stamp: &Stamp,
    ) -> Result<Outcome> {
        let (Ok(source), Ok(target)) = (source.open_file(name), directory.open_file(name)) else {
            return Ok(Outcome::Different);
        };
        if Stamp::of(&target)? != *stamp {
            return Ok(Outcome::Busy);
        }
        let mut offset = 0;
        while offset < stamp.size {
            let mut range = DedupeRange {
                source_offset: offset,
                source_length: (stamp.size - offset).min(MAX_RANGE_BYTES),
                destination_count: 1,
                reserved1: 0,
                reserved2: 0,
                destination_fd: i64::from(target.as_raw_fd()),
                destination_offset: offset,
                bytes_deduped: 0,
                status: 0,
                reserved3: 0,
            };
            // SAFETY: `range` matches the kernel layout for one destination and
            // both descriptors stay open for the call.
            let status =
                unsafe { libc::ioctl(source.as_raw_fd(), FIDEDUPERANGE as _, &raw mut range) };
            if status != 0 {
                return unsupported_or(Error::last_os_error());
            }
            if range.status == FILE_DEDUPE_RANGE_DIFFERS {
                break;
            }
            if range.status < 0 {
                return unsupported_or(Error::from_raw_os_error(-range.status));
            }
            if range.bytes_deduped == 0 {
                break;
            }
            offset += range.bytes_deduped;
        }
        self.shared.bytes += offset.min(stamp.size);
        if offset < stamp.size {
            return Ok(Outcome::Different);
        }
        self.shared.files += 1;
        Ok(Outcome::Shared)
    }

    pub fn finish(self) -> Shared {
        self.shared
    }
}

fn unsupported_or(error: Error) -> Result<Outcome> {
    match error.raw_os_error() {
        Some(libc::EOPNOTSUPP | libc::ENOTTY | libc::ENOSYS) => Ok(Outcome::Unsupported),
        // Btrfs refuses single files this way, such as ones without copy-on-write.
        Some(libc::EINVAL | libc::EXDEV | libc::ETXTBSY) => Ok(Outcome::Different),
        _ => Err(error),
    }
}
