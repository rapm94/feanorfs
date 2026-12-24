//! No-follow directory access that keeps only one descriptor per open tree,
//! so deep dependency folders fit the 256-descriptor default on macOS.

use std::ffi::{CStr, CString, OsStr};
use std::fs::File;
use std::io::{Error, ErrorKind, Result};
use std::os::fd::{AsRawFd as _, FromRawFd as _, IntoRawFd as _, RawFd};
use std::os::unix::ffi::OsStrExt as _;
use std::os::unix::fs::OpenOptionsExt as _;
use std::path::Path;
use std::time::{SystemTime, UNIX_EPOCH};

pub(super) struct Directory(File);

/// Tells whether a file was replaced, written, or given other permissions.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub(super) struct Stamp {
    pub device: u64,
    pub inode: u64,
    pub size: u64,
    pub modified: (i64, i64),
    changed: (i64, i64),
    mode: u32,
    links: u64,
}

pub(super) enum Kind {
    Directory,
    File,
}

impl Directory {
    pub fn open(path: &Path) -> Result<Self> {
        std::fs::OpenOptions::new()
            .read(true)
            .custom_flags(libc::O_DIRECTORY | libc::O_NOFOLLOW)
            .open(path)
            .map(Self)
    }

    /// Opens a directory below this one without following any symlink.
    pub fn descend(&self, relative: &Path) -> Result<Self> {
        if relative.as_os_str().is_empty() {
            return open_at(self.fd(), c".", libc::O_DIRECTORY).map(Self);
        }
        // One call per directory instead of one per path component.
        #[cfg(target_os = "macos")]
        {
            let path = c_string(relative.as_os_str())?;
            open_with(self.fd(), &path, libc::O_DIRECTORY | libc::O_NOFOLLOW_ANY).map(Self)
        }
        #[cfg(not(target_os = "macos"))]
        {
            let mut current: Option<File> = None;
            for component in relative.components() {
                let name = c_string(component.as_os_str())?;
                let parent = current.as_ref().unwrap_or(&self.0).as_raw_fd();
                current = Some(open_at(parent, &name, libc::O_DIRECTORY)?);
            }
            current
                .map(Self)
                .ok_or_else(|| Error::from(ErrorKind::InvalidInput))
        }
    }

    pub fn open_file(&self, name: &CStr) -> Result<File> {
        open_at(self.fd(), name, libc::O_NONBLOCK)
    }

    pub fn stat(&self, name: &CStr) -> Result<libc::stat> {
        let mut stat = std::mem::MaybeUninit::<libc::stat>::uninit();
        // SAFETY: the descriptor and name are valid and `stat` is written on success.
        let status = unsafe {
            libc::fstatat(
                self.fd(),
                name.as_ptr(),
                stat.as_mut_ptr(),
                libc::AT_SYMLINK_NOFOLLOW,
            )
        };
        if status != 0 {
            return Err(Error::last_os_error());
        }
        // SAFETY: `fstatat` succeeded.
        Ok(unsafe { stat.assume_init() })
    }

    /// Names of the regular files and directories inside, in no fixed order.
    pub fn entries(&self) -> Result<Vec<(CString, Kind)>> {
        let stream = open_at(self.fd(), c".", libc::O_DIRECTORY)?.into_raw_fd();
        // SAFETY: `fdopendir` takes over the descriptor only when it succeeds.
        let stream = unsafe {
            let handle = libc::fdopendir(stream);
            if handle.is_null() {
                let error = Error::last_os_error();
                drop(File::from_raw_fd(stream));
                return Err(error);
            }
            handle
        };
        let mut entries = Vec::new();
        loop {
            // SAFETY: `stream` stays open until `closedir`; the entry is copied
            // before the next `readdir`.
            let entry = unsafe { libc::readdir(stream) };
            if entry.is_null() {
                break;
            }
            // SAFETY: a non-null entry holds a NUL-terminated name.
            let (name, kind) = unsafe {
                (
                    CStr::from_ptr((*entry).d_name.as_ptr()).to_owned(),
                    (*entry).d_type,
                )
            };
            if matches!(name.to_bytes(), b"." | b"..") {
                continue;
            }
            let kind = match kind {
                libc::DT_DIR => Kind::Directory,
                libc::DT_REG => Kind::File,
                // Some Linux filesystems leave the type out of the listing.
                libc::DT_UNKNOWN => {
                    match self.stat(&name).map(|stat| stat.st_mode & libc::S_IFMT) {
                        Ok(libc::S_IFDIR) => Kind::Directory,
                        Ok(libc::S_IFREG) => Kind::File,
                        _ => continue,
                    }
                }
                _ => continue,
            };
            entries.push((name, kind));
        }
        // SAFETY: the stream is open and not used again.
        unsafe { libc::closedir(stream) };
        Ok(entries)
    }

    pub fn file(&self) -> &File {
        &self.0
    }

    pub fn fd(&self) -> RawFd {
        self.0.as_raw_fd()
    }
}

fn open_at(parent: RawFd, name: &CStr, flags: libc::c_int) -> Result<File> {
    open_with(parent, name, libc::O_NOFOLLOW | flags)
}

fn open_with(parent: RawFd, name: &CStr, flags: libc::c_int) -> Result<File> {
    let flags = libc::O_RDONLY | libc::O_CLOEXEC | flags;
    // SAFETY: the parent descriptor and name are valid for the call.
    let descriptor = unsafe { libc::openat(parent, name.as_ptr(), flags) };
    if descriptor < 0 {
        return Err(Error::last_os_error());
    }
    // SAFETY: `openat` returned a new descriptor owned by nobody else.
    Ok(unsafe { File::from_raw_fd(descriptor) })
}

fn c_string(name: &OsStr) -> Result<CString> {
    CString::new(name.as_bytes()).map_err(|error| Error::new(ErrorKind::InvalidInput, error))
}

impl Stamp {
    // Field widths differ between the supported Unix targets.
    #[allow(clippy::unnecessary_cast, clippy::cast_sign_loss)]
    pub fn new(stat: &libc::stat) -> Self {
        Self {
            device: stat.st_dev as u64,
            inode: stat.st_ino as u64,
            size: stat.st_size as u64,
            modified: (stat.st_mtime as i64, stat.st_mtime_nsec as i64),
            changed: (stat.st_ctime as i64, stat.st_ctime_nsec as i64),
            mode: stat.st_mode as u32,
            links: stat.st_nlink as u64,
        }
    }

    pub fn of(file: &File) -> Result<Self> {
        use std::os::unix::fs::MetadataExt as _;

        let metadata = file.metadata()?;
        Ok(Self {
            device: metadata.dev(),
            inode: metadata.ino(),
            size: metadata.len(),
            modified: (metadata.mtime(), metadata.mtime_nsec()),
            changed: (metadata.ctime(), metadata.ctime_nsec()),
            mode: metadata.mode(),
            links: metadata.nlink(),
        })
    }

    /// Whether this is `earlier` after at most a rename, which moves only the
    /// change time.
    #[cfg(target_os = "macos")]
    pub fn is_unmodified(&self, earlier: &Self) -> bool {
        Self {
            changed: earlier.changed,
            ..*self
        } == *earlier
    }

    pub fn older_than(&self, cutoff: (i64, i64)) -> bool {
        self.modified <= cutoff && self.changed <= cutoff
    }
}

pub(super) fn timestamp(time: SystemTime) -> (i64, i64) {
    let since_epoch = time.duration_since(UNIX_EPOCH).unwrap_or_default();
    (
        i64::try_from(since_epoch.as_secs()).unwrap_or(i64::MAX),
        i64::from(since_epoch.subsec_nanos()),
    )
}
