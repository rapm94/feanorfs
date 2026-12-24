//! macOS has no in-place sharing call, so an identical file is replaced by a
//! copy-on-write clone in one atomic swap.
//!
//! The danger is a program that opened the old file earlier and writes to it
//! after the swap: its edit would land in a file without a path. Therefore
//! - files that were ever rewritten in place, such as databases and logs, are
//!   left alone, on top of the quiet period every file must pass;
//! - clones are prepared first, then small groups are swapped within
//!   milliseconds, leaving out files somebody holds open for writing;
//! - old files wait in a staging folder in FeanorFS's own state and are deleted
//!   only if, at the end, they are unchanged and nobody can write to them. The
//!   others are swapped back;
//! - a staged file that may hold an edit found nowhere else is never deleted,
//!   not even after a crash. It is kept and its place is logged.
//!
//! Two limits remain. Writers running as another user are invisible to these
//! checks. And when a program deletes a file in the same microseconds as its
//! swap, macOS can let both succeed, which leaves the unchanged clone behind.
//!
//! ponytail: works on the volume that holds FeanorFS's state; other volumes
//! need a staging folder of their own.

use super::directory::{timestamp, Directory, Stamp};
use super::walk::{Outcome, Shared};
use std::cell::Cell;
use std::collections::{BTreeMap, HashSet};
use std::ffi::{c_int, c_void, CStr, CString};
use std::fs::{File, FileTimes};
use std::io::{Error, ErrorKind, Read as _, Result};
use std::os::fd::AsRawFd as _;
use std::os::unix::fs::{DirBuilderExt as _, MetadataExt as _};
use std::path::{Path, PathBuf};
use std::time::{Duration, SystemTime};

const STAGING_FOLDER: &str = "build-share-staging";
/// First letter of a staged file that must not be deleted; others start with `s`.
const KEPT: u8 = b'k';
/// Keeps the time between a swap and the first check in the milliseconds.
const MAX_BATCH: usize = 64;
const MAX_SWAPPED: usize = 4_096;
/// A file modified this long after its creation was rewritten in place.
const WRITE_ONCE_PERIOD: Duration = Duration::from_secs(60);
const COMPARE_BYTES: usize = 256 * 1024;
/// Longer lists or values are rare; files with them are left alone.
const MAX_ATTRIBUTE_BYTES: usize = 4_096;

/// `<sys/clonefile.h>` and `<sys/attr.h>`; not exported by the `libc` crate.
const CLONE_NOFOLLOW: u32 = 0x0001;
const CLONE_NOOWNERCOPY: u32 = 0x0002;
const ATTR_CMNEXT_PRIVATESIZE: u32 = 0x0000_0008;
const ATTR_CMNEXT_CLONEID: u32 = 0x0000_0100;

/// Holds clones before a swap and old files after it.
pub(super) struct Staging {
    path: PathBuf,
    directory: Directory,
    next: Cell<u64>,
}

impl Staging {
    /// Creates the folder after dealing with what an interrupted pass left. The
    /// caller holds the lock that allows one pass at a time.
    pub fn open(state: &Path) -> Result<Self> {
        let path = state.join(STAGING_FOLDER);
        clear(&path)?;
        std::fs::DirBuilder::new().mode(0o700).create(&path)?;
        Ok(Self {
            directory: Directory::open(&path)?,
            path,
            next: Cell::new(0),
        })
    }

    /// A free name that still tells which file it was.
    fn name_for(&self, name: &CStr) -> Result<CString> {
        let number = self.next.replace(self.next.get() + 1);
        let mut staged = format!("s{number}-").into_bytes();
        staged.extend_from_slice(name.to_bytes());
        CString::new(staged).map_err(Error::other)
    }
}

impl Drop for Staging {
    fn drop(&mut self) {
        if let Err(error) = clear(&self.path) {
            tracing::warn!("cannot clear {}: {error}", self.path.display());
        }
    }
}

/// Deletes staged files that cannot hold anything new. A file marked as kept,
/// written since the folder was created, or still open for writing may be the
/// only copy of an edit, so the folder is then kept under another name.
fn clear(path: &Path) -> Result<()> {
    let directory = match Directory::open(path) {
        Err(error) if error.kind() == ErrorKind::NotFound => return Ok(()),
        directory => directory?,
    };
    let entries = directory.entries()?;
    if !entries.is_empty() {
        let created = timestamp(directory.file().metadata()?.created()?);
        let writable = open_or_mapped_files();
        for (name, _) in entries {
            let removable = !name.to_bytes().starts_with(&[KEPT])
                && directory.stat(&name).is_ok_and(|stat| {
                    let stamp = Stamp::new(&stat);
                    stamp.modified <= created && !is_writable(&writable, &stamp)
                });
            // What cannot be deleted must not stop later passes either.
            if removable {
                if let Err(error) = unlink(&directory, &name) {
                    tracing::debug!("cannot delete staged {name:?}: {error}");
                }
            }
        }
    }
    match std::fs::remove_dir(path) {
        Err(error) if error.kind() == ErrorKind::DirectoryNotEmpty => {
            let (seconds, nanoseconds) = timestamp(SystemTime::now());
            let kept = path.with_file_name(format!("build-share-kept-{seconds}-{nanoseconds}"));
            std::fs::rename(path, &kept)?;
            tracing::warn!(
                "a program may have written to build files while they were being shared; those versions are kept in {}",
                kept.display()
            );
            Ok(())
        }
        removed => removed,
    }
}

/// A finished clone in the staging folder and the file it may replace.
struct Candidate {
    staged: CString,
    directory: PathBuf,
    name: CString,
    old: Stamp,
    new: Stamp,
    private_bytes: u64,
}

/// A candidate after its swap, with the stamp of the old file, whose change
/// time moved with the swap.
type Swapped = (Candidate, Stamp);

pub(super) struct Sharer<'a> {
    root: &'a Directory,
    staging: &'a Staging,
    prepared: Vec<Candidate>,
    swapped: Vec<Swapped>,
    buffers: (Vec<u8>, Vec<u8>),
    shared: Shared,
}

impl<'a> Sharer<'a> {
    pub fn new(root: &'a Directory, staging: &'a Staging) -> Self {
        Self {
            root,
            staging,
            prepared: Vec::new(),
            swapped: Vec::new(),
            buffers: (vec![0; COMPARE_BYTES], vec![0; COMPARE_BYTES]),
            shared: Shared::default(),
        }
    }

    pub fn share(
        &mut self,
        source: &Directory,
        directory: &Directory,
        relative: &Path,
        name: &CStr,
        stamp: &Stamp,
    ) -> Result<Outcome> {
        let source = source.open_file(name)?;
        let mut target = directory.open_file(name)?;
        if Stamp::of(&target)? != *stamp {
            return Ok(Outcome::Busy);
        }
        let from = match Blocks::of(&source) {
            // Other filesystems do not know these attributes.
            Err(error) if error.raw_os_error() == Some(libc::EINVAL) => {
                return Ok(Outcome::Unsupported);
            }
            from => from?,
        };
        let to = Blocks::of(&target)?;
        if from.clone_id != 0 && from.clone_id == to.clone_id {
            return Ok(Outcome::Shared);
        }
        // Flagged files may be immutable, compressed, or cloud placeholders.
        if from.access_list
            || to.access_list
            || has_flags(&source)?
            || has_flags(&target)?
            || was_rewritten(&target)?
        {
            return Ok(Outcome::Different);
        }
        let staged = self.staging.name_for(name)?;
        // SAFETY: both descriptors and the name stay valid for the call.
        let status = unsafe {
            libc::fclonefileat(
                source.as_raw_fd(),
                self.staging.directory.fd(),
                staged.as_ptr(),
                CLONE_NOFOLLOW | CLONE_NOOWNERCOPY,
            )
        };
        if status != 0 {
            let error = Error::last_os_error();
            return match error.raw_os_error() {
                Some(libc::ENOTSUP | libc::EXDEV) => Ok(Outcome::Unsupported),
                _ => Err(error),
            };
        }
        let prepared = self.prepare(&mut target, &staged);
        let Ok(Some(new)) = prepared else {
            unlink(&self.staging.directory, &staged)?;
            return prepared.map(|_| Outcome::Different);
        };
        self.prepared.push(Candidate {
            staged,
            directory: relative.to_path_buf(),
            name: name.to_owned(),
            old: *stamp,
            new,
            private_bytes: to.private_bytes,
        });
        if self.prepared.len() >= MAX_BATCH {
            self.swap_prepared();
        }
        if self.swapped.len() >= MAX_SWAPPED {
            self.release();
        }
        Ok(Outcome::Shared)
    }

    pub fn finish(mut self) -> Shared {
        self.swap_prepared();
        self.release();
        self.shared
    }

    /// Makes the staged clone indistinguishable from the target. Returns its
    /// identity, or `None` when the contents or attributes cannot match.
    fn prepare(&mut self, target: &mut File, staged: &CStr) -> Result<Option<Stamp>> {
        // A private clone cannot change any more, unlike the source.
        let mut clone = self.staging.directory.open_file(staged)?;
        if same_content(&mut clone, target, &mut self.buffers)? && copy_attributes(target, &clone)?
        {
            Stamp::of(&clone).map(Some)
        } else {
            Ok(None)
        }
    }

    /// Swaps in the prepared clones, except where somebody writes to the file.
    /// Clones that stay behind go when the staging folder is cleared.
    pub(super) fn swap_prepared(&mut self) {
        let prepared = std::mem::take(&mut self.prepared);
        if prepared.is_empty() {
            return;
        }
        let writable = open_files();
        let mut swapped = Vec::with_capacity(prepared.len());
        for candidate in prepared {
            let staging = &self.staging.directory;
            if is_writable(&writable, &candidate.old) {
                self.shared.busy = true;
                // No program ever saw this clone.
                if let Err(error) = unlink(staging, &candidate.staged) {
                    tracing::debug!("cannot delete a staged clone: {error}");
                }
                continue;
            }
            match swap_in(self.root, staging, &candidate) {
                Ok(Some(old)) => {
                    swapped.push((candidate, old));
                    continue;
                }
                Ok(None) => self.shared.busy = true,
                Err(error) => {
                    // Trying again does not help in a read-only directory.
                    self.shared.busy |= error.kind() != ErrorKind::PermissionDenied;
                    tracing::debug!("cannot replace {:?}: {error}", candidate.name);
                }
            }
            keep_displaced(staging, &candidate);
        }
        // Writers that opened a file just before its swap show up now.
        let swapped = self.put_back_written(swapped, &open_files());
        self.swapped.extend(swapped);
    }

    /// Deletes the old files that are still unchanged and that nobody can write
    /// to any more, and puts the others back.
    pub(super) fn release(&mut self) {
        let swapped = std::mem::take(&mut self.swapped);
        if swapped.is_empty() {
            return;
        }
        for (candidate, _) in self.put_back_written(swapped, &open_or_mapped_files()) {
            match unlink(&self.staging.directory, &candidate.staged) {
                Ok(()) => {
                    self.shared.files += 1;
                    self.shared.bytes += candidate.private_bytes;
                }
                Err(error) => tracing::debug!("cannot remove a replaced build file: {error}"),
            }
        }
    }

    fn put_back_written(
        &mut self,
        mut swapped: Vec<Swapped>,
        writable: &Result<OpenFiles>,
    ) -> Vec<Swapped> {
        let staging = &self.staging.directory;
        swapped.retain(|(candidate, old)| {
            let unchanged = staging
                .stat(&candidate.staged)
                .is_ok_and(|stat| Stamp::new(&stat) == *old);
            if unchanged && !is_writable(writable, old) {
                return true;
            }
            self.shared.busy = true;
            if let Err(error) = restore(self.root, staging, candidate) {
                tracing::warn!("cannot put {:?} back: {error}", candidate.name);
            }
            keep_displaced(staging, candidate);
            false
        });
        swapped
    }
}

/// Returns the old file's stamp once the clone took its place, or `None` when
/// the target changed since the clone was prepared.
fn swap_in(root: &Directory, staging: &Directory, candidate: &Candidate) -> Result<Option<Stamp>> {
    let directory = root.descend(&candidate.directory)?;
    if Stamp::new(&directory.stat(&candidate.name)?) != candidate.old {
        return Ok(None);
    }
    swap(staging, candidate, &directory)?;
    let old = Stamp::new(&staging.stat(&candidate.staged)?);
    if old.is_unmodified(&candidate.old) {
        return Ok(Some(old));
    }
    // Someone changed or replaced the target at the last moment.
    put_back(staging, candidate, &directory)?;
    Ok(None)
}

/// Puts the old file back unless its replacement was changed, moved, or
/// deleted.
fn restore(root: &Directory, staging: &Directory, candidate: &Candidate) -> Result<()> {
    let restored = root.descend(&candidate.directory).and_then(|directory| {
        let current = Stamp::new(&directory.stat(&candidate.name)?);
        if !current.is_unmodified(&candidate.new) {
            return Ok(());
        }
        put_back(staging, candidate, &directory)
    });
    match restored {
        Err(error) if error.kind() == ErrorKind::NotFound => Ok(()),
        restored => restored,
    }
}

/// Swaps the clone out again. If something else comes out, it replaced the
/// clone meanwhile, is newer than the old file, and goes back in.
fn put_back(staging: &Directory, candidate: &Candidate, directory: &Directory) -> Result<()> {
    swap(staging, candidate, directory)?;
    if !Stamp::new(&staging.stat(&candidate.staged)?).is_unmodified(&candidate.new) {
        swap(staging, candidate, directory)?;
    }
    Ok(())
}

/// Marks the staged file as kept unless it is the clone: it then came from the
/// build folder, may hold an edit, and found no way back.
fn keep_displaced(staging: &Directory, candidate: &Candidate) {
    let kept = staging.stat(&candidate.staged).and_then(|stat| {
        if Stamp::new(&stat).is_unmodified(&candidate.new) {
            return Ok(());
        }
        let mut name = candidate.staged.to_bytes().to_vec();
        name[0] = KEPT;
        let name = CString::new(name).map_err(Error::other)?;
        // SAFETY: the descriptor and names stay valid for the call.
        check(unsafe {
            libc::renameat(
                staging.fd(),
                candidate.staged.as_ptr(),
                staging.fd(),
                name.as_ptr(),
            )
        })
    });
    if let Err(error) = kept {
        tracing::warn!("cannot keep a version of {:?}: {error}", candidate.name);
    }
}

/// Package managers compare directory times with their lockfiles, and a swap
/// adds or removes no entry, so the directory keeps its time. If another program
/// added or removed an entry meanwhile, the new time stays; one that replaced an
/// entry in the same instant goes unnoticed.
fn swap(staging: &Directory, candidate: &Candidate, directory: &Directory) -> Result<()> {
    let before = directory.file().metadata()?;
    let modified = before.modified()?;
    // SAFETY: descriptors and names stay valid for the call.
    check(unsafe {
        libc::renameatx_np(
            staging.fd(),
            candidate.staged.as_ptr(),
            directory.fd(),
            candidate.name.as_ptr(),
            libc::RENAME_SWAP,
        )
    })?;
    // The swap happened, so a failure here must not look like a failed swap.
    let restored = directory.file().metadata().and_then(|after| {
        // APFS counts the entries of a directory as its links.
        if after.nlink() != before.nlink() {
            return Ok(());
        }
        let times = FileTimes::new().set_modified(modified);
        directory.file().set_times(times)
    });
    if let Err(error) = restored {
        tracing::debug!("cannot restore a directory time: {error}");
    }
    Ok(())
}

fn unlink(directory: &Directory, name: &CStr) -> Result<()> {
    // SAFETY: the descriptor and name stay valid for the call.
    check(unsafe { libc::unlinkat(directory.fd(), name.as_ptr(), 0) })
}

fn check(status: c_int) -> Result<()> {
    if status == 0 {
        Ok(())
    } else {
        Err(Error::last_os_error())
    }
}

fn same_content(
    left: &mut File,
    right: &mut File,
    buffers: &mut (Vec<u8>, Vec<u8>),
) -> Result<bool> {
    let mut remaining = left.metadata()?.len();
    if right.metadata()?.len() != remaining {
        return Ok(false);
    }
    while remaining > 0 {
        let length = usize::try_from(remaining).map_or(COMPARE_BYTES, |all| all.min(COMPARE_BYTES));
        let (left_bytes, right_bytes) = (&mut buffers.0[..length], &mut buffers.1[..length]);
        for (file, bytes) in [
            (&mut *left, &mut *left_bytes),
            (&mut *right, &mut *right_bytes),
        ] {
            match file.read_exact(bytes) {
                Err(error) if error.kind() == ErrorKind::UnexpectedEof => return Ok(false),
                read => read?,
            }
        }
        if left_bytes != right_bytes {
            return Ok(false);
        }
        remaining -= length as u64;
    }
    Ok(true)
}

/// Gives the clone the target's permissions, extended attributes, and times.
/// Returns false when something could not be kept.
fn copy_attributes(target: &File, clone: &File) -> Result<bool> {
    use std::os::macos::fs::FileTimesExt as _;

    // SAFETY: both descriptors stay open and no copy state is passed.
    check(unsafe {
        libc::fcopyfile(
            target.as_raw_fd(),
            clone.as_raw_fd(),
            std::ptr::null_mut(),
            libc::COPYFILE_STAT | libc::COPYFILE_XATTR,
        )
    })?;
    let wanted = target.metadata()?;
    clone.set_times(
        FileTimes::new()
            .set_created(wanted.created()?)
            .set_modified(wanted.modified()?)
            .set_accessed(wanted.accessed()?),
    )?;
    let kept = clone.metadata()?;
    let of = |file: &std::fs::Metadata| {
        let modified = (file.mtime(), file.mtime_nsec());
        (file.uid(), file.gid(), file.mode(), modified)
    };
    // The staging folder may pass an access list on to the clone, and macOS
    // rewrites some attributes, such as quarantine, instead of copying them.
    Ok(of(&kept) == of(&wanted)
        && !Blocks::of(clone)?.access_list
        && extended_attributes(clone)? == extended_attributes(target)?)
}

fn extended_attributes(file: &File) -> Result<BTreeMap<CString, Vec<u8>>> {
    let read = |length: isize, mut bytes: Vec<u8>| {
        bytes.truncate(usize::try_from(length).map_err(|_| Error::last_os_error())?);
        Ok::<_, Error>(bytes)
    };
    let mut names = vec![0_u8; MAX_ATTRIBUTE_BYTES];
    // SAFETY: the buffer holds as many bytes as stated.
    let length =
        unsafe { libc::flistxattr(file.as_raw_fd(), names.as_mut_ptr().cast(), names.len(), 0) };
    let names = read(length, names)?;
    names
        .split_inclusive(|byte| *byte == 0)
        .filter_map(|name| CStr::from_bytes_with_nul(name).ok())
        // The system itself records which app created a file.
        .filter(|name| *name != c"com.apple.provenance")
        .map(|name| {
            let mut value = vec![0_u8; MAX_ATTRIBUTE_BYTES];
            // SAFETY: the name is terminated and the buffer holds as many bytes
            // as stated.
            let length = unsafe {
                libc::fgetxattr(
                    file.as_raw_fd(),
                    name.as_ptr(),
                    value.as_mut_ptr().cast(),
                    value.len(),
                    0,
                    0,
                )
            };
            Ok((name.to_owned(), read(length, value)?))
        })
        .collect()
}

fn has_flags(file: &File) -> Result<bool> {
    use std::os::macos::fs::MetadataExt as _;

    Ok(file.metadata()?.st_flags() != 0)
}

fn was_rewritten(file: &File) -> Result<bool> {
    let metadata = file.metadata()?;
    Ok(metadata
        .modified()?
        .duration_since(metadata.created()?)
        .is_ok_and(|later| later > WRITE_ONCE_PERIOD))
}

struct Blocks {
    /// Equal for files that share all their blocks.
    clone_id: u64,
    /// Bytes that only this file holds.
    private_bytes: u64,
    access_list: bool,
}

impl Blocks {
    fn of(file: &File) -> Result<Self> {
        #[repr(C, packed)]
        #[derive(Default)]
        struct Attributes {
            length: u32,
            access_list_offset: i32,
            access_list_length: u32,
            private_bytes: u64,
            clone_id: u64,
        }

        // SAFETY: an all-zero `attrlist` requests nothing.
        let mut request = unsafe { std::mem::zeroed::<libc::attrlist>() };
        request.bitmapcount = libc::ATTR_BIT_MAP_COUNT;
        request.commonattr = libc::ATTR_CMN_EXTENDED_SECURITY;
        request.forkattr = ATTR_CMNEXT_PRIVATESIZE | ATTR_CMNEXT_CLONEID;
        let mut attributes = Attributes::default();
        // SAFETY: the request and result buffers outlive the call and the size
        // given is the size of the result buffer.
        check(unsafe {
            libc::fgetattrlist(
                file.as_raw_fd(),
                (&raw mut request).cast(),
                (&raw mut attributes).cast(),
                size_of::<Attributes>(),
                libc::FSOPT_ATTR_CMN_EXTENDED,
            )
        })?;
        Ok(Self {
            clone_id: attributes.clone_id,
            private_bytes: attributes.private_bytes,
            // A list does not fit into the buffer, which cuts the result short.
            access_list: attributes.access_list_length != 0
                || attributes.length as usize != size_of::<Attributes>(),
        })
    }
}

/// Device and inode of files that some process can write to.
type OpenFiles = HashSet<(u64, u64)>;

/// Without a trustworthy list every file counts as writable.
fn is_writable(files: &Result<OpenFiles>, stamp: &Stamp) -> bool {
    files
        .as_ref()
        .map_or(true, |files| files.contains(&(stamp.device, stamp.inode)))
}

fn open_files() -> Result<OpenFiles> {
    writable_files(false)
}

/// Also finds files written through a memory map whose descriptor is closed.
/// Takes about twenty times as long.
fn open_or_mapped_files() -> Result<OpenFiles> {
    writable_files(true)
}

fn writable_files(mapped: bool) -> Result<OpenFiles> {
    let mut files = HashSet::new();
    let mut descriptors = Vec::new();
    for pid in own_processes()? {
        add_open_files(pid, &mut descriptors, &mut files)?;
        if mapped {
            add_mapped_files(pid, &mut files)?;
        }
    }
    Ok(files)
}

fn own_processes() -> Result<Vec<c_int>> {
    /// `<sys/proc_info.h>`
    const PROC_UID_ONLY: u32 = 4;

    let mut pids: Vec<c_int> = vec![0; 1_024];
    loop {
        let bytes = c_int::try_from(size_of_val(pids.as_slice())).map_err(Error::other)?;
        // SAFETY: the buffer holds `bytes` bytes; `geteuid` cannot fail.
        let filled = unsafe {
            libc::proc_listpids(
                PROC_UID_ONLY,
                libc::geteuid(),
                pids.as_mut_ptr().cast::<c_void>(),
                bytes,
            )
        };
        if filled <= 0 {
            return Err(Error::last_os_error());
        }
        if filled < bytes {
            pids.truncate(filled as usize / size_of::<c_int>());
            return Ok(pids);
        }
        pids.resize(pids.len() * 2, 0);
    }
}

/// Calls `proc_pidinfo`. Returns the bytes written, or zero for a process that
/// exited; a refusal is an error, because the process may hold any file.
fn process_info<T>(pid: c_int, flavor: c_int, argument: u64, buffer: &mut [T]) -> Result<usize> {
    let bytes = c_int::try_from(size_of_val(buffer)).map_err(Error::other)?;
    // SAFETY: `__error` points at this thread's error number, and the buffer
    // holds `bytes` bytes.
    let filled = unsafe {
        *libc::__error() = 0;
        libc::proc_pidinfo(pid, flavor, argument, buffer.as_mut_ptr().cast(), bytes)
    };
    if filled > 0 {
        return Ok(filled as usize);
    }
    let error = Error::last_os_error();
    match error.raw_os_error() {
        Some(0 | libc::ESRCH) => Ok(0),
        _ => Err(error),
    }
}

fn add_open_files(
    pid: c_int,
    descriptors: &mut Vec<libc::proc_fdinfo>,
    files: &mut OpenFiles,
) -> Result<()> {
    /// `struct vnode_fdinfo` from `<sys/proc_info.h>`, reduced to what is read.
    #[repr(C)]
    struct VnodeDescriptor {
        open_flags: u32,
        rest_of_file: [u32; 5],
        device: u32,
        mode_and_links: u32,
        inode: u64,
        rest_of_vnode: [u64; 17],
    }
    const _: () = assert!(size_of::<VnodeDescriptor>() == 176);
    const PROC_PIDFDVNODEINFO: c_int = 1;
    const FWRITE: u32 = 2;

    let mut capacity = descriptors.len().max(256);
    let found = loop {
        descriptors.resize_with(capacity, || libc::proc_fdinfo {
            proc_fd: 0,
            proc_fdtype: 0,
        });
        let filled = process_info(pid, libc::PROC_PIDLISTFDS, 0, descriptors)?;
        let found = filled / size_of::<libc::proc_fdinfo>();
        if found < capacity {
            break found;
        }
        capacity *= 2;
    };
    let (mut inspected, mut refusal) = (0_usize, None);
    for descriptor in &descriptors[..found] {
        if descriptor.proc_fdtype != libc::PROX_FDTYPE_VNODE as u32 {
            continue;
        }
        let mut info = std::mem::MaybeUninit::<VnodeDescriptor>::zeroed();
        let size = size_of::<VnodeDescriptor>() as c_int;
        // SAFETY: the buffer has exactly the size the kernel expects.
        let filled = unsafe {
            libc::proc_pidfdinfo(
                pid,
                descriptor.proc_fd,
                PROC_PIDFDVNODEINFO,
                info.as_mut_ptr().cast::<c_void>(),
                size,
            )
        };
        if filled != size {
            // Closed in the meantime, or a file this user may not even inspect,
            // which is none that a pass replaces.
            let error = Error::last_os_error();
            if error.raw_os_error() == Some(libc::EPERM) {
                refusal = Some(error);
            }
            continue;
        }
        // SAFETY: the kernel filled the structure; every bit pattern is valid.
        let info = unsafe { info.assume_init() };
        inspected += 1;
        if info.open_flags & FWRITE != 0 {
            files.insert((u64::from(info.device), info.inode));
        }
    }
    // Nothing but refusals means that this process is off limits, as it is in a
    // sandbox, and may hold any file.
    match refusal {
        Some(error) if inspected == 0 => Err(error),
        _ => Ok(()),
    }
}

fn add_mapped_files(pid: c_int, files: &mut OpenFiles) -> Result<()> {
    /// `struct proc_regionwithpathinfo` from `<sys/proc_info.h>`, reduced to
    /// what is read.
    #[repr(C)]
    #[derive(Clone, Copy)]
    struct MappedRegion {
        protection: u32,
        max_protection: u32,
        rest_of_region: [u32; 18],
        address: u64,
        size: u64,
        device: u32,
        mode_and_links: u32,
        inode: u64,
        rest_of_vnode: [u64; 145],
    }
    const _: () = assert!(size_of::<MappedRegion>() == 1_272);
    /// Lists only regions backed by files, as `lsof` does. The kernel defines
    /// it next to the public `PROC_PIDREGIONPATHINFO`, which takes 30 times as
    /// long.
    const PROC_PIDREGIONPATHINFO2: c_int = 22;

    let mut address = 0;
    let mut regions = 0_usize;
    loop {
        let mut region = [MappedRegion {
            protection: 0,
            max_protection: 0,
            rest_of_region: [0; 18],
            address: 0,
            size: 0,
            device: 0,
            mode_and_links: 0,
            inode: 0,
            rest_of_vnode: [0; 145],
        }];
        let filled = match process_info(pid, PROC_PIDREGIONPATHINFO2, address, &mut region) {
            // No region left.
            Err(error) if error.raw_os_error() == Some(libc::EINVAL) => 0,
            filled => filled?,
        };
        let [region] = region;
        let next = region.address.saturating_add(region.size);
        if filled != size_of::<MappedRegion>() || next <= address {
            break;
        }
        regions += 1;
        address = next;
        // The map may have been writable before, with edits that are not in the
        // file yet. Private maps look the same, so files they cover also wait.
        if (region.protection | region.max_protection) & libc::PROT_WRITE as u32 != 0 {
            files.insert((u64::from(region.device), region.inode));
        }
    }
    // Every program maps at least its own executable.
    if regions == 0 && pid == std::process::id() as c_int {
        return Err(Error::from(ErrorKind::Unsupported));
    }
    Ok(())
}
