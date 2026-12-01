use anyhow::{bail, Context as _, Result};
use std::fs;
use std::io::Read as _;
use std::path::{Path, PathBuf};
#[cfg(unix)]
use std::time::UNIX_EPOCH;

pub(crate) fn canonical_workspace(workspace: &Path) -> Result<PathBuf> {
    match fs::canonicalize(workspace) {
        Ok(path) => Ok(path),
        Err(error) if error.kind() == std::io::ErrorKind::NotFound => {
            if workspace.is_absolute() {
                Ok(workspace.to_path_buf())
            } else {
                Ok(std::env::current_dir()?.join(workspace))
            }
        }
        Err(error) => Err(error).context("resolve workspace path"),
    }
}

pub fn workspace_state_id(workspace: &Path) -> Result<String> {
    let canonical = canonical_workspace(workspace)?;
    let mut hasher = blake3::Hasher::new_derive_key("feanorfs global workspace state v1");
    let canonical = canonical
        .to_str()
        .context("workspace path is not valid UTF-8 and cannot have a portable state identity")?;
    hasher.update(canonical.as_bytes());
    Ok(hasher.finalize().to_hex().to_string())
}

pub(super) const MAX_WORKSPACE_IDENTITY_BYTES: u64 = 512;

pub(crate) fn read_workspace_identity(state: &Path) -> Result<Option<String>> {
    let path = state.join("identity");
    let metadata = match fs::symlink_metadata(&path) {
        Ok(metadata) if metadata.is_file() && !metadata.file_type().is_symlink() => metadata,
        Ok(_) => bail!(
            "workspace identity is not a regular file: {}",
            path.display()
        ),
        Err(error) if error.kind() == std::io::ErrorKind::NotFound => return Ok(None),
        Err(error) => return Err(error).context("inspect workspace identity"),
    };
    if metadata.len() > MAX_WORKSPACE_IDENTITY_BYTES {
        bail!("workspace identity exceeds bounded size");
    }
    let mut stored = String::with_capacity(metadata.len() as usize);
    fs::File::open(&path)
        .context("open workspace identity")?
        .take(MAX_WORKSPACE_IDENTITY_BYTES + 1)
        .read_to_string(&mut stored)
        .context("read workspace identity")?;
    if stored.len() as u64 > MAX_WORKSPACE_IDENTITY_BYTES {
        bail!("workspace identity exceeds bounded size");
    }
    Ok(Some(stored.trim().to_string()))
}

#[derive(Debug)]
pub(crate) struct WorkspaceIdentity {
    pub(crate) stable: String,
    pub(crate) compatible_legacy: Option<String>,
}

impl WorkspaceIdentity {
    pub(crate) fn matches(&self, stored: Option<&str>) -> bool {
        stored.is_some_and(|stored| {
            stored == self.stable || self.compatible_legacy.as_deref() == Some(stored)
        })
    }
}

pub(super) fn revalidate_workspace_identity(
    workspace: &Path,
    expected: Option<&WorkspaceIdentity>,
) -> Result<()> {
    let current = current_workspace_identity(workspace)?;
    let unchanged = match (expected, current.as_ref()) {
        (Some(expected), Some(current)) => expected.stable == current.stable,
        (None, None) => true,
        _ => false,
    };
    if !unchanged {
        bail!(
            "workspace path changed while workspace state was being prepared; refusing to reuse state"
        );
    }
    Ok(())
}

/// The strongest identity a weak filesystem can honestly expose on Unix: the
/// device and inode pair survives as long as the directory object exists, but
/// a deleted-and-recreated folder may reuse the inode, so same-path
/// replacement detection is best-effort there. The `-weak` marker makes that
/// limitation explicit in the recorded identity.
#[cfg(any(unix, test))]
pub(crate) fn unix_weak_identity(dev: u64, ino: u64) -> String {
    format!("unix-weak:{dev}:{ino}")
}

pub(crate) fn current_workspace_identity(workspace: &Path) -> Result<Option<WorkspaceIdentity>> {
    #[cfg(unix)]
    {
        let file = match fs::File::open(workspace) {
            Ok(file) => file,
            Err(error) if error.kind() == std::io::ErrorKind::NotFound => return Ok(None),
            Err(error) => return Err(error).context("open workspace identity"),
        };
        let metadata = file.metadata().context("read workspace identity")?;
        use std::os::unix::fs::MetadataExt as _;
        let dev = metadata.dev();
        let ino = metadata.ino();
        let created = metadata
            .created()
            .ok()
            .and_then(|created| created.duration_since(UNIX_EPOCH).ok());
        let legacy = created.map(|created| {
            format!(
                "unix:{}:{}:{}:{}",
                dev,
                ino,
                created.as_secs(),
                created.subsec_nanos()
            )
        });
        let stable = match &created {
            Some(created) => {
                #[cfg(target_os = "macos")]
                {
                    match macos_volume_uuid(&file) {
                        Ok(volume_uuid) => {
                            use std::fmt::Write as _;
                            let mut volume = String::with_capacity(32);
                            for byte in volume_uuid {
                                write!(&mut volume, "{byte:02x}")
                                    .expect("writing into a String cannot fail");
                            }
                            format!(
                                "macos-v2:{}:{}:{}:{}",
                                volume,
                                ino,
                                created.as_secs(),
                                created.subsec_nanos()
                            )
                        }
                        Err(_) => legacy.clone().expect("created implies legacy"),
                    }
                }
                #[cfg(target_os = "linux")]
                {
                    match linux_file_identity(&file) {
                        Ok(file_identity) => format!(
                            "linux-v2:{}:{}:{}",
                            file_identity,
                            created.as_secs(),
                            created.subsec_nanos()
                        ),
                        Err(_) => legacy.clone().expect("created implies legacy"),
                    }
                }
                #[cfg(not(any(target_os = "linux", target_os = "macos")))]
                {
                    legacy.clone().expect("created implies legacy")
                }
            }
            None => {
                // Weak filesystem: no birth time. Use the strongest remaining
                // identity and mark it weak so replacement-detection limits
                // stay explicit instead of silently adopting path-only state.
                #[cfg(target_os = "macos")]
                {
                    match macos_volume_uuid(&file) {
                        Ok(volume_uuid) => {
                            use std::fmt::Write as _;
                            let mut volume = String::with_capacity(32);
                            for byte in volume_uuid {
                                write!(&mut volume, "{byte:02x}")
                                    .expect("writing into a String cannot fail");
                            }
                            format!("macos-weak:{volume}:{ino}:{dev}")
                        }
                        Err(_) => unix_weak_identity(dev, ino),
                    }
                }
                #[cfg(target_os = "linux")]
                {
                    match linux_file_identity(&file) {
                        Ok(file_identity) => format!("linux-v2-weak:{file_identity}:{dev}:{ino}"),
                        Err(_) => unix_weak_identity(dev, ino),
                    }
                }
                #[cfg(not(any(target_os = "linux", target_os = "macos")))]
                {
                    unix_weak_identity(dev, ino)
                }
            }
        };
        Ok(Some(WorkspaceIdentity {
            compatible_legacy: legacy.filter(|legacy| *legacy != stable),
            stable,
        }))
    }
    #[cfg(windows)]
    {
        let mut options = fs::OpenOptions::new();
        options.read(true);
        {
            use std::os::windows::fs::OpenOptionsExt as _;
            options
                .custom_flags(windows_sys::Win32::Storage::FileSystem::FILE_FLAG_BACKUP_SEMANTICS);
        }
        let file = match options.open(workspace) {
            Ok(file) => file,
            Err(error) if error.kind() == std::io::ErrorKind::NotFound => return Ok(None),
            Err(error) => return Err(error).context("open workspace identity"),
        };
        let stable = windows_workspace_identity(&file)?;
        Ok(Some(WorkspaceIdentity {
            stable,
            compatible_legacy: None,
        }))
    }
}

#[cfg(windows)]
pub(super) fn windows_workspace_identity(file: &fs::File) -> Result<String> {
    use std::os::windows::io::AsRawHandle as _;
    use windows_sys::Win32::Storage::FileSystem::{
        GetFileInformationByHandle, BY_HANDLE_FILE_INFORMATION,
    };

    let mut information = std::mem::MaybeUninit::<BY_HANDLE_FILE_INFORMATION>::uninit();
    // SAFETY: the file owns a valid handle and the output points to writable
    // storage for the duration of this synchronous call.
    let result =
        unsafe { GetFileInformationByHandle(file.as_raw_handle(), information.as_mut_ptr()) };
    if result == 0 {
        return Err(std::io::Error::last_os_error()).context("read Windows workspace identity");
    }
    // SAFETY: the successful call initialized the complete structure.
    let information = unsafe { information.assume_init() };
    let file_index =
        (u64::from(information.nFileIndexHigh) << 32) | u64::from(information.nFileIndexLow);
    anyhow::ensure!(
        file_index != 0,
        "Windows workspace identity has a zero file index"
    );
    let creation_100ns = (u64::from(information.ftCreationTime.dwHighDateTime) << 32)
        | u64::from(information.ftCreationTime.dwLowDateTime);
    Ok(format!(
        "windows-v2:{:08x}:{:016x}:{}",
        information.dwVolumeSerialNumber, file_index, creation_100ns
    ))
}

#[cfg(target_os = "linux")]
pub(super) fn linux_file_identity(file: &fs::File) -> std::io::Result<String> {
    use std::fmt::Write as _;
    use std::os::fd::AsRawFd as _;

    const MAX_FILE_HANDLE_BYTES: usize = 128;

    #[repr(C)]
    struct FileHandleBuffer {
        header: libc::file_handle,
        bytes: [libc::c_uchar; MAX_FILE_HANDLE_BYTES],
    }

    const _: () = assert!(
        std::mem::offset_of!(FileHandleBuffer, bytes) == std::mem::size_of::<libc::file_handle>()
    );

    let stats = linux_file_stats(file)?;
    let mut handle = FileHandleBuffer {
        header: libc::file_handle {
            handle_bytes: MAX_FILE_HANDLE_BYTES as libc::c_uint,
            handle_type: 0,
            f_handle: [],
        },
        bytes: [0; MAX_FILE_HANDLE_BYTES],
    };
    let mut mount_id = 0;
    // SAFETY: `file` remains open for the call. `AT_EMPTY_PATH` asks the
    // kernel to identify that descriptor rather than resolving another path.
    // `FileHandleBuffer` is repr(C), starts with the kernel header, and owns
    // the advertised bounded byte capacity immediately after that header.
    let handle_ptr = std::ptr::addr_of_mut!(handle).cast::<libc::file_handle>();
    let result = unsafe {
        libc::name_to_handle_at(
            file.as_raw_fd(),
            c"".as_ptr(),
            handle_ptr,
            &mut mount_id,
            libc::AT_EMPTY_PATH,
        )
    };
    if result != 0 {
        return Err(std::io::Error::last_os_error());
    }
    let handle_bytes = handle.header.handle_bytes as usize;
    if !(1..=MAX_FILE_HANDLE_BYTES).contains(&handle_bytes) {
        return Err(std::io::Error::new(
            std::io::ErrorKind::InvalidData,
            "kernel returned an invalid file-handle length",
        ));
    }

    // `fsid_t` has platform-private fields, so encode its fully initialized
    // native bytes. This state is local to one machine and therefore does not
    // need a cross-architecture representation.
    let filesystem_id = unsafe {
        std::slice::from_raw_parts(
            std::ptr::addr_of!(stats.f_fsid).cast::<u8>(),
            std::mem::size_of_val(&stats.f_fsid),
        )
    };
    if filesystem_id.iter().all(|byte| *byte == 0) {
        return Err(std::io::Error::new(
            std::io::ErrorKind::InvalidData,
            "kernel returned an empty filesystem ID",
        ));
    }

    let mut filesystem_hex = String::with_capacity(filesystem_id.len() * 2);
    for byte in filesystem_id {
        write!(&mut filesystem_hex, "{byte:02x}").expect("writing into a String cannot fail");
    }
    let mut handle_hex = String::with_capacity(handle_bytes * 2);
    for byte in &handle.bytes[..handle_bytes] {
        write!(&mut handle_hex, "{byte:02x}").expect("writing into a String cannot fail");
    }
    Ok(format!(
        "{}:{}:{}",
        filesystem_hex, handle.header.handle_type, handle_hex
    ))
}

#[cfg(target_os = "linux")]
pub(super) fn linux_file_stats(file: &fs::File) -> std::io::Result<libc::statfs> {
    use std::os::fd::AsRawFd as _;

    let mut stats = std::mem::MaybeUninit::<libc::statfs>::uninit();
    // SAFETY: `file` stays open and `stats` points to enough writable memory
    // for the kernel's complete `statfs` result.
    if unsafe { libc::fstatfs(file.as_raw_fd(), stats.as_mut_ptr()) } != 0 {
        return Err(std::io::Error::last_os_error());
    }
    // SAFETY: A successful `fstatfs` initialized the complete result.
    Ok(unsafe { stats.assume_init() })
}

#[cfg(all(target_os = "linux", test))]
pub(super) fn linux_file_is_btrfs(file: &fs::File) -> std::io::Result<bool> {
    Ok(linux_file_stats(file)?.f_type as u64 == libc::BTRFS_SUPER_MAGIC as u64)
}

#[cfg(target_os = "macos")]
pub(super) fn macos_volume_uuid(file: &fs::File) -> std::io::Result<[u8; 16]> {
    use std::os::fd::AsRawFd as _;

    const ATTR_BIT_MAP_COUNT: u16 = 5;
    const ATTR_VOL_INFO: u32 = 0x8000_0000;
    const ATTR_VOL_UUID: u32 = 0x0004_0000;

    #[repr(C)]
    struct AttrList {
        bitmap_count: u16,
        reserved: u16,
        common_attr: u32,
        volume_attr: u32,
        directory_attr: u32,
        file_attr: u32,
        fork_attr: u32,
    }

    #[repr(C)]
    struct VolumeUuidBuffer {
        length: u32,
        uuid: [u8; 16],
    }

    unsafe extern "C" {
        fn fgetattrlist(
            fd: libc::c_int,
            attributes: *mut AttrList,
            buffer: *mut libc::c_void,
            buffer_size: libc::size_t,
            options: libc::c_ulong,
        ) -> libc::c_int;
    }

    let mut attributes = AttrList {
        bitmap_count: ATTR_BIT_MAP_COUNT,
        reserved: 0,
        common_attr: 0,
        volume_attr: ATTR_VOL_INFO | ATTR_VOL_UUID,
        directory_attr: 0,
        file_attr: 0,
        fork_attr: 0,
    };
    let mut buffer = VolumeUuidBuffer {
        length: 0,
        uuid: [0; 16],
    };
    let result = unsafe {
        fgetattrlist(
            file.as_raw_fd(),
            &mut attributes,
            (&mut buffer as *mut VolumeUuidBuffer).cast(),
            std::mem::size_of::<VolumeUuidBuffer>(),
            0,
        )
    };
    if result != 0 {
        return Err(std::io::Error::last_os_error());
    }
    if buffer.length as usize != std::mem::size_of::<VolumeUuidBuffer>() || buffer.uuid == [0; 16] {
        return Err(std::io::Error::new(
            std::io::ErrorKind::InvalidData,
            "filesystem did not return a stable volume UUID",
        ));
    }
    Ok(buffer.uuid)
}

pub(crate) fn workspace_identity_matches(workspace: &Path, stored: &str) -> Result<bool> {
    Ok(current_workspace_identity(workspace)?
        .is_some_and(|identity| identity.matches(Some(stored))))
}
