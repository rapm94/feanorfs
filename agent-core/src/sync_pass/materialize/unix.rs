//! Unix openat/no-follow activation and recovery primitives.
#![cfg(unix)]

use anyhow::{Context, Result};
use std::path::Path;

use super::model::{
    CreatedMaterializationDirectory, EntryIdentity, JournalDownload, MaterializationAnchors,
};
use crate::fs_util::flush_for_batch;

#[cfg(unix)]
fn open_directory_at_tracked(
    parent: &std::fs::File,
    name: &std::ffi::CStr,
    create: bool,
) -> std::io::Result<(std::fs::File, bool)> {
    use std::os::fd::{AsRawFd as _, FromRawFd as _};

    let flags = libc::O_RDONLY | libc::O_DIRECTORY | libc::O_NOFOLLOW | libc::O_CLOEXEC;
    // SAFETY: `name` is NUL-terminated and `parent` remains open for the call.
    let mut fd = unsafe { libc::openat(parent.as_raw_fd(), name.as_ptr(), flags) };
    let mut created_here = false;
    if fd < 0 && create && std::io::Error::last_os_error().kind() == std::io::ErrorKind::NotFound {
        // SAFETY: arguments are valid for the duration of this call. The mode
        // is filtered by the process umask just like `create_dir_all`.
        let created = unsafe { libc::mkdirat(parent.as_raw_fd(), name.as_ptr(), 0o777) };
        if created == 0 {
            created_here = true;
        } else {
            let error = std::io::Error::last_os_error();
            if error.kind() != std::io::ErrorKind::AlreadyExists {
                return Err(error);
            }
        }
        // SAFETY: same valid parent/name pair as above.
        fd = unsafe { libc::openat(parent.as_raw_fd(), name.as_ptr(), flags) };
    }
    if fd < 0 {
        return Err(std::io::Error::last_os_error());
    }
    // SAFETY: `openat` returned a new owned descriptor.
    Ok((unsafe { std::fs::File::from_raw_fd(fd) }, created_here))
}

#[cfg(unix)]
fn open_directory_at(
    parent: &std::fs::File,
    name: &std::ffi::CStr,
    create: bool,
) -> std::io::Result<std::fs::File> {
    open_directory_at_tracked(parent, name, create).map(|(directory, _)| directory)
}

#[cfg(unix)]
fn open_regular_at(
    parent: &std::fs::File,
    name: &std::ffi::CStr,
    write: bool,
) -> std::io::Result<std::fs::File> {
    use std::os::fd::{AsRawFd as _, FromRawFd as _};

    let access = if write { libc::O_RDWR } else { libc::O_RDONLY };
    // SAFETY: `name` is NUL-terminated and `parent` remains open for the call.
    let fd = unsafe {
        libc::openat(
            parent.as_raw_fd(),
            name.as_ptr(),
            access | libc::O_NOFOLLOW | libc::O_CLOEXEC | libc::O_NONBLOCK,
        )
    };
    if fd < 0 {
        return Err(std::io::Error::last_os_error());
    }
    // SAFETY: `openat` returned a new owned descriptor.
    let file = unsafe { std::fs::File::from_raw_fd(fd) };
    if !file.metadata()?.file_type().is_file() {
        return Err(std::io::Error::other(
            "materialization entry is not a regular file",
        ));
    }
    Ok(file)
}

#[cfg(unix)]
fn portable_component(value: &str) -> std::io::Result<std::ffi::CString> {
    std::ffi::CString::new(value.as_bytes())
        .map_err(|_| std::io::Error::new(std::io::ErrorKind::InvalidInput, "path contains NUL"))
}

#[cfg(unix)]
struct RelativeParentAt {
    parent: std::fs::File,
    final_name: std::ffi::CString,
}

#[cfg(unix)]
fn open_materialization_anchors_blocking(
    base: &Path,
    stage: &Path,
) -> std::io::Result<MaterializationAnchors> {
    use std::os::unix::fs::OpenOptionsExt as _;

    if stage.parent() != Some(base) {
        return Err(std::io::Error::new(
            std::io::ErrorKind::InvalidInput,
            "materialization stage is not directly beneath the workspace",
        ));
    }
    let canonical_base = std::fs::canonicalize(base)?;
    let base_file = std::fs::OpenOptions::new()
        .read(true)
        .custom_flags(libc::O_DIRECTORY | libc::O_NOFOLLOW | libc::O_CLOEXEC)
        .open(canonical_base)?;
    let stage_name = stage
        .file_name()
        .and_then(std::ffi::OsStr::to_str)
        .ok_or_else(|| std::io::Error::other("materialization stage name is not UTF-8"))?;
    let stage_name = portable_component(stage_name)?;
    let stage_file = open_directory_at(&base_file, &stage_name, false)?;
    Ok(MaterializationAnchors {
        base: base_file,
        stage: stage_file,
    })
}

#[cfg(unix)]
pub(crate) async fn open_materialization_anchors(
    base: &Path,
    stage: &Path,
) -> Result<MaterializationAnchors> {
    let base = base.to_path_buf();
    let stage = stage.to_path_buf();
    tokio::task::spawn_blocking(move || open_materialization_anchors_blocking(&base, &stage))
        .await
        .context("join materialization anchor task")?
        .context("open no-follow materialization anchors")
}

#[cfg(unix)]
fn open_relative_parent_at(
    root: &std::fs::File,
    relative: &str,
    create: bool,
) -> std::io::Result<RelativeParentAt> {
    let mut chain = vec![root.try_clone()?];
    let mut components = relative.split('/').peekable();
    let mut final_name = None;
    while let Some(component) = components.next() {
        let component = portable_component(component)?;
        if components.peek().is_none() {
            final_name = Some(component);
            break;
        }
        let parent = chain
            .last()
            .ok_or_else(|| std::io::Error::other("missing relative parent"))?;
        chain.push(open_directory_at(parent, &component, create)?);
    }
    let final_name = final_name
        .ok_or_else(|| std::io::Error::new(std::io::ErrorKind::InvalidInput, "empty path"))?;
    let parent = chain
        .last()
        .ok_or_else(|| std::io::Error::other("missing relative parent"))?
        .try_clone()?;
    Ok(RelativeParentAt { parent, final_name })
}

#[cfg(unix)]
fn file_identity(file: &std::fs::File) -> std::io::Result<EntryIdentity> {
    use std::os::unix::fs::MetadataExt as _;
    let metadata = file.metadata()?;
    Ok((metadata.dev(), metadata.ino()))
}

#[cfg(unix)]
fn same_open_file(left: &std::fs::File, right: &std::fs::File) -> std::io::Result<bool> {
    Ok(file_identity(left)? == file_identity(right)?)
}

/// Removes one published destination if it is still the exact inode this
/// transaction linked there.
#[cfg(unix)]
pub(crate) fn unlink_published_at(
    base: &std::fs::File,
    relative: &str,
    identity: EntryIdentity,
) -> std::io::Result<()> {
    let destination = open_relative_parent_at(base, relative, false)?;
    unlink_regular_at(&destination.parent, &destination.final_name, identity)
}

#[cfg(unix)]
fn unlink_regular_at(
    parent: &std::fs::File,
    name: &std::ffi::CStr,
    expected: EntryIdentity,
) -> std::io::Result<()> {
    use std::os::fd::AsRawFd as _;

    let current = open_regular_at(parent, name, false)?;
    if file_identity(&current)? != expected {
        return Err(std::io::Error::other(
            "materialized destination identity changed",
        ));
    }
    // SAFETY: the descriptor and NUL-terminated component remain valid.
    if unsafe { libc::unlinkat(parent.as_raw_fd(), name.as_ptr(), 0) } != 0 {
        return Err(std::io::Error::last_os_error());
    }
    parent.sync_all()
}

#[cfg(unix)]
pub(crate) fn remove_created_directories_at(
    base: &std::fs::File,
    directories: &[CreatedMaterializationDirectory],
) -> std::io::Result<()> {
    use std::os::fd::AsRawFd as _;

    let missing = |error: &std::io::Error| {
        matches!(
            error.kind(),
            std::io::ErrorKind::NotFound | std::io::ErrorKind::NotADirectory
        )
    };
    for created in directories.iter().rev() {
        let RelativeParentAt { parent, final_name } =
            match open_relative_parent_at(base, &created.path, false) {
                Ok(parent) => parent,
                Err(error) if missing(&error) => continue,
                Err(error) => return Err(error),
            };
        let current = match open_directory_at(&parent, &final_name, false) {
            Ok(current) => current,
            Err(error) if error.kind() == std::io::ErrorKind::NotFound => continue,
            Err(error) => return Err(error),
        };
        if file_identity(&current)? != created.identity {
            return Err(std::io::Error::other(format!(
                "created materialization directory {} changed identity",
                created.path
            )));
        }
        // SAFETY: this removes only the proven directory entry from its opened parent.
        if unsafe { libc::unlinkat(parent.as_raw_fd(), final_name.as_ptr(), libc::AT_REMOVEDIR) }
            != 0
        {
            let error = std::io::Error::last_os_error();
            if matches!(
                error.kind(),
                std::io::ErrorKind::DirectoryNotEmpty | std::io::ErrorKind::NotFound
            ) {
                continue;
            }
            return Err(error);
        }
        parent.sync_all()?;
    }
    Ok(())
}

#[cfg(unix)]
fn backup_original_no_follow_blocking(
    base: std::fs::File,
    stage: std::fs::File,
    relative: &str,
) -> std::io::Result<()> {
    use std::os::fd::AsRawFd as _;

    let original = open_relative_parent_at(&base, relative, false)?;
    let backup_name = portable_component("backup")?;
    let backup_root = open_directory_at(&stage, &backup_name, true)?;
    let backup = open_relative_parent_at(&backup_root, relative, true)?;
    // A retry must never overwrite the sole saved copy of the original.
    // SAFETY: both parent handles and NUL-terminated names remain live.
    #[cfg(target_os = "macos")]
    let result = unsafe {
        libc::renameatx_np(
            original.parent.as_raw_fd(),
            original.final_name.as_ptr(),
            backup.parent.as_raw_fd(),
            backup.final_name.as_ptr(),
            libc::RENAME_EXCL,
        )
    };
    #[cfg(target_os = "linux")]
    let result = unsafe {
        libc::syscall(
            libc::SYS_renameat2,
            original.parent.as_raw_fd(),
            original.final_name.as_ptr(),
            backup.parent.as_raw_fd(),
            backup.final_name.as_ptr(),
            libc::RENAME_NOREPLACE,
        )
    };
    #[cfg(not(any(target_os = "linux", target_os = "macos")))]
    let result = unsafe {
        libc::linkat(
            original.parent.as_raw_fd(),
            original.final_name.as_ptr(),
            backup.parent.as_raw_fd(),
            backup.final_name.as_ptr(),
            0,
        )
    };
    if result != 0 {
        return Err(std::io::Error::last_os_error());
    }
    #[cfg(not(any(target_os = "linux", target_os = "macos")))]
    {
        let saved = open_regular_at(&backup.parent, &backup.final_name, false)?;
        backup.parent.sync_all()?;
        unlink_regular_at(
            &original.parent,
            &original.final_name,
            file_identity(&saved)?,
        )?;
    }
    Ok(())
}

#[cfg(unix)]
pub(crate) async fn backup_original_no_follow(
    anchors: &MaterializationAnchors,
    relative: &str,
) -> Result<()> {
    let base = anchors.base.try_clone()?;
    let stage = anchors.stage.try_clone()?;
    let relative = relative.to_string();
    let display = relative.clone();
    tokio::task::spawn_blocking(move || backup_original_no_follow_blocking(base, stage, &relative))
        .await
        .context("join no-follow backup task")?
        .with_context(|| format!("back up local path {display}"))
}

/// Makes every directory entry on the way to `paths` durable: each distinct
/// ancestor beneath `root` is flushed once, then one barrier on `root` persists
/// them together with everything already handed to the drive. Directories are
/// reopened no-follow instead of held; one the user removed meanwhile has
/// nothing left to persist.
#[cfg(unix)]
pub(crate) async fn sync_parent_directories(
    root: &std::fs::File,
    paths: impl IntoIterator<Item = String>,
) -> Result<()> {
    let mut directories = std::collections::BTreeSet::new();
    for path in paths {
        let mut current = path.as_str();
        while let Some((parent, _)) = current.rsplit_once('/') {
            if !directories.insert(parent.to_string()) {
                break;
            }
            current = parent;
        }
    }
    let root = root.try_clone()?;
    tokio::task::spawn_blocking(move || {
        for relative in directories.iter().rev() {
            let opened = relative
                .split('/')
                .try_fold(root.try_clone()?, |parent, name| {
                    open_directory_at(&parent, &portable_component(name)?, false)
                });
            match opened {
                Ok(directory) => flush_for_batch(&directory)?,
                Err(error)
                    if matches!(
                        error.kind(),
                        std::io::ErrorKind::NotFound | std::io::ErrorKind::NotADirectory
                    ) => {}
                Err(error) => return Err(error),
            }
        }
        root.sync_all()
    })
    .await
    .context("join materialization directory sync task")?
    .context("sync materialization directories")
}

#[cfg(unix)]
#[derive(Clone, Copy, PartialEq, Eq)]
pub(crate) enum BackupRecoveryState {
    Missing,
    DestinationMissing,
    AlreadyRestored,
    DestinationOccupied,
}

#[cfg(unix)]
fn inspect_backup_recovery_blocking(
    base: std::fs::File,
    stage: std::fs::File,
    relative: &str,
) -> std::io::Result<BackupRecoveryState> {
    let backup_name = portable_component("backup")?;
    let backup_root = match open_directory_at(&stage, &backup_name, false) {
        Ok(root) => root,
        Err(error) if error.kind() == std::io::ErrorKind::NotFound => {
            return Ok(BackupRecoveryState::Missing);
        }
        Err(error) => return Err(error),
    };
    let backup = match open_relative_parent_at(&backup_root, relative, false) {
        Ok(backup) => backup,
        Err(error) if crate::fs_util::is_absent(&error) => {
            return Ok(BackupRecoveryState::Missing);
        }
        Err(error) => return Err(error),
    };
    let source = match open_regular_at(&backup.parent, &backup.final_name, false) {
        Ok(source) => source,
        Err(error) if error.kind() == std::io::ErrorKind::NotFound => {
            return Ok(BackupRecoveryState::Missing);
        }
        Err(error) => return Err(error),
    };
    let original = match open_relative_parent_at(&base, relative, false) {
        Ok(original) => original,
        Err(error) if crate::fs_util::is_absent(&error) => {
            return Ok(BackupRecoveryState::DestinationMissing);
        }
        Err(error) => return Err(error),
    };
    match open_regular_at(&original.parent, &original.final_name, false) {
        Ok(current) if same_open_file(&source, &current)? => {
            finish_backup_restore(&base, relative, &backup, &current)?;
            Ok(BackupRecoveryState::AlreadyRestored)
        }
        Ok(_) => Ok(BackupRecoveryState::DestinationOccupied),
        Err(error) if error.kind() == std::io::ErrorKind::NotFound => {
            Ok(BackupRecoveryState::DestinationMissing)
        }
        // Any non-missing entry that cannot be opened as the backed-up regular
        // file is occupied. Recovery will remove it only if it is a proven
        // empty transaction-created directory; symlinks and special files stay.
        Err(_) => Ok(BackupRecoveryState::DestinationOccupied),
    }
}

#[cfg(unix)]
pub(crate) async fn inspect_backup_recovery(
    anchors: &MaterializationAnchors,
    relative: &str,
) -> Result<BackupRecoveryState> {
    let base = anchors.base.try_clone()?;
    let stage = anchors.stage.try_clone()?;
    let relative = relative.to_string();
    tokio::task::spawn_blocking(move || inspect_backup_recovery_blocking(base, stage, &relative))
        .await
        .context("join no-follow backup inspection task")?
        .context("inspect no-follow materialization backup")
}

/// Recovery may restart after linkat but before either directory flush.
fn finish_backup_restore(
    base: &std::fs::File,
    relative: &str,
    backup: &RelativeParentAt,
    restored: &std::fs::File,
) -> std::io::Result<()> {
    restored.sync_all()?;
    let mut ancestors = vec![base.try_clone()?];
    let mut parts = relative.split('/').peekable();
    while let Some(part) = parts.next() {
        let parent = ancestors.last().expect("root descriptor retained");
        let name = portable_component(part)?;
        if parts.peek().is_none() {
            if !same_open_file(restored, &open_regular_at(parent, &name, false)?)? {
                return Err(std::io::Error::other(
                    "restored path changed before backup cleanup",
                ));
            }
            break;
        }
        ancestors.push(open_directory_at(parent, &name, false)?);
    }
    for directory in ancestors.iter().rev() {
        directory.sync_all()?;
    }
    unlink_regular_at(&backup.parent, &backup.final_name, file_identity(restored)?)
}

#[cfg(unix)]
fn restore_backup_no_follow_blocking(
    base: std::fs::File,
    stage: std::fs::File,
    relative: &str,
) -> std::io::Result<std::fs::File> {
    use std::os::fd::AsRawFd as _;

    let backup_name = portable_component("backup")?;
    let backup_root = open_directory_at(&stage, &backup_name, false)?;
    let backup = open_relative_parent_at(&backup_root, relative, false)?;
    let original = open_relative_parent_at(&base, relative, true)?;
    let source = open_regular_at(&backup.parent, &backup.final_name, false)?;
    // No-clobber restoration: a concurrent entry is retained and recovery fails closed.
    if unsafe {
        libc::linkat(
            backup.parent.as_raw_fd(),
            backup.final_name.as_ptr(),
            original.parent.as_raw_fd(),
            original.final_name.as_ptr(),
            0,
        )
    } != 0
    {
        return Err(std::io::Error::last_os_error());
    }
    // A concurrent replacement belongs to the user. On any failure keep
    // both names and let the next pass prove ownership again.
    let restored = open_regular_at(&original.parent, &original.final_name, false)?;
    if !same_open_file(&source, &restored)? {
        return Err(std::io::Error::other("restored backup identity changed"));
    }
    finish_backup_restore(&base, relative, &backup, &restored)?;
    Ok(restored)
}

#[cfg(unix)]
pub(crate) async fn restore_backup_no_follow(
    anchors: &MaterializationAnchors,
    relative: &str,
) -> Result<std::fs::File> {
    let base = anchors.base.try_clone()?;
    let stage = anchors.stage.try_clone()?;
    let relative = relative.to_string();
    let display = relative.clone();
    tokio::task::spawn_blocking(move || restore_backup_no_follow_blocking(base, stage, &relative))
        .await
        .context("join no-follow backup restoration task")?
        .with_context(|| format!("restore materialization backup {display}"))
}

#[cfg(unix)]
fn remove_recovered_publication_no_follow_blocking(
    base: std::fs::File,
    stage: std::fs::File,
    relative: &str,
) -> std::io::Result<bool> {
    let new_name = portable_component("new")?;
    let new_root = match open_directory_at(&stage, &new_name, false) {
        Ok(root) => root,
        Err(error) if error.kind() == std::io::ErrorKind::NotFound => return Ok(false),
        Err(error) => return Err(error),
    };
    let staged = match open_relative_parent_at(&new_root, relative, false) {
        Ok(staged) => staged,
        Err(error) if crate::fs_util::is_absent(&error) => {
            return Ok(false);
        }
        Err(error) => return Err(error),
    };
    let destination = match open_relative_parent_at(&base, relative, false) {
        Ok(destination) => destination,
        Err(error) if crate::fs_util::is_absent(&error) => {
            return Ok(false);
        }
        Err(error) => return Err(error),
    };
    let source = open_regular_at(&staged.parent, &staged.final_name, false)?;
    let current = open_regular_at(&destination.parent, &destination.final_name, false)?;
    if !same_open_file(&source, &current)? {
        return Ok(false);
    }
    unlink_regular_at(
        &destination.parent,
        &destination.final_name,
        file_identity(&source)?,
    )?;
    Ok(true)
}

#[cfg(unix)]
pub(crate) async fn remove_recovered_publication_no_follow(
    anchors: &MaterializationAnchors,
    relative: &str,
) -> Result<bool> {
    let base = anchors.base.try_clone()?;
    let stage = anchors.stage.try_clone()?;
    let relative = relative.to_string();
    let display = relative.clone();
    tokio::task::spawn_blocking(move || {
        remove_recovered_publication_no_follow_blocking(base, stage, &relative)
    })
    .await
    .context("join no-follow recovered publication task")?
    .with_context(|| format!("remove interrupted materialization {display}"))
}

#[cfg(unix)]
fn remove_empty_relative_directory_at(
    base: std::fs::File,
    relative: &str,
) -> std::io::Result<bool> {
    use std::os::fd::AsRawFd as _;

    let target = match open_relative_parent_at(&base, relative, false) {
        Ok(target) => target,
        Err(error) if crate::fs_util::is_absent(&error) => {
            return Ok(false);
        }
        Err(error) => return Err(error),
    };
    let directory = match open_directory_at(&target.parent, &target.final_name, false) {
        Ok(directory) => directory,
        Err(error) if crate::fs_util::is_absent(&error) => {
            return Ok(false);
        }
        Err(error) => return Err(error),
    };
    let current = open_directory_at(&target.parent, &target.final_name, false)?;
    if !same_open_file(&directory, &current)? {
        return Err(std::io::Error::other(
            "materialization directory changed identity",
        ));
    }
    // SAFETY: remove only this opened, empty directory from its anchored parent.
    if unsafe {
        libc::unlinkat(
            target.parent.as_raw_fd(),
            target.final_name.as_ptr(),
            libc::AT_REMOVEDIR,
        )
    } != 0
    {
        let error = std::io::Error::last_os_error();
        if matches!(
            error.kind(),
            std::io::ErrorKind::DirectoryNotEmpty | std::io::ErrorKind::NotFound
        ) {
            return Ok(false);
        }
        return Err(error);
    }
    target.parent.sync_all()?;
    Ok(true)
}

#[cfg(unix)]
async fn remove_empty_directory_no_follow(
    anchors: &MaterializationAnchors,
    relative: &str,
) -> Result<bool> {
    let base = anchors.base.try_clone()?;
    let relative = relative.to_string();
    let display = relative.clone();
    tokio::task::spawn_blocking(move || remove_empty_relative_directory_at(base, &relative))
        .await
        .context("join no-follow directory removal task")?
        .with_context(|| format!("remove empty materialization directory {display}"))
}

#[cfg(unix)]
pub(crate) async fn remove_created_descendants_for_backup(
    anchors: &MaterializationAnchors,
    backup_path: &str,
    downloads: &[JournalDownload],
) -> Result<()> {
    let prefix = format!("{backup_path}/");
    let mut directories = std::collections::BTreeSet::new();
    for item in downloads {
        if !item.file.path.starts_with(&prefix) {
            continue;
        }
        let mut current = item.file.path.as_str();
        while let Some((parent, _)) = current.rsplit_once('/') {
            if parent.len() < backup_path.len() {
                break;
            }
            directories.insert(parent.to_string());
            if parent == backup_path {
                break;
            }
            current = parent;
        }
    }
    let mut directories = directories.into_iter().collect::<Vec<_>>();
    directories.sort_by(|left, right| {
        right
            .split('/')
            .count()
            .cmp(&left.split('/').count())
            .then_with(|| left.cmp(right))
    });
    for directory in directories {
        let _ = remove_empty_directory_no_follow(anchors, &directory).await?;
    }
    let _ = remove_empty_directory_no_follow(anchors, backup_path).await?;
    Ok(())
}

#[cfg(unix)]
fn publish_staged_no_follow_blocking(
    base: &Path,
    stage: &Path,
    relative: &str,
) -> std::io::Result<(
    std::fs::File,
    EntryIdentity,
    Vec<CreatedMaterializationDirectory>,
)> {
    use std::os::fd::AsRawFd as _;

    let anchors = open_materialization_anchors_blocking(base, stage)?;
    let new_name = portable_component("new")?;
    let mut source_parent = open_directory_at(&anchors.stage, &new_name, false)?;
    let mut destination_parent = anchors.base.try_clone()?;
    let mut created_directories = Vec::new();
    let result = (|| {
        let mut components = relative.split('/').peekable();
        let mut final_name = None;
        let mut prefix = String::new();
        while let Some(component_text) = components.next() {
            let component = portable_component(component_text)?;
            if components.peek().is_none() {
                final_name = Some(component);
                break;
            }
            if !prefix.is_empty() {
                prefix.push('/');
            }
            prefix.push_str(component_text);
            source_parent = open_directory_at(&source_parent, &component, false)?;
            let (directory, created) =
                open_directory_at_tracked(&destination_parent, &component, true).map_err(
                    |error| {
                        std::io::Error::new(
                            error.kind(),
                            format!("no-follow destination ancestor rejected: {error}"),
                        )
                    },
                )?;
            if created {
                created_directories.push(CreatedMaterializationDirectory {
                    identity: file_identity(&directory)?,
                    path: prefix.clone(),
                });
            }
            destination_parent = directory;
        }
        let final_name = final_name
            .ok_or_else(|| std::io::Error::new(std::io::ErrorKind::InvalidInput, "empty path"))?;
        let source = open_regular_at(&source_parent, &final_name, false)?;
        let identity = file_identity(&source)?;

        // SAFETY: both descriptors and the NUL-terminated component remain valid.
        if unsafe {
            libc::linkat(
                source_parent.as_raw_fd(),
                final_name.as_ptr(),
                destination_parent.as_raw_fd(),
                final_name.as_ptr(),
                0,
            )
        } != 0
        {
            return Err(std::io::Error::last_os_error());
        }
        let destination = match open_regular_at(&destination_parent, &final_name, true) {
            Ok(file) => file,
            Err(error) => {
                // SAFETY: removes only the entry in the opened destination directory.
                unsafe {
                    libc::unlinkat(destination_parent.as_raw_fd(), final_name.as_ptr(), 0);
                }
                return Err(error);
            }
        };
        if file_identity(&destination)? != identity {
            // SAFETY: same anchored destination as above.
            unsafe {
                libc::unlinkat(destination_parent.as_raw_fd(), final_name.as_ptr(), 0);
            }
            return Err(std::io::Error::other(
                "staged download changed during no-follow publication",
            ));
        }
        Ok((destination, identity))
    })();
    match result {
        Ok((destination, identity)) => Ok((destination, identity, created_directories)),
        Err(error) => {
            let _ = remove_created_directories_at(&anchors.base, &created_directories);
            Err(error)
        }
    }
}

#[cfg(unix)]
pub(crate) async fn publish_staged_no_follow(
    base: &Path,
    stage: &Path,
    relative: &str,
) -> Result<(
    std::fs::File,
    EntryIdentity,
    Vec<CreatedMaterializationDirectory>,
)> {
    let base = base.to_path_buf();
    let stage = stage.to_path_buf();
    let relative = relative.to_string();
    let display_relative = relative.clone();
    tokio::task::spawn_blocking(move || publish_staged_no_follow_blocking(&base, &stage, &relative))
        .await
        .context("join no-follow publication task")?
        .with_context(|| format!("publish staged download {display_relative}"))
}

/// Applies the synced mode through the published descriptor. The change is
/// flushed for the batch; `sync_parent_directories` supplies the barrier.
#[cfg(unix)]
pub(crate) async fn apply_materialized_file_state(
    file: std::fs::File,
    mode: u32,
    readonly: bool,
) -> Result<i64> {
    tokio::task::spawn_blocking(move || -> Result<i64> {
        use std::os::unix::fs::PermissionsExt as _;

        let metadata = file.metadata()?;
        let mut permissions = metadata.permissions();
        let current = permissions.mode();
        let updated = if mode == feanorfs_common::EXECUTABLE_MODE {
            current | 0o111
        } else {
            current & !0o111
        };
        permissions.set_mode(updated);
        if readonly {
            permissions.set_readonly(true);
        }
        file.set_permissions(permissions)?;
        flush_for_batch(&file)?;
        let metadata = file.metadata()?;
        Ok(metadata
            .modified()
            .ok()
            .and_then(|time| time.duration_since(std::time::UNIX_EPOCH).ok())
            .and_then(|duration| i64::try_from(duration.as_millis()).ok())
            .unwrap_or(0))
    })
    .await
    .context("join materialized-file sync task")?
}
