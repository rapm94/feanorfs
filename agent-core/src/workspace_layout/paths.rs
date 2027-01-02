use super::identity::{
    canonical_workspace, current_workspace_identity, read_workspace_identity, workspace_state_id,
    WorkspaceIdentity, MAX_WORKSPACE_IDENTITY_BYTES,
};
use anyhow::{bail, Context as _, Result};
use std::fs::{self, OpenOptions};
use std::io::{Read as _, Write as _};
use std::path::{Path, PathBuf};
use std::time::{Duration, SystemTime};

pub(super) const LEGACY_STATE_DIR: &str = ".feanorfs";
pub(super) const DEFAULT_RETENTION_DAYS: u64 = 30;
pub(super) const MAX_LOG_BYTES: u64 = 10 * 1024 * 1024;
pub(super) const MAINTENANCE_INTERVAL: Duration = Duration::from_secs(60 * 60);
pub(super) const TEMP_RETENTION: Duration = Duration::from_secs(24 * 60 * 60);

pub(crate) fn private_dir(path: &Path) -> Result<()> {
    fs::create_dir_all(path)?;
    #[cfg(unix)]
    {
        use std::os::unix::fs::PermissionsExt as _;
        // This helper also runs for hot lookups of existing private slots.
        // Avoid a metadata write when all permission bits already match.
        if fs::metadata(path)?.permissions().mode() & 0o7777 != 0o700 {
            fs::set_permissions(path, fs::Permissions::from_mode(0o700))?;
        }
    }
    Ok(())
}

pub fn global_state_root() -> Result<PathBuf> {
    if let Some(root) = std::env::var_os("FEANORFS_HOME") {
        let root = PathBuf::from(root);
        ensure_utf8_state_root(&root)?;
        return Ok(root);
    }
    let home = std::env::var("HOME")
        .or_else(|_| std::env::var("USERPROFILE"))
        .context("HOME or USERPROFILE environment variable not set")?;
    Ok(PathBuf::from(home).join(".feanorfs"))
}

pub(super) fn ensure_utf8_state_root(root: &Path) -> Result<()> {
    if root.to_str().is_none() {
        bail!("FEANORFS_HOME is not valid UTF-8 and cannot expose portable state paths");
    }
    Ok(())
}

pub fn workspace_state_path(workspace: &Path) -> Result<PathBuf> {
    workspace_state_path_in(workspace, &global_state_root()?, false)
}

pub(crate) fn legacy_workspace_state_path(workspace: &Path) -> Result<PathBuf> {
    workspace_state_path_in(workspace, &global_state_root()?, true)
}

pub(crate) const MAX_WORKSPACE_STATE_SLOTS: usize = 100_000;
pub(crate) fn workspace_state_path_in(
    workspace: &Path,
    root: &Path,
    allow_mismatched_preferred: bool,
) -> Result<PathBuf> {
    Ok(resolve_workspace_state_in(workspace, root, allow_mismatched_preferred)?.path)
}

pub(super) struct WorkspaceStateResolution {
    pub(super) path: PathBuf,
    pub(super) identity: Option<WorkspaceIdentity>,
    /// The slot already existed on disk at resolution time.
    pub(super) slot_existed: bool,
    /// The preferred path-only slot (no identity file) whose recorded
    /// location matches the requested canonical path: adopt it once, with
    /// recorded provenance, instead of silently reusing or hard-failing.
    pub(super) adopt_path_only: bool,
    /// The preferred slot was reused on positive project-local legacy
    /// evidence (`.feanorfs` inside the workspace), not path-only adoption.
    pub(super) from_legacy: bool,
    /// The matched slot carries a tombstone but the live folder claims its
    /// identity: `ensure` clears the tombstone after revalidation.
    pub(super) revive: bool,
}

pub(super) fn ensure_state_path_lease(root: &Path, state: &Path) -> Result<()> {
    let slot = state
        .file_name()
        .and_then(|name| name.to_str())
        .context("global workspace state slot is not UTF-8")?;
    crate::workspace_state_registry::ensure_shared_state_lease(root, slot)
}

/// Directories of one state registry; fails past the bounded slot count.
pub(crate) fn bounded_slots(
    entries: fs::ReadDir,
    registry: &'static str,
) -> impl Iterator<Item = Result<PathBuf>> {
    let mut scanned = 0usize;
    entries.filter_map(move |entry| {
        let directory = entry
            .with_context(|| format!("read {registry} entry"))
            .and_then(|entry| {
                let kind = entry
                    .file_type()
                    .with_context(|| format!("inspect {registry} entry"))?;
                Ok(kind.is_dir().then(|| entry.path()))
            })
            .transpose()?;
        if directory.is_ok() {
            scanned = scanned.saturating_add(1);
            if scanned > MAX_WORKSPACE_STATE_SLOTS {
                return Some(Err(anyhow::anyhow!(
                    "{registry} exceeds bounded slot count"
                )));
            }
        }
        Some(directory)
    })
}

pub(crate) fn state_directory_exists(state: &Path) -> Result<bool> {
    match fs::symlink_metadata(state) {
        Ok(metadata) if metadata.is_dir() && !metadata.file_type().is_symlink() => Ok(true),
        Ok(_) => bail!(
            "workspace state is not a regular directory: {}",
            state.display()
        ),
        Err(error) if error.kind() == std::io::ErrorKind::NotFound => Ok(false),
        Err(error) => Err(error).context("inspect workspace state"),
    }
}

pub(super) fn location_matches(slot: &Path, canonical: &str) -> Result<bool> {
    let path = slot.join("location");
    let metadata = match fs::symlink_metadata(&path) {
        Ok(metadata) if metadata.is_file() && !metadata.file_type().is_symlink() => metadata,
        Ok(_) => bail!(
            "workspace location is not a regular file: {}",
            path.display()
        ),
        Err(error) if error.kind() == std::io::ErrorKind::NotFound => return Ok(false),
        Err(error) => return Err(error).context("inspect workspace location"),
    };
    if metadata.len() > MAX_WORKSPACE_IDENTITY_BYTES {
        bail!("workspace location exceeds bounded size");
    }
    let mut stored = String::with_capacity(metadata.len() as usize);
    fs::File::open(&path)
        .context("open workspace location")?
        .take(MAX_WORKSPACE_IDENTITY_BYTES + 1)
        .read_to_string(&mut stored)
        .context("read workspace location")?;
    Ok(stored.trim() == canonical)
}

pub(super) fn resolve_workspace_state_in(
    workspace: &Path,
    root: &Path,
    allow_mismatched_preferred: bool,
) -> Result<WorkspaceStateResolution> {
    let workspaces = root.join("workspaces");
    let preferred = workspaces.join(workspace_state_id(workspace)?);
    let preferred_exists = state_directory_exists(&preferred)?;
    let Some(identity) = current_workspace_identity(workspace)? else {
        ensure_state_path_lease(root, &preferred)?;
        if state_directory_exists(&preferred)? != preferred_exists {
            bail!("workspace state changed while its lifetime lease was being acquired");
        }
        return Ok(WorkspaceStateResolution {
            path: preferred,
            identity: None,
            slot_existed: false,
            adopt_path_only: false,
            from_legacy: false,
            revive: false,
        });
    };
    if preferred_exists && identity.matches(read_workspace_identity(&preferred)?.as_deref()) {
        ensure_state_path_lease(root, &preferred)?;
        if !state_directory_exists(&preferred)?
            || !identity.matches(read_workspace_identity(&preferred)?.as_deref())
        {
            bail!("workspace state changed while its lifetime lease was being acquired");
        }
        return Ok(WorkspaceStateResolution {
            revive: crate::workspace_state_registry::slot_tombstoned(&preferred)?,
            path: preferred,
            identity: Some(identity),
            slot_existed: true,
            adopt_path_only: false,
            from_legacy: false,
        });
    }

    // Verified O(1) moved-workspace lookup. The identity file inside the
    // candidate stays authoritative, and the index is trusted only while no
    // slot creation, removal, or rename has happened since it was written:
    // such a mutation could have introduced a second slot claiming the same
    // identity, so a stale index falls through to the bounded scan, which
    // keeps the fail-closed ambiguity check intact.
    let index_fresh = crate::workspace_state_registry::identity_index_fresh(root, &workspaces)?;
    if index_fresh {
        if let Some(candidate) = crate::workspace_state_registry::index_lookup(root, &identity)? {
            if candidate != preferred
                && candidate.is_dir()
                && identity.matches(read_workspace_identity(&candidate)?.as_deref())
            {
                ensure_state_path_lease(root, &candidate)?;
                if !state_directory_exists(&candidate)?
                    || !identity.matches(read_workspace_identity(&candidate)?.as_deref())
                {
                    bail!("workspace state changed while its lifetime lease was being acquired");
                }
                return Ok(WorkspaceStateResolution {
                    path: candidate.clone(),
                    identity: Some(identity),
                    slot_existed: true,
                    adopt_path_only: false,
                    from_legacy: false,
                    revive: crate::workspace_state_registry::slot_tombstoned(&candidate)?,
                });
            }
        }
    }

    // Bounded fallback scan: only reached when the index is missing, corrupt,
    // or stale, and it repairs the index through the next `ensure`.
    let entries = match fs::read_dir(&workspaces) {
        Ok(entries) => entries,
        Err(error) if error.kind() == std::io::ErrorKind::NotFound => {
            ensure_state_path_lease(root, &preferred)?;
            if state_directory_exists(&preferred)? {
                bail!("workspace state changed while its lifetime lease was being acquired");
            }
            return Ok(WorkspaceStateResolution {
                path: preferred,
                identity: Some(identity),
                slot_existed: false,
                adopt_path_only: false,
                from_legacy: false,
                revive: false,
            });
        }
        Err(error) => return Err(error).context("search global workspace registry"),
    };
    let mut matches = Vec::new();
    for slot in bounded_slots(entries, "global workspace registry") {
        let candidate = slot?;
        if crate::workspace_state_registry::slot_tombstoned(&candidate)? {
            // Retired state is inert: resolution can never resurrect it.
            continue;
        }
        if identity.matches(read_workspace_identity(&candidate)?.as_deref()) {
            matches.push(candidate);
            if matches.len() > 1 {
                bail!("workspace identity is ambiguous across multiple state directories");
            }
        }
    }
    if let Some(candidate) = matches.pop() {
        ensure_state_path_lease(root, &candidate)?;
        if !state_directory_exists(&candidate)?
            || crate::workspace_state_registry::slot_tombstoned(&candidate)?
            || !identity.matches(read_workspace_identity(&candidate)?.as_deref())
        {
            bail!("workspace state changed while its lifetime lease was being acquired");
        }
        return Ok(WorkspaceStateResolution {
            path: candidate,
            identity: Some(identity),
            slot_existed: true,
            adopt_path_only: false,
            from_legacy: false,
            revive: false,
        });
    }
    if preferred_exists {
        if allow_mismatched_preferred {
            // Compatibility migration must inspect the exact legacy slot even
            // when its identity is stale, so it can preserve rather than adopt
            // the bytes. Ordinary workspace resolution still fails closed.
            ensure_state_path_lease(root, &preferred)?;
            if !state_directory_exists(&preferred)? {
                bail!("workspace state changed while its lifetime lease was being acquired");
            }
            return Ok(WorkspaceStateResolution {
                path: preferred,
                identity: Some(identity),
                slot_existed: true,
                adopt_path_only: false,
                from_legacy: false,
                revive: false,
            });
        }
        // A project-local legacy store is positive evidence that migration,
        // rather than path reuse, owns this transition. The migration path
        // compares/quarantines the overlapping global bytes before writing.
        if workspace.join(LEGACY_STATE_DIR).is_dir() {
            ensure_state_path_lease(root, &preferred)?;
            if !state_directory_exists(&preferred)? {
                bail!("workspace state changed while its lifetime lease was being acquired");
            }
            return Ok(WorkspaceStateResolution {
                path: preferred,
                identity: Some(identity),
                slot_existed: true,
                adopt_path_only: false,
                from_legacy: true,
                revive: false,
            });
        }
        // Upgrade adoption: a slot from a version that never recorded an
        // identity is adopted exactly once, with written provenance, and only
        // when the recorded location proves it was established for this exact
        // path. Anything else fails closed — never silently.
        if read_workspace_identity(&preferred)?.is_none() {
            let canonical = canonical_workspace(workspace)?
                .to_str()
                .context("workspace path is not valid UTF-8 and cannot be adopted portably")?
                .to_string();
            if location_matches(&preferred, &canonical)? {
                ensure_state_path_lease(root, &preferred)?;
                if !state_directory_exists(&preferred)?
                    || read_workspace_identity(&preferred)?.is_some()
                    || !location_matches(&preferred, &canonical)?
                {
                    bail!("workspace state changed while its lifetime lease was being acquired");
                }
                return Ok(WorkspaceStateResolution {
                    path: preferred,
                    identity: Some(identity),
                    slot_existed: true,
                    adopt_path_only: true,
                    from_legacy: false,
                    revive: false,
                });
            }
        }
        bail!(
            "workspace path now identifies a different folder; refusing to reuse state at {}",
            preferred.display()
        );
    }
    ensure_state_path_lease(root, &preferred)?;
    if state_directory_exists(&preferred)? {
        bail!("workspace state changed while its lifetime lease was being acquired");
    }
    Ok(WorkspaceStateResolution {
        path: preferred,
        identity: Some(identity),
        slot_existed: false,
        adopt_path_only: false,
        from_legacy: false,
        revive: false,
    })
}

/// Side-effect-free hint that `workspace` has configuration at its
/// preferred path-hash slot or in legacy in-project state. Unlike
/// [`workspace_is_configured`] it takes no state lease, so hooks that run in
/// arbitrary folders leave no files behind; a moved workspace reads `false`.
#[must_use]
pub fn workspace_has_preferred_state(workspace: &Path) -> bool {
    let preferred = workspace_state_id(workspace).and_then(|id| {
        Ok(global_state_root()?
            .join("workspaces")
            .join(id)
            .join("config.json"))
    });
    preferred.is_ok_and(|config| config.is_file())
        || workspace
            .join(LEGACY_STATE_DIR)
            .join("config.json")
            .is_file()
}

/// Locates a workspace's existing state slot for read-only inspection, without
/// creating state or taking the full-lifetime lease. Long-lived observers such
/// as the supervisor use it so a workspace they stop managing stays
/// retirable. A slot is found at its path-hash location or, after a move,
/// through a fresh identity index; tombstoned and stale-index cases read as
/// absent. Callers that write slot bytes must use
/// [`ensure_workspace_state`](crate::workspace_layout::ensure_workspace_state).
pub fn find_workspace_state(workspace: &Path) -> Result<Option<PathBuf>> {
    find_workspace_state_in(workspace, &global_state_root()?)
}

pub(crate) fn find_workspace_state_in(workspace: &Path, root: &Path) -> Result<Option<PathBuf>> {
    let workspaces = root.join("workspaces");
    let preferred = workspaces.join(workspace_state_id(workspace)?);
    let Some(identity) = current_workspace_identity(workspace)? else {
        return Ok(state_directory_exists(&preferred)?.then_some(preferred));
    };
    let candidate = if state_directory_exists(&preferred)?
        && identity.matches(read_workspace_identity(&preferred)?.as_deref())
    {
        Some(preferred)
    } else if crate::workspace_state_registry::identity_index_fresh(root, &workspaces)? {
        crate::workspace_state_registry::index_lookup(root, &identity)?
    } else {
        None
    };
    let Some(candidate) = candidate else {
        return Ok(None);
    };
    if !state_directory_exists(&candidate)?
        || !identity.matches(read_workspace_identity(&candidate)?.as_deref())
        || crate::workspace_state_registry::slot_tombstoned(&candidate)?
    {
        return Ok(None);
    }
    Ok(Some(candidate))
}

pub fn workspace_is_configured(workspace: &Path) -> bool {
    workspace_state_path(workspace).is_ok_and(|state| state.join("config.json").is_file())
        || workspace
            .join(LEGACY_STATE_DIR)
            .join("config.json")
            .is_file()
}

pub(super) fn write_location(state: &Path, workspace: &Path) -> Result<()> {
    let canonical = canonical_workspace(workspace)?;
    let canonical = canonical
        .to_str()
        .context("workspace path is not valid UTF-8 and cannot be persisted portably")?;
    write_private_if_changed(&state.join("location"), canonical.as_bytes())
}

/// [`write_private`] for records re-asserted on every state resolution: an
/// already identical private file costs a read instead of two disk flushes.
pub(super) fn write_private_if_changed(path: &Path, bytes: &[u8]) -> Result<()> {
    let unchanged = fs::symlink_metadata(path).is_ok_and(|metadata| {
        #[cfg(unix)]
        let private = {
            use std::os::unix::fs::PermissionsExt as _;
            metadata.permissions().mode() & 0o777 == 0o600
        };
        #[cfg(not(unix))]
        let private = true;
        private && metadata.is_file() && metadata.len() == bytes.len() as u64
    }) && fs::read(path).is_ok_and(|current| current == bytes);
    if unchanged {
        return Ok(());
    }
    write_private(path, bytes)
}

/// Private durable replacement: writes `bytes` to `path`
/// with mode 0o600 via a temp file, data sync, atomic rename, and — on Unix —
/// a parent-directory sync so the rename survives power loss. A parent-sync
/// failure reports the write as committed-but-durability-uncertain (the rename
/// already happened); callers must not roll back committed state.
pub(crate) fn write_private(path: &Path, bytes: &[u8]) -> Result<()> {
    let parent = path.parent().context("private state file has no parent")?;
    private_dir(parent)?;
    let mut file = crate::fs_util::open_private(path)?;
    file.write_all(bytes)?;
    file.sync_all()?;
    file.commit()?;
    #[cfg(unix)]
    {
        if let Some(parent) = path
            .parent()
            .filter(|parent| !parent.as_os_str().is_empty())
        {
            if let Err(error) = fs::File::open(parent).and_then(|dir| dir.sync_all()) {
                return Err(crate::durable::durability_uncertain(parent, error));
            }
        }
    }
    Ok(())
}

pub(crate) fn retention_age() -> Duration {
    let days = std::env::var("FEANORFS_RETENTION_DAYS")
        .ok()
        .and_then(|value| value.parse::<u64>().ok())
        .filter(|days| *days > 0)
        .unwrap_or(DEFAULT_RETENTION_DAYS);
    Duration::from_secs(days.saturating_mul(24 * 60 * 60))
}

pub fn maintain_workspace_state(state: &Path) -> Result<()> {
    let retention = retention_age();
    purge_old_children(&state.join("tmp"), TEMP_RETENTION)?;
    purge_old_children(&state.join("recovery"), retention)?;
    rotate_log(&state.join("feanorfs.log"), retention)?;
    Ok(())
}

/// Runs due private-state maintenance and reports whether it was due, so the
/// caller can purge worktree temps after it released the migration lock.
pub(super) fn maintain_workspace(state: &Path) -> Result<bool> {
    let stamp = state.join("maintenance.stamp");
    if fs::metadata(&stamp)
        .ok()
        .and_then(|metadata| metadata.modified().ok())
        .and_then(|modified| SystemTime::now().duration_since(modified).ok())
        .is_some_and(|age| age < MAINTENANCE_INTERVAL)
    {
        return Ok(false);
    }
    maintain_workspace_state(state)?;
    write_private(&stamp, b"workspace maintenance v1\n")?;
    Ok(true)
}

/// Removes abandoned sibling temps. They are only ever written beside synced
/// paths, so this visits the directories a scan visits and never enters
/// `node_modules`, `target`, or linked worktrees, which can hold millions of
/// entries. The ignore rules come from `state` because the walker's own lookup
/// takes a shared slot lease, which deadlocks under a legacy migration's
/// exclusive one.
pub(super) fn purge_stale_worktree_temps(workspace: &Path, state: &Path) {
    let now = SystemTime::now();
    let rules = fs::read_to_string(state.join("ignore")).unwrap_or_default();
    let directories =
        crate::local::build_workspace_walker_with_ignore_policy(workspace, false, Some(&rules))
            .build()
            .flatten()
            .filter(|entry| entry.file_type().is_some_and(|kind| kind.is_dir()));
    for directory in directories {
        // The walker hides temp names, so list each directory directly.
        let Ok(entries) = fs::read_dir(directory.path()) else {
            continue;
        };
        for entry in entries.flatten() {
            let abandoned = entry
                .file_name()
                .to_string_lossy()
                .starts_with(".feanorfs-tmp-")
                && entry.metadata().is_ok_and(|metadata| {
                    metadata.is_file()
                        && metadata
                            .modified()
                            .ok()
                            .and_then(|modified| now.duration_since(modified).ok())
                            .is_some_and(|age| age > TEMP_RETENTION)
                });
            if abandoned {
                let _ = fs::remove_file(entry.path());
            }
        }
    }
}

pub(super) fn purge_old_children(directory: &Path, max_age: Duration) -> Result<()> {
    let Ok(entries) = fs::read_dir(directory) else {
        return Ok(());
    };
    let now = SystemTime::now();
    for entry in entries.flatten() {
        let Ok(metadata) = entry.metadata() else {
            continue;
        };
        let Ok(modified) = metadata.modified() else {
            continue;
        };
        if now.duration_since(modified).unwrap_or_default() <= max_age {
            continue;
        }
        let path = entry.path();
        if metadata.is_dir() {
            let _ = fs::remove_dir_all(path);
        } else {
            let _ = fs::remove_file(path);
        }
    }
    Ok(())
}

pub(super) fn rotate_log(log: &Path, retention: Duration) -> Result<()> {
    let lock_path = log.with_extension("log.lock");
    let mut lock_options = OpenOptions::new();
    lock_options.read(true).write(true).create(true);
    #[cfg(unix)]
    {
        use std::os::unix::fs::OpenOptionsExt as _;
        lock_options.mode(0o600).custom_flags(libc::O_NOFOLLOW);
    }
    let lock = lock_options.open(lock_path)?;
    #[cfg(unix)]
    {
        use std::os::unix::fs::PermissionsExt as _;
        lock.set_permissions(fs::Permissions::from_mode(0o600))?;
    }
    match fs2::FileExt::try_lock_exclusive(&lock) {
        Ok(()) => {}
        Err(error)
            if error.kind() == std::io::ErrorKind::WouldBlock
                || error.raw_os_error() == fs2::lock_contended_error().raw_os_error() =>
        {
            return Ok(());
        }
        Err(error) => return Err(error.into()),
    }

    let rotated = log.with_extension("log.old");
    if fs::metadata(&rotated).is_ok_and(|metadata| metadata.len() > MAX_LOG_BYTES) {
        fs::remove_file(&rotated)?;
    }
    #[cfg(unix)]
    if rotated.exists() {
        use std::os::unix::fs::PermissionsExt as _;
        fs::set_permissions(&rotated, fs::Permissions::from_mode(0o600))?;
    }
    let Ok(metadata) = fs::metadata(log) else {
        return Ok(());
    };
    let expired = metadata
        .modified()
        .ok()
        .and_then(|modified| SystemTime::now().duration_since(modified).ok())
        .is_some_and(|age| age > retention);
    if metadata.len() <= MAX_LOG_BYTES && !expired {
        return Ok(());
    }
    match fs::remove_file(&rotated) {
        Ok(()) => {}
        Err(error) if error.kind() == std::io::ErrorKind::NotFound => {}
        Err(error) => return Err(error.into()),
    }
    if metadata.len() > MAX_LOG_BYTES {
        // Never retain an oversized generation produced by an older or
        // uncooperative writer. Active descriptors may finish their current
        // record on the unlinked inode; bounded writers reopen the live path.
        fs::remove_file(log)?;
    } else {
        fs::rename(log, &rotated)?;
        #[cfg(unix)]
        {
            use std::os::unix::fs::PermissionsExt as _;
            fs::set_permissions(rotated, fs::Permissions::from_mode(0o600))?;
        }
    }
    Ok(())
}
