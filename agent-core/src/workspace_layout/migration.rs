use super::identity::{canonical_workspace, revalidate_workspace_identity, workspace_state_id};
use super::paths::{
    global_state_root, maintain_workspace, private_dir, purge_stale_worktree_temps,
    resolve_workspace_state_in, write_location, write_private, write_private_if_changed,
    WorkspaceStateResolution, LEGACY_STATE_DIR,
};
use crate::state::LocalStateV1;
use anyhow::{bail, Context as _, Result};
use std::fs;
use std::io::Read as _;
use std::path::{Path, PathBuf};
use std::time::{Duration, SystemTime, UNIX_EPOCH};

pub(super) const LEGACY_IGNORE_FILE: &str = ".feanorfsignore";
/// Return the global workspace state directory, migrating the legacy in-project
/// directory and ignore policy on first access.
pub fn ensure_workspace_state(workspace: &Path) -> Result<PathBuf> {
    ensure_workspace_state_in(workspace, &global_state_root()?)
}

pub(crate) fn ensure_workspace_state_in(workspace: &Path, root: &Path) -> Result<PathBuf> {
    let resolution = resolve_workspace_state_in(workspace, root, false)?;
    let WorkspaceStateResolution {
        path: state,
        identity,
        slot_existed,
        adopt_path_only,
        from_legacy,
        revive,
    } = resolution;
    let workspaces = state
        .parent()
        .context("global workspace state has no parent")?;
    private_dir(workspaces)?;
    let id = workspace_state_id(workspace)?;
    let state_slot = state
        .file_name()
        .and_then(|name| name.to_str())
        .context("global workspace state slot is not UTF-8")?;
    let lock = workspaces.join(format!(".{state_slot}.migration.lock"));
    let _guard = MigrationLock::acquire(&lock)?;
    revalidate_workspace_identity(workspace, identity.as_ref())?;

    let legacy = workspace.join(LEGACY_STATE_DIR);
    let legacy_is_global_root = paths_resolve_to_same_location(&legacy, root);
    // Path-hash migration moves state bytes (rename or verified copy), so it
    // is serialized against every other live process's full-lifetime state
    // lease and fails closed while any of them holds the slot.
    let _exclusive = if !legacy_is_global_root && legacy.exists() {
        Some(
            crate::workspace_state_registry::ExclusiveStateLease::try_acquire(root, state_slot)
                .with_context(|| {
                    format!(
                        "serialize path-hash migration for workspace-state slot {}",
                        state_slot
                    )
                })?,
        )
    } else {
        None
    };
    if !legacy_is_global_root {
        recover_overlapping_state(root, &id, &legacy, &state)?;
    }
    if legacy.exists() && !legacy_is_global_root {
        migrate_legacy_state(&legacy, &state, workspaces, &id)?;
        relocate_conflict_paths(&state, &legacy, &state)?;
    } else {
        private_dir(&state)?;
    }
    migrate_agent_layouts(&state)?;

    import_legacy_ignore(workspace, &state)?;
    revalidate_workspace_identity(workspace, identity.as_ref())?;
    write_location(&state, workspace)?;
    let mut index_record = None;
    if let Some(identity) = identity.as_ref() {
        write_private_if_changed(&state.join("identity"), identity.stable.as_bytes())?;
        let canonical = canonical_workspace(workspace)?
            .to_str()
            .context("workspace path is not valid UTF-8 and cannot be recorded portably")?
            .to_string();
        if revive {
            // The live folder claims a tombstoned slot and the identity was
            // revalidated above: retirement is revoked, not deleted around.
            crate::workspace_state_registry::clear_slot_tombstone(&state)?;
            tracing::info!("Revived retired workspace state at {}", state.display());
        }
        if !slot_existed || adopt_path_only || from_legacy {
            // Prospective provenance, recorded the first time a slot becomes
            // identity-bound. Adoption and legacy migration are explicit and
            // marked; fresh slots carry no adoption marker.
            let provenance = crate::workspace_state_registry::SlotProvenance {
                version: 1,
                established_unix_ns: SystemTime::now()
                    .duration_since(UNIX_EPOCH)
                    .map(|duration| duration.as_nanos() as u64)
                    .unwrap_or_default(),
                identity: identity.stable.clone(),
                canonical_path: canonical.clone(),
                adopted_from: if adopt_path_only {
                    Some("absent-identity".to_string())
                } else if from_legacy {
                    Some("legacy-migration".to_string())
                } else {
                    None
                },
            };
            crate::workspace_state_registry::write_slot_provenance(&state, &provenance)?;
        }
        index_record = Some((identity.stable.clone(), canonical));
    }
    let maintained = maintain_workspace(&state)?;
    revalidate_workspace_identity(workspace, identity.as_ref())?;
    // Publish the index after slot maintenance. The migration lock inode
    // persists; dropping the guard only releases its kernel ownership.
    drop(_guard);
    if let Some((identity, canonical)) = index_record {
        crate::workspace_state_registry::upsert_index_entry(
            root, &identity, &canonical, state_slot,
        )?;
    }
    crate::workspace_state_registry::maybe_sweep_retired_state(root);
    // Walking the worktree can outlast the ten seconds other processes wait
    // for the migration lock, so it runs after the guard is gone. A folder
    // without configuration was never synced and has no temps of ours.
    if maintained && (state.join("config.json").is_file() || workspace.starts_with(root)) {
        purge_stale_worktree_temps(workspace, &state);
    }
    Ok(state)
}

pub(super) fn paths_resolve_to_same_location(left: &Path, right: &Path) -> bool {
    if left == right {
        return true;
    }
    match (fs::canonicalize(left), fs::canonicalize(right)) {
        (Ok(left), Ok(right)) => left == right,
        _ => false,
    }
}

pub(super) fn recover_overlapping_state(
    root: &Path,
    id: &str,
    legacy: &Path,
    state: &Path,
) -> Result<()> {
    if !legacy.exists() || !state.exists() {
        return Ok(());
    }
    if trees_equal(legacy, state)? {
        fs::remove_dir_all(legacy).context("finish interrupted workspace-state migration")?;
        return Ok(());
    }

    // The project-local directory is the state an older installed client could
    // still be updating. Preserve the partial/stale global copy, then migrate
    // that active legacy state. No bytes are discarded.
    let quarantine = root.join("quarantine");
    private_dir(&quarantine)?;
    let destination = unique_child(&quarantine, &format!("workspace-{id}-global"));
    fs::rename(state, &destination).with_context(|| {
        format!(
            "quarantine conflicting global workspace state at {}",
            destination.display()
        )
    })?;
    tracing::warn!(
        "Preserved conflicting global workspace state at {} before migrating {}",
        destination.display(),
        legacy.display()
    );
    Ok(())
}

pub(super) fn migrate_legacy_state(
    legacy: &Path,
    state: &Path,
    workspaces: &Path,
    id: &str,
) -> Result<()> {
    if !legacy.is_dir() {
        bail!(
            "legacy FeanorFS state is not a directory: {}",
            legacy.display()
        );
    }
    match fs::rename(legacy, state) {
        Ok(()) => return Ok(()),
        Err(rename_error) => tracing::debug!(
            "Direct workspace-state move failed ({}); using verified copy fallback",
            rename_error
        ),
    }

    let staging = unique_child(workspaces, &format!(".{id}.migrating"));
    let result = (|| -> Result<()> {
        copy_tree(legacy, &staging)?;
        if !trees_equal(legacy, &staging)? {
            bail!("workspace-state copy verification failed");
        }
        fs::rename(&staging, state).context("publish copied global workspace state")?;
        fs::remove_dir_all(legacy).context("remove verified legacy workspace state")?;
        Ok(())
    })();
    if result.is_err() {
        let _ = fs::remove_dir_all(&staging);
    }
    result.with_context(|| {
        format!(
            "move workspace state out of the project from {} to {}",
            legacy.display(),
            state.display()
        )
    })
}

pub(crate) fn unique_child(parent: &Path, stem: &str) -> PathBuf {
    let stamp = SystemTime::now()
        .duration_since(UNIX_EPOCH)
        .map(|duration| duration.as_nanos())
        .unwrap_or_default();
    parent.join(format!("{stem}-{stamp}-{}", std::process::id()))
}

pub(super) fn copy_tree(source: &Path, destination: &Path) -> Result<()> {
    private_dir(destination)?;
    for entry in fs::read_dir(source)? {
        let entry = entry?;
        let kind = entry.file_type()?;
        let target = destination.join(entry.file_name());
        if kind.is_dir() {
            copy_tree(&entry.path(), &target)?;
        } else if kind.is_file() {
            fs::copy(entry.path(), &target)?;
            fs::set_permissions(&target, entry.metadata()?.permissions())?;
        } else {
            bail!(
                "workspace state contains unsupported symlink or special file: {}",
                entry.path().display()
            );
        }
    }
    Ok(())
}

pub(super) fn trees_equal(left: &Path, right: &Path) -> Result<bool> {
    let left_entries = sorted_entries(left)?;
    let right_entries = sorted_entries(right)?;
    if left_entries.len() != right_entries.len() {
        return Ok(false);
    }
    for ((left_name, left_kind), (right_name, right_kind)) in
        left_entries.into_iter().zip(right_entries)
    {
        if left_name != right_name || left_kind != right_kind {
            return Ok(false);
        }
        let left_path = left.join(&left_name);
        let right_path = right.join(&right_name);
        match left_kind {
            EntryKind::Directory => {
                if !trees_equal(&left_path, &right_path)? {
                    return Ok(false);
                }
            }
            EntryKind::File => {
                if fs::metadata(&left_path)?.len() != fs::metadata(&right_path)?.len()
                    || !files_equal(&left_path, &right_path)?
                {
                    return Ok(false);
                }
            }
        }
    }
    Ok(true)
}

#[derive(Clone, Copy, PartialEq, Eq)]
pub(super) enum EntryKind {
    Directory,
    File,
}

pub(super) fn sorted_entries(directory: &Path) -> Result<Vec<(std::ffi::OsString, EntryKind)>> {
    let mut entries = Vec::new();
    for entry in fs::read_dir(directory)? {
        let entry = entry?;
        let kind = entry.file_type()?;
        let kind = if kind.is_dir() {
            EntryKind::Directory
        } else if kind.is_file() {
            EntryKind::File
        } else {
            bail!(
                "unsupported workspace-state entry: {}",
                entry.path().display()
            );
        };
        entries.push((entry.file_name(), kind));
    }
    entries.sort_by(|left, right| left.0.cmp(&right.0));
    Ok(entries)
}

pub(super) fn files_equal(left: &Path, right: &Path) -> Result<bool> {
    let mut left = fs::File::open(left)?;
    let mut right = fs::File::open(right)?;
    let mut left_buffer = [0_u8; 64 * 1024];
    let mut right_buffer = [0_u8; 64 * 1024];
    loop {
        let left_read = left.read(&mut left_buffer)?;
        let right_read = right.read(&mut right_buffer)?;
        if left_read != right_read || left_buffer[..left_read] != right_buffer[..right_read] {
            return Ok(false);
        }
        if left_read == 0 {
            return Ok(true);
        }
    }
}

pub(super) fn relocate_conflict_paths(
    state: &Path,
    old_root: &Path,
    new_root: &Path,
) -> Result<()> {
    let path = state.join("local_state.json");
    let content = match fs::read_to_string(&path) {
        Ok(content) => content,
        Err(error) if error.kind() == std::io::ErrorKind::NotFound => return Ok(()),
        Err(error) => return Err(error).context("read migrated local conflict state"),
    };
    let mut local = LocalStateV1::from_json(&content)?;
    let mut changed = false;
    for record in local.conflict_registry.values_mut() {
        let current = Path::new(&record.conflict_dir);
        if let Ok(relative) = current.strip_prefix(old_root) {
            let relocated = new_root.join(relative);
            record.conflict_dir = relocated
                .to_str()
                .ok_or_else(|| {
                    anyhow::anyhow!(
                        "relocated conflict directory is not valid UTF-8: {}",
                        relocated.display()
                    )
                })?
                .to_string();
            changed = true;
        }
    }
    if changed {
        write_private(&path, local.to_json()?.as_bytes())?;
    }
    Ok(())
}

pub(super) fn migrate_agent_layouts(state: &Path) -> Result<()> {
    let agents = state.join("agents");
    let entries = match fs::read_dir(&agents) {
        Ok(entries) => entries,
        Err(error) if error.kind() == std::io::ErrorKind::NotFound => return Ok(()),
        Err(error) => return Err(error).context("read legacy agent workspaces"),
    };
    for entry in entries {
        let entry = entry?;
        if !entry.file_type()?.is_dir() {
            continue;
        }
        let root = entry.path();
        let worktree = root.join("worktree");
        if worktree.is_dir() {
            continue;
        }
        let staging = root.join("worktree.migrating");
        // Missing worktree alone is not evidence of a legacy checkout.
        // Leave partial modern state intact, including a removed worktree.
        if !root.join(LEGACY_STATE_DIR).join("base-snapshot").is_file() && !staging.is_dir() {
            continue;
        }
        private_dir(&staging)?;
        let children = fs::read_dir(&root)?
            .filter_map(std::result::Result::ok)
            .map(|child| child.path())
            .collect::<Vec<_>>();
        for child in children {
            let name = child.file_name().and_then(|name| name.to_str());
            if matches!(
                name,
                Some("state" | "worktree" | "worktree.migrating" | "legacy-state")
            ) {
                continue;
            }
            if name == Some(LEGACY_STATE_DIR) {
                let base = child.join("base-snapshot");
                let destination = root.join("state/base-snapshot");
                if base.is_file() && !destination.exists() {
                    if let Some(parent) = destination.parent() {
                        private_dir(parent)?;
                    }
                    fs::copy(&base, &destination)?;
                }
                fs::rename(&child, root.join("legacy-state"))
                    .context("preserve legacy agent cache outside its worktree")?;
                continue;
            }
            let destination = staging.join(
                child
                    .file_name()
                    .context("legacy agent entry has no file name")?,
            );
            fs::rename(&child, destination).context("move legacy agent content into worktree")?;
        }
        fs::rename(&staging, &worktree).context("publish migrated agent worktree")?;
    }
    Ok(())
}

pub(super) fn import_legacy_ignore(workspace: &Path, state: &Path) -> Result<()> {
    let legacy = workspace.join(LEGACY_IGNORE_FILE);
    if !legacy.exists() {
        return Ok(());
    }
    if !fs::symlink_metadata(&legacy)?.file_type().is_file() {
        bail!(
            "legacy project-local ignore policy is not a regular file: {}",
            legacy.display()
        );
    }
    let content = fs::read(&legacy).context("read legacy project-local ignore policy")?;
    let destination = state.join("ignore");
    if destination.exists() && fs::read(&destination)? != content {
        let previous = unique_child(state, "ignore.previous");
        fs::rename(&destination, &previous)
            .context("preserve previous global workspace ignore policy")?;
        tracing::warn!(
            "Preserved a differing global ignore policy at {} before importing the active legacy policy",
            previous.display()
        );
    }
    write_private(&destination, &content)?;
    fs::remove_file(&legacy).context("remove migrated project-local ignore policy")?;
    Ok(())
}

pub(super) struct MigrationLock {
    _file: fs::File,
}

impl MigrationLock {
    fn acquire(path: &Path) -> Result<Self> {
        Self::acquire_with_timeout(path, Duration::from_secs(10))
    }

    fn acquire_with_timeout(path: &Path, timeout: Duration) -> Result<Self> {
        let deadline = std::time::Instant::now() + timeout;
        loop {
            match crate::lock::try_acquire_persistent_lock(path, "workspace state migration") {
                Ok(file) => return Ok(Self { _file: file }),
                Err(error) if crate::lock::is_lock_contention(&error) => {
                    if std::time::Instant::now() >= deadline {
                        // Retain the typed cause. A busy peer is retryable,
                        // even after the initial bounded wait expires.
                        return Err(error).context("workspace state migration is already running");
                    }
                    std::thread::sleep(Duration::from_millis(50));
                }
                Err(error) => return Err(error),
            }
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn migration_timeout_remains_retryable_contention() {
        let directory = tempfile::tempdir().unwrap();
        let path = directory.path().join("migration.lock");
        fs::write(&path, "existing diagnostic").unwrap();
        let owner = MigrationLock::acquire(&path).unwrap();
        let error = MigrationLock::acquire_with_timeout(&path, Duration::ZERO)
            .err()
            .expect("migration lock must remain exclusive");
        assert!(crate::lock::is_lock_contention(&error));
        assert!(matches!(
            crate::agent::classify_continuous_error(&error),
            crate::agent::ContinuousErrorClass::Retryable
        ));
        drop(owner);
        MigrationLock::acquire_with_timeout(&path, Duration::ZERO).unwrap();
        assert_eq!(fs::read_to_string(path).unwrap(), "existing diagnostic");
    }
}
