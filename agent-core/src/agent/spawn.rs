use anyhow::{bail, Context as _, Result};
use feanorfs_common::FileState;
use std::collections::{BTreeSet, HashMap};
use std::path::{Path, PathBuf};
use std::time::{SystemTime, UNIX_EPOCH};
use tokio::fs;

use crate::api::ApiClient;
use crate::ctx::SyncCtx;
use crate::local::{build_workspace_walker, portable_rel_path, ClientDb};
use crate::lock::try_acquire_sync_lock;
use crate::paths::{agent_dir, agent_root, validate_name};
use crate::snapshot::SnapshotEngine;

struct SpawnCleanupGuard {
    target: PathBuf,
    restore_from: Option<PathBuf>,
    published: bool,
    armed: bool,
}

impl Drop for SpawnCleanupGuard {
    fn drop(&mut self) {
        if !self.armed || self.published {
            return;
        }

        if let Err(error) = remove_directory_if_present(&self.target) {
            tracing::error!(
                "failed to remove incomplete agent root {} during rollback: {error}; preserving backup at {}",
                self.target.display(),
                self.restore_from
                    .as_deref()
                    .map_or_else(|| "<none>".into(), |path| path.display().to_string())
            );
            return;
        }
        if let Some(backup) = &self.restore_from {
            if let Err(error) = std::fs::rename(backup, &self.target) {
                tracing::error!(
                    "failed to restore agent root {} during rollback: {error}; backup preserved at {}",
                    self.target.display(),
                    backup.display()
                );
            }
        }
    }
}

impl SpawnCleanupGuard {
    async fn rollback(&mut self) -> Result<()> {
        if !self.armed || self.published {
            return Ok(());
        }

        if let Err(error) = remove_directory_if_present_async(&self.target).await {
            self.armed = false;
            let backup = self
                .restore_from
                .as_deref()
                .map_or_else(|| "<none>".into(), |path| path.display().to_string());
            bail!(
                "rollback failed while removing incomplete agent root {}: {error}; original backup preserved at {backup}",
                self.target.display()
            );
        }
        if let Some(backup) = self.restore_from.as_deref() {
            if let Err(error) = fs::rename(backup, &self.target).await {
                self.armed = false;
                bail!(
                    "rollback failed while restoring agent root {}: {error}; original backup preserved at {}",
                    self.target.display(),
                    backup.display()
                );
            }
            self.restore_from = None;
        }
        self.armed = false;
        Ok(())
    }

    async fn finish_publication(&mut self) -> Result<()> {
        self.published = true;
        if let Some(backup) = self.restore_from.as_deref() {
            fs::remove_dir_all(backup).await.with_context(|| {
                format!(
                    "agent replacement was published, but the old backup could not be removed; preserved remainder at {}",
                    backup.display()
                )
            })?;
            self.restore_from = None;
        }
        self.armed = false;
        Ok(())
    }
}

fn replacement_backup_path(target: &Path) -> PathBuf {
    let file_name = target
        .file_name()
        .map(|name| name.to_string_lossy())
        .unwrap_or_else(|| "agent".into());
    let stamp = SystemTime::now()
        .duration_since(UNIX_EPOCH)
        .map(|duration| duration.as_nanos())
        .unwrap_or_default();
    target.with_file_name(format!("{file_name}.replace-backup-{stamp}"))
}

/// Copy one opened workspace file into the new worktree.
///
/// Each copy is flushed to the page cache here. [`flush_worktree`] drains the
/// device once for the whole worktree before the base ref is published.
fn copy_opened_source(
    mut source: std::fs::File,
    destination: &Path,
    logical_path: &str,
) -> Result<()> {
    let before = source.metadata()?;
    if let Some(parent) = destination.parent().filter(|parent| !parent.is_dir()) {
        std::fs::create_dir_all(parent)?;
    }
    let (mut output, copied) = match clone_opened_source(&source, &before, destination)
        .with_context(|| format!("open agent clone for {logical_path}"))?
    {
        Some(clone) => {
            let length = clone.metadata()?.len();
            (clone, length)
        }
        None => {
            let mut output = std::fs::OpenOptions::new()
                .create_new(true)
                .write(true)
                .open(destination)
                .with_context(|| format!("create agent copy for {logical_path}"))?;
            let copied = std::io::copy(&mut source, &mut output)?;
            (output, copied)
        }
    };
    let after = source.metadata()?;
    if copied != before.len()
        || before.len() != after.len()
        || before.modified().ok() != after.modified().ok()
    {
        return Err(super::continuous::retryable_volatility_failure(format!(
            "workspace file {logical_path} changed while spawning agent"
        )));
    }
    output.set_permissions(before.permissions())?;
    // Hand the bytes to the device exactly once: `flush_worktree` performs the
    // single `F_FULLFSYNC` barrier, so a per-file fsync here would drain the
    // device for every copied file.
    use std::io::Write as _;
    output.flush()?;
    Ok(())
}

/// Clone an opened file copy-on-write, or return `None` to request a byte copy.
///
/// The source stays descriptor-anchored. A failed clone creates nothing, so the
/// byte copy can always follow and report the real error. Linux needs no
/// equivalent: `std::io::copy` already uses `copy_file_range` there.
#[cfg(target_os = "macos")]
fn clone_opened_source(
    source: &std::fs::File,
    metadata: &std::fs::Metadata,
    destination: &Path,
) -> std::io::Result<Option<std::fs::File>> {
    use std::os::fd::AsRawFd as _;
    use std::os::macos::fs::MetadataExt as _;
    use std::os::unix::ffi::OsStrExt as _;

    /// `<sys/clonefile.h>`; not exported by the `libc` crate.
    const CLONE_NOOWNERCOPY: u32 = 0x0002;

    // A clone inherits file flags. An immutable one could not be edited or
    // cleaned, and a dataless one would stay a cloud placeholder.
    if metadata.st_flags() != 0 {
        return Ok(None);
    }
    let name = std::ffi::CString::new(destination.as_os_str().as_bytes())?;
    // SAFETY: the source descriptor and NUL-terminated path outlive the call.
    let status = unsafe {
        libc::fclonefileat(
            source.as_raw_fd(),
            libc::AT_FDCWD,
            name.as_ptr(),
            CLONE_NOOWNERCOPY,
        )
    };
    if status != 0 {
        return Ok(None);
    }
    std::fs::File::open(destination).map(Some)
}

#[cfg(not(target_os = "macos"))]
fn clone_opened_source(
    _source: &std::fs::File,
    _metadata: &std::fs::Metadata,
    _destination: &Path,
) -> std::io::Result<Option<std::fs::File>> {
    Ok(None)
}

/// Build/dependency directories seeded copy-on-write so a spawn copies no
/// block until either tree is written.
const BUILD_CACHE_DIRS: &[&str] = &["node_modules", ".venv", ".next", "target"];

/// Seeds top-level build caches from `base` into a new agent worktree.
///
/// Fail-soft: unsupported filesystems, existing destinations, symlinked
/// sources, and an affirmative `FEANORFS_NO_SEED_CACHES` (`1`, `true`, or
/// `yes`) simply skip seeding. Returns how many directories were cloned.
fn seed_build_caches(base: &Path, target: &Path) -> usize {
    let disabled = std::env::var_os("FEANORFS_NO_SEED_CACHES");
    if seed_caches_disabled(disabled.as_deref().and_then(|value| value.to_str())) {
        return 0;
    }
    let mut seeded = 0;
    for name in BUILD_CACHE_DIRS {
        let source = base.join(name);
        let destination = target.join(name);
        let Ok(metadata) = std::fs::symlink_metadata(&source) else {
            continue;
        };
        if !metadata.is_dir() || metadata.file_type().is_symlink() {
            continue;
        }
        if std::fs::symlink_metadata(&destination).is_ok() {
            continue;
        }
        match clone_directory(&source, &destination) {
            Ok(()) => seeded += 1,
            Err(error) => {
                tracing::debug!("not seeding {name} cache for the agent worktree: {error}");
            }
        }
    }
    seeded
}

/// Whether a `FEANORFS_NO_SEED_CACHES` value disables seeding.
///
/// Only explicit affirmative values count; `0`, `false`, `no`, or an empty
/// value keep the default (seed).
fn seed_caches_disabled(value: Option<&str>) -> bool {
    matches!(
        value
            .map(|value| value.trim().to_ascii_lowercase())
            .as_deref(),
        Some("1" | "true" | "yes")
    )
}

/// Directory-level copy-on-write clone. Never byte-copies gigabytes and never
/// turns the whole spawn into a failure; unsupported platforms report it.
#[cfg(target_os = "macos")]
fn clone_directory(source: &Path, destination: &Path) -> std::io::Result<()> {
    use std::os::unix::ffi::OsStrExt as _;

    /// `<sys/clonefile.h>`; not exported by the `libc` crate.
    const CLONE_NOOWNERCOPY: u32 = 0x0002;

    let source = std::ffi::CString::new(source.as_os_str().as_bytes())?;
    let destination = std::ffi::CString::new(destination.as_os_str().as_bytes())?;
    // SAFETY: both NUL-terminated paths outlive the call and the destination
    // does not exist yet.
    let status =
        unsafe { libc::clonefile(source.as_ptr(), destination.as_ptr(), CLONE_NOOWNERCOPY) };
    if status != 0 {
        return Err(std::io::Error::last_os_error());
    }
    Ok(())
}

#[cfg(not(target_os = "macos"))]
fn clone_directory(source: &Path, destination: &Path) -> std::io::Result<()> {
    clone_directory_with(source, destination, |source, destination| {
        reflink::reflink(source, destination)
    })
}

/// Recursive reflink mirror for platforms without a directory-level clone.
///
/// Split out from [`clone_directory`] so the traversal and cleanup behavior is
/// testable on every host. It is fail-soft at the directory level: the first
/// clone error removes the partial destination and returns, so seeding never
/// degrades into a byte copy of `node_modules/` or `target/`.
#[cfg(any(not(target_os = "macos"), test))]
fn clone_directory_with(
    source: &Path,
    destination: &Path,
    clone_file: impl Fn(&Path, &Path) -> std::io::Result<()>,
) -> std::io::Result<()> {
    // Never clean up a destination this helper did not create.
    std::fs::create_dir(destination)?;
    let result = clone_directory_contents(source, destination, &clone_file);
    if result.is_err() {
        let _ = remove_directory_if_present(destination);
    }
    result
}

#[cfg(any(not(target_os = "macos"), test))]
fn clone_directory_contents(
    source: &Path,
    destination: &Path,
    clone_file: &impl Fn(&Path, &Path) -> std::io::Result<()>,
) -> std::io::Result<()> {
    for entry in std::fs::read_dir(source)? {
        let entry = entry?;
        let source = entry.path();
        let file_type = std::fs::symlink_metadata(&source)?.file_type();
        if file_type.is_symlink() {
            continue;
        }
        let destination = destination.join(entry.file_name());
        if file_type.is_dir() {
            std::fs::create_dir(&destination)?;
            clone_directory_contents(&source, &destination, clone_file)?;
        } else if file_type.is_file() {
            clone_file(&source, &destination)?;
        }
    }
    Ok(())
}

/// Make every copied file durable before the agent base ref can name it.
///
/// Each file was already flushed to the page cache; this drains the device
/// once for the whole worktree. On macOS one `F_FULLFSYNC` persists all data
/// already handed to the device on the same volume.
fn flush_worktree(worktree: &Path) -> std::io::Result<()> {
    #[cfg(unix)]
    {
        std::fs::File::open(worktree)?.sync_all()
    }
    #[cfg(not(unix))]
    {
        let _ = worktree;
        Ok(())
    }
}

fn remove_directory_if_present(path: &Path) -> std::io::Result<()> {
    match std::fs::remove_dir_all(path) {
        Ok(()) => Ok(()),
        Err(error) if error.kind() == std::io::ErrorKind::NotFound => Ok(()),
        Err(error) => Err(error),
    }
}

async fn remove_directory_if_present_async(path: &Path) -> std::io::Result<()> {
    match fs::remove_dir_all(path).await {
        Ok(()) => Ok(()),
        Err(error) if error.kind() == std::io::ErrorKind::NotFound => Ok(()),
        Err(error) => Err(error),
    }
}

// Keep the low-level async facade source-compatible; the supported blocking SDK
// groups these switches in `SpawnOptions`.
#[allow(clippy::too_many_arguments)]
pub async fn spawn_agent(
    base: &Path,
    db: &ClientDb,
    api: &ApiClient,
    workspace_id: &str,
    name: &str,
    password: Option<&str>,
    no_sync: bool,
    replace: bool,
) -> Result<usize> {
    let config = if crate::workspace_layout::workspace_is_configured(base) {
        crate::local::load_config(base)?
    } else {
        crate::local::Config {
            server_url: String::new(),
            workspace_id: workspace_id.to_string(),
            encryption_password: password.map(ToString::to_string),
            server_password: None,
            tls_ca_pem: None,
            format_version: 1,
            hub_local: false,
            relay: None,
            mesh: None,
        }
    };

    let ctx = SyncCtx::from_config(api, db, base, &config)?;
    spawn_agent_with_ctx(&ctx, name, no_sync, replace).await
}

async fn spawn_agent_with_ctx(
    ctx: &SyncCtx<'_>,
    name: &str,
    no_sync: bool,
    replace: bool,
) -> Result<usize> {
    validate_name(name)?;
    let runner_lifecycle = if replace {
        Some(super::runner::RunnerLifecycleLock::acquire_async(ctx.base).await?)
    } else {
        None
    };
    let owned_root = agent_root(ctx.base, name)?;
    let target = agent_dir(ctx.base, name)?;
    if replace && super::runner::runner_status(ctx.base)?.is_some_and(|status| status.agent == name)
    {
        bail!(
            "agent workspace '{name}' has a configured runner; runner removal is required before replacement"
        );
    }
    if let Some(lifecycle) = &runner_lifecycle {
        if crate::paths::agent_state_dir(ctx.base, name)?.try_exists()? {
            // The lifecycle lock excludes new owners through rollback or
            // publication. Windows needs the in-directory probe closed before rename.
            super::ContinuousOwnerLock::try_acquire_locked(ctx.base, name, lifecycle)?
                .context("stop the active agent before replacing its worktree")?;
        }
    }
    if target.exists() {
        if replace {
            // Preserve the original agent tree until the new copy is committed.
        } else {
            bail!(
                "Agent workspace '{name}' already exists. Run `feanorfs agent clean {name}` or use `--replace`."
            );
        }
    }

    // The normal watcher can be finishing its initial sync when a user
    // starts an agent. Wait only for that lock, before any mutation.
    let sync_guard = try_acquire_sync_lock(ctx.base, std::time::Duration::from_secs(5)).await?;

    let snapshots = SnapshotEngine::new(ctx);
    let no_sync_base = if no_sync {
        let last_synced_id = snapshots
            .last_synced_id()
            .await?
            .context("Cannot spawn with --no-sync before this folder has completed a sync")?;
        let last = snapshots.load_files_local(&last_synced_id).await?;
        let dirty = paths_differing_from(ctx, &last).await?;
        if !dirty.is_empty() {
            bail!(
                "Folder is not in sync with last agreed state. Dirty paths: {}",
                dirty.join(", ")
            );
        }

        Some(last_synced_id)
    } else {
        None
    };

    let pending = crate::conflicts::pending_conflict_paths(ctx.db).await?;
    if !pending.is_empty() {
        return Err(super::continuous::conflict_failure(format!(
            "Your folder needs attention before an agent can copy it. Conflicts: {}",
            pending.into_iter().collect::<Vec<_>>().join(", ")
        )));
    }

    let base_snapshot = if let Some(last_synced_id) = no_sync_base {
        last_synced_id
    } else {
        crate::sync_pass::do_sync_guarded(
            ctx.api,
            ctx.db,
            ctx.base,
            ctx.workspace_id(),
            ctx.password(),
            false,
            &sync_guard,
        )
        .await?;

        // The pass did not publish edits made while it ran; copying them would
        // hand the agent changes it never made.
        let server_files = crate::conflicts::load_server_view(ctx).await?;
        if !paths_differing_from(ctx, &server_files).await?.is_empty() {
            return Err(super::continuous::retryable_volatility_failure(
                "your folder changed while the agent workspace was starting; retry",
            ));
        }
        snapshots
            .publish_server_view(&server_files, "folder")
            .await?
    };

    // Lazy workspaces may still hold unhydrated placeholders. The worktree is
    // a plain copy of the folder, so it starts with the same placeholders and
    // hydrates them on demand instead of refusing the spawn.

    let restore_from = if replace && fs::try_exists(&owned_root).await? {
        // Move the complete agent-owned root so a failed replacement restores
        // its worktree, base ref, and runtime cache together. A successful
        // replacement creates a fresh root and therefore cannot reuse cache
        // metadata from the worktree it replaced.
        let backup = replacement_backup_path(&owned_root);
        if fs::try_exists(&backup).await? {
            bail!(
                "refusing to overwrite an existing agent replacement backup at {}",
                backup.display()
            );
        }
        fs::rename(&owned_root, &backup)
            .await
            .context("stage the original agent root for replacement")?;
        Some(backup)
    } else {
        None
    };

    // Arm rollback only after we own the new root. Never remove state
    // left by a partial spawn or another process that won the creation race.
    if !replace {
        fs::create_dir_all(crate::paths::agents_dir(ctx.base)?).await?;
        fs::create_dir(&owned_root).await.context(
            "agent state already exists or could not be created; inspect before replacing",
        )?;
    }
    let mut guard = SpawnCleanupGuard {
        target: owned_root.clone(),
        restore_from,
        published: false,
        armed: true,
    };

    let result: Result<usize> = async {
        fs::create_dir_all(&target).await?;
        inject_spawn_failure(ctx.base, name, "after-stage").await?;

        let mut copied = 0;
        let read_root = crate::workspace_read::WorkspaceReadRoot::open(ctx.base)?;
        let mut sources = crate::workspace_read::WalkCursor::new(read_root);
        for entry in build_workspace_walker(ctx.base, false).build() {
            let entry = entry.context("walk workspace while spawning agent")?;
            if !entry.file_type().is_some_and(|kind| kind.is_file()) {
                continue;
            }
            let relative = entry
                .path()
                .strip_prefix(ctx.base)
                .context("derive workspace-relative agent source path")?;
            let Some(relative_text) = relative.to_str() else {
                continue;
            };
            let Some(normalized) = portable_rel_path(relative_text) else {
                continue;
            };
            let source = sources
                .open_regular(relative)
                .with_context(|| format!("open agent source {normalized}"))?;
            copy_opened_source(source, &target.join(&normalized), &normalized)?;
            copied += 1;
        }

        let seeded = seed_build_caches(ctx.base, &target);
        if seeded > 0 {
            tracing::debug!("seeded {seeded} copy-on-write build caches for agent '{name}'");
        }

        flush_worktree(&target).context("flush agent worktree before publishing its base")?;
        snapshots.write_agent_base(name, &base_snapshot).await?;
        Ok(copied)
    }
    .await;

    match result {
        Ok(copied) => {
            guard.finish_publication().await?;
            Ok(copied)
        }
        Err(operation_error) => {
            if let Err(rollback_error) = guard.rollback().await {
                return Err(anyhow::anyhow!(
                    "agent spawn failed before publication: {operation_error:#}; {rollback_error:#}"
                ));
            }
            Err(operation_error)
        }
    }
}

/// Paths whose folder content differs from `expected`.
async fn paths_differing_from(
    ctx: &SyncCtx<'_>,
    expected: &HashMap<String, FileState>,
) -> Result<Vec<String>> {
    let local = crate::local::scan_local_directory(ctx.base, ctx.db, ctx.password()).await?;
    let paths = local
        .keys()
        .chain(expected.keys())
        .cloned()
        .collect::<BTreeSet<_>>();
    Ok(paths
        .into_iter()
        .filter(|path| {
            !matches!(
                (local.get(path), expected.get(path)),
                (Some(local), Some(expected))
                    if local.hash == expected.hash
                        && local.deleted == expected.deleted
                        && local.mode == expected.mode
            )
        })
        .collect())
}

async fn inject_spawn_failure(base: &Path, name: &str, point: &str) -> Result<()> {
    let path = crate::workspace_layout::ensure_workspace_state(base)?
        .join(format!("test-spawn-failpoint-{name}"));
    if fs::read_to_string(&path).await.ok().as_deref() == Some(point) {
        fs::remove_file(path).await?;
        bail!("injected agent spawn failure at {point}");
    }
    Ok(())
}

#[cfg(test)]
mod tests {
    use super::*;

    fn copy(source: &Path, destination: &Path) -> Result<()> {
        copy_opened_source(std::fs::File::open(source)?, destination, "file")
    }

    #[test]
    fn copies_are_independent_of_their_source() {
        let dir = tempfile::tempdir().unwrap();
        let (source, destination) = (dir.path().join("source"), dir.path().join("a/b/copy"));
        std::fs::write(&source, b"original").unwrap();

        copy(&source, &destination).unwrap();
        flush_worktree(dir.path()).unwrap();
        assert_eq!(std::fs::read(&destination).unwrap(), b"original");

        std::fs::write(&destination, b"agent edit").unwrap();
        assert_eq!(std::fs::read(&source).unwrap(), b"original");
        std::fs::write(&source, b"human edit").unwrap();
        assert_eq!(std::fs::read(&destination).unwrap(), b"agent edit");
    }

    #[test]
    fn empty_files_copy() {
        let dir = tempfile::tempdir().unwrap();
        let (source, destination) = (dir.path().join("source"), dir.path().join("copy"));
        std::fs::write(&source, b"").unwrap();
        copy(&source, &destination).unwrap();
        assert_eq!(std::fs::metadata(&destination).unwrap().len(), 0);
    }

    #[test]
    fn an_existing_destination_is_never_replaced() {
        let dir = tempfile::tempdir().unwrap();
        let (source, destination) = (dir.path().join("source"), dir.path().join("copy"));
        std::fs::write(&source, b"new").unwrap();
        std::fs::write(&destination, b"keep").unwrap();
        assert!(copy(&source, &destination).is_err());
        assert_eq!(std::fs::read(&destination).unwrap(), b"keep");
    }

    #[cfg(unix)]
    #[test]
    fn permissions_follow_the_source() {
        use std::os::unix::fs::PermissionsExt as _;

        let dir = tempfile::tempdir().unwrap();
        for mode in [0o755, 0o444, 0o600] {
            let source = dir.path().join(format!("source-{mode:o}"));
            let destination = dir.path().join(format!("copy-{mode:o}"));
            std::fs::write(&source, b"x").unwrap();
            std::fs::set_permissions(&source, std::fs::Permissions::from_mode(mode)).unwrap();
            copy(&source, &destination).unwrap();
            let copied = std::fs::metadata(&destination).unwrap().permissions();
            assert_eq!(copied.mode() & 0o7777, mode);
        }
    }

    #[cfg(target_os = "macos")]
    #[test]
    fn ordinary_files_clone_and_flagged_files_fall_back() {
        use std::os::macos::fs::MetadataExt as _;
        use std::os::unix::ffi::OsStrExt as _;

        let dir = tempfile::tempdir().unwrap();
        let source = dir.path().join("source");
        std::fs::write(&source, b"x").unwrap();
        let opened = std::fs::File::open(&source).unwrap();
        let clone = dir.path().join("clone");
        assert!(
            clone_opened_source(&opened, &opened.metadata().unwrap(), &clone)
                .unwrap()
                .is_some(),
            "temporary directory must be on APFS"
        );

        let name = std::ffi::CString::new(source.as_os_str().as_bytes()).unwrap();
        // SAFETY: the path is NUL-terminated and outlives both calls.
        assert_eq!(
            unsafe { libc::chflags(name.as_ptr(), libc::UF_IMMUTABLE) },
            0
        );
        let destination = dir.path().join("copy");
        let result = copy(&source, &destination);
        // Clear the flag before asserting so the directory can be removed.
        assert_eq!(unsafe { libc::chflags(name.as_ptr(), 0) }, 0);
        result.unwrap();
        assert_eq!(std::fs::metadata(&destination).unwrap().st_flags(), 0);
        std::fs::write(&destination, b"editable").unwrap();
    }

    #[cfg(target_os = "macos")]
    #[test]
    fn build_cache_seeding_is_copy_on_write_and_isolated() {
        let dir = tempfile::tempdir().unwrap();
        let (base, target) = (dir.path().join("base"), dir.path().join("agent"));
        std::fs::create_dir_all(base.join("target/debug")).unwrap();
        std::fs::write(base.join("target/debug/app"), b"compiled").unwrap();
        std::fs::create_dir_all(&target).unwrap();

        assert_eq!(seed_build_caches(&base, &target), 1);
        let seeded = target.join("target/debug/app");
        assert_eq!(std::fs::read(&seeded).unwrap(), b"compiled");

        std::fs::write(&seeded, b"agent build").unwrap();
        assert_eq!(
            std::fs::read(base.join("target/debug/app")).unwrap(),
            b"compiled"
        );
    }

    #[test]
    fn no_seed_caches_only_accepts_affirmative_values() {
        for value in ["1", "true", "TRUE", " yes ", "Yes"] {
            assert!(
                seed_caches_disabled(Some(value)),
                "{value:?} must disable cache seeding"
            );
        }
        for value in ["0", "false", "", "2", "no"] {
            assert!(
                !seed_caches_disabled(Some(value)),
                "{value:?} must keep the default seeding behavior"
            );
        }
        assert!(!seed_caches_disabled(None));
    }

    #[test]
    fn reflink_directory_clone_mirrors_files_and_cleans_up_on_error() {
        let dir = tempfile::tempdir().unwrap();
        let source = dir.path().join("source");
        std::fs::create_dir_all(source.join("nested")).unwrap();
        std::fs::write(source.join("top.txt"), b"top").unwrap();
        std::fs::write(source.join("nested/item.txt"), b"item").unwrap();
        #[cfg(unix)]
        std::os::unix::fs::symlink(source.join("top.txt"), source.join("link.txt")).unwrap();

        let destination = dir.path().join("clone");
        clone_directory_with(&source, &destination, |source, destination| {
            std::fs::copy(source, destination).map(|_| ())
        })
        .unwrap();
        assert_eq!(std::fs::read(destination.join("top.txt")).unwrap(), b"top");
        assert_eq!(
            std::fs::read(destination.join("nested/item.txt")).unwrap(),
            b"item"
        );
        #[cfg(unix)]
        assert!(
            !destination.join("link.txt").exists(),
            "symlinks are never followed or recreated"
        );

        let failed = dir.path().join("failed");
        let calls = std::cell::Cell::new(0);
        let error = clone_directory_with(&source, &failed, |source, _destination| {
            calls.set(calls.get() + 1);
            Err(std::io::Error::new(
                std::io::ErrorKind::Unsupported,
                format!("reflink unsupported for {}", source.display()),
            ))
        })
        .unwrap_err();
        assert_eq!(
            calls.get(),
            1,
            "the first clone error stops the whole mirror"
        );
        assert_eq!(error.kind(), std::io::ErrorKind::Unsupported);
        assert!(
            !failed.exists(),
            "a failed mirror is removed instead of falling back to a byte copy"
        );

        let occupied = dir.path().join("occupied");
        std::fs::create_dir(&occupied).unwrap();
        std::fs::write(occupied.join("keep"), b"keep").unwrap();
        assert!(
            clone_directory_with(&source, &occupied, |_, _| Ok(())).is_err(),
            "an existing destination is never reused"
        );
        assert_eq!(
            std::fs::read(occupied.join("keep")).unwrap(),
            b"keep",
            "an existing destination is never deleted"
        );
    }

    #[tokio::test]
    async fn lazy_placeholders_spawn_without_hydrating() {
        let base = tempfile::tempdir().unwrap();
        let hub_data = tempfile::tempdir().unwrap();
        let hub = crate::hub::LocalHub::open(hub_data.path().to_path_buf(), None)
            .await
            .unwrap();
        let api = crate::api::ApiClient::local(hub, None);
        let state = crate::workspace_layout::ensure_workspace_state(base.path()).unwrap();
        let db = ClientDb::new(&state).await.unwrap();
        let password = "l".repeat(64);
        let ctx = SyncCtx::with_format_version(
            &api,
            &db,
            base.path(),
            "lazy-spawn",
            Some(&password),
            feanorfs_common::LegacyPolicy::Reject,
            3,
        );

        std::fs::write(base.path().join("lazy.txt"), b"remote content").unwrap();
        spawn_agent_with_ctx(&ctx, "seed", false, false)
            .await
            .unwrap();

        // Turn the synced file into a lazy placeholder the way `--lazy` does:
        // zero bytes on disk while the cache still names the remote content.
        let cached = db
            .get_cache_entries()
            .await
            .unwrap()
            .remove("lazy.txt")
            .expect("synced file is cached");
        assert!(cached.hydrated);
        std::fs::write(base.path().join("lazy.txt"), b"").unwrap();
        db.upsert_cache_entry(&crate::local::CacheEntry {
            hydrated: false,
            ..cached
        })
        .await
        .unwrap();

        let copied = spawn_agent_with_ctx(&ctx, "lazy", false, false)
            .await
            .unwrap();

        assert_eq!(copied, 1);
        let placeholder = agent_dir(base.path(), "lazy").unwrap().join("lazy.txt");
        assert_eq!(std::fs::metadata(&placeholder).unwrap().len(), 0);
        assert!(
            !db.get_cache_entries().await.unwrap()["lazy.txt"].hydrated,
            "spawning must not hydrate the shared placeholder"
        );
    }
}
