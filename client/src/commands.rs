use crate::api::ApiClient;
use crate::conflicts;
use crate::ctx::SyncCtx;
use crate::local::{load_config, ClientDb, Config};
use anyhow::{Context as _, Result};
use feanorfs_agent_core::sync_pass::{self, SyncMode};
use feanorfs_common::{FileState, SyncResponse};
use serde::Serialize;
use std::collections::{HashMap, HashSet};
use std::path::Path;
use tokio::io::AsyncReadExt as _;

/// Mirror state for status output and `--json` consumers.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Default)]
#[serde(rename_all = "snake_case")]
pub enum MirrorState {
    #[default]
    Idle,
    OutOfSync,
    Offline,
    Conflict,
    Error,
    Syncing,
}

impl MirrorState {
    /// Human-readable label for status output.
    #[must_use]
    pub const fn human_label(self) -> &'static str {
        match self {
            Self::Idle => "up to date with hub",
            Self::OutOfSync => "has changes",
            Self::Offline => "offline",
            Self::Conflict => "needs attention",
            Self::Error => "error",
            Self::Syncing => "syncing",
        }
    }
}

impl std::fmt::Display for MirrorState {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        write!(f, "{}", self.human_label())
    }
}

/// True when an open failed because the path genuinely does not exist:
/// the typed no-follow open error kind or a chained plain I/O NotFound.
fn is_genuinely_missing(error: &anyhow::Error) -> bool {
    error.chain().any(|cause| {
        cause
            .downcast_ref::<feanorfs_agent_core::workspace_read::CandidateOpenError>()
            .is_some_and(|kind| {
                matches!(
                    kind,
                    feanorfs_agent_core::workspace_read::CandidateOpenError::NotFound(_)
                )
            })
            || cause
                .downcast_ref::<std::io::Error>()
                .is_some_and(|io_error| io_error.kind() == std::io::ErrorKind::NotFound)
    })
}
pub fn derive_mirror_state(
    response: Option<&SyncResponse>,
    pending_paths: Option<&HashSet<String>>,
) -> MirrorState {
    if conflicts::conflicts_pending(pending_paths) {
        return MirrorState::Conflict;
    }
    let Some(resp) = response else {
        return MirrorState::Offline;
    };
    if !resp.upload_required.is_empty()
        || !resp.download_required.is_empty()
        || !resp.delete_local.is_empty()
    {
        MirrorState::OutOfSync
    } else {
        MirrorState::Idle
    }
}

fn mirror_state_after_apply(blocked: &HashSet<String>, remote_still_pending: bool) -> MirrorState {
    if conflicts::conflicts_pending(Some(blocked)) {
        MirrorState::Conflict
    } else if remote_still_pending {
        MirrorState::OutOfSync
    } else {
        MirrorState::Idle
    }
}

#[derive(Debug, Default, Serialize)]
pub struct PushResult {
    pub mirror_state: MirrorState,
    pub uploads: u32,
    pub deletes: u32,
    pub remote_updates_available: bool,
    pub large_file_count: usize,
    pub large_file_examples: Vec<String>,
}

#[derive(Debug, Default, Serialize)]
pub struct PullResult {
    pub mirror_state: MirrorState,
    pub downloads: u32,
    pub placeholders: u32,
    pub deletes: u32,
}

#[derive(Debug, Default, Serialize)]
pub struct SyncResult {
    pub mirror_state: MirrorState,
    pub uploads: u32,
    pub downloads: u32,
    pub placeholders: u32,
    pub deletes_local: u32,
    pub deletes_remote: u32,
    pub large_file_count: usize,
    pub large_file_examples: Vec<String>,
    /// Head the pass applied or published; lets the watcher acknowledge it.
    #[serde(skip)]
    pub head: Option<String>,
}

#[derive(Debug, Serialize)]
pub struct HydrateResult {
    pub hydrated: Vec<String>,
    pub skipped: bool,
    pub message: String,
}

#[derive(Debug, Serialize)]
pub struct CatResult {
    pub content: Vec<u8>,
    pub hydrated_first: bool,
    pub untracked: bool,
    pub not_found: bool,
}

/// Bounded local observations. No worktree scans or remote reads are needed
/// for these rows, even while the hub is offline.
#[derive(Debug, Serialize, Default)]
pub struct AgentActivity {
    pub auto_coordinate: Option<bool>,
    pub agents: Vec<AgentActivityRow>,
    pub runner: Option<feanorfs_agent_core::RunnerStatus>,
    pub incomplete: bool,
}

#[derive(Debug, Serialize)]
pub struct AgentActivityRow {
    pub name: String,
    pub state: &'static str,
    pub settled_snapshot: Option<String>,
    pub observed_at_ms: Option<i64>,
    pub deferred_count: u32,
}

async fn agent_activity(base: &Path) -> AgentActivity {
    let auto_coordinate = feanorfs_agent_core::claim::auto_coordinate_enabled(base).ok();
    let runner = feanorfs_agent_core::runner_status(base);
    let mut activity = AgentActivity {
        auto_coordinate,
        incomplete: auto_coordinate.is_none() || runner.is_err(),
        runner: runner.ok().flatten(),
        agents: Vec::new(),
    };
    let Ok(names) = feanorfs_agent_core::list_agents(base).await else {
        activity.incomplete = true;
        return activity;
    };
    activity.incomplete |= names.len() > 64;
    for name in names.into_iter().take(64) {
        let status = feanorfs_agent_core::live_continuous_status(base, &name);
        let (state, live) = match status {
            Ok(Some(live)) => {
                let state = if live.active {
                    live.phase.as_str()
                } else {
                    live.outcome.map_or("stopped", |outcome| outcome.as_str())
                };
                (state, Some(live))
            }
            Ok(None) => match feanorfs_agent_core::read_continuous_status(base, &name) {
                Ok(Some(stale)) if stale.active => ("interrupted", None),
                Ok(None) => ("dormant", None),
                _ => {
                    activity.incomplete = true;
                    ("unknown", None)
                }
            },
            Err(_) => {
                activity.incomplete = true;
                ("unknown", None)
            }
        };
        activity.agents.push(AgentActivityRow {
            name,
            state,
            settled_snapshot: live.as_ref().and_then(|s| s.settled_snapshot.clone()),
            observed_at_ms: live.as_ref().map(|s| s.updated_at_ms),
            deferred_count: live.map_or(0, |s| s.deferred_count),
        });
    }
    activity
}

#[derive(Debug, Serialize)]
pub struct StatusResult {
    pub agent_activity: AgentActivity,
    pub mirror_state: MirrorState,
    /// Cached activity observation time; separate from the fresh file comparison.
    #[serde(skip_serializing_if = "Option::is_none")]
    pub reported_at_ms: Option<i64>,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub continuous: Option<feanorfs_common::ContinuousHealth>,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub resolution: Option<feanorfs_common::ResolutionHealth>,
    pub upload_required: Vec<String>,
    pub download_required: Vec<FileState>,
    pub delete_local: Vec<String>,
    pub local_files: HashMap<String, FileState>,
    pub pending_conflicts: Vec<String>,
    /// Local changes waiting to sync when the server was unreachable (DX-8).
    pub offline_backlog: u32,
    /// Set when the server metadata looks older than this machine (DX-23).
    #[serde(skip_serializing_if = "Option::is_none")]
    pub server_rollback_warning: Option<String>,
    /// Symlink paths skipped during scan (DX-19).
    pub skipped_symlinks: Vec<String>,
    /// This clone's Git commit differs from the one the shared work was
    /// published on.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub git_baseline_mismatch: Option<feanorfs_common::git_baseline::GitBaselineMismatch>,
}

pub async fn do_push_only(
    api: &ApiClient,
    db: &ClientDb,
    base_path: &Path,
    workspace_id: &str,
    password: Option<&str>,
) -> Result<PushResult> {
    let ctx = sync_pass::build_ctx_or_fallback(api, db, base_path, workspace_id, password)?;
    let (outcome, blocked) = sync_pass::run_sync_pass(&ctx, SyncMode::Push, false).await?;
    Ok(PushResult {
        mirror_state: mirror_state_after_apply(&blocked, outcome.remote_still_pending),
        uploads: outcome.uploads,
        deletes: outcome.deletes_remote,
        remote_updates_available: outcome.remote_still_pending,
        large_file_count: outcome.large_file_count,
        large_file_examples: outcome.large_file_examples,
    })
}

pub async fn do_pull_only(
    api: &ApiClient,
    db: &ClientDb,
    base_path: &Path,
    workspace_id: &str,
    password: Option<&str>,
    lazy: bool,
) -> Result<PullResult> {
    let ctx = sync_pass::build_ctx_or_fallback(api, db, base_path, workspace_id, password)?;
    let (outcome, blocked) = sync_pass::run_sync_pass(&ctx, SyncMode::Pull, lazy).await?;
    Ok(PullResult {
        mirror_state: mirror_state_after_apply(&blocked, false),
        downloads: outcome.downloads,
        placeholders: outcome.placeholders,
        deletes: outcome.deletes_local,
    })
}

pub(crate) async fn do_pull_only_with_config(
    api: &ApiClient,
    db: &ClientDb,
    base_path: &Path,
    config: &Config,
    lazy: bool,
) -> Result<PullResult> {
    let ctx = SyncCtx::from_config(api, db, base_path, config)?;
    let (outcome, blocked) = sync_pass::run_sync_pass(&ctx, SyncMode::Pull, lazy).await?;
    Ok(PullResult {
        mirror_state: mirror_state_after_apply(&blocked, false),
        downloads: outcome.downloads,
        placeholders: outcome.placeholders,
        deletes: outcome.deletes_local,
    })
}

pub async fn do_sync(
    api: &ApiClient,
    db: &ClientDb,
    base_path: &Path,
    workspace_id: &str,
    password: Option<&str>,
    lazy: bool,
) -> Result<SyncResult> {
    let (outcome, blocked) =
        sync_pass::do_sync(api, db, base_path, workspace_id, password, lazy).await?;
    Ok(SyncResult {
        mirror_state: mirror_state_after_apply(&blocked, false),
        uploads: outcome.uploads,
        downloads: outcome.downloads,
        placeholders: outcome.placeholders,
        deletes_local: outcome.deletes_local,
        deletes_remote: outcome.deletes_remote,
        large_file_count: outcome.large_file_count,
        large_file_examples: outcome.large_file_examples,
        head: outcome.head,
    })
}

#[doc(hidden)]
pub async fn do_sync_guarded(
    api: &ApiClient,
    db: &ClientDb,
    base_path: &Path,
    workspace_id: &str,
    password: Option<&str>,
    lazy: bool,
    guard: &feanorfs_agent_core::lock::SyncLock,
) -> Result<SyncResult> {
    do_sync_guarded_dirty(
        api,
        db,
        base_path,
        workspace_id,
        password,
        lazy,
        None,
        guard,
    )
    .await
}

/// Guarded sync that may re-scan only the watcher's dirty paths, falling back
/// to a full scan when the burst cannot prove the local view.
#[doc(hidden)]
#[allow(clippy::too_many_arguments)]
pub async fn do_sync_guarded_dirty(
    api: &ApiClient,
    db: &ClientDb,
    base_path: &Path,
    workspace_id: &str,
    password: Option<&str>,
    lazy: bool,
    dirty_paths: Option<&[String]>,
    guard: &feanorfs_agent_core::lock::SyncLock,
) -> Result<SyncResult> {
    let (outcome, blocked) = sync_pass::do_sync_guarded_dirty(
        api,
        db,
        base_path,
        workspace_id,
        password,
        lazy,
        dirty_paths,
        guard,
    )
    .await?;
    Ok(SyncResult {
        mirror_state: mirror_state_after_apply(&blocked, false),
        uploads: outcome.uploads,
        downloads: outcome.downloads,
        placeholders: outcome.placeholders,
        deletes_local: outcome.deletes_local,
        deletes_remote: outcome.deletes_remote,
        large_file_count: outcome.large_file_count,
        large_file_examples: outcome.large_file_examples,
        head: outcome.head,
    })
}

pub async fn do_hydrate(
    api: &ApiClient,
    db: &ClientDb,
    base_path: &Path,
    target_path: Option<String>,
    password: Option<&str>,
) -> Result<HydrateResult> {
    let ctx = match load_config(base_path) {
        Ok(config) => SyncCtx::from_config(api, db, base_path, &config)?,
        Err(_) => SyncCtx::new(
            api,
            db,
            base_path,
            "",
            password,
            feanorfs_common::LegacyPolicy::AllowXorFallback,
        ),
    };
    do_hydrate_with_ctx(&ctx, target_path).await
}

async fn do_hydrate_with_ctx(
    ctx: &SyncCtx<'_>,
    target_path: Option<String>,
) -> Result<HydrateResult> {
    tracing::info!("Hydrate (target={:?})", target_path);
    let _sync_guard = feanorfs_agent_core::lock::SyncLock::acquire(ctx.base)?;
    if let Some(target) = target_path.as_deref() {
        if !feanorfs_common::is_safe_rel_path(target) {
            anyhow::bail!("hydrate target must be a safe relative workspace path");
        }
    }
    let before_scan = ctx.db.get_cache_entries().await?;
    let read_root = feanorfs_agent_core::workspace_read::WorkspaceReadRoot::open(ctx.base)?;
    for entry in before_scan.values().filter(|entry| {
        !entry.hydrated
            && target_path
                .as_deref()
                .is_none_or(|target| entry.path == target)
    }) {
        if let Err(error) = read_root.open_regular(&entry.path) {
            if !is_genuinely_missing(&error) {
                return Err(error);
            }
        }
    }

    let local_files = crate::local::scan_local_directory(ctx.base, ctx.db, ctx.password()).await?;
    let cache_entries = ctx.db.get_cache_entries().await?;
    let mut downloads = cache_entries
        .values()
        .filter(|entry| {
            !entry.hydrated
                && entry.deleted_at.is_none()
                && local_files
                    .get(&entry.path)
                    .is_some_and(|state| !state.deleted && state.hash == entry.encrypted_hash)
                && target_path
                    .as_deref()
                    .is_none_or(|target| entry.path == target)
        })
        .map(|entry| FileState {
            path: entry.path.clone(),
            hash: entry.encrypted_hash.clone(),
            size: entry.size,
            mtime: entry.server_mtime,
            deleted: false,
            mode: entry.mode,
        })
        .collect::<Vec<_>>();
    downloads.sort_by(|left, right| left.path.cmp(&right.path));
    let hydrated = downloads
        .iter()
        .map(|file| file.path.clone())
        .collect::<Vec<_>>();
    if !downloads.is_empty() {
        let response = SyncResponse {
            upload_required: Vec::new(),
            download_required: downloads,
            delete_local: Vec::new(),
        };
        feanorfs_agent_core::sync_pass::process_downloads(ctx, &response, &local_files, false)
            .await?;
    }

    let (skipped, message) = if hydrated.is_empty() {
        match &target_path {
            Some(t) => (
                true,
                format!("File '{t}' is already hydrated or not found."),
            ),
            None => (true, "All files are already hydrated.".to_string()),
        }
    } else {
        (false, format!("Hydrated {} files.", hydrated.len()))
    };

    tracing::info!("{}", message);
    Ok(HydrateResult {
        hydrated,
        skipped,
        message,
    })
}

pub async fn do_cat(
    api: &ApiClient,
    db: &ClientDb,
    base_path: &Path,
    target_path: &str,
    password: Option<&str>,
) -> Result<CatResult> {
    let ctx = sync_pass::build_ctx_or_fallback(api, db, base_path, "", password)?;
    do_cat_with_ctx(&ctx, target_path).await
}

async fn do_cat_with_ctx(ctx: &SyncCtx<'_>, target_path: &str) -> Result<CatResult> {
    tracing::info!("Cat (path={})", target_path);
    if !feanorfs_common::is_safe_rel_path(target_path) {
        anyhow::bail!("cat target must be a safe relative workspace path");
    }
    let read_root = feanorfs_agent_core::workspace_read::WorkspaceReadRoot::open(ctx.base)?;
    let cache_entries = ctx.db.get_cache_entries().await?;

    let mut hydrated_first = false;
    let mut untracked = false;

    if let Some(entry) = cache_entries.get(target_path) {
        if !entry.hydrated {
            tracing::info!("Auto-hydrating {}", target_path);
            let hydration = do_hydrate_with_ctx(ctx, Some(target_path.to_string())).await?;
            hydrated_first = hydration.hydrated.iter().any(|path| path == target_path);
        }
    } else {
        tracing::warn!("File '{}' not tracked", target_path);
        untracked = true;
    }

    let source = match read_root.open_regular(target_path) {
        Ok(source) => source,
        Err(error) if is_genuinely_missing(&error) => {
            return Ok(CatResult {
                content: Vec::new(),
                hydrated_first,
                untracked,
                not_found: true,
            });
        }
        Err(error) => return Err(error),
    };
    let mut source = tokio::fs::File::from_std(source);
    let before = source.metadata().await?;
    let mut content = Vec::new();
    {
        let limit = before
            .len()
            .checked_add(1)
            .context("cat file size overflow")?;
        let mut bounded = (&mut source).take(limit);
        bounded.read_to_end(&mut content).await?;
    }
    let after = source.metadata().await?;
    if content.len() as u64 != before.len()
        || before.len() != after.len()
        || before.modified().ok() != after.modified().ok()
    {
        anyhow::bail!("workspace file {target_path} changed while it was being read");
    }
    Ok(CatResult {
        content,
        hydrated_first,
        untracked,
        not_found: false,
    })
}

pub async fn do_status(
    api: &ApiClient,
    db: &ClientDb,
    base_path: &Path,
    workspace_id: &str,
    password: Option<&str>,
) -> Result<StatusResult> {
    let ctx = sync_pass::build_ctx_or_fallback(api, db, base_path, workspace_id, password)?;
    do_status_with_ctx(&ctx).await
}

async fn do_status_with_ctx(ctx: &SyncCtx<'_>) -> Result<StatusResult> {
    let activity = crate::tray::load_worker_status(ctx.base);
    let agent_activity = agent_activity(ctx.base).await;
    let (local_files, skipped_symlinks) =
        crate::local::scan_local_directory_with_symlinks(ctx.base, ctx.db, ctx.password()).await?;
    let pending = conflicts::pending_conflict_paths(ctx.db).await?;
    let last = conflicts::load_last_synced_snapshot(ctx).await?;

    match conflicts::negotiate_sync_with_conflict_gate(ctx, &local_files, false).await {
        Err(_) => {
            let offline_backlog = local_files
                .iter()
                .filter(|(path, state)| {
                    !last
                        .get(*path)
                        .is_some_and(|ls| ls.hash == state.hash && ls.deleted == state.deleted)
                })
                .count() as u32;
            Ok(StatusResult {
                agent_activity,
                reported_at_ms: activity.as_ref().map(|s| s.published_at_ms),
                continuous: activity.as_ref().and_then(|s| s.continuous),
                resolution: activity.as_ref().and_then(|s| s.resolution),
                mirror_state: derive_mirror_state(None, Some(&pending)),
                upload_required: Vec::new(),
                download_required: Vec::new(),
                delete_local: Vec::new(),
                local_files,
                pending_conflicts: pending.into_iter().collect(),
                offline_backlog,
                server_rollback_warning: None,
                skipped_symlinks,
                git_baseline_mismatch: None,
            })
        }
        Ok((response, blocked, _)) => {
            let (server_head, server_view_map) = conflicts::load_server_view_with_head(ctx).await?;
            let server_files: Vec<FileState> = server_view_map.into_values().collect();
            let server_rollback_warning = if ctx.format_version() >= 3 {
                let snapshots = feanorfs_agent_core::snapshot::SnapshotEngine::new(ctx);
                if let Some(base_id) = snapshots.last_synced_id().await.ok().flatten() {
                    if let Some(head) = server_head {
                        if snapshots
                            .head_is_rollback(&base_id, &head)
                            .await
                            .unwrap_or(false)
                        {
                            Some("Hub head is older than the snapshot this machine last synced; run `feanorfs sync --up` instead of accepting stale files.".to_string())
                        } else {
                            None
                        }
                    } else {
                        None
                    }
                } else {
                    None
                }
            } else {
                conflicts::detect_server_rollback(&last, &server_files)
            };
            Ok(StatusResult {
                agent_activity,
                reported_at_ms: activity.as_ref().map(|s| s.published_at_ms),
                continuous: activity.as_ref().and_then(|s| s.continuous),
                resolution: activity.as_ref().and_then(|s| s.resolution),
                mirror_state: derive_mirror_state(Some(&response), Some(&blocked)),
                upload_required: response.upload_required,
                download_required: response.download_required,
                delete_local: response.delete_local,
                local_files,
                pending_conflicts: blocked.into_iter().collect(),
                offline_backlog: 0,
                server_rollback_warning,
                skipped_symlinks,
                // Advisory: an unreadable label never fails status.
                git_baseline_mismatch: if ctx.format_version() >= 3 {
                    feanorfs_agent_core::git_baseline::baseline_mismatch(ctx)
                        .await
                        .ok()
                        .flatten()
                } else {
                    None
                },
            })
        }
    }
}

/// Remove ignored paths from the encrypted mirror without deleting local files.
pub async fn prune_ignored(
    api: &ApiClient,
    db: &ClientDb,
    base_path: &Path,
    workspace_id: &str,
    dry_run: bool,
) -> Result<PruneIgnoredResult> {
    let config = load_config(base_path)?;
    anyhow::ensure!(
        config.workspace_id == workspace_id,
        "workspace id does not match local configuration"
    );
    let ctx = SyncCtx::from_config(api, db, base_path, &config)?;
    prune_ignored_with_ctx(&ctx, dry_run).await
}

async fn prune_ignored_with_ctx(ctx: &SyncCtx<'_>, dry_run: bool) -> Result<PruneIgnoredResult> {
    let tracked = ctx.db.get_cache_entries().await?;
    let mut igb = ignore::gitignore::GitignoreBuilder::new(ctx.base);
    for pattern in crate::local::DEFAULT_IGNORES {
        let _ = igb.add_line(None, pattern);
    }
    let ignore_path = ctx.state_dir()?.join("ignore");
    if let Ok(content) = tokio::fs::read_to_string(ignore_path).await {
        for line in content.lines() {
            let line = line.trim();
            if !line.is_empty() && !line.starts_with('#') {
                let _ = igb.add_line(None, line);
            }
        }
    }
    let ig = igb.build()?;
    let mut to_prune = std::collections::BTreeSet::new();
    for (path, entry) in &tracked {
        if entry.deleted_at.is_some() {
            continue;
        }
        if feanorfs_agent_core::local::is_always_excluded(Path::new(path))
            || ig.matched(path, false).is_ignore()
        {
            to_prune.insert(path.clone());
        }
    }
    for path in ctx.db.list_pending_conflict_paths().await? {
        if feanorfs_agent_core::local::is_always_excluded(Path::new(&path))
            || ig.matched(&path, false).is_ignore()
        {
            to_prune.insert(path);
        }
    }
    let to_prune = to_prune.into_iter().collect::<Vec<_>>();
    if dry_run {
        return Ok(PruneIgnoredResult {
            pruned: Vec::new(),
            dry_run: true,
            candidates: to_prune,
        });
    }
    let mut pruned = Vec::new();
    for path in &to_prune {
        if ctx.format_version() < 3 {
            let mtime = feanorfs_common::now_unix_ms();
            let hash = feanorfs_common::hash_bytes(b"");
            ctx.api
                .upload_tombstone(ctx.workspace_id(), path, &hash, mtime)
                .await?;
        }
        ctx.db.delete_cache_entry(path).await?;
        feanorfs_agent_core::conflicts::discard_excluded_conflict(ctx.db, path).await?;
        pruned.push(path.clone());
    }
    if ctx.format_version() >= 3 && !pruned.is_empty() {
        sync_pass::run_sync_pass(ctx, SyncMode::Push, false).await?;
    }
    Ok(PruneIgnoredResult {
        pruned,
        dry_run: false,
        candidates: to_prune,
    })
}

#[derive(Debug, Serialize)]
pub struct PruneIgnoredResult {
    pub pruned: Vec<String>,
    pub dry_run: bool,
    pub candidates: Vec<String>,
}

#[cfg(test)]
mod mirror_state_tests {
    use super::{derive_mirror_state, MirrorState};
    use feanorfs_common::SyncResponse;
    use std::collections::HashSet;

    #[test]
    fn human_label_idle() {
        assert_eq!(MirrorState::Idle.human_label(), "up to date with hub");
        assert_eq!(MirrorState::Conflict.human_label(), "needs attention");
    }

    #[test]
    fn idle_when_no_pending_changes() {
        let resp = SyncResponse {
            upload_required: vec![],
            download_required: vec![],
            delete_local: vec![],
        };
        assert_eq!(derive_mirror_state(Some(&resp), None), MirrorState::Idle);
    }

    #[test]
    fn out_of_sync_when_uploads_pending() {
        let resp = SyncResponse {
            upload_required: vec!["a.txt".into()],
            download_required: vec![],
            delete_local: vec![],
        };
        assert_eq!(
            derive_mirror_state(Some(&resp), None),
            MirrorState::OutOfSync
        );
    }

    #[test]
    fn offline_when_server_unreachable() {
        assert_eq!(derive_mirror_state(None, None), MirrorState::Offline);
    }

    #[test]
    fn conflict_over_offline_when_pending_paths() {
        let pending = HashSet::from(["a.txt".into()]);
        assert_eq!(
            derive_mirror_state(None, Some(&pending)),
            MirrorState::Conflict
        );
    }

    #[test]
    fn conflict_when_pending_paths() {
        let resp = SyncResponse {
            upload_required: vec![],
            download_required: vec![],
            delete_local: vec![],
        };
        let pending = HashSet::from(["a.txt".into()]);
        assert_eq!(
            derive_mirror_state(Some(&resp), Some(&pending)),
            MirrorState::Conflict
        );
    }

    #[test]
    fn apply_mirror_idle_when_clean() {
        let empty: HashSet<String> = HashSet::new();
        assert_eq!(
            super::mirror_state_after_apply(&empty, false),
            MirrorState::Idle
        );
    }

    #[test]
    fn apply_mirror_out_of_sync_when_remote_pending() {
        let empty: HashSet<String> = HashSet::new();
        assert_eq!(
            super::mirror_state_after_apply(&empty, true),
            MirrorState::OutOfSync
        );
    }
}
