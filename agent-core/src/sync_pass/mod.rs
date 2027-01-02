//! Sync-pass orchestration, the upload/delete side, and the typed outcome.

use crate::api::ApiClient;
use crate::conflicts;
use crate::crypto::seal;
use crate::ctx::SyncCtx;
use crate::local::{load_config, ClientDb};
use crate::lock::SyncLock;
use anyhow::{Context, Result};
use feanorfs_common::{is_safe_rel_path, FileState, SyncResponse};
use futures_util::StreamExt as _;
use std::borrow::Cow;
use std::collections::{HashMap, HashSet};
use std::path::Path;
#[cfg(debug_assertions)]
use tokio::fs;

mod download;
mod materialize;
mod negotiate;
mod rollback;

pub(crate) use self::download::prefetch_downloads;
pub use self::download::process_downloads;
use self::materialize::portable_mode;
pub(crate) use self::negotiate::preflight_download_projection;
use self::negotiate::{validate_cross_direction_structure, validate_final_candidate};
use self::rollback::recover_materialization_stages;

/// Build `SyncCtx` from on-disk config, or synthesize one when config.json is absent.
pub fn build_ctx_or_fallback<'a>(
    api: &'a ApiClient,
    db: &'a ClientDb,
    base_path: &'a Path,
    workspace_id: &str,
    password: Option<&str>,
) -> Result<SyncCtx<'a>> {
    if crate::workspace_layout::workspace_is_configured(base_path) {
        let config = load_config(base_path)?;
        SyncCtx::from_config(api, db, base_path, &config)
    } else {
        Ok(SyncCtx::new(
            api,
            db,
            base_path,
            workspace_id,
            password,
            feanorfs_common::LegacyPolicy::AllowXorFallback,
        ))
    }
}

/// The working copy this pass agreed on: its own scan plus the remote changes
/// it applied. A push can leave remote changes pending. Publishing a second scan
/// instead would name edits made meanwhile whose content was never uploaded;
/// the hub rejects that manifest, which forces a full re-upload. Those edits
/// belong to the next pass.
fn agreed_view<'a>(
    scanned: &'a HashMap<String, FileState>,
    response: &SyncResponse,
    mode: SyncMode,
) -> Cow<'a, HashMap<String, FileState>> {
    if (mode == SyncMode::Push || !has_incoming(response))
        && !scanned.values().any(|file| file.deleted)
    {
        return Cow::Borrowed(scanned);
    }
    let mut files = scanned
        .iter()
        .filter(|(_, state)| !state.deleted)
        .map(|(path, state)| (path.clone(), state.clone()))
        .collect::<HashMap<_, _>>();
    if mode != SyncMode::Push {
        for path in &response.delete_local {
            files.remove(path);
        }
        for file in &response.download_required {
            files.insert(file.path.clone(), file.clone());
        }
    }
    Cow::Owned(files)
}

/// Copy the live view of selected paths, treating both tombstones and
/// missing entries as deletions. The caller supplies conflict-gated paths.
fn replace_paths<'p>(
    target: &mut Cow<'_, HashMap<String, FileState>>,
    source: &HashMap<String, FileState>,
    paths: impl IntoIterator<Item = &'p String>,
) {
    for path in paths {
        let target = target.to_mut();
        match source.get(path).filter(|file| !file.deleted) {
            Some(file) => {
                target.insert(path.clone(), file.clone());
            }
            None => {
                target.remove(path);
            }
        }
    }
}

fn has_incoming(response: &SyncResponse) -> bool {
    !response.download_required.is_empty() || !response.delete_local.is_empty()
}

/// Publishes the finished pass and returns the head it agreed on (format v3).
async fn finish_sync_pass(
    ctx: &SyncCtx<'_>,
    local_files_before: &HashMap<String, FileState>,
    response: &SyncResponse,
    conflict_paths: &HashSet<String>,
    mode: SyncMode,
    negotiated_head: Option<&str>,
    prepared: Option<crate::prepared_tree::PreparedTreeBundle>,
) -> Result<Option<String>> {
    if ctx.format_version() >= 3 {
        let current_files = agreed_view(local_files_before, response, mode);
        let snapshots = crate::snapshot::SnapshotEngine::new(ctx);
        let expected = negotiated_head.map(str::to_owned);
        let (head, current_root) = match &expected {
            Some(id) => {
                let snapshot = snapshots.load_snapshot(id).await?;
                let state = snapshots.objects.shared_tree_state(&snapshot.root).await?;
                (state, Some(snapshot.root))
            }
            None => (Default::default(), None),
        };
        if mode == SyncMode::Pull {
            if let Some(committed) = expected.as_deref() {
                let local_root = snapshots.candidate_root(&current_files, &head.conflicts)?;
                if conflict_paths.is_empty() && current_root.as_deref() == Some(local_root.as_str())
                {
                    snapshots.record_committed_refs(committed).await?;
                } else {
                    snapshots.snapshot_local_view(&current_files, "you").await?;
                    snapshots.record_last_synced_ref(committed).await?;
                }
            } else {
                snapshots.snapshot_local_view(&current_files, "you").await?;
            }
            return Ok(expected);
        }
        // A blocked path keeps its previous base. Validate that view before
        // CAS: a pending file can collide with a newly created descendant
        // even when the file has already been deleted from the hub.
        let conflict_base = if mode == SyncMode::Push && !conflict_paths.is_empty() {
            let mut agreed = Cow::Borrowed(current_files.as_ref());
            let previous = snapshots.load_last_synced().await?;
            replace_paths(&mut agreed, &previous, conflict_paths);
            feanorfs_common::flat_to_tree(&agreed)
                .context("pending conflict would cause a file/directory collision in the sync base")
                .map_err(crate::agent::continuous::conflict_failure)?;
            Some(agreed)
        } else {
            None
        };
        let committed = match prepared {
            // `validate_final_candidate` built exactly this pass's candidate.
            Some(prepared) if current_root.as_deref() == Some(prepared.root.as_str()) => {
                expected.context("unchanged format v3 workspace has no head")?
            }
            Some(prepared) => {
                let candidate = snapshots
                    .write_prepared(
                        prepared,
                        expected.iter().cloned().collect(),
                        "sync",
                        crate::git_baseline::read_git_baseline(ctx.base)
                            .map(|baseline| baseline.encode()),
                        true,
                    )
                    .await?;
                swap_candidate(ctx, expected.as_deref(), candidate).await?
            }
            None => {
                let mut candidate_files = Cow::Borrowed(current_files.as_ref());
                replace_paths(&mut candidate_files, &head.files, conflict_paths);
                let root = snapshots.candidate_root(&candidate_files, &head.conflicts)?;
                if current_root.as_deref() == Some(root.as_str()) {
                    expected.context("unchanged format v3 workspace has no head")?
                } else {
                    let candidate = snapshots
                        .write(crate::snapshot::SnapshotInput {
                            files: &candidate_files,
                            conflicts: &head.conflicts,
                            parents: expected.iter().cloned().collect(),
                            author: "sync",
                            message: crate::git_baseline::read_git_baseline(ctx.base)
                                .map(|baseline| baseline.encode()),
                        })
                        .await?;
                    swap_candidate(ctx, expected.as_deref(), candidate).await?
                }
            }
        };
        ctx.api
            .ensure_workspace_format_v3(ctx.workspace_id())
            .await?;
        if let Some(agreed) = conflict_base {
            snapshots.snapshot_local_view(&current_files, "you").await?;
            snapshots.record_last_synced(&agreed, "sync").await?;
        } else if mode == SyncMode::Push && has_incoming(response) {
            // The head includes changes we haven't received. The scan has
            // the previous agreement there and the new uploads elsewhere.
            let workspace = snapshots.snapshot_local_view(&current_files, "you").await?;
            snapshots.record_last_synced_ref(&workspace).await?;
        } else if conflict_paths.is_empty() {
            snapshots.record_committed_refs(&committed).await?;
        } else {
            snapshots.snapshot_local_view(&current_files, "you").await?;
            snapshots.record_last_synced_ref(&committed).await?;
        }
        return Ok(Some(committed));
    }
    let current_files =
        crate::local::scan_local_directory(ctx.base, ctx.db, ctx.password()).await?;
    let server_files = conflicts::load_server_view(ctx).await?;
    let snapshots = crate::snapshot::SnapshotEngine::new(ctx);
    let mut agreed = snapshots.load_last_synced().await?;
    let paths: HashSet<String> = agreed
        .keys()
        .chain(local_files_before.keys())
        .chain(current_files.keys())
        .chain(server_files.keys())
        .cloned()
        .collect();

    for path in paths {
        if conflict_paths.contains(&path) {
            continue;
        }

        let local = current_files.get(&path);
        let remote = server_files.get(&path);
        if !states_agree(local, remote) {
            continue;
        }

        if let Some(remote) = remote.filter(|state| !state.deleted) {
            agreed.insert(path, remote.clone());
            continue;
        }

        let source = local
            .or_else(|| local_files_before.get(&path))
            .or_else(|| agreed.get(&path));
        if let Some(source) = source {
            let mut tombstone = source.clone();
            tombstone.deleted = true;
            tombstone.size = 0;
            agreed.insert(path, tombstone);
        }
    }

    snapshots.record_last_synced(&agreed, "sync").await?;
    snapshots.snapshot_local_view(&current_files, "you").await?;
    snapshots.publish_server_view(&server_files, "sync").await?;
    Ok(None)
}

/// Swaps the workspace head to a freshly written candidate, retrying the whole
/// pass when another writer moved the head meanwhile.
async fn swap_candidate(
    ctx: &SyncCtx<'_>,
    expected: Option<&str>,
    candidate: String,
) -> Result<String> {
    match ctx
        .api
        .swap_head(ctx.workspace_id(), expected, &candidate)
        .await?
    {
        crate::SwapHeadResult::Swapped => Ok(candidate),
        crate::SwapHeadResult::Conflict(_) => {
            Err(crate::agent::continuous::retryable_volatility_failure(
                "workspace head changed during sync; retry",
            ))
        }
    }
}

fn states_agree(local: Option<&FileState>, remote: Option<&FileState>) -> bool {
    match (
        local.filter(|state| !state.deleted),
        remote.filter(|state| !state.deleted),
    ) {
        (Some(local), Some(remote)) => local.hash == remote.hash,
        (None, None) => true,
        _ => false,
    }
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum SyncMode {
    Push,
    Pull,
    Full,
}

#[derive(Debug, Default)]
pub struct SyncPassOutcome {
    pub uploads: u32,
    pub downloads: u32,
    pub placeholders: u32,
    pub deletes_local: u32,
    pub deletes_remote: u32,
    pub remote_still_pending: bool,
    pub large_file_count: usize,
    pub large_file_examples: Vec<String>,
    /// Workspace head this pass applied or published (format v3). Observers
    /// acknowledge it instead of syncing again for their own publication.
    pub head: Option<String>,
}

pub async fn run_sync_pass(
    ctx: &SyncCtx<'_>,
    mode: SyncMode,
    lazy: bool,
) -> Result<(SyncPassOutcome, HashSet<String>)> {
    let _lock = SyncLock::acquire(ctx.base)?;
    run_sync_pass_locked(ctx, mode, lazy).await
}

/// When the server metadata regressed to an older mtime than the last agreed
/// state while the local file still matches that agreed state (restored server
/// backup, clock skew), restore the agreed bytes instead of mass-downloading
/// the stale version. Only legacy formats have comparable server mtimes.
fn promote_rollback_restores(
    response: &mut SyncResponse,
    local_files: &HashMap<String, FileState>,
    last_synced: &HashMap<String, FileState>,
) {
    let mut restore_paths = Vec::new();
    response.download_required.retain(|remote| {
        let base = last_synced.get(&remote.path);
        let local = local_files.get(&remote.path);
        let is_rollback = base.is_some_and(|b| {
            !b.deleted
                && remote.mtime < b.mtime
                && remote.hash != b.hash
                && local.is_some_and(|l| !l.deleted && l.hash == b.hash)
        });
        if is_rollback {
            restore_paths.push(remote.path.clone());
        }
        !is_rollback
    });
    response.upload_required.extend(restore_paths);
    response.upload_required.sort_unstable();
    response.upload_required.dedup();
}

/// An explicit push can repair a restored hub, but only when the negotiated
/// head is a proven strict ancestor of our base. Conflicts have already been
/// removed from every bucket. An unproven rollback is an ordinary push.
async fn promote_v3_rollback_restores(
    ctx: &SyncCtx<'_>,
    response: &mut SyncResponse,
    negotiated_head: Option<&str>,
) -> Result<()> {
    let Some(head) = negotiated_head.filter(|_| has_incoming(response)) else {
        return Ok(());
    };
    let snapshots = crate::snapshot::SnapshotEngine::new(ctx);
    let Some(base) = snapshots.last_synced_id().await? else {
        return Ok(());
    };
    if snapshots
        .head_is_rollback(&base, head)
        .await
        .unwrap_or(false)
    {
        response
            .upload_required
            .extend(response.download_required.drain(..).map(|file| file.path));
        response.upload_required.append(&mut response.delete_local);
        response.upload_required.sort_unstable();
        response.upload_required.dedup();
    }
    Ok(())
}

/// True when a hub rejected a reachability manifest because a referenced blob
/// is missing (fresh/restored hub data or a GC race). Recovery re-uploads all
/// objects, so this must only be treated as recoverable for this exact
/// endpoint/status combination; the response body is never consulted.
fn is_manifest_rejection(error: &anyhow::Error) -> bool {
    matches!(
        crate::api::api_failure_kind(error),
        Some(crate::api::ApiFailureKind::ManifestReferencesMissingBlob)
    )
}

/// A forced recovery re-uploads every file. If the hub keeps rejecting
/// manifests anyway (blobs vanish between passes), repeating it each pass turns
/// one fault into continuous bulk uploads. Allow one per window; in between the
/// rejection surfaces as an ordinary sync failure and the watcher backs off.
const MANIFEST_RECOVERY_INTERVAL: std::time::Duration = std::time::Duration::from_secs(60 * 60);
const MANIFEST_RECOVERY_STAMP: &str = "manifest-recovery.stamp";

/// True when a forced manifest recovery ran within the interval. A stamp in
/// the future (clock moved back) counts as recent so the bound still holds.
fn manifest_recovery_is_recent(state_dir: &Path) -> bool {
    std::fs::metadata(state_dir.join(MANIFEST_RECOVERY_STAMP))
        .and_then(|metadata| metadata.modified())
        .is_ok_and(|modified| {
            modified
                .elapsed()
                .map_or(true, |age| age < MANIFEST_RECOVERY_INTERVAL)
        })
}

pub(crate) async fn run_sync_pass_locked(
    ctx: &SyncCtx<'_>,
    mode: SyncMode,
    lazy: bool,
) -> Result<(SyncPassOutcome, HashSet<String>)> {
    run_sync_pass_locked_with_dirty(ctx, mode, lazy, None).await
}

/// `dirty_paths` names the watcher burst that woke this pass; the local view
/// is then re-scanned incrementally and falls back to a full scan whenever the
/// burst cannot prove it (see [`ClientDb::scan_dirty_paths`]).
async fn run_sync_pass_locked_with_dirty(
    ctx: &SyncCtx<'_>,
    mode: SyncMode,
    lazy: bool,
    dirty_paths: Option<&[String]>,
) -> Result<(SyncPassOutcome, HashSet<String>)> {
    match run_sync_pass_once(ctx, mode, lazy, false, dirty_paths).await {
        Err(error) if is_manifest_rejection(&error) => {
            let state_dir = ctx.state_dir()?;
            if manifest_recovery_is_recent(&state_dir) {
                return Err(error.context(
                    "hub rejected the reachability manifest again; the full re-upload recovery runs at most once per hour",
                ));
            }
            let now = feanorfs_common::now_unix_secs().to_string();
            tokio::fs::write(state_dir.join(MANIFEST_RECOVERY_STAMP), now)
                .await
                .context("record manifest recovery attempt")?;
            tracing::warn!(
                "Hub rejected a reachability manifest; clearing the uploaded-object registry and retrying with full uploads"
            );
            let _ = crate::upload_registry::clear(&state_dir).await;
            run_sync_pass_once(ctx, mode, lazy, true, dirty_paths).await
        }
        result => result,
    }
}

pub(crate) async fn pause_sync_test(ctx: &SyncCtx<'_>, point: &str) -> Result<()> {
    #[cfg(debug_assertions)]
    {
        let state = ctx.state_dir()?;
        let control = state.join("test-sync-pause");
        if fs::read_to_string(&control).await.ok().as_deref() == Some(point) {
            let reached = state.join("test-sync-pause-reached");
            fs::write(&reached, point).await?;
            let deadline = tokio::time::Instant::now() + std::time::Duration::from_secs(10);
            while control.exists() {
                if tokio::time::Instant::now() >= deadline {
                    let _ = fs::remove_file(&reached).await;
                    anyhow::bail!("test sync pause timed out at {point}");
                }
                tokio::time::sleep(std::time::Duration::from_millis(5)).await;
            }
            let _ = fs::remove_file(reached).await;
        }
    }
    #[cfg(not(debug_assertions))]
    let _ = (ctx, point);
    Ok(())
}

async fn run_sync_pass_once(
    ctx: &SyncCtx<'_>,
    mode: SyncMode,
    lazy: bool,
    force_upload_all: bool,
    dirty_paths: Option<&[String]>,
) -> Result<(SyncPassOutcome, HashSet<String>)> {
    let label = match mode {
        SyncMode::Push => "Push",
        SyncMode::Pull => "Pull",
        SyncMode::Full => "Sync",
    };
    tracing::info!("{label} started (lazy={lazy})");
    recover_materialization_stages(ctx).await?;
    discard_hard_excluded_state(ctx).await?;
    let local_files = match dirty_paths {
        Some(paths) => match ctx
            .db
            .scan_dirty_paths(ctx.base, ctx.password(), paths)
            .await?
        {
            Some(files) => files,
            None => crate::local::scan_local_directory(ctx.base, ctx.db, ctx.password()).await?,
        },
        None => crate::local::scan_local_directory(ctx.base, ctx.db, ctx.password()).await?,
    };
    tracing::debug!("Scanned {} entries", local_files.len());
    // A format-v3 publish records its own scan after a successful pass.
    // Legacy transports and pulls use the pre-negotiation local ref to
    // anchor the working copy before reconciling.
    if ctx.format_version() < 3 || mode == SyncMode::Pull {
        crate::snapshot::SnapshotEngine::new(ctx)
            .snapshot_local_view(&local_files, "you")
            .await?;
    }

    let (mut response, mut blocked, negotiated_head) =
        conflicts::negotiate_sync_with_conflict_gate(ctx, &local_files, true).await?;
    pause_sync_test(ctx, "after-negotiate").await?;
    if mode == SyncMode::Push {
        if ctx.format_version() >= 3 {
            promote_v3_rollback_restores(ctx, &mut response, negotiated_head.as_deref()).await?;
        } else {
            let last_synced = conflicts::load_last_synced_snapshot(ctx).await?;
            promote_rollback_restores(&mut response, &local_files, &last_synced);
        }
    }
    validate_cross_direction_structure(&response)?;
    let prepared = validate_final_candidate(
        ctx,
        mode,
        &local_files,
        &response,
        &blocked,
        negotiated_head.as_deref(),
        dirty_paths,
    )
    .await?;

    tracing::debug!(
        "Diff: upload={}, download={}, delete_local={}",
        response.upload_required.len(),
        response.download_required.len(),
        response.delete_local.len()
    );

    let mut outcome = SyncPassOutcome::default();
    let mut large_files = response
        .upload_required
        .iter()
        .filter(|path| {
            local_files.get(*path).is_some_and(|file| {
                !file.deleted && crate::large_file::exceeds_legacy_single_blob_limit(file.size)
            })
        })
        .cloned()
        .collect::<Vec<_>>();
    large_files.sort_unstable();
    large_files.dedup();
    outcome.large_file_count = large_files.len();
    outcome.large_file_examples = large_files.into_iter().take(5).collect();
    if ctx.format_version() < 3 && outcome.large_file_count > 0 {
        let examples = outcome.large_file_examples.join(", ");
        let remainder = outcome
            .large_file_count
            .saturating_sub(outcome.large_file_examples.len());
        let remainder = if remainder == 0 {
            String::new()
        } else {
            format!(" (and {remainder} more)")
        };
        anyhow::bail!(
            "Large files cannot use the legacy single-blob transport: {examples}{remainder}. Run `feanorfs migrate` to enable authenticated encrypted chunks, or `feanorfs ignore <pattern>` for disposable files."
        );
    }

    if mode != SyncMode::Push {
        let (downloads, placeholders) =
            process_downloads(ctx, &response, &local_files, lazy).await?;
        outcome.downloads = downloads;
        outcome.placeholders = placeholders;
        outcome.deletes_local = process_delete_local(&response, ctx.base, ctx.db).await?;
    }

    if mode != SyncMode::Pull {
        outcome.uploads = process_uploads(ctx, &response, &local_files, force_upload_all).await?;
        let cleaned = cleanup_deleted_cache(&local_files, ctx.db).await?;
        // A v3 deletion is an allowed upload with no live source. A cache
        // tombstone may be blocked, or already gone after an earlier pass.
        outcome.deletes_remote = if ctx.format_version() >= 3 {
            let deletes = response
                .upload_required
                .iter()
                .filter(|path| local_files.get(*path).is_none_or(|file| file.deleted))
                .count();
            u32::try_from(deletes).unwrap_or(u32::MAX)
        } else {
            cleaned
        };

        if ctx.format_version() < 3 && !response.upload_required.is_empty() {
            let post = conflicts::detect_post_upload_collisions(
                ctx,
                &local_files,
                &response.upload_required,
            )
            .await?;
            if !post.is_empty() {
                let (_post_dir, post_paths) =
                    conflicts::register_and_write_conflicts(ctx, &post, None).await?;
                blocked.extend(post_paths);
            }
        }
    }

    if mode == SyncMode::Push {
        outcome.remote_still_pending = has_incoming(&response);
    }

    tracing::info!(
        "{label} done: up={}, down={} (lazy={}), local_del={}, remote_del={}",
        outcome.uploads,
        outcome.downloads,
        outcome.placeholders,
        outcome.deletes_local,
        outcome.deletes_remote
    );

    outcome.head = finish_sync_pass(
        ctx,
        &local_files,
        &response,
        &blocked,
        mode,
        negotiated_head.as_deref(),
        prepared,
    )
    .await?;

    Ok((outcome, blocked))
}

async fn discard_hard_excluded_state(ctx: &SyncCtx<'_>) -> Result<()> {
    let cache = ctx.db.get_cache_entries().await?;
    let pending = ctx.db.list_pending_conflict_paths().await?;
    let mut excluded = cache
        .keys()
        .chain(pending.iter())
        .filter(|path| crate::local::is_always_excluded(Path::new(path)))
        .cloned()
        .collect::<std::collections::BTreeSet<_>>();
    for path in &excluded {
        if ctx.format_version() < 3 {
            let hash = cache.get(path).map_or_else(
                || feanorfs_common::hash_bytes(b""),
                |entry| entry.encrypted_hash.clone(),
            );
            ctx.api
                .upload_tombstone(
                    ctx.workspace_id(),
                    path,
                    &hash,
                    feanorfs_common::now_unix_ms(),
                )
                .await?;
        }
        ctx.db.delete_cache_entry(path).await?;
        conflicts::discard_excluded_conflict(ctx.db, path).await?;
    }
    if !excluded.is_empty() {
        tracing::info!(
            "Removed {} excluded metadata path(s) from transport state without touching local files",
            excluded.len()
        );
    }
    excluded.clear();
    Ok(())
}

pub async fn do_sync(
    api: &ApiClient,
    db: &ClientDb,
    base_path: &Path,
    workspace_id: &str,
    password: Option<&str>,
    lazy: bool,
) -> Result<(SyncPassOutcome, HashSet<String>)> {
    let ctx = build_ctx_or_fallback(api, db, base_path, workspace_id, password)?;
    run_sync_pass(&ctx, SyncMode::Full, lazy).await
}

/// Run a full sync while the caller retains the supplied workspace sync guard.
#[doc(hidden)]
pub async fn do_sync_guarded(
    api: &ApiClient,
    db: &ClientDb,
    base_path: &Path,
    workspace_id: &str,
    password: Option<&str>,
    lazy: bool,
    guard: &SyncLock,
) -> Result<(SyncPassOutcome, HashSet<String>)> {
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

/// Run a full sync while the caller retains the sync guard, re-scanning only
/// `dirty_paths` when the watcher reported them. `None` (or a burst the dirty
/// scan cannot prove) runs the ordinary full scan.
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
    _guard: &SyncLock,
) -> Result<(SyncPassOutcome, HashSet<String>)> {
    let ctx = build_ctx_or_fallback(api, db, base_path, workspace_id, password)?;
    run_sync_pass_locked_with_dirty(&ctx, SyncMode::Full, lazy, dirty_paths).await
}

pub(crate) async fn process_delete_local(
    response: &SyncResponse,
    _base_path: &Path,
    _db: &ClientDb,
) -> Result<u32> {
    let mut deletes = 0_u32;
    for path in &response.delete_local {
        if !is_safe_rel_path(path) {
            anyhow::bail!("server requested an unsafe deletion path: {path}");
        }
        deletes = deletes.saturating_add(1);
    }
    Ok(deletes)
}

pub(crate) async fn read_upload_source(
    root: &crate::workspace_read::WorkspaceReadRoot,
    path: &str,
    expected: &FileState,
) -> Result<Vec<u8>> {
    let read = root
        .read_regular_stable(path, crate::large_file::CHUNK_THRESHOLD_BYTES)
        .await;
    let (bytes, metadata) = match read {
        Ok(read) => read,
        Err(error) => {
            // Deleted, or grown past the read limit, since the scan.
            let changed = match root.open_regular(path) {
                Ok(file) => file.metadata()?.len() != expected.size,
                Err(error) => matches!(
                    error.downcast_ref(),
                    Some(crate::workspace_read::CandidateOpenError::NotFound(_))
                ),
            };
            return Err(if changed {
                upload_source_changed(path)
            } else {
                error.context(format!("read local upload source {path}"))
            });
        }
    };
    if metadata.len() != expected.size || portable_mode(&metadata) != expected.mode {
        return Err(upload_source_changed(path));
    }
    Ok(bytes)
}

/// The file no longer matches the scan and nothing was published from it, so
/// the next pass picks it up. Untyped, this would stop `agent run` for good.
fn upload_source_changed(path: &str) -> anyhow::Error {
    crate::agent::continuous::retryable_volatility_failure(format!(
        "local upload source {path} changed after it was scanned; retry sync"
    ))
}

/// Bounded upload concurrency: the hub admits at most four protected upload
/// bodies at once and rejects saturation with 503, so the client must not
/// exceed that permit cap.
const MAX_PARALLEL_UPLOADS: usize = 4;

pub(crate) async fn process_uploads(
    ctx: &SyncCtx<'_>,
    response: &SyncResponse,
    local_files: &HashMap<String, FileState>,
    force_upload_all: bool,
) -> Result<u32> {
    let password_str = ctx.password_str();
    let read_root = crate::workspace_read::WorkspaceReadRoot::open(ctx.base)?;
    // After a manifest rejection the registry is cleared; retrying with every
    // live file restores a fresh/restored hub instead of skipping forever.
    let mut paths: Vec<String> = if force_upload_all {
        local_files
            .iter()
            .filter(|(_, file)| !file.deleted)
            .map(|(path, _)| path.clone())
            .collect()
    } else {
        response.upload_required.clone()
    };
    paths.sort_unstable();
    paths.dedup();

    // Blob uploads are independent CAS writes, so bounded concurrency turns N
    // hub round trips into a small batch. The server-mtime bookkeeping that
    // used to rewrite the whole JSON state file per upload is applied once
    // after the pass instead.
    let mut uploads = 0u32;
    let mut server_mtimes = Vec::new();
    let mut stream = futures_util::stream::iter(paths.into_iter().map(|path| {
        let local_file = local_files.get(&path).cloned();
        let read_root = read_root.clone();
        async move {
            if !is_safe_rel_path(&path) {
                tracing::warn!("skipping upload of unsafe path: {path}");
                return Ok(None);
            }
            let Some(local_file) = local_file else {
                return Ok(None);
            };
            upload_one(ctx, &read_root, path, local_file, password_str).await
        }
    }))
    .buffer_unordered(MAX_PARALLEL_UPLOADS);
    while let Some(result) = stream.next().await {
        if let Some((path, server_mtime)) = result? {
            if let Some(mtime) = server_mtime {
                server_mtimes.push((path, mtime));
            }
            uploads += 1;
        }
    }
    if !server_mtimes.is_empty() {
        ctx.db.set_cache_server_mtimes(&server_mtimes).await?;
    }
    Ok(uploads)
}

/// Uploads one file or tombstone. Returns `None` for a v3 deleted skip, or the
/// uploaded path paired with the server mtime to record (legacy tombstones
/// remove their cache entry instead and report `None`).
async fn upload_one(
    ctx: &SyncCtx<'_>,
    read_root: &crate::workspace_read::WorkspaceReadRoot,
    path: String,
    local_file: FileState,
    password: &str,
) -> Result<Option<(String, Option<i64>)>> {
    if ctx.format_version() >= 3 {
        if !local_file.deleted {
            if crate::large_file::uses_chunk_transport(local_file.size) {
                crate::large_file::upload(ctx, &path, &local_file.hash).await?;
            } else {
                let plain_content = read_upload_source(read_root, &path, &local_file).await?;
                let (hash, encrypted_content) = seal(&plain_content, password, &path)?;
                if hash != local_file.hash {
                    return Err(upload_source_changed(&path));
                }
                ctx.api
                    .upload_object(ctx.workspace_id(), &hash, encrypted_content)
                    .await?;
            }
            return Ok(Some((path, Some(local_file.mtime))));
        }
        return Ok(None);
    }
    if !local_file.deleted && crate::large_file::uses_chunk_transport(local_file.size) {
        anyhow::bail!(
            "Cannot upload large file {path} from this legacy workspace. Run `feanorfs migrate` to enable authenticated encrypted chunks, or `feanorfs ignore <pattern>` for disposable files."
        );
    }
    if local_file.deleted {
        tracing::debug!("Uploading tombstone for {}", path);
        ctx.api
            .upload_tombstone(
                ctx.workspace_id(),
                &path,
                &local_file.hash,
                local_file.mtime,
            )
            .await?;
        ctx.db.delete_cache_entry(&path).await?;
        return Ok(Some((path, None)));
    }
    tracing::debug!("Uploading {} ({} bytes)", path, local_file.size);
    let plain_content = read_upload_source(read_root, &path, &local_file).await?;
    let (hash, encrypted_content) = seal(&plain_content, password, &path)?;
    if hash != local_file.hash {
        return Err(upload_source_changed(&path));
    }
    let mut upload = local_file.clone();
    upload.hash = hash;
    ctx.api
        .upload_file(ctx.workspace_id(), &upload, encrypted_content)
        .await?;
    Ok(Some((path, Some(local_file.mtime))))
}

pub(crate) async fn cleanup_deleted_cache(
    local_files: &HashMap<String, FileState>,
    db: &ClientDb,
) -> Result<u32> {
    let paths = local_files
        .iter()
        .filter(|(_, local_file)| local_file.deleted)
        .map(|(path, _)| path.clone())
        .collect::<Vec<_>>();
    if paths.is_empty() {
        return Ok(0);
    }
    db.delete_cache_entries(&paths).await?;
    tracing::info!("Cleaned {} deleted cache entries", paths.len());
    Ok(u32::try_from(paths.len()).unwrap_or(u32::MAX))
}

#[cfg(test)]
mod projection_tests {
    use super::*;

    fn file(path: &str) -> FileState {
        FileState {
            path: path.into(),
            hash: String::new(),
            size: 1,
            mtime: 0,
            deleted: false,
            mode: 0,
        }
    }

    #[test]
    fn unchanged_views_share_the_scan_and_overrides_leave_it_intact() {
        let scanned = HashMap::from([("one".into(), file("one"))]);
        let response = SyncResponse {
            upload_required: vec!["one".into()],
            download_required: Vec::new(),
            delete_local: Vec::new(),
        };
        let mut view = agreed_view(&scanned, &response, SyncMode::Full);
        replace_paths(&mut view, &HashMap::new(), &response.delete_local);
        assert!(matches!(view, Cow::Borrowed(_)));
        replace_paths(&mut view, &HashMap::new(), &response.upload_required);
        assert!(view.is_empty());
        assert!(scanned.contains_key("one"));
    }

    #[test]
    fn projections_filter_tombstones_and_only_apply_incoming_paths_on_receive() {
        let mut scanned = HashMap::from([("one".into(), file("one"))]);
        let response = SyncResponse {
            upload_required: Vec::new(),
            download_required: vec![file("two")],
            delete_local: vec!["one".into()],
        };
        assert!(matches!(
            agreed_view(&scanned, &response, SyncMode::Push),
            Cow::Borrowed(_)
        ));
        let mut deleted = file("old");
        deleted.deleted = true;
        scanned.insert("old".into(), deleted);
        let push = agreed_view(&scanned, &response, SyncMode::Push);
        assert_eq!(push.len(), 1);
        assert!(push.contains_key("one"));
        for mode in [SyncMode::Full, SyncMode::Pull] {
            let view = agreed_view(&scanned, &response, mode);
            assert_eq!(view.len(), 1);
            assert!(view.contains_key("two"));
        }
        assert_eq!(scanned.len(), 2);
    }
}

#[cfg(test)]
mod manifest_recovery_tests {
    use super::{manifest_recovery_is_recent, MANIFEST_RECOVERY_INTERVAL, MANIFEST_RECOVERY_STAMP};
    use std::time::{Duration, SystemTime};

    #[test]
    fn forced_manifest_recovery_runs_at_most_once_per_interval() {
        let state = tempfile::tempdir().expect("create state dir");
        assert!(!manifest_recovery_is_recent(state.path()), "no stamp yet");
        let stamp = state.path().join(MANIFEST_RECOVERY_STAMP);
        std::fs::write(&stamp, b"1").expect("write stamp");
        assert!(manifest_recovery_is_recent(state.path()), "fresh stamp");

        let file = std::fs::File::options()
            .write(true)
            .open(&stamp)
            .expect("open stamp");
        let old = SystemTime::now() - MANIFEST_RECOVERY_INTERVAL - Duration::from_secs(1);
        file.set_modified(old).expect("age stamp");
        assert!(!manifest_recovery_is_recent(state.path()), "expired stamp");

        let future = SystemTime::now() + Duration::from_secs(3600);
        file.set_modified(future).expect("future stamp");
        assert!(
            manifest_recovery_is_recent(state.path()),
            "future stamp keeps the bound"
        );
    }
}

#[cfg(test)]
mod upload_source_tests {
    use super::read_upload_source;
    use crate::agent::continuous::{classify_continuous_error, ContinuousErrorClass};
    use crate::workspace_read::WorkspaceReadRoot;

    /// An agent that keeps saving while a pass uploads must cost a retry, not
    /// stop its controller.
    #[tokio::test]
    async fn a_file_that_changed_since_the_scan_is_retried() {
        let base = tempfile::tempdir().unwrap();
        let file = base.path().join("a.txt");
        std::fs::write(&file, b"one").unwrap();
        let root = WorkspaceReadRoot::open(base.path()).unwrap();
        let metadata = std::fs::metadata(&file).unwrap();
        let scanned = feanorfs_common::FileState {
            path: "a.txt".to_string(),
            hash: String::new(),
            size: metadata.len(),
            mtime: 0,
            deleted: false,
            mode: super::portable_mode(&metadata),
        };
        assert_eq!(
            read_upload_source(&root, "a.txt", &scanned).await.unwrap(),
            b"one"
        );

        let retried = |error: anyhow::Error| {
            assert_eq!(
                classify_continuous_error(&error),
                ContinuousErrorClass::Retryable,
                "{error:#}"
            );
        };
        std::fs::write(&file, b"longer").unwrap();
        retried(
            read_upload_source(&root, "a.txt", &scanned)
                .await
                .unwrap_err(),
        );

        let limit = crate::large_file::CHUNK_THRESHOLD_BYTES;
        std::fs::File::options()
            .write(true)
            .open(&file)
            .unwrap()
            .set_len(limit + 1)
            .unwrap();
        retried(
            read_upload_source(&root, "a.txt", &scanned)
                .await
                .unwrap_err(),
        );

        std::fs::remove_file(&file).unwrap();
        retried(
            read_upload_source(&root, "a.txt", &scanned)
                .await
                .unwrap_err(),
        );

        // Something other than a changed file still stops and asks.
        std::fs::create_dir(&file).unwrap();
        let error = read_upload_source(&root, "a.txt", &scanned)
            .await
            .unwrap_err();
        assert!(matches!(
            classify_continuous_error(&error),
            ContinuousErrorClass::Attention(_)
        ));
    }
}
