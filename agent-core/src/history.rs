use crate::snapshot::{SnapshotEngine, SnapshotInput};
use crate::{SwapHeadResult, SyncCtx};
use anyhow::{bail, Context, Result};
use feanorfs_common::{
    FileState, LogEntry, LogResult, SyncResponse, UndoResult, MAX_TREE_OUTPUT_PATHS,
    MAX_TREE_PATH_BYTES_TOTAL,
};
use std::collections::HashMap;

#[path = "traversal.rs"]
pub(crate) mod traversal;

const MAX_LOG_LIMIT: usize = 1_000;
const MAX_UNDO_RETRIES: usize = 8;
const MAX_HISTORY_SNAPSHOTS: usize = 250_000;

/// Lists reachable snapshots from current workspace head.
///
/// # Errors
/// Returns an error when head objects cannot be fetched or decoded, when the
/// aggregate changed-path limits are exceeded, or when the reachable history
/// exceeds the traversal bound.
pub async fn log(ctx: &SyncCtx<'_>, limit: usize) -> Result<LogResult> {
    if limit == 0 {
        return Ok(LogResult {
            entries: Vec::new(),
        });
    }
    let Some(head) = ctx.api.get_head(ctx.workspace_id()).await? else {
        return Ok(LogResult {
            entries: Vec::new(),
        });
    };
    let snapshots = SnapshotEngine::new(ctx);
    let mut collector = LogCollector {
        snapshots: &snapshots,
        entry_limit: limit.min(MAX_LOG_LIMIT),
        entries: Vec::new(),
        changed_path_count: 0_usize,
        changed_path_bytes: 0_usize,
    };
    let outcome = traversal::walk(
        &head,
        traversal::TraversalBudgets {
            node_budget: MAX_HISTORY_SNAPSHOTS,
            ..traversal::TraversalBudgets::unlimited()
        },
        traversal::ParentOrder::FirstFirst,
        &mut traversal::EngineLoader(&snapshots),
        &mut collector,
    )
    .await?;
    if let traversal::TraversalOutcome::Exhausted { reason, .. } = outcome {
        bail!("snapshot history exceeds traversal limit ({reason})");
    }
    Ok(LogResult {
        entries: collector.entries,
    })
}

/// Visitor for [`log`]: renders each reached snapshot into a [`LogEntry`]
/// (the history-display policy stays here, outside the shared walk) and stops
/// once the output limit is reached.
struct LogCollector<'a, 'b> {
    snapshots: &'a SnapshotEngine<'a, 'b>,
    entry_limit: usize,
    entries: Vec<LogEntry>,
    changed_path_count: usize,
    changed_path_bytes: usize,
}

impl LogCollector<'_, '_> {
    async fn changed_paths(
        &self,
        snapshot: &feanorfs_common::Snapshot,
        id: &str,
    ) -> Result<Vec<String>> {
        if snapshot.parents.is_empty() {
            let mut paths: Vec<_> = self.snapshots.load_files(id).await?.into_keys().collect();
            paths.sort();
            return Ok(paths);
        }
        // Union the diffs across all parents so merge/undo snapshots
        // report second-parent deltas too.
        let mut paths = std::collections::BTreeSet::new();
        for parent in &snapshot.parents {
            for change in self.snapshots.diff_snapshots(parent, id).await?.changes {
                paths.insert(change.path);
            }
        }
        Ok(paths.into_iter().collect())
    }
}

impl traversal::TraversalVisitor for LogCollector<'_, '_> {
    async fn visit(
        &mut self,
        snapshot: &feanorfs_common::Snapshot,
        id: &str,
        _depth: usize,
    ) -> Result<traversal::VisitControl> {
        let changed_paths = match self.changed_paths(snapshot, id).await {
            Ok(paths) => paths,
            Err(error) if crate::objects::is_pruned(&error) => {
                tracing::warn!("Files of older snapshots are no longer kept on the hub");
                return Ok(traversal::VisitControl::Stop);
            }
            Err(error) => return Err(error),
        };
        self.changed_path_count = self
            .changed_path_count
            .checked_add(changed_paths.len())
            .context("history path counter overflow")?;
        self.changed_path_bytes =
            changed_paths
                .iter()
                .try_fold(self.changed_path_bytes, |total, path| {
                    total
                        .checked_add(path.len())
                        .context("history path byte counter overflow")
                })?;
        if self.changed_path_count > MAX_TREE_OUTPUT_PATHS
            || self.changed_path_bytes > MAX_TREE_PATH_BYTES_TOTAL
        {
            bail!("history output exceeds aggregate path limit");
        }
        self.entries.push(LogEntry {
            snapshot_id: id.to_string(),
            parents: snapshot.parents.clone(),
            author: snapshot.author.clone(),
            created_at_ms: snapshot.created_at_ms,
            message: snapshot.message.clone(),
            changed_paths,
        });
        Ok(if self.entries.len() == self.entry_limit {
            traversal::VisitControl::Stop
        } else {
            traversal::VisitControl::Continue
        })
    }
}

/// Restores one reachable snapshot by appending a new snapshot.
///
/// # Errors
/// Returns an error for invalid selectors, CAS exhaustion, or projection failures.
pub async fn undo(ctx: &SyncCtx<'_>, selector: &str) -> Result<UndoResult> {
    let _sync_guard = crate::lock::SyncLock::acquire(ctx.base)?;
    let mut expected = ctx
        .api
        .get_head(ctx.workspace_id())
        .await?
        .context("workspace has no snapshot history")?;
    let snapshots = SnapshotEngine::new(ctx);
    let restored_snapshot_id = resolve_reachable(&snapshots, &expected, selector).await?;
    let target = snapshots.load_state(&restored_snapshot_id).await?;
    let local_before = crate::local::scan_local_directory(ctx.base, ctx.db, ctx.password()).await?;
    let materialization = SyncResponse {
        upload_required: Vec::new(),
        download_required: target.files.values().cloned().collect(),
        delete_local: local_before
            .keys()
            .filter(|path| !target.files.contains_key(*path))
            .cloned()
            .collect(),
    };
    crate::sync_pass::preflight_download_projection(ctx.base, &local_before, &materialization)
        .await?;
    // Authenticate and fsync the complete target before the head CAS. The
    // subsequent activation reuses the verified object cache, so missing or
    // corrupt historical blobs cannot commit an unmaterializable undo.
    crate::sync_pass::prefetch_downloads(ctx, &materialization).await?;
    let state_dir = ctx.state_dir()?;
    let read_root = crate::workspace_read::WorkspaceReadRoot::open(ctx.base)?;
    for state in local_before.values().filter(|state| !state.deleted) {
        if crate::large_file::uses_chunk_transport(state.size) {
            crate::large_file::upload(ctx, &state.path, &state.hash).await?;
            continue;
        }
        let content = crate::sync_pass::read_upload_source(&read_root, &state.path, state).await?;
        let (hash, ciphertext) = crate::crypto::seal(&content, ctx.password_str(), &state.path)?;
        if hash != state.hash {
            return Err(crate::agent::continuous::retryable_volatility_failure(
                "worktree changed during undo",
            ));
        }
        if !crate::upload_registry::known(&state_dir, &hash).await {
            ctx.api
                .upload_object(ctx.workspace_id(), &hash, ciphertext)
                .await?;
            crate::upload_registry::remember(&state_dir, &hash);
        }
    }
    let backup = snapshots
        .write(SnapshotInput {
            files: &local_before,
            conflicts: &[],
            parents: vec![expected.clone()],
            author: "you",
            message: Some("before undo".to_string()),
        })
        .await?;

    let mut committed = None;
    for _ in 0..MAX_UNDO_RETRIES {
        let candidate = snapshots
            .write(SnapshotInput {
                files: &target.files,
                conflicts: &target.conflicts,
                parents: vec![expected.clone(), backup.clone()],
                author: "you",
                message: Some(format!("undo {restored_snapshot_id}")),
            })
            .await?;
        match ctx
            .api
            .swap_head(ctx.workspace_id(), Some(&expected), &candidate)
            .await?
        {
            SwapHeadResult::Swapped => {
                committed = Some(candidate);
                break;
            }
            SwapHeadResult::Conflict(Some(current)) => expected = current,
            SwapHeadResult::Conflict(None) => {
                return Err(crate::agent::continuous::retryable_volatility_failure(
                    "workspace head disappeared during undo",
                ));
            }
        }
    }
    let snapshot_id = committed.ok_or_else(|| {
        crate::agent::continuous::retryable_volatility_failure(
            "workspace head changed too many times during undo",
        )
    })?;
    crate::sync_pass::pause_sync_test(ctx, "undo-after-cas").await?;
    let changed_paths: Vec<_> = snapshots
        .diff_snapshots(&backup, &restored_snapshot_id)
        .await?
        .changes
        .into_iter()
        .map(|change| change.path)
        .collect();
    materialize_and_project(ctx, &target.files, &local_before).await?;
    snapshots.record_committed_refs(&snapshot_id).await?;
    Ok(UndoResult {
        snapshot_id,
        restored_snapshot_id,
        changed_paths,
    })
}

async fn resolve_reachable(
    snapshots: &SnapshotEngine<'_, '_>,
    head: &str,
    selector: &str,
) -> Result<String> {
    if !(8..=64).contains(&selector.len()) || !selector.bytes().all(|byte| byte.is_ascii_hexdigit())
    {
        bail!("snapshot id must be 8 to 64 hexadecimal characters");
    }
    let normalized = selector.to_ascii_lowercase();
    let mut collector = PrefixMatcher {
        selector: &normalized,
        matches: Vec::new(),
    };
    let outcome = traversal::walk(
        head,
        traversal::TraversalBudgets {
            node_budget: MAX_HISTORY_SNAPSHOTS,
            ..traversal::TraversalBudgets::unlimited()
        },
        traversal::ParentOrder::LastFirst,
        &mut traversal::EngineLoader(snapshots),
        &mut collector,
    )
    .await?;
    if let traversal::TraversalOutcome::Exhausted { reason, .. } = outcome {
        bail!("snapshot history exceeds traversal limit ({reason})");
    }
    match collector.matches.as_slice() {
        [id] => Ok(id.clone()),
        [] => bail!("snapshot {selector} is not reachable from current head"),
        _ => bail!("snapshot prefix {selector} is ambiguous"),
    }
}

/// Collection policy for [`resolve_reachable`]: records every visited
/// snapshot id whose prefix matches the undo selector.
struct PrefixMatcher<'s> {
    selector: &'s str,
    matches: Vec<String>,
}

impl traversal::TraversalVisitor for PrefixMatcher<'_> {
    async fn visit(
        &mut self,
        _snapshot: &feanorfs_common::Snapshot,
        id: &str,
        _depth: usize,
    ) -> Result<traversal::VisitControl> {
        if id.starts_with(self.selector) {
            self.matches.push(id.to_string());
        }
        Ok(traversal::VisitControl::Continue)
    }
}

async fn materialize_and_project(
    ctx: &SyncCtx<'_>,
    target: &HashMap<String, FileState>,
    local_before: &HashMap<String, FileState>,
) -> Result<()> {
    let response = SyncResponse {
        upload_required: Vec::new(),
        download_required: target.values().cloned().collect(),
        delete_local: local_before
            .keys()
            .filter(|path| !target.contains_key(*path))
            .cloned()
            .collect(),
    };
    crate::sync_pass::process_downloads(ctx, &response, local_before, false).await?;
    crate::sync_pass::process_delete_local(&response, ctx.base, ctx.db).await?;

    if ctx.format_version() >= 3 {
        return Ok(());
    }

    let mut projection =
        crate::local::scan_local_directory(ctx.base, ctx.db, ctx.password()).await?;
    let remote = crate::conflicts::load_server_view(ctx).await?;
    let mut upload_required = Vec::new();
    for (path, state) in target {
        if remote
            .get(path)
            .is_none_or(|current| current.hash != state.hash || current.mode != state.mode)
        {
            upload_required.push(path.clone());
        }
    }
    for (path, state) in remote {
        if !target.contains_key(&path) {
            let mut tombstone = state;
            tombstone.deleted = true;
            tombstone.size = 0;
            projection.insert(path.clone(), tombstone);
            upload_required.push(path);
        }
    }
    crate::sync_pass::process_uploads(
        ctx,
        &SyncResponse {
            upload_required,
            download_required: Vec::new(),
            delete_local: Vec::new(),
        },
        &projection,
        false,
    )
    .await?;
    Ok(())
}
