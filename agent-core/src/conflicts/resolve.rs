use super::registry::{allocate_conflict_copy_name, load_server_view};
use super::ResolveKeep;
use crate::conflict_artifacts::{
    is_cloud_deleted_sentinel, is_sentinel_content, resolve_artifact, write_new_durable,
    ArtifactRole,
};
use crate::crypto::seal;
use crate::ctx::SyncCtx;
use crate::fs_util::{apply_executable_mode, atomic_write_visible};
use anyhow::{bail, Context, Result};
use feanorfs_common::{is_safe_rel_path, ConflictKind, FileState};
use std::collections::{HashMap, HashSet};
use std::path::{Path, PathBuf};
use tokio::fs;

fn conflict_artifact_paths(conflict_dir: &Path, path: &str) -> [PathBuf; 3] {
    [
        resolve_artifact(conflict_dir, path, ArtifactRole::Original),
        resolve_artifact(conflict_dir, path, ArtifactRole::Local),
        resolve_artifact(conflict_dir, path, ArtifactRole::Cloud),
    ]
}

pub(super) async fn remove_path_artifacts(conflict_dir: &Path, path: &str) -> Result<()> {
    for artifact in conflict_artifact_paths(conflict_dir, path) {
        if artifact.is_file() {
            fs::remove_file(&artifact).await?;
        }
    }
    Ok(())
}

async fn current_head_state(ctx: &SyncCtx<'_>) -> Result<Option<crate::objects::LoadedTree>> {
    if ctx.format_version() < 3 {
        return Ok(None);
    }
    let Some(head) = ctx.api.get_head(ctx.workspace_id()).await? else {
        return Ok(None);
    };
    Ok(Some(
        crate::snapshot::SnapshotEngine::new(ctx)
            .load_state(&head)
            .await?,
    ))
}

fn cloud_mode(state: Option<&crate::objects::LoadedTree>, path: &str) -> Option<u32> {
    let state = state?;
    if let Some(conflict) = state
        .conflicts
        .iter()
        .find(|conflict| conflict.path == path)
    {
        return conflict
            .theirs
            .as_ref()
            .filter(|leg| !leg.deleted)
            .map(|leg| leg.mode);
    }
    state.files.get(path).map(|file| file.mode)
}

async fn portable_disk_mode(path: &Path) -> Result<u32> {
    let metadata = fs::metadata(path).await?;
    #[cfg(unix)]
    {
        use std::os::unix::fs::PermissionsExt as _;
        Ok(if metadata.permissions().mode() & 0o111 != 0 {
            feanorfs_common::EXECUTABLE_MODE
        } else {
            0
        })
    }
    #[cfg(not(unix))]
    {
        let _ = metadata;
        Ok(0)
    }
}

pub async fn resolve_conflict(
    ctx: &SyncCtx<'_>,
    path: &str,
    keep: ResolveKeep,
    file_source: Option<&Path>,
) -> Result<()> {
    if !is_safe_rel_path(path) {
        return Err(crate::agent::continuous::unsafe_path_failure(format!(
            "unsafe path: {path}"
        )));
    }
    let _sync_guard = crate::lock::SyncLock::acquire(ctx.base)?;
    let record = match ctx.db.get_conflict_record(path).await {
        Ok(Some(record)) => record,
        Ok(None) => {
            return Err(crate::agent::continuous::conflict_failure(format!(
                "no pending conflict for {path}"
            )));
        }
        Err(error) => return Err(error),
    };
    let before = crate::local::scan_local_directory(ctx.base, ctx.db, ctx.password()).await?;
    let read_root = crate::workspace_read::WorkspaceReadRoot::open(ctx.base)?;
    crate::snapshot::SnapshotEngine::new(ctx)
        .snapshot_local_view(&before, "you")
        .await?;
    let head_state = current_head_state(ctx).await?;
    let conflict_dir = PathBuf::from(&record.conflict_dir);
    let mut additional_paths = Vec::new();
    let mut selected_modes = HashMap::new();

    match keep {
        ResolveKeep::File => {
            let src = file_source.with_context(|| "conflicts keep --file requires a path")?;
            let content = fs::read(src).await?;
            let mode = portable_disk_mode(src).await?;
            atomic_write_visible(ctx.base, path, &content).await?;
            apply_executable_mode(&ctx.base.join(path), mode).await?;
            upload_sealed(ctx, path, &content, feanorfs_common::now_unix_ms(), mode).await?;
            selected_modes.insert(path.to_string(), mode);
        }
        ResolveKeep::Local => {
            if let Some(state) = before.get(path).filter(|state| !state.deleted) {
                let plain = crate::sync_pass::read_upload_source(&read_root, path, state).await?;
                upload_sealed(ctx, path, &plain, state.mtime, state.mode).await?;
                selected_modes.insert(path.to_string(), state.mode);
            } else {
                upload_tombstone_for(ctx, path).await?;
            }
        }
        ResolveKeep::Cloud => {
            let mode = cloud_mode(head_state.as_ref(), path).unwrap_or(0);
            let theirs_file = resolve_artifact(&conflict_dir, path, ArtifactRole::Cloud);
            if theirs_file.exists() {
                let content = fs::read(&theirs_file).await?;
                if is_cloud_deleted_sentinel(&content) {
                    let ours_path = ctx.base.join(path);
                    if ours_path.exists() {
                        fs::remove_file(&ours_path).await?;
                    }
                    upload_tombstone_for(ctx, path).await?;
                } else if is_sentinel_content(&content) {
                    bail!("theirs version unavailable on disk; re-run sync while online");
                } else {
                    atomic_write_visible(ctx.base, path, &content).await?;
                    apply_executable_mode(&ctx.base.join(path), mode).await?;
                    upload_sealed(ctx, path, &content, feanorfs_common::now_unix_ms(), mode)
                        .await?;
                    selected_modes.insert(path.to_string(), mode);
                }
            } else {
                bail!("cloud version artifact missing for {path}");
            }
        }
        ResolveKeep::Both => {
            let theirs_file = resolve_artifact(&conflict_dir, path, ArtifactRole::Cloud);
            let mut occupied: HashSet<String> = before.keys().cloned().collect();
            occupied.extend(additional_paths.iter().cloned());
            occupied.insert(path.to_string());
            let alt_path = allocate_conflict_copy_name(ctx.base, path, &occupied)?;
            if let Some(state) = before.get(path).filter(|state| !state.deleted) {
                let content = crate::sync_pass::read_upload_source(&read_root, path, state).await?;
                upload_sealed(ctx, path, &content, state.mtime, state.mode).await?;
                selected_modes.insert(path.to_string(), state.mode);
            }
            if theirs_file.exists() {
                let content = fs::read(&theirs_file).await?;
                if !is_sentinel_content(&content) {
                    let mode = cloud_mode(head_state.as_ref(), path).unwrap_or(0);
                    // Create-new (O_EXCL, no-follow): a concurrent
                    // materializer that already claimed the allocated copy
                    // name must never have its copy replaced.
                    write_new_durable(&ctx.base.join(&alt_path), &content).await?;
                    apply_executable_mode(&ctx.base.join(&alt_path), mode).await?;
                    upload_sealed(
                        ctx,
                        &alt_path,
                        &content,
                        feanorfs_common::now_unix_ms(),
                        mode,
                    )
                    .await?;
                    selected_modes.insert(alt_path.clone(), mode);
                    additional_paths.push(alt_path);
                }
            }
        }
    }

    let mut resolved_files = if ctx.format_version() >= 3 {
        crate::local::scan_local_directory(ctx.base, ctx.db, ctx.password()).await?
    } else {
        load_server_view(ctx).await?
    };
    for (selected_path, mode) in selected_modes {
        if let Some(state) = resolved_files.get_mut(&selected_path) {
            state.mode = mode;
        }
    }
    let resolver = std::env::var("FEANORFS_AGENT").unwrap_or_else(|_| "human".into());
    let fingerprinted = ctx.db.is_conflict_fingerprinted(path).await?;
    if fingerprinted && ctx.format_version() >= 3 {
        // Guarded publication for fingerprinted records: revalidate the exact
        // identity and CAS exactly once per validated plan. On ANY failure —
        // including a lost CAS — the conflict and its registry record are
        // preserved for manual action; there is NO fallback to the legacy
        // path-removal publication, which could silently publish a stale
        // choice against a changed conflict.
        publish_manual_resolution(ctx, path, &resolved_files, &additional_paths, &resolver).await?;
    } else {
        // Legacy (unfingerprinted) records keep the legacy path-removal
        // publication: no identity to revalidate, so it retries on head
        // movement exactly like the pre-fingerprint behavior.
        crate::snapshot::SnapshotEngine::new(ctx)
            .resolve_conflict(path, &resolved_files, &additional_paths, &resolver)
            .await?;
    }

    ctx.db.resolve_conflict_path(path).await?;
    remove_path_artifacts(&conflict_dir, path).await?;

    let method = match keep {
        ResolveKeep::Local => crate::state::ResolutionMethod::Local,
        ResolveKeep::Cloud => crate::state::ResolutionMethod::Cloud,
        ResolveKeep::Both => crate::state::ResolutionMethod::Both,
        ResolveKeep::File => crate::state::ResolutionMethod::File,
    };
    let source_hash = file_source
        .and_then(|p| std::fs::read(p).ok())
        .map(|b| feanorfs_common::hash_bytes(&b));
    ctx.db
        .record_conflict_resolution(path, method, source_hash.as_deref(), &resolver)
        .await?;

    if ctx.db.count_pending_in_dir(&record.conflict_dir).await? == 0 && conflict_dir.is_dir() {
        if let Err(e) = fs::remove_dir_all(&conflict_dir).await {
            tracing::warn!(
                "failed to clean conflict dir {}: {e}",
                conflict_dir.display()
            );
        }
    }
    Ok(())
}

pub async fn resolve_all_local_conflicts(ctx: &SyncCtx<'_>) -> Result<Vec<String>> {
    resolve_all_conflicts(ctx, ResolveKeep::Local).await
}

/// Full-validation restarts allowed after a lost CAS during guarded manual
/// publication (mirrors `RESOLUTION_MAX_APPLY_REVALIDATIONS` in
/// resolution.rs: each restart revalidates everything from the new head).
const MANUAL_PUBLISH_MAX_REVALIDATIONS: usize = 3;

/// Marker error: the fingerprinted conflict is absent from the current head.
/// Client-side registrations never publish the conflict to the head (it
/// lives in the local registry + artifacts only), so the guarded publication
/// cannot revalidate against it. The caller verifies the head still matches
/// the fingerprinted conflict's remote leg before publishing the resolved
/// state — this is never a path-only publication on a lost CAS.
#[derive(Debug)]
struct ConflictMissingFromHead {
    path: String,
}

impl std::fmt::Display for ConflictMissingFromHead {
    fn fmt(&self, formatter: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        write!(
            formatter,
            "conflict at '{}' no longer exists in the current head",
            self.path
        )
    }
}

impl std::error::Error for ConflictMissingFromHead {}

/// Guarded publication for one explicit manual choice over a fingerprinted
/// record: rebuilds the exact identity from the current head, binds the
/// already-uploaded resolved file state as the candidate, and performs one
/// revalidated CAS via [`SnapshotEngine::publish_resolution`].
///
/// On a lost CAS the plan is discarded and ALL validation restarts from the
/// NEW head: the identity/fingerprint are recomputed and must describe the
/// SAME conflict the manual choice was made against. If the conflict or
/// identity changed (or disappeared), publication fails closed with a typed
/// error and the registry record + artifacts are preserved for manual
/// action — a stale choice is never published against a changed conflict.
///
/// When the conflict is absent from the current head (client-side
/// registrations never publish the conflict to the head), the head is first
/// verified against the fingerprinted remote leg; only a matching head is
/// published — this is not a path-only fallback on any failure.
async fn publish_manual_resolution(
    ctx: &SyncCtx<'_>,
    path: &str,
    resolved_files: &HashMap<String, FileState>,
    additional_paths: &[String],
    resolver: &str,
) -> Result<()> {
    let engine = crate::snapshot::SnapshotEngine::new(ctx);
    let mut previous: Option<feanorfs_common::ConflictIdentity> = None;
    let mut last_error: Option<anyhow::Error> = None;
    for _ in 0..MANUAL_PUBLISH_MAX_REVALIDATIONS {
        let plan = match build_manual_publication_plan(
            ctx,
            path,
            resolved_files,
            additional_paths,
            resolver,
        )
        .await
        {
            Ok(plan) => plan,
            Err(error) if error.downcast_ref::<ConflictMissingFromHead>().is_some() => {
                // The conflict is absent from the current head. Client-side
                // registrations never publish the conflict to the head, so
                // this is the expected shape for a manual keep. Verify the
                // head still matches the fingerprinted conflict's remote
                // leg; only then publish the resolved state. Any other
                // failure (lost CAS, changed legs, identity mismatch, a
                // moved remote) fails closed with the conflict and registry
                // preserved.
                verify_fingerprinted_remote_unchanged(ctx, path).await?;
                return engine
                    .resolve_conflict(path, resolved_files, additional_paths, resolver)
                    .await
                    .map(|_| ());
            }
            Err(error) => return Err(error),
        };
        if let Some(previous) = &previous {
            // Revalidation from the new head: the conflict must still be the
            // exact conflict the manual choice was made against.
            if !same_conflict_identity(previous, &plan.identity) {
                return Err(crate::agent::continuous::conflict_failure(format!(
                    "conflict at '{path}' changed after the manual choice; \
                     refusing to publish — resolve the new conflict manually"
                )));
            }
        }
        previous = Some(plan.identity.clone());
        match engine.publish_resolution(plan).await {
            Ok(_) => return Ok(()),
            Err(error) if error.downcast_ref::<crate::snapshot::LostCas>().is_some() => {
                // Discard the plan and restart ALL validation from the new head.
                last_error = Some(error);
            }
            Err(error) => return Err(error),
        }
    }
    Err(last_error.unwrap_or_else(|| {
        crate::agent::continuous::retryable_volatility_failure(
            "workspace head changed too many times during guarded manual publication",
        )
    }))
}

/// Rebuilds one guarded-publication plan for a manual choice from the
/// CURRENT head: revalidates the conflict exists at `path`, recomputes its
/// full identity/fingerprint, and binds the already-uploaded resolved state
/// as the candidate.
async fn build_manual_publication_plan(
    ctx: &SyncCtx<'_>,
    path: &str,
    resolved_files: &HashMap<String, FileState>,
    additional_paths: &[String],
    resolver: &str,
) -> Result<crate::snapshot::ResolutionPublication> {
    let Some(head) = ctx.api.get_head(ctx.workspace_id()).await? else {
        return Err(crate::agent::continuous::conflict_failure(format!(
            "workspace head disappeared during manual guarded publication of '{path}'"
        )));
    };
    let engine = crate::snapshot::SnapshotEngine::new(ctx);
    let snapshot = engine.load_snapshot(&head).await?;
    let state = engine.objects.get_tree_state(&snapshot.root).await?;
    let Some(conflict) = state
        .conflicts
        .iter()
        .find(|candidate| candidate.path == path)
    else {
        return Err(anyhow::Error::new(ConflictMissingFromHead {
            path: path.to_string(),
        }));
    };
    let identity = crate::conflict_artifacts::conflict_identity_from_edit(
        ctx.workspace_id(),
        &head,
        &head,
        &snapshot.root,
        conflict,
        ConflictKind::EditEdit,
        &crate::conflict_artifacts::IdentityBinding::default(),
    );
    let fingerprint = feanorfs_common::compute_conflict_identity_fingerprint(&identity);

    let state_file = resolved_files.get(path).cloned();
    let candidate = match &state_file {
        Some(file) if !file.deleted => {
            let (bytes, _) = crate::workspace_read::WorkspaceReadRoot::open(ctx.base)?
                .read_regular_stable(path, feanorfs_common::RESOLUTION_MAX_CANDIDATE_BYTES)
                .await?;
            feanorfs_common::CandidateDescriptor {
                path: path.to_string(),
                hash: feanorfs_common::hash_bytes(&bytes),
                size: bytes.len() as u64,
                mode: file.mode,
                deleted: false,
            }
        }
        _ => feanorfs_common::CandidateDescriptor {
            path: path.to_string(),
            hash: String::new(),
            size: 0,
            mode: 0,
            deleted: true,
        },
    };
    let mut additional = Vec::new();
    for additional_path in additional_paths {
        if let Some(file) = resolved_files.get(additional_path) {
            additional.push((additional_path.clone(), file.clone()));
        }
    }
    Ok(crate::snapshot::ResolutionPublication {
        identity,
        fingerprint,
        candidate: Some(candidate),
        candidate_file: None,
        manual_state: state_file,
        additional,
        expected_head: head,
        author: resolver.to_string(),
    })
}

/// Whether two identities describe the SAME conflict, ignoring the
/// head-dependent snapshot/tree fields that legitimately move as the head
/// advances: same workspace, path, legs, derived kind, and automatic-binding
/// fields.
fn same_conflict_identity(
    left: &feanorfs_common::ConflictIdentity,
    right: &feanorfs_common::ConflictIdentity,
) -> bool {
    left.workspace_id == right.workspace_id
        && left.path == right.path
        && left.base == right.base
        && left.ours == right.ours
        && left.theirs == right.theirs
        && left.kind == right.kind
        && left.task_id == right.task_id
        && left.intent_message_ids == right.intent_message_ids
        && left.assignment_id == right.assignment_id
        && left.attempt == right.attempt
        && left.designated_owner == right.designated_owner
        && left.verification_policy == right.verification_policy
}

/// For a fingerprinted record whose conflict is absent from the current
/// head, verifies the head still matches the conflict's remote (theirs) leg
/// recorded in the identity sidecar — the conflict's premise is unchanged.
/// Fails closed (typed) when the workspace moved: the resolution is refused
/// and the registry record + artifacts stay for manual action.
async fn verify_fingerprinted_remote_unchanged(ctx: &SyncCtx<'_>, path: &str) -> Result<()> {
    let Some(record) = ctx.db.get_conflict_record(path).await? else {
        return Err(crate::agent::continuous::conflict_failure(format!(
            "no pending conflict for {path}"
        )));
    };
    let dir = PathBuf::from(&record.conflict_dir);
    let Some((identity, _)) = crate::conflict_artifacts::read_identity_sidecars_in_dir(&dir)
        .into_iter()
        .find(|(identity, _)| identity.path == path)
    else {
        return Err(crate::agent::continuous::conflict_failure(format!(
            "conflict at '{path}' no longer exists in the current head"
        )));
    };
    let Some(head) = ctx.api.get_head(ctx.workspace_id()).await? else {
        return Err(crate::agent::continuous::conflict_failure(format!(
            "workspace head disappeared during manual guarded publication of '{path}'"
        )));
    };
    let state = crate::snapshot::SnapshotEngine::new(ctx)
        .load_state(&head)
        .await?;
    let head_file = state.files.get(path);
    let remote_unchanged = if identity.theirs.deleted {
        head_file.is_none() || head_file.is_some_and(|file| file.deleted)
    } else {
        head_file.is_some_and(|file| {
            file.hash == identity.theirs.hash && file.mode == identity.theirs.mode
        })
    };
    if !remote_unchanged {
        return Err(crate::agent::continuous::conflict_failure(format!(
            "conflict at '{path}' no longer exists in the current head and the workspace no \
             longer matches the fingerprinted conflict; refusing to publish — re-sync and \
             resolve the new conflict manually"
        )));
    }
    Ok(())
}

pub async fn resolve_all_cloud_conflicts(ctx: &SyncCtx<'_>) -> Result<Vec<String>> {
    resolve_all_conflicts(ctx, ResolveKeep::Cloud).await
}

async fn resolve_all_conflicts(ctx: &SyncCtx<'_>, keep: ResolveKeep) -> Result<Vec<String>> {
    if !matches!(keep, ResolveKeep::Local | ResolveKeep::Cloud) {
        bail!("bulk conflict resolution supports only local or cloud choices");
    }
    let _sync_guard = crate::lock::SyncLock::acquire(ctx.base)?;
    let records = ctx.db.list_conflict_records().await?;
    if records.is_empty() {
        return Ok(Vec::new());
    }
    for record in &records {
        if !is_safe_rel_path(&record.path) {
            return Err(crate::agent::continuous::unsafe_path_failure(format!(
                "unsafe path: {}",
                record.path
            )));
        }
    }

    let head_state = current_head_state(ctx).await?;
    let mut selected_modes = HashMap::new();
    let mut cloud_actions = Vec::new();
    if keep == ResolveKeep::Cloud {
        for record in &records {
            let artifact = resolve_artifact(
                Path::new(&record.conflict_dir),
                &record.path,
                ArtifactRole::Cloud,
            );
            let content = fs::read(&artifact)
                .await
                .with_context(|| format!("cloud version unavailable for {}", record.path))?;
            if is_cloud_deleted_sentinel(&content) {
                cloud_actions.push((record.path.clone(), None, 0));
            } else if is_sentinel_content(&content) {
                bail!(
                    "cloud version unavailable for {}; re-run sync while online",
                    record.path
                );
            } else {
                let mode = cloud_mode(head_state.as_ref(), &record.path).unwrap_or(0);
                cloud_actions.push((record.path.clone(), Some(content), mode));
            }
        }
    }

    let before = crate::local::scan_local_directory(ctx.base, ctx.db, ctx.password()).await?;
    let read_root = crate::workspace_read::WorkspaceReadRoot::open(ctx.base)?;
    crate::snapshot::SnapshotEngine::new(ctx)
        .snapshot_local_view(&before, "you")
        .await?;

    if keep == ResolveKeep::Local {
        for record in &records {
            if let Some(state) = before.get(&record.path).filter(|state| !state.deleted) {
                let plain =
                    crate::sync_pass::read_upload_source(&read_root, &record.path, state).await?;
                upload_sealed(ctx, &record.path, &plain, state.mtime, state.mode).await?;
                selected_modes.insert(record.path.clone(), state.mode);
            } else {
                upload_tombstone_for(ctx, &record.path).await?;
            }
        }
    } else {
        for (path, content, mode) in cloud_actions {
            let destination = ctx.base.join(&path);
            match content {
                Some(content) => {
                    atomic_write_visible(ctx.base, &path, &content).await?;
                    apply_executable_mode(&destination, mode).await?;
                    selected_modes.insert(path.clone(), mode);
                }
                None => match fs::remove_file(&destination).await {
                    Ok(()) => {}
                    Err(error) if error.kind() == std::io::ErrorKind::NotFound => {}
                    Err(error) => return Err(error.into()),
                },
            }
        }
    }

    let mut resolved_files = if ctx.format_version() >= 3 {
        crate::local::scan_local_directory(ctx.base, ctx.db, ctx.password()).await?
    } else {
        load_server_view(ctx).await?
    };
    for (selected_path, mode) in selected_modes {
        if let Some(state) = resolved_files.get_mut(&selected_path) {
            state.mode = mode;
        }
    }
    let resolver = std::env::var("FEANORFS_AGENT").unwrap_or_else(|_| "human".into());
    let paths: Vec<String> = records.iter().map(|record| record.path.clone()).collect();
    crate::snapshot::SnapshotEngine::new(ctx)
        .resolve_conflicts(&paths, &resolved_files, &[], &resolver)
        .await?;
    ctx.db
        .resolve_conflict_paths_with_history(
            &paths,
            if keep == ResolveKeep::Local {
                crate::state::ResolutionMethod::Local
            } else {
                crate::state::ResolutionMethod::Cloud
            },
            &resolver,
        )
        .await?;

    let conflict_dirs: HashSet<PathBuf> = records
        .iter()
        .map(|record| PathBuf::from(&record.conflict_dir))
        .collect();
    for conflict_dir in conflict_dirs {
        if conflict_dir.is_dir() {
            if let Err(error) = fs::remove_dir_all(&conflict_dir).await {
                tracing::warn!(
                    "failed to clean conflict dir {}: {error}",
                    conflict_dir.display()
                );
            }
        }
    }
    Ok(paths)
}

async fn upload_sealed(
    ctx: &SyncCtx<'_>,
    path: &str,
    content: &[u8],
    mtime: i64,
    mode: u32,
) -> Result<()> {
    if crate::large_file::uses_chunk_transport(content.len() as u64) {
        if ctx.format_version() < 3 {
            return Err(crate::agent::continuous::unsupported_schema_failure(
                "large-file conflict resolution requires format v3; run `feanorfs migrate`",
            ));
        }
        let fingerprint = crate::large_file::fingerprint(ctx.base, ctx.password_str(), path)?;
        crate::large_file::upload(ctx, path, &fingerprint.encrypted_hash).await?;
        return Ok(());
    }
    let (hash, packed) = seal(content, ctx.password_str(), path)?;
    let file = FileState {
        path: path.to_string(),
        hash,
        size: content.len() as u64,
        mtime,
        deleted: false,
        mode,
    };
    if ctx.format_version() >= 3 {
        ctx.api
            .upload_object(ctx.workspace_id(), &file.hash, packed)
            .await
    } else {
        ctx.api.upload_file(ctx.workspace_id(), &file, packed).await
    }
}

async fn upload_tombstone_for(ctx: &SyncCtx<'_>, path: &str) -> Result<()> {
    let cached = ctx.db.get_cache_entries().await?;
    let hash = cached
        .get(path)
        .map(|c| c.encrypted_hash.clone())
        .unwrap_or_else(|| feanorfs_common::hash_bytes(b""));
    let mtime = feanorfs_common::now_unix_ms();
    if ctx.format_version() >= 3 {
        return Ok(());
    }
    ctx.api
        .upload_tombstone(ctx.workspace_id(), path, &hash, mtime)
        .await
}
