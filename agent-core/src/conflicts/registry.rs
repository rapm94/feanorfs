use super::resolve::remove_path_artifacts;
use crate::conflict_artifacts::{resolve_artifact, write_conflict_triple, ArtifactRole};
use crate::ctx::SyncCtx;
use crate::local::ClientDb;
use crate::paths::conflicts_dir;
use anyhow::{bail, Result};
use feanorfs_common::{
    conflict_candidate_paths, detect_concurrent_edits, is_safe_rel_path, ConcurrentEdit,
    ConflictKind, FileState, SyncRequest, SyncResponse,
};
use std::collections::{HashMap, HashSet};
use std::path::{Path, PathBuf};
use tokio::fs;

fn file_changed_since(base: Option<&FileState>, current: &FileState) -> bool {
    match base {
        None => true,
        Some(base) => {
            current.hash != base.hash
                || current.deleted != base.deleted
                || current.mode != base.mode
        }
    }
}

fn live_state(state: Option<&FileState>) -> Option<&FileState> {
    state.filter(|state| !state.deleted)
}

pub(super) fn same_content(left: Option<&FileState>, right: Option<&FileState>) -> bool {
    match (live_state(left), live_state(right)) {
        (Some(left), Some(right)) => left.hash == right.hash && left.mode == right.mode,
        (None, None) => true,
        _ => false,
    }
}

pub async fn load_server_view_with_head(
    ctx: &SyncCtx<'_>,
) -> Result<(Option<String>, HashMap<String, FileState>)> {
    if ctx.format_version() >= 3 {
        let head = ctx.api.get_head(ctx.workspace_id()).await?;
        let files = match head.as_deref() {
            Some(head) => {
                crate::snapshot::SnapshotEngine::new(ctx)
                    .load_files(head)
                    .await?
            }
            None => HashMap::new(),
        };
        return Ok((head, files));
    }
    let response = ctx
        .api
        .peek_sync(&SyncRequest {
            workspace_id: ctx.workspace_id().to_string(),
            files: Vec::new(),
        })
        .await?;
    Ok((
        None,
        response
            .download_required
            .into_iter()
            .map(|file| (file.path.clone(), file))
            .collect(),
    ))
}

/// Load the complete active server view without relying on LWW delta direction.
pub async fn load_server_view(ctx: &SyncCtx<'_>) -> Result<HashMap<String, FileState>> {
    Ok(load_server_view_with_head(ctx).await?.1)
}

pub async fn load_last_synced_snapshot(ctx: &SyncCtx<'_>) -> Result<HashMap<String, FileState>> {
    crate::snapshot::SnapshotEngine::new(ctx)
        .load_last_synced()
        .await
}

pub async fn pending_conflict_paths(db: &ClientDb) -> Result<HashSet<String>> {
    Ok(db
        .list_pending_conflict_paths()
        .await?
        .into_iter()
        .collect())
}

pub fn conflicts_pending(pending_paths: Option<&HashSet<String>>) -> bool {
    pending_paths.is_some_and(|p| !p.is_empty())
}

pub async fn detect_workspace_conflicts(
    ctx: &SyncCtx<'_>,
    last_synced: &HashMap<String, FileState>,
    local_files: &HashMap<String, FileState>,
    response: &SyncResponse,
    already_pending: &HashSet<String>,
) -> Result<Vec<(ConcurrentEdit, ConflictKind)>> {
    let server_files = load_server_view(ctx).await?;
    detect_workspace_conflicts_with_server_view(
        last_synced,
        local_files,
        response,
        already_pending,
        &server_files,
    )
}

fn detect_workspace_conflicts_with_server_view(
    last_synced: &HashMap<String, FileState>,
    local_files: &HashMap<String, FileState>,
    response: &SyncResponse,
    already_pending: &HashSet<String>,
    server_files: &HashMap<String, FileState>,
) -> Result<Vec<(ConcurrentEdit, ConflictKind)>> {
    let their_changed: HashMap<String, FileState> = server_files
        .iter()
        .filter(|(path, remote)| !same_content(Some(remote), last_synced.get(*path)))
        .map(|(path, remote)| (path.clone(), remote.clone()))
        .collect();
    let their_deleted: HashSet<String> = last_synced
        .iter()
        .filter(|(path, base)| !base.deleted && !server_files.contains_key(*path))
        .map(|(path, _)| path.clone())
        .collect();

    let candidates = conflict_candidate_paths(response, already_pending)
        .into_iter()
        .chain(their_changed.keys().cloned())
        .chain(their_deleted.iter().cloned());
    let mut edits = detect_concurrent_edits(
        last_synced,
        local_files,
        &their_changed,
        &their_deleted,
        candidates,
        already_pending,
    );
    edits.retain(|(c, _)| is_safe_rel_path(&c.path));
    Ok(edits)
}

pub async fn register_and_write_conflicts(
    ctx: &SyncCtx<'_>,
    items: &[(ConcurrentEdit, ConflictKind)],
    ours_base: Option<&Path>,
) -> Result<(PathBuf, HashSet<String>)> {
    let ts = feanorfs_common::now_unix_ms();
    let dir = conflicts_dir(ctx.base)?.join(ts.to_string());
    fs::create_dir_all(&dir).await?;

    let local_root = ours_base.unwrap_or(ctx.base);
    let ours_reader = crate::workspace_read::WorkspaceReadRoot::open(local_root)?;
    for (edit, kind) in items {
        let ours_label = ours_missing_label(kind);
        write_conflict_triple(&dir, edit, ctx, Some(&ours_reader), ours_label).await?;
    }

    let paths: Vec<String> = items.iter().map(|(c, _)| c.path.clone()).collect();
    fs::write(dir.join("manifest.json"), serde_json::to_string(&paths)?).await?;

    let mut out = HashSet::new();
    let head = if ctx.format_version() >= 3 {
        ctx.api.get_head(ctx.workspace_id()).await?
    } else {
        None
    };
    let tree_root = match head.as_deref() {
        Some(head) => crate::snapshot::SnapshotEngine::new(ctx)
            .load_snapshot(head)
            .await
            .ok()
            .map(|snapshot| snapshot.root),
        None => None,
    };
    for (c, kind) in items {
        let dir_string = dir.to_string_lossy().to_string();
        match (&head, &tree_root) {
            (Some(head), Some(tree_root)) => {
                let identity = crate::conflict_artifacts::conflict_identity_from_edit(
                    ctx.workspace_id(),
                    head,
                    head,
                    tree_root,
                    c,
                    *kind,
                    &crate::conflict_artifacts::IdentityBinding::default(),
                );
                let fingerprint = feanorfs_common::compute_conflict_identity_fingerprint(&identity);
                ctx.db
                    .upsert_conflict_fingerprinted(
                        &c.path,
                        kind,
                        &dir_string,
                        ts,
                        &identity,
                        &fingerprint,
                    )
                    .await?;
            }
            _ => {
                ctx.db
                    .upsert_conflict(
                        &c.path,
                        kind,
                        &dir_string,
                        ts,
                        crate::state::ConflictRecordStatus::Pending,
                    )
                    .await?;
            }
        }
        out.insert(c.path.clone());
    }

    Ok((dir, out))
}

pub(super) fn ours_missing_label(kind: &ConflictKind) -> &'static str {
    match kind {
        ConflictKind::EditDelete => "deleted-locally",
        ConflictKind::DeleteEdit => "deleted-locally",
        ConflictKind::EditEdit => "no-local-snapshot",
    }
}

/// Forget a conflict for a path that transport policy now excludes. Local
/// working bytes are deliberately untouched.
pub async fn discard_excluded_conflict(db: &ClientDb, path: &str) -> Result<()> {
    let Some(record) = db.get_conflict_record(path).await? else {
        return Ok(());
    };
    let conflict_dir = PathBuf::from(&record.conflict_dir);
    remove_path_artifacts(&conflict_dir, path).await?;
    db.resolve_conflict_path(path).await?;
    if db.count_pending_in_dir(&record.conflict_dir).await? == 0 && conflict_dir.is_dir() {
        if let Err(error) = fs::remove_dir_all(&conflict_dir).await {
            tracing::warn!(
                "Could not remove resolved conflict directory {}: {error}",
                conflict_dir.display()
            );
        }
    }
    Ok(())
}

pub async fn seed_last_synced_from_server(
    ctx: &SyncCtx<'_>,
    local_files: &HashMap<String, FileState>,
) -> Result<u32> {
    let mut synced = load_last_synced_snapshot(ctx).await?;
    let before = synced.len();
    let server_files = load_server_view(ctx).await?;
    for (path, local) in local_files {
        if !is_safe_rel_path(path) {
            continue;
        }
        if let Some(remote) = server_files.get(path) {
            if same_content(Some(local), Some(remote)) {
                synced.insert(path.clone(), remote.clone());
            }
        }
    }
    crate::snapshot::SnapshotEngine::new(ctx)
        .record_last_synced(&synced, "seed")
        .await?;
    Ok(u32::try_from(synced.len().saturating_sub(before)).unwrap_or(u32::MAX))
}

pub fn filter_blocked_paths(response: &mut SyncResponse, blocked: &HashSet<String>) {
    response.upload_required.retain(|p| !blocked.contains(p));
    response
        .download_required
        .retain(|f| !blocked.contains(&f.path));
    response.delete_local.retain(|p| !blocked.contains(p));
}

/// Paths where a lazy placeholder was written to locally (DX-10).
pub async fn detect_placeholder_corruptions(
    base_path: &Path,
    db: &ClientDb,
) -> Result<Vec<String>> {
    let cached = db.get_cache_entries().await?;
    let read_root = crate::workspace_read::WorkspaceReadRoot::open(base_path)?;
    let mut out = Vec::new();
    for (path, entry) in &cached {
        if entry.hydrated || entry.deleted_at.is_some() {
            continue;
        }
        let Ok(file) = read_root.open_regular(path) else {
            continue;
        };
        let metadata = file.metadata()?;
        let observed_mtime = metadata
            .modified()
            .ok()
            .and_then(|time| time.duration_since(std::time::UNIX_EPOCH).ok())
            .and_then(|duration| i64::try_from(duration.as_millis()).ok())
            .unwrap_or(0);
        #[cfg(unix)]
        let observed_mode = {
            use std::os::unix::fs::PermissionsExt as _;
            if metadata.permissions().mode() & 0o111 != 0 {
                feanorfs_common::EXECUTABLE_MODE
            } else {
                0
            }
        };
        #[cfg(not(unix))]
        let observed_mode = entry.mode;
        if metadata.len() > 0
            || observed_mtime != entry.mtime
            || observed_mode != entry.mode
            || !metadata.permissions().readonly()
        {
            out.push(path.clone());
        }
    }
    Ok(out)
}

pub async fn register_placeholder_corruption(base: &Path, db: &ClientDb, path: &str) -> Result<()> {
    if db.get_conflict_record(path).await?.is_some() {
        return Ok(());
    }
    if !is_safe_rel_path(path) {
        return Err(crate::agent::continuous::unsafe_path_failure(format!(
            "unsafe placeholder path: {path}"
        )));
    }
    let (stray, _) = crate::workspace_read::WorkspaceReadRoot::open(base)?
        .read_regular_stable(path, u64::MAX - 1)
        .await?;
    let ts = feanorfs_common::now_unix_ms();
    let dir = conflicts_dir(base)?.join(format!("placeholder_{ts}"));
    fs::create_dir_all(&dir).await?;
    let local_dest = resolve_artifact(&dir, path, ArtifactRole::Local);
    if let Some(parent) = local_dest.parent() {
        fs::create_dir_all(parent).await?;
    }
    fs::write(&local_dest, &stray).await?;
    let cloud_dest = resolve_artifact(&dir, path, ArtifactRole::Cloud);
    fs::write(
        &cloud_dest,
        format!(
            "{}hydrate-to-compare>\n",
            crate::conflict_artifacts::SENTINEL_PREFIX
        ),
    )
    .await?;
    let original_dest = resolve_artifact(&dir, path, ArtifactRole::Original);
    fs::write(
        &original_dest,
        format!(
            "{}placeholder>\n",
            crate::conflict_artifacts::SENTINEL_PREFIX
        ),
    )
    .await?;
    db.upsert_conflict(
        path,
        &ConflictKind::EditEdit,
        &dir.to_string_lossy(),
        ts,
        crate::state::ConflictRecordStatus::Pending,
    )
    .await?;
    Ok(())
}

fn paths_case_collide(a: &str, b: &str) -> bool {
    a != b && a.eq_ignore_ascii_case(b)
}

const WINDOWS_RESERVED_STEMS: [&str; 22] = [
    "CON", "PRN", "AUX", "NUL", "COM1", "COM2", "COM3", "COM4", "COM5", "COM6", "COM7", "COM8",
    "COM9", "LPT1", "LPT2", "LPT3", "LPT4", "LPT5", "LPT6", "LPT7", "LPT8", "LPT9",
];

const COPY_SUFFIX_ROOM: usize = 32;

/// Sanitizes one portable path for use as a conflict-copy base name:
/// replaces control/path/reserved characters, truncates components to the
/// portable component bound, and prefixes reserved stems so the name stays
/// portable on every supported platform.
#[must_use]
fn sanitize_copy_path(path: &str) -> String {
    let mut out = String::with_capacity(path.len());
    let mut component = String::new();
    let flush = |component: &mut String, out: &mut String| {
        if component.is_empty() {
            return;
        }
        let mut component = std::mem::take(component);
        while component.chars().count() > feanorfs_common::MAX_PORTABLE_COMPONENT_BYTES {
            component.pop();
        }
        let stem = component
            .split('.')
            .next()
            .unwrap_or_default()
            .to_ascii_uppercase();
        if WINDOWS_RESERVED_STEMS.contains(&stem.as_str()) {
            out.push('_');
        }
        out.push_str(&component);
    };
    for character in path.chars() {
        if character.is_control() || "/\\:|*?\"<>".contains(character) {
            flush(&mut component, &mut out);
            out.push('_');
        } else {
            component.push(character);
        }
    }
    flush(&mut component, &mut out);
    if out.is_empty() {
        out.push('_');
    }
    // Keep the final result within the portable path bound minus the suffix
    // room, char-safely.
    while out.chars().count() > feanorfs_common::MAX_PORTABLE_PATH_BYTES - COPY_SUFFIX_ROOM {
        out.pop();
    }
    out
}

/// Canonical collision key: Unicode NFC normalization followed by full
/// Unicode lowercase (the portable case-fold surface). Normalizing BOTH the
/// occupied set and the candidate this way refuses case-folded and
/// NFC-normalized collisions on every supported platform, including
/// case-insensitive filesystems.
fn normalize_copy_name(name: &str) -> String {
    use unicode_normalization::UnicodeNormalization;
    name.nfc().collect::<String>().to_lowercase()
}

/// Canonical portable conflict-copy allocator.
///
/// Deterministically chooses `{sanitized} (conflicted copy 1)`, then 2, 3,
/// ... — the first name that is portable (component/path limits, reserved
/// names), unique case-insensitively AND under Unicode NFC normalization
/// against `occupied` and the live filesystem, and never overwrites an
/// existing conflict copy. The final file write by the caller is create-new
/// (O_EXCL, no-follow), so a name claimed between allocation and write fails
/// closed instead of replacing another conflict's copy.
///
/// # Errors
/// Returns an error when no bounded name is available.
pub fn allocate_conflict_copy_name(
    base: &Path,
    path: &str,
    occupied: &HashSet<String>,
) -> Result<String> {
    let sanitized = sanitize_copy_path(path);
    let stem = format!("{sanitized} (conflicted copy");
    let occupied_normalized: HashSet<String> = occupied
        .iter()
        .map(|existing| normalize_copy_name(existing))
        .collect();
    for number in 1..=10_000u32 {
        let candidate = format!("{stem} {number})");
        if !is_safe_rel_path(&candidate)
            || candidate.len() > feanorfs_common::MAX_PORTABLE_PATH_BYTES
        {
            continue;
        }
        if occupied_normalized.contains(&normalize_copy_name(&candidate)) {
            continue;
        }
        if base.join(&candidate).exists() {
            continue;
        }
        return Ok(candidate);
    }
    bail!(
        "no portable conflict-copy name is available for {path}; \
         too many existing conflicted copies"
    )
}

/// Detect case-only path collisions during pull (DX-15).
pub fn case_conflict_paths(
    download_paths: &[FileState],
    local_paths: &HashMap<String, FileState>,
) -> Vec<String> {
    let mut out = Vec::new();
    for remote in download_paths {
        for local_path in local_paths.keys() {
            if paths_case_collide(&remote.path, local_path) {
                out.push(remote.path.clone());
                break;
            }
        }
    }
    out
}

/// Warn when server metadata regressed vs last agreed state (DX-23).
pub fn detect_server_rollback(
    last_synced: &HashMap<String, FileState>,
    server_files: &[FileState],
) -> Option<String> {
    if last_synced.is_empty() {
        return None;
    }
    let server_map: HashMap<_, _> = server_files.iter().map(|f| (f.path.clone(), f)).collect();
    let mut regressed = 0u32;
    for (path, agreed) in last_synced {
        if agreed.deleted {
            continue;
        }
        if let Some(remote) = server_map.get(path) {
            if remote.mtime < agreed.mtime && remote.hash != agreed.hash {
                regressed += 1;
            }
        }
    }
    if regressed > 0 {
        Some(format!(
            "Server looks older than this machine on {regressed} path(s); \
             run `feanorfs sync --up` to restore it instead of mass-downloading stale files."
        ))
    } else {
        None
    }
}

/// After upload, detect silent create/create collisions (DX-22).
pub async fn detect_post_upload_collisions(
    ctx: &SyncCtx<'_>,
    local_files: &HashMap<String, FileState>,
    uploaded_paths: &[String],
) -> Result<Vec<(ConcurrentEdit, ConflictKind)>> {
    if uploaded_paths.is_empty() {
        return Ok(Vec::new());
    }
    let last = load_last_synced_snapshot(ctx).await?;
    let server_map = load_server_view(ctx).await?;
    let mut out = Vec::new();
    for path in uploaded_paths {
        let Some(local) = local_files.get(path) else {
            continue;
        };
        if let Some(remote) = server_map.get(path) {
            if remote.hash != local.hash {
                let base = last.get(path).cloned();
                out.push((
                    ConcurrentEdit::new(
                        path.clone(),
                        base,
                        Some(local.clone()),
                        Some(remote.clone()),
                    ),
                    ConflictKind::EditEdit,
                ));
            }
        }
    }
    Ok(out)
}

/// Peek server delta, detect workspace conflicts, optionally register them, and
/// return the filtered response plus blocked paths.
pub async fn negotiate_sync_with_conflict_gate(
    ctx: &SyncCtx<'_>,
    local_files: &HashMap<String, FileState>,
    register: bool,
) -> Result<(SyncResponse, HashSet<String>, Option<String>)> {
    let pending = pending_conflict_paths(ctx.db).await?;
    let (server_head, server_files) = load_server_view_with_head(ctx).await?;
    let reconciled =
        crate::tree_reconcile::reconcile(ctx, local_files, &server_files, server_head.as_deref())
            .await?;
    let last = reconciled.base;
    let mut response = reconciled.response;
    let detected = detect_workspace_conflicts_with_server_view(
        &last,
        local_files,
        &response,
        &pending,
        &server_files,
    )?;

    let mut all_detected = detected;
    for remote_path in case_conflict_paths(&response.download_required, local_files) {
        if pending.contains(&remote_path) {
            continue;
        }
        let Some(remote) = response
            .download_required
            .iter()
            .find(|f| f.path == remote_path)
            .cloned()
        else {
            continue;
        };
        let local_key = local_files
            .keys()
            .find(|p| paths_case_collide(p, &remote_path))
            .cloned();
        if let Some(local_key) = local_key {
            if let Some(local) = local_files.get(&local_key) {
                let base = last.get(&remote_path).cloned();
                all_detected.push((
                    ConcurrentEdit::new(
                        remote_path.clone(),
                        base,
                        Some(local.clone()),
                        Some(remote),
                    ),
                    ConflictKind::EditEdit,
                ));
            }
        }
    }

    let mut seen_paths: HashSet<String> =
        all_detected.iter().map(|(c, _)| c.path.clone()).collect();
    for remote in &response.download_required {
        if pending.contains(&remote.path) || !seen_paths.insert(remote.path.clone()) {
            continue;
        }
        let Some(local) = local_files.get(&remote.path) else {
            continue;
        };
        if same_content(Some(local), Some(remote)) {
            continue;
        }
        let we_changed = file_changed_since(last.get(&remote.path), local);
        let they_changed = file_changed_since(last.get(&remote.path), remote);
        if !(we_changed && they_changed) {
            continue;
        }
        let base = last
            .get(&remote.path)
            .cloned()
            .or_else(|| Some(local.clone()));
        all_detected.push((
            ConcurrentEdit::new(
                remote.path.clone(),
                base,
                Some(local.clone()),
                Some(remote.clone()),
            ),
            ConflictKind::EditEdit,
        ));
    }

    let needs_upload_collision_scan = response
        .upload_required
        .iter()
        .any(|path| local_files.contains_key(path) && !last.contains_key(path));
    if needs_upload_collision_scan {
        for path in &response.upload_required {
            if pending.contains(path) || !seen_paths.insert(path.clone()) {
                continue;
            }
            let Some(local) = local_files.get(path) else {
                continue;
            };
            let Some(remote) = server_files.get(path) else {
                continue;
            };
            if same_content(Some(local), Some(remote)) {
                continue;
            }
            let we_changed = file_changed_since(last.get(path), local);
            let they_changed = file_changed_since(last.get(path), remote);
            if !(we_changed && they_changed) {
                continue;
            }
            let base = last.get(path).cloned().or_else(|| Some(local.clone()));
            all_detected.push((
                ConcurrentEdit::new(
                    path.clone(),
                    base,
                    Some(local.clone()),
                    Some(remote.clone()),
                ),
                ConflictKind::EditEdit,
            ));
        }
    }

    let mut blocked = pending;

    if register {
        for path in detect_placeholder_corruptions(ctx.base, ctx.db).await? {
            register_placeholder_corruption(ctx.base, ctx.db, &path).await?;
            blocked.insert(path);
        }
    }

    if register && !all_detected.is_empty() {
        tracing::warn!(
            "{} concurrent workspace edit conflict(s); saved base/local/cloud versions in global FeanorFS state",
            all_detected.len()
        );
        for (c, _) in &all_detected {
            tracing::warn!("  conflict: {}", c.path);
        }
        let (_conflict_dir, new_paths) =
            register_and_write_conflicts(ctx, &all_detected, None).await?;
        blocked.extend(new_paths);
    } else {
        for (c, _) in &all_detected {
            blocked.insert(c.path.clone());
        }
    }

    filter_blocked_paths(&mut response, &blocked);
    Ok((response, blocked, server_head))
}
