//! Validation of the remote plan against the local projection.

use crate::ctx::SyncCtx;
use anyhow::{Context, Result};
use feanorfs_common::{FileState, SyncResponse};
use std::collections::{HashMap, HashSet};
use std::path::Path;
use tokio::fs;

use super::SyncMode;

pub(crate) fn validate_cross_direction_structure(response: &SyncResponse) -> Result<()> {
    let remote_changes = response
        .download_required
        .iter()
        .map(|file| file.path.clone())
        .chain(response.delete_local.iter().cloned())
        .collect::<std::collections::BTreeSet<_>>();
    for local_path in &response.upload_required {
        if let Some(remote_path) = related_path(&remote_changes, local_path) {
            return Err(crate::agent::continuous::conflict_failure(format!(
                "concurrent file/directory conflict between local {local_path} and cloud {remote_path}; reconcile the hierarchy explicitly before syncing"
            )));
        }
    }
    Ok(())
}

fn related_path<'a>(paths: &'a std::collections::BTreeSet<String>, path: &str) -> Option<&'a str> {
    if let Some(exact) = paths.get(path) {
        return Some(exact);
    }
    for (index, _) in path.match_indices('/') {
        if let Some(ancestor) = paths.get(&path[..index]) {
            return Some(ancestor);
        }
    }
    let descendant_prefix = format!("{path}/");
    paths
        .range(descendant_prefix.clone()..)
        .next()
        .filter(|candidate| candidate.starts_with(&descendant_prefix))
        .map(String::as_str)
}

pub(crate) async fn validate_final_candidate(
    ctx: &SyncCtx<'_>,
    mode: SyncMode,
    local_files: &HashMap<String, FileState>,
    response: &SyncResponse,
    blocked: &HashSet<String>,
    negotiated_head: Option<&str>,
    dirty_paths: Option<&[String]>,
) -> Result<Option<crate::prepared_tree::PreparedTreeBundle>> {
    let mut projected = local_files.clone();
    if mode != SyncMode::Push {
        for path in &response.delete_local {
            projected.remove(path);
        }
        for file in &response.download_required {
            projected.insert(file.path.clone(), file.clone());
        }
    }
    projected.retain(|_, state| !state.deleted);
    if ctx.format_version() < 3 || mode == SyncMode::Pull {
        feanorfs_common::flat_to_tree(&projected)
            .context("sync result contains a file/directory path collision")?;
        return Ok(None);
    }
    let Some(head) = negotiated_head else {
        feanorfs_common::flat_to_tree(&projected)
            .context("sync result contains a file/directory path collision")?;
        return Ok(None);
    };
    let snapshots = crate::snapshot::SnapshotEngine::new(ctx);
    let snapshot = snapshots.load_snapshot(head).await?;
    let state = snapshots.load_state(head).await?;
    for path in blocked {
        match state.files.get(path) {
            Some(file) => {
                projected.insert(path.clone(), file.clone());
            }
            None => {
                projected.remove(path);
            }
        }
    }
    // A watcher burst names the touched paths. When no conflict override is
    // involved and the head tree carries no conflicts of its own, rebuild just
    // the changed ancestor chain instead of every tree.
    if dirty_paths.is_some_and(|paths| !paths.is_empty())
        && blocked.is_empty()
        && state.conflicts.is_empty()
    {
        let changed = changed_paths(&state.files, &projected);
        if changed.is_empty() {
            return Ok(Some(crate::prepared_tree::PreparedTreeBundle {
                root: snapshot.root,
                trees: HashMap::new(),
                ciphertexts: HashMap::new(),
            }));
        }
        let objects = crate::objects::ObjectStore::new(ctx);
        if let Some(prepared) = objects
            .splice_dirty_paths(&snapshot.root, &changed, &projected)
            .await?
        {
            return Ok(Some(prepared));
        }
    }
    let bundle = feanorfs_common::flat_to_tree_with_conflicts(&projected, &state.conflicts)
        .context("pending conflicts would create a file/directory path collision")
        .map_err(crate::agent::continuous::conflict_failure)?;
    Ok(Some(crate::prepared_tree::PreparedTreeBundle::new(
        &bundle,
        ctx.password_str(),
    )?))
}

/// Paths whose content, size, or executable intent differs between two live
/// file views.
fn changed_paths(
    base: &HashMap<String, FileState>,
    target: &HashMap<String, FileState>,
) -> Vec<String> {
    let mut changed = Vec::new();
    for (path, file) in target {
        match base.get(path) {
            Some(current)
                if current.hash == file.hash
                    && current.size == file.size
                    && current.mode == file.mode => {}
            _ => changed.push(path.clone()),
        }
    }
    for path in base.keys() {
        if !target.contains_key(path) {
            changed.push(path.clone());
        }
    }
    changed.sort_unstable();
    changed.dedup();
    changed
}

pub(crate) async fn preflight_download_projection(
    base: &Path,
    local_files: &HashMap<String, FileState>,
    response: &SyncResponse,
) -> Result<()> {
    validate_local_projection(local_files, response)?;
    let delete_paths: HashSet<&str> = response.delete_local.iter().map(String::as_str).collect();
    for replica_file in &response.download_required {
        ensure_destination_replaceable(
            base,
            &replica_file.path,
            &delete_paths,
            local_files.contains_key(&replica_file.path),
        )
        .await?;
    }
    Ok(())
}

fn validate_local_projection(
    local_files: &HashMap<String, FileState>,
    response: &SyncResponse,
) -> Result<()> {
    let mut projected = local_files.clone();
    for path in &response.delete_local {
        projected.remove(path);
    }
    for file in &response.download_required {
        projected.insert(file.path.clone(), file.clone());
    }
    feanorfs_common::flat_to_tree(&projected)
        .context("remote update would create a file/directory path collision")?;
    Ok(())
}

async fn ensure_destination_replaceable(
    base: &Path,
    path: &str,
    delete_paths: &HashSet<&str>,
    destination_was_tracked: bool,
) -> Result<()> {
    let destination = base.join(path);
    let mut prefix = String::new();
    let components: Vec<&str> = path.split('/').collect();
    for component in components.iter().take(components.len().saturating_sub(1)) {
        if !prefix.is_empty() {
            prefix.push('/');
        }
        prefix.push_str(component);
        match fs::symlink_metadata(base.join(&prefix)).await {
            Ok(metadata) => {
                if (!metadata.is_dir() || metadata.file_type().is_symlink())
                    && !delete_paths.contains(prefix.as_str())
                {
                    anyhow::bail!(
                        "cannot materialize {path}: ancestor {prefix} is a local file not scheduled for replacement"
                    );
                }
            }
            Err(error)
                if matches!(
                    error.kind(),
                    std::io::ErrorKind::NotFound | std::io::ErrorKind::NotADirectory
                ) => {}
            Err(error) => return Err(error.into()),
        }
    }
    let metadata = match fs::symlink_metadata(&destination).await {
        Ok(metadata) => metadata,
        Err(error)
            if matches!(
                error.kind(),
                std::io::ErrorKind::NotFound | std::io::ErrorKind::NotADirectory
            ) =>
        {
            return Ok(());
        }
        Err(error) => return Err(error.into()),
    };
    if metadata.file_type().is_symlink() {
        anyhow::bail!("refusing to replace symlink at {path}");
    }
    if !metadata.is_dir() {
        if !destination_was_tracked {
            anyhow::bail!("refusing to replace untracked local file at {path}");
        }
        return Ok(());
    }
    let mut pending = vec![destination];
    while let Some(directory) = pending.pop() {
        let mut entries = fs::read_dir(&directory).await?;
        while let Some(entry) = entries.next_entry().await? {
            let metadata = fs::symlink_metadata(entry.path()).await?;
            if metadata.is_dir() && !metadata.file_type().is_symlink() {
                pending.push(entry.path());
                continue;
            }
            let relative = entry
                .path()
                .strip_prefix(base)
                .context("replacement entry escaped workspace")?
                .to_str()
                .context("replacement entry is not valid UTF-8")?
                .replace(std::path::MAIN_SEPARATOR, "/");
            if !delete_paths.contains(relative.as_str()) {
                anyhow::bail!(
                    "cannot replace directory {path}: untracked entry {relative} would be lost"
                );
            }
        }
    }
    Ok(())
}
