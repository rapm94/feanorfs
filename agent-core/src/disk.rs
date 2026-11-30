//! Local disk accounting and ciphertext de-duplication.
//!
//! Read-only visibility plus one safe reclaim step: identical BLAKE3-addressed
//! blobs stored in the workspace object cache and either local hub blob store
//! become one inode.

use anyhow::{Context, Result};
use feanorfs_common::is_valid_hash;
use serde::{Deserialize, Serialize};
use std::collections::HashSet;
use std::path::{Path, PathBuf};
use std::sync::atomic::{AtomicU64, Ordering};

/// Bytes held by the working tree, agent worktrees, local object cache, and the
/// embedded and managed private hub blob stores when present.
#[derive(Debug, Clone, Default, PartialEq, Eq, Serialize, Deserialize)]
pub struct WorkspaceDiskUsage {
    pub working_tree_bytes: u64,
    pub agent_worktrees_bytes: u64,
    pub object_cache_bytes: u64,
    pub local_hub_blobs_bytes: u64,
    pub total_bytes: u64,
}

/// Result of linking duplicated ciphertext blobs to one inode.
#[derive(Debug, Clone, Default, PartialEq, Eq, Serialize, Deserialize)]
pub struct DeduplicateResult {
    pub files_linked: u64,
    pub bytes_saved: u64,
}

const MAX_MEASURED_ENTRIES: usize = 1_000_000;
const MAX_MEASURE_DEPTH: usize = 64;

/// Blob stores that may hold this workspace's ciphertext: the embedded local
/// hub inside the workspace state and the managed private hub under the
/// global state root. Identical canonical paths are counted once.
fn hub_blob_stores(state: &Path) -> Vec<PathBuf> {
    let mut stores = vec![state.join("hub-data/blobs")];
    if let Ok(root) = crate::workspace_layout::global_state_root() {
        stores.push(root.join("hub-data/blobs"));
    }
    let mut seen = HashSet::new();
    stores.retain(|path| {
        let key = std::fs::canonicalize(path).unwrap_or_else(|_| path.clone());
        seen.insert(key)
    });
    stores
}

pub fn measure_disk_usage(base: &Path) -> Result<WorkspaceDiskUsage> {
    let state = crate::workspace_layout::ensure_workspace_state(base)?;
    let working_tree_bytes = measure_tree(base);
    let mut agent_worktrees_bytes = 0_u64;
    let agents = state.join("agents");
    if let Ok(entries) = std::fs::read_dir(&agents) {
        for entry in entries.flatten() {
            agent_worktrees_bytes =
                agent_worktrees_bytes.saturating_add(measure_tree(&entry.path().join("worktree")));
        }
    }
    let object_cache_bytes = measure_tree(&state.join("objects"));
    let local_hub_blobs_bytes = hub_blob_stores(&state)
        .iter()
        .map(|store| measure_tree(store))
        .fold(0_u64, u64::saturating_add);
    let total_bytes = working_tree_bytes
        .saturating_add(agent_worktrees_bytes)
        .saturating_add(object_cache_bytes)
        .saturating_add(local_hub_blobs_bytes);
    Ok(WorkspaceDiskUsage {
        working_tree_bytes,
        agent_worktrees_bytes,
        object_cache_bytes,
        local_hub_blobs_bytes,
        total_bytes,
    })
}

/// Hardlinks the workspace object cache to the first matching local hub blob
/// store, making the hub blob the canonical inode. Only the client's
/// recomputable `objects/<hash>` file is replaced; hub blobs are never mutated.
/// Skips missing stores, symlinks, different lengths, and cross-device links;
/// never changes file contents.
pub fn deduplicate_local_blobs(base: &Path) -> Result<DeduplicateResult> {
    let state = crate::workspace_layout::ensure_workspace_state(base)?;
    let objects = state.join("objects");
    if !objects.is_dir() {
        return Ok(DeduplicateResult::default());
    }
    let stores = hub_blob_stores(&state);
    let mut result = DeduplicateResult::default();
    let entries = std::fs::read_dir(&objects)
        .with_context(|| format!("read object cache {}", objects.display()))?;
    for entry in entries.flatten() {
        let path = entry.path();
        let Some(hash) = path
            .file_name()
            .and_then(|name| name.to_str())
            .filter(|hash| is_valid_hash(hash))
        else {
            continue;
        };
        for blobs in &stores {
            let blob = blobs.join(hash);
            let (Ok(object_meta), Ok(blob_meta)) = (
                std::fs::symlink_metadata(&path),
                std::fs::symlink_metadata(&blob),
            ) else {
                continue;
            };
            if !object_meta.is_file()
                || !blob_meta.is_file()
                || object_meta.len() != blob_meta.len()
            {
                continue;
            }
            if same_inode(&object_meta, &blob_meta) {
                break;
            }
            if link_over(&blob, &path).is_ok() {
                result.files_linked += 1;
                result.bytes_saved = result.bytes_saved.saturating_add(blob_meta.len());
                break;
            }
        }
    }
    Ok(result)
}

#[cfg(unix)]
fn same_inode(left: &std::fs::Metadata, right: &std::fs::Metadata) -> bool {
    use std::os::unix::fs::MetadataExt as _;

    left.dev() == right.dev() && left.ino() == right.ino()
}

#[cfg(not(unix))]
fn same_inode(_left: &std::fs::Metadata, _right: &std::fs::Metadata) -> bool {
    false
}

/// Atomically replaces `target` with a hardlink to `source` by linking to a
/// temporary name first, so a failed link never loses the target. The process
/// id plus a per-process sequence keeps concurrent threads and processes from
/// sharing a temporary name.
fn link_over(source: &Path, target: &Path) -> std::io::Result<()> {
    static LINK_SEQUENCE: AtomicU64 = AtomicU64::new(0);
    let sequence = LINK_SEQUENCE.fetch_add(1, Ordering::Relaxed);
    let temporary = target.with_extension(format!("dedupe-{}-{sequence}", std::process::id()));
    let _ = std::fs::remove_file(&temporary);
    std::fs::hard_link(source, &temporary)?;
    if let Err(error) = std::fs::rename(&temporary, target) {
        let _ = std::fs::remove_file(&temporary);
        return Err(error);
    }
    Ok(())
}

fn measure_tree(root: &Path) -> u64 {
    let mut total = 0_u64;
    let mut seen = 0_usize;
    let mut stack = vec![(root.to_path_buf(), 0_usize)];
    while let Some((directory, depth)) = stack.pop() {
        if depth > MAX_MEASURE_DEPTH {
            continue;
        }
        let Ok(entries) = std::fs::read_dir(&directory) else {
            continue;
        };
        for entry in entries.flatten() {
            seen += 1;
            if seen > MAX_MEASURED_ENTRIES {
                return total;
            }
            let path = entry.path();
            let Ok(metadata) = std::fs::symlink_metadata(&path) else {
                continue;
            };
            if metadata.is_dir() {
                stack.push((path, depth + 1));
            } else if metadata.is_file() {
                total = total.saturating_add(metadata.len());
            }
        }
    }
    total
}

#[cfg(test)]
mod tests {
    use super::*;

    /// The managed hub store lives in one process-wide `FEANORFS_HOME`, so
    /// tests that write or measure it must not overlap.
    static GLOBAL_HUB_TEST_LOCK: std::sync::Mutex<()> = std::sync::Mutex::new(());

    fn global_hub_guard() -> std::sync::MutexGuard<'static, ()> {
        GLOBAL_HUB_TEST_LOCK
            .lock()
            .unwrap_or_else(std::sync::PoisonError::into_inner)
    }

    fn configured_base() -> tempfile::TempDir {
        let base = tempfile::tempdir().unwrap();
        crate::local::save_config(
            base.path(),
            &crate::local::Config {
                server_url: "http://127.0.0.1:1".into(),
                workspace_id: "disk-test".into(),
                encryption_password: Some("e".repeat(64)),
                server_password: None,
                tls_ca_pem: None,
                format_version: 3,
                hub_local: true,
                relay: None,
                mesh: None,
            },
        )
        .unwrap();
        base
    }

    #[test]
    fn usage_covers_every_workspace_store() {
        let _guard = global_hub_guard();
        let base = configured_base();
        std::fs::write(base.path().join("working.txt"), [b'w'; 10]).unwrap();
        let state = crate::workspace_layout::ensure_workspace_state(base.path()).unwrap();
        let object = feanorfs_common::hash_bytes(b"object");
        std::fs::create_dir_all(state.join("objects")).unwrap();
        std::fs::write(state.join("objects").join(&object), [b'o'; 20]).unwrap();
        std::fs::create_dir_all(state.join("agents/a/worktree")).unwrap();
        std::fs::write(state.join("agents/a/worktree/file"), [b'a'; 30]).unwrap();
        std::fs::create_dir_all(state.join("hub-data/blobs")).unwrap();
        std::fs::write(state.join("hub-data/blobs").join(&object), [b'h'; 40]).unwrap();

        let usage = measure_disk_usage(base.path()).unwrap();

        assert_eq!(usage.working_tree_bytes, 10);
        assert_eq!(usage.agent_worktrees_bytes, 30);
        assert_eq!(usage.object_cache_bytes, 20);
        assert_eq!(usage.local_hub_blobs_bytes, 40);
        assert_eq!(usage.total_bytes, 100);
    }

    #[test]
    fn usage_and_deduplication_cover_the_global_managed_hub_store() {
        let _guard = global_hub_guard();
        let base = configured_base();
        let global_blobs = crate::workspace_layout::global_state_root()
            .unwrap()
            .join("hub-data/blobs");
        std::fs::create_dir_all(&global_blobs).unwrap();
        // Other tests may leave blobs in the process-wide managed store.
        let baseline_global = measure_tree(&global_blobs);
        let hash = feanorfs_common::hash_bytes(b"global-managed-blob");
        let blob = global_blobs.join(&hash);
        std::fs::write(&blob, [b'g'; 24]).unwrap();
        #[cfg(unix)]
        let blob_identity = {
            use std::os::unix::fs::MetadataExt as _;
            let metadata = std::fs::metadata(&blob).unwrap();
            (metadata.dev(), metadata.ino())
        };

        let usage = measure_disk_usage(base.path()).unwrap();
        assert_eq!(usage.local_hub_blobs_bytes, baseline_global + 24);
        assert_eq!(usage.total_bytes, baseline_global + 24);

        let state = crate::workspace_layout::ensure_workspace_state(base.path()).unwrap();
        std::fs::create_dir_all(state.join("objects")).unwrap();
        let object = state.join("objects").join(&hash);
        std::fs::write(&object, [b'g'; 24]).unwrap();

        let result = deduplicate_local_blobs(base.path()).unwrap();
        assert_eq!(result.files_linked, 1);
        assert_eq!(result.bytes_saved, 24);
        #[cfg(unix)]
        {
            use std::os::unix::fs::MetadataExt as _;
            let object = std::fs::metadata(&object).unwrap();
            let blob = std::fs::metadata(&blob).unwrap();
            assert_eq!((blob.dev(), blob.ino()), blob_identity);
            assert_eq!((object.dev(), object.ino()), blob_identity);
        }
        let _ = std::fs::remove_file(&blob);
    }

    #[test]
    fn identical_ciphertext_blobs_share_one_inode() {
        let base = configured_base();
        let state = crate::workspace_layout::ensure_workspace_state(base.path()).unwrap();
        let hash = feanorfs_common::hash_bytes(b"ciphertext");
        std::fs::create_dir_all(state.join("objects")).unwrap();
        std::fs::create_dir_all(state.join("hub-data/blobs")).unwrap();
        let object = state.join("objects").join(&hash);
        let blob = state.join("hub-data/blobs").join(&hash);
        std::fs::write(&object, [b'c'; 48]).unwrap();
        std::fs::write(&blob, [b'c'; 48]).unwrap();
        #[cfg(unix)]
        let blob_identity = {
            use std::os::unix::fs::MetadataExt as _;
            let metadata = std::fs::metadata(&blob).unwrap();
            (metadata.dev(), metadata.ino())
        };

        let result = deduplicate_local_blobs(base.path()).unwrap();

        assert_eq!(result.files_linked, 1);
        assert_eq!(result.bytes_saved, 48);
        assert_eq!(std::fs::read(&object).unwrap(), [b'c'; 48]);
        assert_eq!(std::fs::read(&blob).unwrap(), [b'c'; 48]);
        #[cfg(unix)]
        {
            use std::os::unix::fs::MetadataExt as _;
            let object = std::fs::metadata(&object).unwrap();
            let blob = std::fs::metadata(&blob).unwrap();
            assert_eq!((blob.dev(), blob.ino()), blob_identity);
            assert_eq!((object.dev(), object.ino()), blob_identity);
        }
    }
}
