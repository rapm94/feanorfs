use anyhow::{Context, Result};
use feanorfs_common::is_valid_hash;
use std::collections::{HashMap, HashSet};
use std::fs;
use std::path::Path;
use std::time::{Duration, SystemTime};

/// Accepted closures list their ancestors' objects too, so the newest few
/// cover the history; older ones only repeat it at about 1 MB each.
const KEEP_LAST: usize = 50;
/// Local object cache hygiene runs at most this often per workspace, across
/// processes; it is a bounded cleanup, not a correctness gate.
const PRUNE_INTERVAL: Duration = Duration::from_secs(60);
const PRUNE_STAMP: &str = "object-gc.stamp";
/// Cache ceiling before unreferenced history is evicted oldest first.
const DEFAULT_MAX_CACHE_BYTES: u64 = 512 * 1024 * 1024;

pub(crate) async fn prune(state: &Path) -> Result<()> {
    let stamp = state.join(PRUNE_STAMP);
    let recent = fs::metadata(&stamp)
        .and_then(|metadata| metadata.modified())
        .ok()
        .and_then(|modified| SystemTime::now().duration_since(modified).ok())
        .is_some_and(|age| age < PRUNE_INTERVAL);
    if recent {
        return Ok(());
    }
    let _ = fs::write(&stamp, b"");
    let state = state.to_path_buf();
    tokio::task::spawn_blocking(move || prune_state(&state, cache_budget()))
        .await
        .context("join local object cache prune")?
}

fn cache_budget() -> u64 {
    std::env::var("FEANORFS_MAX_CACHE_BYTES")
        .ok()
        .and_then(|value| value.trim().parse::<u64>().ok())
        .unwrap_or(DEFAULT_MAX_CACHE_BYTES)
}

/// Agents and watchers prune the same workspace from separate processes, so
/// any listed file may already be gone.
fn prune_state(state: &Path, budget: u64) -> Result<()> {
    let manifests_dir = state.join("manifests");
    let mut manifests = list_hashes(&manifests_dir)?;
    manifests.sort_by_key(|(_, metadata)| std::cmp::Reverse(metadata.modified().ok()));
    let refs = referenced_snapshots(state)?;
    let mut missing_refs = refs.clone();
    let mut kept = Vec::new();
    for (index, (id, _)) in manifests.into_iter().enumerate() {
        missing_refs.remove(&id);
        if index < KEEP_LAST || refs.contains(&id) {
            kept.push(id);
        } else {
            present(fs::remove_file(manifests_dir.join(id)))?;
        }
    }

    // Reading the lists is the expensive part, so it waits until the objects
    // outgrow their budget. A live ref without a list cannot protect its
    // objects, so nothing is evicted then.
    let objects_dir = state.join("objects");
    let sizes: HashMap<String, u64> = list_hashes(&objects_dir)?
        .into_iter()
        .map(|(id, metadata)| (id, metadata.len()))
        .collect();
    let cached_bytes = sizes.values().copied().fold(0_u64, u64::saturating_add);
    if cached_bytes <= budget || !missing_refs.is_empty() {
        return Ok(());
    }

    // Live refs first, then newest first while their objects fit the budget.
    kept.sort_by_key(|id| !refs.contains(id));
    let mut live: HashSet<String> = HashSet::new();
    let mut live_bytes = 0_u64;
    let mut full = false;
    for id in kept {
        let path = manifests_dir.join(&id);
        if !full {
            let Some(content) = present(fs::read_to_string(&path))? else {
                continue;
            };
            let added: HashSet<&str> = content
                .lines()
                .filter(|hash| is_valid_hash(hash) && !live.contains(*hash))
                .collect();
            let bytes = added
                .iter()
                .filter_map(|hash| sizes.get(*hash))
                .fold(live_bytes, |total, size| total.saturating_add(*size));
            full = bytes > budget && !refs.contains(&id);
            if !full {
                live_bytes = bytes;
                live.extend(added.into_iter().map(str::to_string));
                continue;
            }
        }
        present(fs::remove_file(path))?;
    }
    for id in sizes.keys().filter(|id| !live.contains(*id)) {
        present(fs::remove_file(objects_dir.join(id)))?;
    }
    Ok(())
}

/// Hash-named entries of one cache directory; empty when it does not exist.
fn list_hashes(directory: &Path) -> Result<Vec<(String, fs::Metadata)>> {
    let Some(entries) = present(fs::read_dir(directory))? else {
        return Ok(Vec::new());
    };
    let mut listed = Vec::new();
    for entry in entries {
        let Some(entry) = present(entry)? else {
            continue;
        };
        let Some(id) = entry.file_name().to_str().map(str::to_string) else {
            continue;
        };
        if !is_valid_hash(&id) {
            continue;
        }
        if let Some(metadata) = present(entry.metadata())? {
            listed.push((id, metadata));
        }
    }
    Ok(listed)
}

fn present<T>(result: std::io::Result<T>) -> Result<Option<T>> {
    match result {
        Ok(value) => Ok(Some(value)),
        Err(error) if error.kind() == std::io::ErrorKind::NotFound => Ok(None),
        // Windows reports a file that a concurrent prune is already deleting
        // as access denied (delete pending), not as missing. Leaving a cache
        // file behind is harmless; the next prune retries it.
        #[cfg(windows)]
        Err(error) if error.kind() == std::io::ErrorKind::PermissionDenied => Ok(None),
        Err(error) => Err(error).context("prune local object cache"),
    }
}

pub(crate) fn referenced_snapshots(state: &Path) -> Result<HashSet<String>> {
    let mut paths = vec![state.join("refs/workspace"), state.join("refs/last-synced")];
    if let Some(agents) = present(fs::read_dir(state.join("agents")))? {
        for entry in agents {
            paths.push(entry?.path().join("state/base-snapshot"));
        }
    }
    Ok(paths
        .into_iter()
        .filter_map(|path| fs::read_to_string(path).ok())
        .map(|id| id.trim().to_string())
        .filter(|id| is_valid_hash(id))
        .collect())
}

#[cfg(test)]
mod tests {
    use super::*;

    fn cache_fixture() -> (tempfile::TempDir, Vec<String>, Vec<String>) {
        let dir = tempfile::tempdir().unwrap();
        let state = dir.path();
        for sub in ["manifests", "objects", "refs"] {
            std::fs::create_dir_all(state.join(sub)).unwrap();
        }
        let mut manifests = Vec::new();
        let mut objects = Vec::new();
        for index in 0..4 {
            let manifest = feanorfs_common::hash_bytes(format!("manifest-{index}").as_bytes());
            let object = feanorfs_common::hash_bytes(format!("object-{index}").as_bytes());
            std::fs::write(
                state.join("manifests").join(&manifest),
                format!("{object}\n"),
            )
            .unwrap();
            std::fs::write(state.join("objects").join(&object), [b'x'; 100]).unwrap();
            manifests.push(manifest);
            objects.push(object);
        }
        (dir, manifests, objects)
    }

    #[test]
    fn concurrent_prunes_of_one_workspace_all_succeed() {
        let dir = tempfile::tempdir().unwrap();
        let state = dir.path();
        for sub in ["manifests", "objects", "refs"] {
            std::fs::create_dir_all(state.join(sub)).unwrap();
        }
        let id = |index: usize| feanorfs_common::hash_bytes(index.to_string().as_bytes());
        let live = id(0);
        std::fs::write(state.join("manifests").join(&live), format!("{live}\n")).unwrap();
        std::fs::write(state.join("refs/last-synced"), &live).unwrap();
        for index in 0..500 {
            std::fs::write(state.join("objects").join(id(index)), b"x").unwrap();
        }
        let prunes = (0..8).map(|_| {
            let state = state.to_path_buf();
            std::thread::spawn(move || prune_state(&state, 0))
        });
        for prune in prunes.collect::<Vec<_>>() {
            prune.join().unwrap().unwrap();
        }
        let left = std::fs::read_dir(state.join("objects")).unwrap().count();
        assert_eq!(left, 1);
    }

    #[test]
    fn byte_budget_evicts_oldest_unreferenced_history() {
        let (dir, manifests, objects) = cache_fixture();
        let state = dir.path();
        // Pin the newest manifest only.
        std::fs::write(state.join("refs/last-synced"), &manifests[0]).unwrap();

        prune_state(state, 150).unwrap();

        // 400 bytes of objects must shrink to one protected 100-byte ref.
        assert!(state.join("manifests").join(&manifests[0]).exists());
        assert!(state.join("objects").join(&objects[0]).exists());
        assert_eq!(
            std::fs::read_dir(state.join("manifests")).unwrap().count(),
            1
        );
        assert_eq!(std::fs::read_dir(state.join("objects")).unwrap().count(), 1);
    }

    #[test]
    fn byte_budget_never_evicts_a_live_ref() {
        let (dir, manifests, objects) = cache_fixture();
        let state = dir.path();
        // Pin the oldest manifest, which the LRU pass reaches first.
        std::fs::write(state.join("refs/workspace"), &manifests[3]).unwrap();

        prune_state(state, 0).unwrap();

        assert!(state.join("manifests").join(&manifests[3]).exists());
        assert!(state.join("objects").join(&objects[3]).exists());
        assert!(!state.join("manifests").join(&manifests[0]).exists());
    }

    #[test]
    fn old_manifests_go_without_touching_objects_inside_the_budget() {
        let dir = tempfile::tempdir().unwrap();
        let state = dir.path();
        for sub in ["manifests", "objects", "refs"] {
            std::fs::create_dir_all(state.join(sub)).unwrap();
        }
        let id = |index: usize| feanorfs_common::hash_bytes(index.to_string().as_bytes());
        let now = SystemTime::now();
        for index in 0..60 {
            let path = state.join("manifests").join(id(index));
            std::fs::write(&path, format!("{}\n", id(index))).unwrap();
            // Index 0 is the oldest.
            let age = Duration::from_secs(60 - index as u64);
            std::fs::File::options()
                .write(true)
                .open(&path)
                .unwrap()
                .set_modified(now - age)
                .unwrap();
            std::fs::write(state.join("objects").join(id(index)), b"x").unwrap();
        }
        std::fs::write(state.join("refs/last-synced"), id(0)).unwrap();

        prune_state(state, DEFAULT_MAX_CACHE_BYTES).unwrap();

        let kept = |index: usize| state.join("manifests").join(id(index)).exists();
        assert!(kept(0), "a live ref outlives the count limit");
        assert!((1..10).all(|index| !kept(index)));
        assert!((10..60).all(kept));
        let objects = std::fs::read_dir(state.join("objects")).unwrap().count();
        assert_eq!(objects, 60);
    }
}
