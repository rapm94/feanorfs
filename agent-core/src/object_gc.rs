use anyhow::{Context, Result};
use feanorfs_common::is_valid_hash;
use std::collections::{HashMap, HashSet};
use std::path::{Path, PathBuf};
use std::sync::{Mutex, OnceLock};
use std::time::{Duration, Instant};
use tokio::fs;

const KEEP_LAST: usize = 50;
/// Local object cache hygiene runs at most this often per workspace; it is a
/// bounded cleanup, not a correctness gate.
const PRUNE_INTERVAL: Duration = Duration::from_secs(60);
/// Cache ceiling before unreferenced history is evicted oldest first.
const DEFAULT_MAX_CACHE_BYTES: u64 = 512 * 1024 * 1024;
/// Bound on manifest files inspected per pass so one oversized cache cannot
/// turn cleanup into an unbounded walk.
const MAX_MANIFESTS: usize = 4096;

static LAST_PRUNE: OnceLock<Mutex<HashMap<PathBuf, Instant>>> = OnceLock::new();

pub(crate) async fn prune(base: &Path) -> Result<()> {
    {
        let mut last = LAST_PRUNE
            .get_or_init(|| Mutex::new(HashMap::new()))
            .lock()
            .expect("prune throttle poisoned");
        let now = Instant::now();
        if let Some(previous) = last.get(base) {
            if now.duration_since(*previous) < PRUNE_INTERVAL {
                return Ok(());
            }
        }
        last.insert(base.to_path_buf(), now);
    }
    let retention = crate::workspace_layout::retention_age();
    let state = crate::workspace_layout::ensure_workspace_state(base)?;
    prune_state(&state, retention, cache_budget()).await
}

fn cache_budget() -> u64 {
    std::env::var("FEANORFS_MAX_CACHE_BYTES")
        .ok()
        .and_then(|value| value.trim().parse::<u64>().ok())
        .unwrap_or(DEFAULT_MAX_CACHE_BYTES)
}

struct CachedManifest {
    id: String,
    path: PathBuf,
    objects: Vec<String>,
}

/// Agents and watchers prune the same workspace from separate processes, so
/// any listed file may already be gone.
async fn prune_state(state: &Path, retention: Duration, budget: u64) -> Result<()> {
    let manifests_dir = state.join("manifests");
    let mut entries = match fs::read_dir(&manifests_dir).await {
        Ok(entries) => entries,
        Err(error) if error.kind() == std::io::ErrorKind::NotFound => return Ok(()),
        Err(error) => return Err(error).context("read local manifests"),
    };
    let refs = referenced_snapshots(state).await?;
    let mut manifests = Vec::new();
    while let Some(entry) = entries.next_entry().await? {
        let path = entry.path();
        let Some(id) = path
            .file_name()
            .and_then(|name| name.to_str())
            .filter(|id| is_valid_hash(id))
        else {
            continue;
        };
        let Some(metadata) = present(entry.metadata().await)? else {
            continue;
        };
        let modified = metadata.modified()?;
        manifests.push((modified, id.to_string(), path));
    }
    manifests.sort_by_key(|entry| std::cmp::Reverse(entry.0));
    let available: HashSet<_> = manifests.iter().map(|(_, id, _)| id.clone()).collect();
    if !refs.is_subset(&available) {
        return Ok(());
    }

    // Retention keeps recent history; the byte budget may still evict older
    // retained manifests. Live refs are never candidates.
    let mut retained: Vec<CachedManifest> = Vec::new();
    for (index, (modified, id, path)) in manifests.into_iter().enumerate() {
        let recent = modified.elapsed().is_ok_and(|age| age <= retention);
        let pinned = refs.contains(&id);
        if !pinned && (index >= MAX_MANIFESTS || (index >= KEEP_LAST && !recent)) {
            present(fs::remove_file(path).await)?;
            continue;
        }
        let Some(content) = present(fs::read_to_string(&path).await)? else {
            continue;
        };
        retained.push(CachedManifest {
            id,
            path,
            objects: content
                .lines()
                .filter(|hash| is_valid_hash(hash))
                .map(str::to_string)
                .collect(),
        });
    }

    let objects_dir = state.join("objects");
    let mut counts: HashMap<String, usize> = HashMap::new();
    for manifest in &retained {
        for object in &manifest.objects {
            *counts.entry(object.clone()).or_default() += 1;
        }
    }
    let mut sizes: HashMap<String, u64> = HashMap::new();
    for object in counts.keys() {
        if let Some(metadata) = present(fs::metadata(objects_dir.join(object)).await)? {
            sizes.insert(object.clone(), metadata.len());
        }
    }
    let mut live_bytes = sizes.values().copied().fold(0_u64, u64::saturating_add);

    // Oldest first, skipping pinned refs, until the cache fits its budget.
    let mut evicted = vec![false; retained.len()];
    for index in (0..retained.len()).rev() {
        if live_bytes <= budget {
            break;
        }
        if refs.contains(&retained[index].id) {
            continue;
        }
        evicted[index] = true;
        for object in &retained[index].objects {
            let Some(count) = counts.get_mut(object) else {
                continue;
            };
            *count -= 1;
            if *count == 0 {
                live_bytes = live_bytes.saturating_sub(sizes.get(object).copied().unwrap_or(0));
            }
        }
    }
    for (evicted, manifest) in evicted.iter().zip(&retained) {
        if *evicted {
            present(fs::remove_file(&manifest.path).await)?;
        }
    }

    let live: HashSet<String> = counts
        .into_iter()
        .filter(|(_, count)| *count > 0)
        .map(|(object, _)| object)
        .collect();
    let mut objects = match fs::read_dir(&objects_dir).await {
        Ok(objects) => objects,
        Err(error) if error.kind() == std::io::ErrorKind::NotFound => return Ok(()),
        Err(error) => return Err(error).context("read local object cache"),
    };
    while let Some(entry) = objects.next_entry().await? {
        let path = entry.path();
        let Some(id) = path.file_name().and_then(|name| name.to_str()) else {
            continue;
        };
        if is_valid_hash(id) && !live.contains(id) {
            present(fs::remove_file(path).await)?;
        }
    }
    Ok(())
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

pub(crate) async fn referenced_snapshots(state: &Path) -> Result<HashSet<String>> {
    let mut refs = HashSet::new();
    for path in [state.join("refs/workspace"), state.join("refs/last-synced")] {
        if let Ok(id) = fs::read_to_string(path).await {
            let id = id.trim();
            if is_valid_hash(id) {
                refs.insert(id.to_string());
            }
        }
    }
    let agents = state.join("agents");
    let mut entries = match fs::read_dir(agents).await {
        Ok(entries) => entries,
        Err(error) if error.kind() == std::io::ErrorKind::NotFound => return Ok(refs),
        Err(error) => return Err(error).context("read agent refs"),
    };
    while let Some(entry) = entries.next_entry().await? {
        let path: PathBuf = entry.path().join("state/base-snapshot");
        if let Ok(id) = fs::read_to_string(path).await {
            let id = id.trim();
            if is_valid_hash(id) {
                refs.insert(id.to_string());
            }
        }
    }
    Ok(refs)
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

    #[tokio::test(flavor = "multi_thread", worker_threads = 4)]
    async fn concurrent_prunes_of_one_workspace_all_succeed() {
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
            tokio::spawn(async move {
                prune_state(&state, Duration::ZERO, DEFAULT_MAX_CACHE_BYTES).await
            })
        });
        for result in futures_util::future::join_all(prunes).await {
            result.unwrap().unwrap();
        }
        let left = std::fs::read_dir(state.join("objects")).unwrap().count();
        assert_eq!(left, 1);
    }

    #[tokio::test]
    async fn byte_budget_evicts_oldest_unreferenced_history() {
        let (dir, manifests, objects) = cache_fixture();
        let state = dir.path();
        // Pin the newest manifest only.
        std::fs::write(state.join("refs/last-synced"), &manifests[0]).unwrap();

        prune_state(state, Duration::ZERO, 150).await.unwrap();

        // 400 bytes of objects must shrink to one protected 100-byte ref.
        assert!(state.join("manifests").join(&manifests[0]).exists());
        assert!(state.join("objects").join(&objects[0]).exists());
        assert_eq!(
            std::fs::read_dir(state.join("manifests")).unwrap().count(),
            1
        );
        assert_eq!(std::fs::read_dir(state.join("objects")).unwrap().count(), 1);
    }

    #[tokio::test]
    async fn byte_budget_never_evicts_a_live_ref() {
        let (dir, manifests, objects) = cache_fixture();
        let state = dir.path();
        // Pin the oldest manifest, which the LRU pass reaches first.
        std::fs::write(state.join("refs/workspace"), &manifests[3]).unwrap();

        prune_state(state, Duration::ZERO, 0).await.unwrap();

        assert!(state.join("manifests").join(&manifests[3]).exists());
        assert!(state.join("objects").join(&objects[3]).exists());
        assert!(!state.join("manifests").join(&manifests[0]).exists());
    }
}
