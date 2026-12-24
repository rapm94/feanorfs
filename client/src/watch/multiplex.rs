use anyhow::{Context as _, Result};
use futures_util::future::BoxFuture;
use serde::{Deserialize, Serialize};
use std::collections::{BTreeMap, BTreeSet, HashSet};
use std::io::Write as _;
use std::path::{Path, PathBuf};
use std::sync::{Arc, Mutex as StdMutex, PoisonError};
use std::time::{Duration, SystemTime, UNIX_EPOCH};

use feanorfs_agent_core::objects::ObjectStore;
use feanorfs_agent_core::{wait_for_head_change, HeadWaitOutcome};
use feanorfs_common::{PeerEventKind, TreeChange, MAX_TREE_OUTPUT_PATHS};

use super::{build_share, run_watch, WatchTarget, WATCH_BACKOFF};

/// Default interval between supervisor-registry refreshes in the multiplexed
/// watcher.
pub const MULTIPLEX_REFRESH_INTERVAL: Duration = Duration::from_secs(2);

/// Secret-free per-workspace heartbeat written by the shared
/// `service watch-all` process to `watch-all-status.json`.
pub const WATCH_ALL_STATUS_FILE: &str = "watch-all-status.json";
/// Bounded peer-event detail text.
#[doc(hidden)]
pub const MAX_PEER_EVENT_DETAIL_BYTES: usize = 500;
/// Fallback poll for hubs that do not support bounded head waits.
const PEER_POLL_INTERVAL: Duration = Duration::from_secs(5);

pub(crate) type WorkspaceWatchRunner =
    Arc<dyn Fn(PathBuf) -> BoxFuture<'static, Result<()>> + Send + Sync>;
pub(crate) type WorkspaceRetryDelay = Arc<dyn Fn(u32) -> Duration + Send + Sync>;

type WatchHeartbeat = Option<Arc<StdMutex<WatchAllHeartbeat>>>;

/// Watches every registered workspace from one process.
///
/// Each workspace gets its own `PrunedWatch` and debounced sync task. A task
/// that cannot open or run its workspace is retried with the normal watcher
/// backoff while every sibling keeps running; failed refresh reads keep the
/// current task set instead of tearing it down. Added workspaces start on the
/// next refresh; removed workspaces are aborted and their state leases are
/// released.
///
/// The same process also records a secret-free per-workspace heartbeat and
/// runs fail-soft linked-peer head watchers. Both are advisory: a broken peer
/// never affects a workspace watcher.
///
/// `refresh_workspaces` returns `Ok(None)` to stop the multiplexer; the
/// supervisor normally ends it by terminating the process.
///
/// Once an hour it also shares blocks between identical build files, unless
/// `FEANORFS_SHARE_BUILD_FOLDERS=0`.
pub async fn run_multiplexed_watch<F>(mut refresh_workspaces: F) -> Result<()>
where
    F: FnMut() -> Result<Option<Vec<PathBuf>>>,
{
    let watched = build_share::WatchedWorkspaces::default();
    let sharing =
        build_share::is_enabled().then(|| tokio::spawn(build_share::run(Arc::clone(&watched))));
    let refresh_workspaces = move || {
        let workspaces = refresh_workspaces()?;
        if let Some(workspaces) = &workspaces {
            watched
                .lock()
                .unwrap_or_else(PoisonError::into_inner)
                .clone_from(workspaces);
        }
        Ok(workspaces)
    };
    let state_root = match feanorfs_agent_core::global_state_root() {
        Ok(root) => Some(root),
        Err(error) => {
            tracing::warn!("multiplexed watcher heartbeat/peer watch disabled: {error:#}");
            None
        }
    };
    let heartbeat = state_root.as_ref().map(|root| {
        Arc::new(StdMutex::new(WatchAllHeartbeat::new(
            root.join(WATCH_ALL_STATUS_FILE),
        )))
    });
    let result = run_multiplexed_watch_with_optional_features(
        MULTIPLEX_REFRESH_INTERVAL,
        refresh_workspaces,
        Arc::new(|workspace: PathBuf| {
            Box::pin(run_workspace_watch(workspace)) as BoxFuture<'static, Result<()>>
        }),
        Arc::new(|failures: u32| WATCH_BACKOFF.delay(failures)),
        release_leases,
        heartbeat,
        state_root,
    )
    .await;
    if let Some(sharing) = sharing {
        sharing.abort();
    }
    result
}

/// Lets `retire` take the state of every workspace that is not in `active`.
pub(super) fn release_leases(active: &[PathBuf]) {
    let keep = active.iter().map(PathBuf::as_path).collect::<Vec<_>>();
    if let Err(error) = feanorfs_agent_core::release_state_leases_except(&keep) {
        tracing::warn!("releasing removed multiplexed workspace-state leases failed: {error:#}");
    }
}

/// Testable core without the production-only heartbeat and peer watchers.
#[cfg(test)]
pub(crate) async fn run_multiplexed_watch_with<F>(
    refresh_interval: Duration,
    refresh_workspaces: F,
    run_workspace: WorkspaceWatchRunner,
    retry_delay: WorkspaceRetryDelay,
    release_leases: impl FnMut(&[PathBuf]),
) -> Result<()>
where
    F: FnMut() -> Result<Option<Vec<PathBuf>>>,
{
    run_multiplexed_watch_with_optional_features(
        refresh_interval,
        refresh_workspaces,
        run_workspace,
        retry_delay,
        release_leases,
        None,
        None,
    )
    .await
}

async fn run_multiplexed_watch_with_optional_features<F>(
    refresh_interval: Duration,
    mut refresh_workspaces: F,
    run_workspace: WorkspaceWatchRunner,
    retry_delay: WorkspaceRetryDelay,
    mut release_leases: impl FnMut(&[PathBuf]),
    heartbeat: WatchHeartbeat,
    peer_state: Option<PathBuf>,
) -> Result<()>
where
    F: FnMut() -> Result<Option<Vec<PathBuf>>>,
{
    let mut tasks: BTreeMap<PathBuf, tokio::task::JoinHandle<()>> = BTreeMap::new();
    let mut peer_tasks: BTreeMap<String, tokio::task::JoinHandle<()>> = BTreeMap::new();
    loop {
        match refresh_workspaces() {
            Ok(Some(workspaces)) => {
                let desired = workspaces.into_iter().collect::<BTreeSet<_>>();
                let removed = tasks
                    .keys()
                    .filter(|workspace| !desired.contains(*workspace))
                    .cloned()
                    .collect::<Vec<_>>();
                let mut aborted = Vec::new();
                for workspace in &removed {
                    if let Some(task) = tasks.remove(workspace) {
                        task.abort();
                        aborted.push(task);
                        remove_watch_heartbeat(&heartbeat, workspace);
                        tracing::info!(
                            workspace = %workspace.display(),
                            "stopped multiplexed workspace watcher"
                        );
                    }
                }
                for task in aborted {
                    let _ = task.await;
                }
                for workspace in desired {
                    if tasks.contains_key(&workspace) {
                        continue;
                    }
                    tracing::info!(
                        workspace = %workspace.display(),
                        "starting multiplexed workspace watcher"
                    );
                    tasks.insert(
                        workspace.clone(),
                        tokio::spawn(supervise_workspace(
                            workspace,
                            Arc::clone(&run_workspace),
                            Arc::clone(&retry_delay),
                            heartbeat.clone(),
                        )),
                    );
                }
                if !removed.is_empty() {
                    let active = tasks.keys().cloned().collect::<Vec<_>>();
                    release_leases(&active);
                }
            }
            Ok(None) => break,
            Err(error) => {
                // A transient registry read failure must never stop the
                // siblings that are already watching.
                tracing::error!(
                    "multiplexed watcher could not refresh registered workspaces; keeping \
                     current watchers: {error:#}"
                );
            }
        }
        if let Some(state_dir) = peer_state.as_deref() {
            refresh_peer_watchers(&mut peer_tasks, state_dir).await;
        }
        if refresh_interval.is_zero() {
            tokio::task::yield_now().await;
        } else {
            tokio::time::sleep(refresh_interval).await;
        }
    }
    let remaining = std::mem::take(&mut tasks);
    for task in remaining.values() {
        task.abort();
    }
    for (_, task) in remaining {
        let _ = task.await;
    }
    for task in peer_tasks.values() {
        task.abort();
    }
    for (_, task) in peer_tasks {
        let _ = task.await;
    }
    if let Some(heartbeat) = heartbeat {
        heartbeat
            .lock()
            .unwrap_or_else(PoisonError::into_inner)
            .cleanup();
    }
    Ok(())
}

/// One workspace watcher task: retries a failed workspace independently so a
/// broken config, endpoint, or state store never affects its siblings.
async fn supervise_workspace(
    workspace: PathBuf,
    run: WorkspaceWatchRunner,
    retry_delay: WorkspaceRetryDelay,
    heartbeat: WatchHeartbeat,
) {
    let mut failures = 0u32;
    record_watch_heartbeat(&heartbeat, &workspace, true, failures);
    loop {
        match run(workspace.clone()).await {
            Ok(()) => {
                // The watcher only returns when it stopped; never leave a
                // heartbeat claiming a task that is no longer running.
                record_watch_heartbeat(&heartbeat, &workspace, false, failures);
                return;
            }
            Err(error) => {
                failures = failures.saturating_add(1);
                let delay = retry_delay(failures);
                record_watch_heartbeat(&heartbeat, &workspace, false, failures);
                tracing::error!(
                    workspace = %workspace.display(),
                    "multiplexed workspace watcher stopped; retrying in {:?}: {error:#}",
                    delay
                );
                tokio::time::sleep(delay).await;
                record_watch_heartbeat(&heartbeat, &workspace, true, failures);
            }
        }
    }
}

/// Opens one workspace's config/store/endpoint and runs the ordinary watcher.
async fn run_workspace_watch(workspace: PathBuf) -> Result<()> {
    let config = crate::load_config(&workspace)
        .with_context(|| format!("open multiplexed workspace {}", workspace.display()))?;
    let db = crate::open_client_db(&workspace).await?;
    let api = crate::open_api_client(&workspace, &config).await?;
    run_watch(
        WatchTarget {
            api: &api,
            db: &db,
            dir: &workspace,
            workspace_id: &config.workspace_id,
            password: config.encryption_password.as_deref(),
        },
        false,
    )
    .await
}

fn now_epoch() -> u64 {
    SystemTime::now()
        .duration_since(UNIX_EPOCH)
        .map(|elapsed| elapsed.as_secs())
        .unwrap_or(0)
}

/// Secret-free per-workspace heartbeat written by the shared watcher and
/// projected into supervisor status.
#[derive(Debug, Clone, Default, PartialEq, Eq, Serialize, Deserialize)]
pub struct WatchAllStatus {
    pub pid: u32,
    pub started_at: u64,
    pub updated_at: u64,
    #[serde(default)]
    pub workspaces: BTreeMap<String, WatchAllWorkspaceStatus>,
}

#[derive(Debug, Clone, Default, PartialEq, Eq, Serialize, Deserialize)]
pub struct WatchAllWorkspaceStatus {
    pub running: bool,
    pub restarts: u32,
    pub updated_at: u64,
}

/// Writes `watch-all-status.json` atomically with private permissions. Only
/// canonical workspace paths and liveness/restart counters are stored.
struct WatchAllHeartbeat {
    path: PathBuf,
    pid: u32,
    started_at: u64,
    updated_at: u64,
    workspaces: BTreeMap<String, WatchAllWorkspaceStatus>,
}

impl WatchAllHeartbeat {
    fn new(path: PathBuf) -> Self {
        Self {
            path,
            pid: std::process::id(),
            started_at: now_epoch(),
            updated_at: now_epoch(),
            workspaces: BTreeMap::new(),
        }
    }

    fn record(&mut self, workspace: &Path, running: bool, restarts: u32) {
        let key = workspace.to_string_lossy().into_owned();
        if self
            .workspaces
            .get(&key)
            .is_some_and(|entry| entry.running == running && entry.restarts == restarts)
        {
            return;
        }
        self.updated_at = now_epoch();
        self.workspaces.insert(
            key,
            WatchAllWorkspaceStatus {
                running,
                restarts,
                updated_at: self.updated_at,
            },
        );
        self.write();
    }

    fn remove(&mut self, workspace: &Path) {
        let key = workspace.to_string_lossy();
        if self.workspaces.remove(key.as_ref()).is_some() {
            self.updated_at = now_epoch();
            self.write();
        }
    }

    fn write(&self) {
        let status = WatchAllStatus {
            pid: self.pid,
            started_at: self.started_at,
            updated_at: self.updated_at,
            workspaces: self.workspaces.clone(),
        };
        let result = serde_json::to_vec_pretty(&status)
            .map_err(anyhow::Error::from)
            .and_then(|content| write_private_atomic(&self.path, &content));
        if let Err(error) = result {
            tracing::warn!(
                path = %self.path.display(),
                "writing multiplexed watcher heartbeat failed: {error:#}"
            );
        }
    }

    /// Removes the heartbeat only when this process owns it, so an exiting
    /// watcher never deletes a replacement's fresher file.
    fn cleanup(&self) {
        let owned = std::fs::read(&self.path)
            .ok()
            .and_then(|content| serde_json::from_slice::<WatchAllStatus>(&content).ok())
            .is_some_and(|status| status.pid == self.pid);
        if owned {
            if let Err(error) = std::fs::remove_file(&self.path) {
                if error.kind() != std::io::ErrorKind::NotFound {
                    tracing::warn!(
                        path = %self.path.display(),
                        "removing multiplexed watcher heartbeat failed: {error}"
                    );
                }
            }
        }
    }
}

fn record_watch_heartbeat(
    heartbeat: &WatchHeartbeat,
    workspace: &Path,
    running: bool,
    restarts: u32,
) {
    let Some(heartbeat) = heartbeat else {
        return;
    };
    heartbeat
        .lock()
        .unwrap_or_else(PoisonError::into_inner)
        .record(workspace, running, restarts);
}

fn remove_watch_heartbeat(heartbeat: &WatchHeartbeat, workspace: &Path) {
    let Some(heartbeat) = heartbeat else {
        return;
    };
    heartbeat
        .lock()
        .unwrap_or_else(PoisonError::into_inner)
        .remove(workspace);
}

fn write_private_atomic(path: &Path, content: &[u8]) -> Result<()> {
    if let Some(parent) = path.parent() {
        std::fs::create_dir_all(parent)?;
    }
    let mut file = crate::fs_util::open_private(path)?;
    file.write_all(content)?;
    file.commit()?;
    Ok(())
}

/// Keeps one fail-soft task per linked peer, reloading the registry on every
/// refresh cycle. An unreadable registry keeps the current peer watchers.
async fn refresh_peer_watchers(
    tasks: &mut BTreeMap<String, tokio::task::JoinHandle<()>>,
    state_dir: &Path,
) {
    let registry = match feanorfs_agent_core::fleet::list_peers(state_dir) {
        Ok(registry) => registry,
        Err(error) => {
            tracing::warn!("multiplexed peer watcher could not read peers.json: {error:#}");
            return;
        }
    };
    if registry.peers.is_empty() {
        let removed = std::mem::take(tasks);
        for (_, task) in removed {
            task.abort();
            let _ = task.await;
        }
        return;
    }
    let desired = registry
        .peers
        .iter()
        .map(|peer| peer.alias.clone())
        .collect::<BTreeSet<_>>();
    let removed = tasks
        .keys()
        .filter(|alias| !desired.contains(*alias))
        .cloned()
        .collect::<Vec<_>>();
    for alias in removed {
        if let Some(task) = tasks.remove(&alias) {
            task.abort();
            let _ = task.await;
        }
    }
    for alias in desired {
        if tasks.contains_key(&alias) {
            continue;
        }
        if feanorfs_agent_core::validate_name(&alias).is_err() {
            tracing::warn!(peer = %alias, "ignoring linked peer with invalid alias");
            continue;
        }
        let state_dir = state_dir.to_path_buf();
        let fallback_base = state_dir.join("peer-watch").join(&alias);
        tasks.insert(
            alias.clone(),
            tokio::spawn(peer_watch_task(alias, state_dir, fallback_base)),
        );
    }
}

/// Supervises one peer head watcher with the normal watcher backoff. Missing
/// credentials, invalid config, or an offline peer never affect siblings.
async fn peer_watch_task(alias: String, state_dir: PathBuf, fallback_base: PathBuf) {
    let mut failures = 0u32;
    loop {
        match run_peer_watch(&alias, &state_dir, &fallback_base).await {
            Ok(()) => return,
            Err(error) => {
                failures = failures.saturating_add(1);
                let delay = WATCH_BACKOFF.delay(failures);
                tracing::warn!(
                    peer = %alias,
                    "peer watcher stopped; retrying in {delay:?}: {error:#}"
                );
                tokio::time::sleep(delay).await;
            }
        }
    }
}

#[derive(Deserialize)]
struct PeerConnectionSecret {
    config: crate::Config,
    #[serde(default)]
    base: Option<PathBuf>,
    #[serde(default)]
    watch: Vec<String>,
    #[serde(default)]
    expose: Vec<String>,
}

fn selected_peer_globs<'a>(watch: &'a [String], expose: &'a [String]) -> &'a [String] {
    if watch.is_empty() {
        expose
    } else {
        watch
    }
}

/// Watches one linked peer forever. Any failure bubbles up to the supervised
/// backoff; a successful cycle keeps the loop hot on bounded head waits.
async fn run_peer_watch(alias: &str, state_dir: &Path, fallback_base: &Path) -> Result<()> {
    let secret = feanorfs_agent_core::fleet::load_peer_secret(state_dir, alias)?
        .with_context(|| format!("peer {alias:?} has no stored connection secret"))?;
    let connection: PeerConnectionSecret =
        serde_json::from_str(&secret).context("decode peer connection secret")?;
    let base = connection
        .base
        .clone()
        .unwrap_or_else(|| fallback_base.to_path_buf());
    std::fs::create_dir_all(&base)
        .with_context(|| format!("create peer watch base {}", base.display()))?;
    let api = crate::open_api_client(&base, &connection.config).await?;
    let db = crate::open_client_db(&base).await?;
    let ctx = crate::SyncCtx::from_config(&api, &db, &base, &connection.config)?;
    let store = ObjectStore::new(&ctx);
    let workspace = connection.config.workspace_id.clone();
    let globs = selected_peer_globs(&connection.watch, &connection.expose);
    let mut head = api
        .get_head(&workspace)
        .await?
        .context("peer workspace has no snapshots")?;
    let mut head_root = store.get_snapshot(&head).await?.root;
    loop {
        let wait = Duration::from_millis(feanorfs_agent_core::MAX_HEAD_WAIT_MS);
        let next = match wait_for_head_change(&api, &workspace, Some(&head), wait).await? {
            HeadWaitOutcome::Changed(next) => next,
            HeadWaitOutcome::Unchanged(_) => continue,
            HeadWaitOutcome::Unsupported(_) => {
                tokio::time::sleep(PEER_POLL_INTERVAL).await;
                let current = api.get_head(&workspace).await?;
                if current.as_deref() == Some(head.as_str()) {
                    continue;
                }
                current
            }
        };
        let Some(next) = next else {
            continue;
        };
        let next_root = store.get_snapshot(&next).await?.root;
        let paths = changed_peer_paths(&store, &head_root, &next_root, globs).await?;
        if !paths.is_empty() {
            let detail = summarize_peer_paths(&paths);
            feanorfs_agent_core::fleet::record_peer_event(
                state_dir,
                PeerEventKind::Connected,
                Some(alias),
                Some(&detail),
                feanorfs_common::now_unix_ms(),
            )?;
        }
        head = next;
        head_root = next_root;
    }
}

/// Watched paths that differ between two peer snapshots.
#[doc(hidden)]
pub async fn changed_peer_paths(
    store: &ObjectStore<'_, '_>,
    before_root: &str,
    after_root: &str,
    globs: &[String],
) -> Result<Vec<String>> {
    let changes = store.diff_tree_roots(before_root, after_root, true).await?;
    let watched = peer_watched_paths(store, before_root, after_root, globs).await?;
    Ok(filter_peer_changes(&changes, watched.as_ref()))
}

/// Paths matched by the peer's watch (or expose) globs in both snapshots, so
/// deletions are still reported. `None` means every changed path is watched.
async fn peer_watched_paths(
    store: &ObjectStore<'_, '_>,
    before_root: &str,
    after_root: &str,
    globs: &[String],
) -> Result<Option<HashSet<String>>> {
    if globs.is_empty() {
        return Ok(None);
    }
    let mut paths = HashSet::new();
    for glob in globs {
        for root in [before_root, after_root] {
            for path in store
                .find_paths(root, glob, true, MAX_TREE_OUTPUT_PATHS)
                .await?
            {
                paths.insert(path);
            }
        }
    }
    Ok(Some(paths))
}

fn filter_peer_changes(changes: &[TreeChange], watched: Option<&HashSet<String>>) -> Vec<String> {
    changes
        .iter()
        .filter(|change| watched.is_none_or(|set| set.contains(&change.path)))
        .map(|change| change.path.clone())
        .collect()
}

#[doc(hidden)]
pub fn summarize_peer_paths(paths: &[String]) -> String {
    let mut detail = String::new();
    for path in paths {
        if !detail.is_empty() {
            if detail.len() + path.len() + 2 > MAX_PEER_EVENT_DETAIL_BYTES {
                detail.push_str(", ...");
                break;
            }
            detail.push_str(", ");
        }
        detail.push_str(path);
    }
    if detail.is_empty() {
        "watched paths changed".to_string()
    } else {
        detail
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn heartbeat_records_and_clears_private_workspace_state() {
        let dir = tempfile::tempdir().unwrap();
        let path = dir.path().join(WATCH_ALL_STATUS_FILE);
        let mut heartbeat = WatchAllHeartbeat::new(path.clone());

        heartbeat.record(Path::new("/ws/a"), true, 0);
        let content = std::fs::read(&path).unwrap();
        let status: WatchAllStatus = serde_json::from_slice(&content).unwrap();
        assert_eq!(status.pid, std::process::id());
        assert!(status.workspaces["/ws/a"].running);
        assert_eq!(status.workspaces["/ws/a"].restarts, 0);
        // No secrets or endpoints are serialized.
        let text = String::from_utf8(content).unwrap();
        assert!(!text.contains("token"));
        assert!(!text.contains("key"));
        #[cfg(unix)]
        {
            use std::os::unix::fs::PermissionsExt as _;
            let mode = std::fs::metadata(&path).unwrap().permissions().mode();
            assert_eq!(mode & 0o777, 0o600);
        }

        heartbeat.record(Path::new("/ws/a"), false, 2);
        let status: WatchAllStatus =
            serde_json::from_slice(&std::fs::read(&path).unwrap()).unwrap();
        assert!(!status.workspaces["/ws/a"].running);
        assert_eq!(status.workspaces["/ws/a"].restarts, 2);

        heartbeat.record(Path::new("/ws/b"), true, 0);
        heartbeat.remove(Path::new("/ws/a"));
        let status: WatchAllStatus =
            serde_json::from_slice(&std::fs::read(&path).unwrap()).unwrap();
        assert!(!status.workspaces.contains_key("/ws/a"));
        assert!(status.workspaces.contains_key("/ws/b"));

        heartbeat.cleanup();
        assert!(!path.exists());
    }

    #[test]
    fn heartbeat_cleanup_leaves_a_replacement_file_alone() {
        let dir = tempfile::tempdir().unwrap();
        let path = dir.path().join(WATCH_ALL_STATUS_FILE);
        let heartbeat = WatchAllHeartbeat {
            path: path.clone(),
            pid: 42,
            started_at: 1,
            updated_at: 1,
            workspaces: BTreeMap::new(),
        };
        heartbeat.write();
        let replacement = WatchAllStatus {
            pid: 7,
            started_at: 2,
            updated_at: 2,
            workspaces: BTreeMap::new(),
        };
        write_private_atomic(&path, &serde_json::to_vec(&replacement).unwrap()).unwrap();
        heartbeat.cleanup();
        assert!(path.exists(), "a newer owner must keep its heartbeat");
    }

    #[test]
    fn peer_watch_glob_selection_prefers_watch_over_expose() {
        let watch = vec!["src/**".to_string()];
        let expose = vec!["docs/**".to_string()];
        assert_eq!(selected_peer_globs(&watch, &expose), watch.as_slice());
        assert_eq!(selected_peer_globs(&[], &expose), expose.as_slice());
        assert!(selected_peer_globs(&[], &[]).is_empty());
    }

    #[test]
    fn peer_watch_filters_changed_paths_by_glob_matches() {
        let watched = HashSet::from(["src/main.rs".to_string()]);
        let changes = vec![
            TreeChange {
                path: "src/main.rs".to_string(),
                kind: feanorfs_common::TreeChangeKind::Modified,
                before: None,
                after: None,
            },
            TreeChange {
                path: "README.md".to_string(),
                kind: feanorfs_common::TreeChangeKind::Modified,
                before: None,
                after: None,
            },
        ];
        assert_eq!(
            filter_peer_changes(&changes, Some(&watched)),
            vec!["src/main.rs".to_string()]
        );
        assert_eq!(
            filter_peer_changes(&changes, None),
            vec!["src/main.rs".to_string(), "README.md".to_string()]
        );
    }

    #[test]
    fn peer_watch_summary_is_bounded() {
        let paths = (0..100)
            .map(|index| format!("path/{index:03}-{}", "x".repeat(20)))
            .collect::<Vec<_>>();
        let detail = summarize_peer_paths(&paths);
        assert!(detail.len() <= MAX_PEER_EVENT_DETAIL_BYTES + ", ...".len());
        assert!(detail.ends_with(", ..."));
    }
}
