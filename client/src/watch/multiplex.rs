use anyhow::{Context as _, Result};
use futures_util::future::BoxFuture;
use std::collections::{BTreeMap, BTreeSet};
use std::path::PathBuf;
use std::sync::Arc;
use std::time::Duration;

use super::{run_watch, WatchTarget, WATCH_BACKOFF};

/// Default interval between supervisor-registry refreshes in the multiplexed
/// watcher.
pub const MULTIPLEX_REFRESH_INTERVAL: Duration = Duration::from_secs(2);

pub(crate) type WorkspaceWatchRunner =
    Arc<dyn Fn(PathBuf) -> BoxFuture<'static, Result<()>> + Send + Sync>;
pub(crate) type WorkspaceRetryDelay = Arc<dyn Fn(u32) -> Duration + Send + Sync>;

/// Watches every registered workspace from one process.
///
/// Each workspace gets its own `PrunedWatch` and debounced sync task. A task
/// that cannot open or run its workspace is retried with the normal watcher
/// backoff while every sibling keeps running; failed refresh reads keep the
/// current task set instead of tearing it down. Added workspaces start on the
/// next refresh; removed workspaces are aborted and their state leases are
/// released.
///
/// `refresh_workspaces` returns `Ok(None)` to stop the multiplexer; the
/// supervisor normally ends it by terminating the process.
pub async fn run_multiplexed_watch<F>(refresh_workspaces: F) -> Result<()>
where
    F: FnMut() -> Result<Option<Vec<PathBuf>>>,
{
    run_multiplexed_watch_with(
        MULTIPLEX_REFRESH_INTERVAL,
        refresh_workspaces,
        Arc::new(|workspace: PathBuf| {
            Box::pin(run_workspace_watch(workspace)) as BoxFuture<'static, Result<()>>
        }),
        Arc::new(|failures: u32| WATCH_BACKOFF.delay(failures)),
        |active: &[PathBuf]| {
            let keep = active.iter().map(PathBuf::as_path).collect::<Vec<_>>();
            if let Err(error) = feanorfs_agent_core::release_state_leases_except(&keep) {
                tracing::warn!(
                    "releasing removed multiplexed workspace-state leases failed: {error:#}"
                );
            }
        },
    )
    .await
}

pub(crate) async fn run_multiplexed_watch_with<F>(
    refresh_interval: Duration,
    mut refresh_workspaces: F,
    run_workspace: WorkspaceWatchRunner,
    retry_delay: WorkspaceRetryDelay,
    mut release_leases: impl FnMut(&[PathBuf]),
) -> Result<()>
where
    F: FnMut() -> Result<Option<Vec<PathBuf>>>,
{
    let mut tasks: BTreeMap<PathBuf, tokio::task::JoinHandle<()>> = BTreeMap::new();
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
    Ok(())
}

/// One workspace watcher task: retries a failed workspace independently so a
/// broken config, endpoint, or state store never affects its siblings.
async fn supervise_workspace(
    workspace: PathBuf,
    run: WorkspaceWatchRunner,
    retry_delay: WorkspaceRetryDelay,
) {
    let mut failures = 0u32;
    loop {
        match run(workspace.clone()).await {
            Ok(()) => return,
            Err(error) => {
                failures = failures.saturating_add(1);
                let delay = retry_delay(failures);
                tracing::error!(
                    workspace = %workspace.display(),
                    "multiplexed workspace watcher stopped; retrying in {:?}: {error:#}",
                    delay
                );
                tokio::time::sleep(delay).await;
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
