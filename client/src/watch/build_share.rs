//! Hourly block sharing between the build folders of every watched workspace.

use std::path::PathBuf;
use std::sync::{Arc, Mutex, PoisonError};
use std::time::Duration;

/// Leaves login and the first sync alone.
const FIRST_PASS_DELAY: Duration = Duration::from_secs(10 * 60);
const PASS_INTERVAL: Duration = Duration::from_secs(60 * 60);
const OPT_OUT_VARIABLE: &str = "FEANORFS_SHARE_BUILD_FOLDERS";

/// Workspaces the shared watcher currently follows.
pub(super) type WatchedWorkspaces = Arc<Mutex<Vec<PathBuf>>>;

pub(super) fn is_enabled() -> bool {
    enabled_from(std::env::var(OPT_OUT_VARIABLE).ok().as_deref())
}

fn enabled_from(value: Option<&str>) -> bool {
    !matches!(
        value
            .map(|value| value.trim().to_ascii_lowercase())
            .as_deref(),
        Some("0" | "false" | "no" | "off")
    )
}

pub(super) async fn run(workspaces: WatchedWorkspaces) {
    scheduled_pass(&workspaces, FIRST_PASS_DELAY).await;
    loop {
        scheduled_pass(&workspaces, PASS_INTERVAL).await;
    }
}

async fn scheduled_pass(workspaces: &WatchedWorkspaces, delay: Duration) {
    tokio::time::sleep(delay).await;
    let watched = Arc::clone(workspaces);
    let (finished, wait) = tokio::sync::oneshot::channel::<()>();
    // A thread of its own, because the lowered priority stays with it.
    let pass = std::thread::Builder::new()
        .name("build-share".into())
        .spawn(move || {
            lower_priority();
            share_all(&watched);
            drop(finished);
        });
    match pass {
        Ok(_) => {
            let _ = wait.await;
        }
        Err(error) => tracing::warn!("cannot start sharing build folders: {error}"),
    }
}

fn share_all(workspaces: &WatchedWorkspaces) {
    let watched = || {
        workspaces
            .lock()
            .unwrap_or_else(PoisonError::into_inner)
            .clone()
    };
    for workspace in watched() {
        // Opening the state of a stopped workspace would block its retirement.
        if !watched().contains(&workspace) {
            continue;
        }
        match feanorfs_agent_core::share_build_folders(&workspace) {
            Ok(result) if result.files_shared > 0 => tracing::info!(
                workspace = %workspace.display(),
                files = result.files_shared,
                bytes = result.bytes_reclaimed,
                "shared identical build files"
            ),
            Ok(_) => {}
            Err(error) => tracing::warn!(
                workspace = %workspace.display(),
                "sharing build folders failed: {error:#}"
            ),
        }
        // The pass may have taken the state again after the watcher let it go.
        // The list stays locked so that a workspace added now keeps its lease.
        let remaining = workspaces.lock().unwrap_or_else(PoisonError::into_inner);
        if !remaining.contains(&workspace) {
            super::multiplex::release_leases(&remaining);
        }
    }
}

/// Keeps the pass out of the way of builds and foreground work.
fn lower_priority() {
    // SAFETY: both calls only change the scheduling of the calling thread.
    #[cfg(target_os = "macos")]
    unsafe {
        libc::setpriority(libc::PRIO_DARWIN_THREAD, 0, libc::PRIO_DARWIN_BG);
    }
    #[cfg(target_os = "linux")]
    unsafe {
        libc::setpriority(libc::PRIO_PROCESS, 0, 19);
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn only_explicit_values_opt_out() {
        for value in ["0", " false ", "NO", "off"] {
            assert!(!enabled_from(Some(value)), "{value}");
        }
        for value in [None, Some(""), Some("1"), Some("true")] {
            assert!(enabled_from(value), "{value:?}");
        }
    }

    #[tokio::test(start_paused = true)]
    async fn passes_run_after_the_first_delay() {
        let project = tempfile::tempdir().unwrap();
        let state =
            feanorfs_agent_core::workspace_layout::ensure_workspace_state(project.path()).unwrap();
        let worktree = project.path().join("worktree");
        for folder in [project.path(), &worktree] {
            std::fs::create_dir_all(folder.join("node_modules")).unwrap();
        }
        std::fs::write(worktree.join(".git"), "gitdir: /repo/.git/worktrees/one\n").unwrap();
        let watched = Arc::new(Mutex::new(vec![project.path().to_path_buf()]));
        let recorded = state.join("build-share.json");
        let pass = scheduled_pass(&watched, FIRST_PASS_DELAY);
        tokio::pin!(pass);
        tokio::select! {
            _ = &mut pass => panic!("build sharing ran before the first delay"),
            _ = tokio::time::sleep(FIRST_PASS_DELAY - Duration::from_secs(1)) => {}
        }
        assert!(!recorded.exists());
        // Advance only the timer. Await the actual background thread even on a busy host.
        tokio::time::advance(Duration::from_secs(2)).await;
        tokio::time::resume();
        tokio::time::timeout(Duration::from_secs(30), pass)
            .await
            .expect("first scheduled pass did not finish");
        assert_eq!(recorded.exists(), cfg!(unix));
    }
}
