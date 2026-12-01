use anyhow::{ensure, Context as _, Result};
use feanorfs_agent_core::ContinuousOwnerLock;
use std::path::{Path, PathBuf};
use std::process::{ExitStatus, Stdio};
use std::time::Duration;
use tokio::sync::{mpsc, watch};

use super::controller::{
    prepare_controller, run_controller_loop, Control, LiveFinalOutcome, Owner,
};
use super::{jail, InteractiveRunOptions};
use crate::cli::process_tree;
fn shared_build_cache_enabled(value: Option<&str>) -> bool {
    matches!(
        value
            .map(|value| value.trim().to_ascii_lowercase())
            .as_deref(),
        Some("1" | "true" | "yes")
    )
}

/// Opt-in shared `CARGO_TARGET_DIR` for the interactive child.
///
/// The default leaves every agent worktree isolated. Only an affirmative
/// `FEANORFS_SHARED_BUILD_CACHE`, a Cargo workspace root, and no explicit
/// `CARGO_TARGET_DIR` share the main checkout's target directory.
pub(super) fn shared_build_cache_target_dir(
    value: Option<&str>,
    workspace_root: &Path,
    has_workspace_manifest: bool,
    existing_target_dir: Option<&std::ffi::OsStr>,
) -> Option<PathBuf> {
    if !shared_build_cache_enabled(value)
        || existing_target_dir.is_some()
        || !has_workspace_manifest
    {
        return None;
    }
    Some(workspace_root.join("target"))
}

/// Interactive lifecycle for `agent run` with opt-in OS write-boundary confinement.
pub async fn run_agent_interactive_with_run_options(
    workspace_root: &Path,
    name: &str,
    command: &[String],
    options: InteractiveRunOptions,
) -> Result<LiveFinalOutcome> {
    let ephemeral = options.ephemeral;
    let config = feanorfs_client::load_config(workspace_root)?;
    ensure!(
        config.format_version >= 3,
        "continuous agent reconciliation requires a format-v3 workspace; run `feanorfs migrate` first"
    );
    ensure!(!command.is_empty(), "agent run requires a command");
    let owner = Owner::Interactive(ContinuousOwnerLock::acquire_interactive(
        workspace_root,
        name,
    )?);
    // Complete controller setup before child code can execute. This closes
    // the startup window where an immediate edit-and-exit could be missed and
    // ensures setup failures never leave an unowned child behind.
    let mut runtime =
        prepare_controller(workspace_root.to_path_buf(), name.to_string(), owner).await?;
    let agent_path = feanorfs_agent_core::agent_dir(workspace_root, name)?;
    let agent_dir_abs = agent_path
        .canonicalize()
        .unwrap_or_else(|_| agent_path.clone());
    let workspace_abs = workspace_root
        .canonicalize()
        .context("resolve shared workspace root")?;
    let shared_cache = std::env::var_os("FEANORFS_SHARED_BUILD_CACHE");
    let existing_target_dir = std::env::var_os("CARGO_TARGET_DIR");
    let shared_target_dir = shared_build_cache_target_dir(
        shared_cache.as_deref().and_then(|value| value.to_str()),
        &workspace_abs,
        workspace_abs.join("Cargo.toml").is_file(),
        existing_target_dir.as_deref(),
    );
    let mut command_line = match jail::build_command(
        command,
        options.jail,
        &agent_path,
        shared_target_dir.as_deref(),
    ) {
        Ok(command_line) => command_line,
        Err(error) => {
            runtime.core.active = false;
            runtime.core.publish_status();
            return Err(error).with_context(|| format!("prepare agent command '{}'", command[0]));
        }
    };
    command_line
        .current_dir(&agent_path)
        .env("FEANORFS_AGENT", name)
        .env("FEANORFS_AGENT_DIR", agent_dir_abs)
        .env("FEANORFS_WORKSPACE_ROOT", workspace_abs)
        .stdin(Stdio::inherit())
        .stdout(Stdio::inherit())
        .stderr(Stdio::inherit());
    if let Some(target_dir) = &shared_target_dir {
        command_line.env("CARGO_TARGET_DIR", target_dir);
    }
    let mut child = match InteractiveChild::spawn(&mut command_line) {
        Ok(child) => child,
        Err(error) => {
            runtime.core.active = false;
            runtime.core.publish_status();
            return Err(error).with_context(|| format!("launch agent command '{}'", command[0]));
        }
    };

    let (_shutdown_tx, shutdown_rx) = watch::channel(false);
    let (_control_tx, control_rx) = mpsc::channel::<Control>(4);
    let (generation_tx, _generation_rx) = watch::channel(1u64);
    match run_controller_loop(
        runtime,
        shutdown_rx,
        control_rx,
        generation_tx,
        Some(&mut child),
    )
    .await
    {
        Ok(outcome) => {
            if ephemeral {
                match maybe_clean_ephemeral_worktree(workspace_root, name, &outcome).await {
                    Ok(()) => {}
                    Err(error) => tracing::warn!(
                        ?error,
                        agent = name,
                        "ephemeral agent cleanup failed; worktree retained"
                    ),
                }
            }
            Ok(outcome)
        }
        Err(error) => {
            child.terminate().await;
            Err(error)
        }
    }
}

/// Whether an ephemeral run may remove its worktree.
///
/// A conflict or attention state, offline/unsettled reconciliation, deferred
/// paths, or an unsuccessful child exit all retain the worktree so nothing
/// that still needs review is destroyed.
pub(super) fn ephemeral_cleanup_gate(
    outcome: &LiveFinalOutcome,
) -> std::result::Result<(), &'static str> {
    if outcome.attention.is_some() {
        return Err("conflicts or attention need review");
    }
    if outcome.offline || !outcome.settled {
        return Err("unlanded edits remain");
    }
    if outcome.deferred_count > 0 {
        return Err("deferred paths remain");
    }
    if outcome.child_exit != Some(0) {
        return Err("the agent command did not exit cleanly");
    }
    Ok(())
}

pub(super) async fn maybe_clean_ephemeral_worktree(
    workspace_root: &Path,
    name: &str,
    outcome: &LiveFinalOutcome,
) -> Result<()> {
    match ephemeral_cleanup_gate(outcome) {
        Ok(()) => {
            let db = feanorfs_client::open_client_db(workspace_root).await?;
            feanorfs_agent_core::clean_agent(workspace_root, &db, name).await
        }
        Err(reason) => {
            tracing::info!(agent = name, reason, "retaining ephemeral agent worktree");
            Ok(())
        }
    }
}

/// An interactive child plus an OS-owned process tree. Dropping this value is
/// fail-closed: the direct child and every admitted descendant are signalled.
pub(super) struct InteractiveChild {
    child: Option<tokio::process::Child>,
    process_tree: Option<process_tree::ProcessTree>,
}

impl InteractiveChild {
    pub(super) fn spawn(command: &mut tokio::process::Command) -> std::io::Result<Self> {
        process_tree::configure_process_group(command)?;
        let mut child = command.spawn()?;
        let tree = match process_tree::ProcessTree::adopt_child(&child) {
            Ok(tree) => tree,
            Err(error) => {
                let _ = child.start_kill();
                return Err(error);
            }
        };
        #[cfg(windows)]
        if let Err(error) = tree.release_child(&child) {
            let _ = tree.force_termination();
            let _ = child.start_kill();
            return Err(error);
        }
        Ok(Self {
            child: Some(child),
            process_tree: Some(tree),
        })
    }

    pub(super) async fn wait(&mut self) -> std::io::Result<ExitStatus> {
        let result = self
            .child
            .as_mut()
            .expect("interactive child is present")
            .wait()
            .await;
        self.child.take();
        self.terminate_descendants();
        result
    }

    pub(super) async fn terminate(&mut self) {
        if let Some(tree) = self.process_tree.as_ref() {
            let _ = tree.request_termination();
        }
        if let Some(child) = self.child.as_mut() {
            if tokio::time::timeout(Duration::from_secs(2), child.wait())
                .await
                .is_err()
            {
                if let Some(tree) = self.process_tree.as_ref() {
                    let _ = tree.force_termination();
                }
                let _ = child.start_kill();
                let _ = tokio::time::timeout(Duration::from_secs(1), child.wait()).await;
            }
        }
        self.child.take();
        self.terminate_descendants();
    }

    fn terminate_descendants(&mut self) {
        if let Some(tree) = self.process_tree.take() {
            let _ = tree.force_termination();
        }
    }
}

impl Drop for InteractiveChild {
    fn drop(&mut self) {
        self.terminate_descendants();
        if let Some(child) = self.child.as_mut() {
            let _ = child.start_kill();
        }
    }
}

/// Waits for the interactive child; returns `None` when no child is owned.
pub(super) async fn await_child(
    child: &mut Option<&mut InteractiveChild>,
) -> Option<std::io::Result<ExitStatus>> {
    match child.as_deref_mut() {
        Some(child) => Some(child.wait().await),
        None => None,
    }
}

pub(super) fn exit_status_code(status: ExitStatus) -> i32 {
    if let Some(code) = status.code() {
        return code;
    }
    #[cfg(unix)]
    {
        use std::os::unix::process::ExitStatusExt as _;
        status.signal().map_or(1, |signal| 128 + signal)
    }
    #[cfg(not(unix))]
    1
}
