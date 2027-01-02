use anyhow::{ensure, Context as _, Result};
use feanorfs_agent_core::{agent::VerificationCandidate, ContinuousOwnerLock};
use feanorfs_common::AgentRunOutcome;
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

/// Keep the original reconciliation fields at the top level for JSON callers.
#[derive(Debug, serde::Serialize)]
pub struct RunReport {
    #[serde(flatten)]
    pub reconciliation: LiveFinalOutcome,
    pub outcome: AgentRunOutcome,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub inspected_snapshot: Option<String>,
    pub completed_claims: usize,
}

impl RunReport {
    pub fn exit_code(&self, child_only: bool) -> i32 {
        let child = self.reconciliation.child_exit.unwrap_or(1);
        if child_only || child != 0 {
            return child;
        }
        match self.outcome {
            AgentRunOutcome::Completed | AgentRunOutcome::Verified => 0,
            AgentRunOutcome::Failed => 1,
            AgentRunOutcome::Pending => 3,
            AgentRunOutcome::Blocked => 4,
            AgentRunOutcome::Ambiguous => 5,
        }
    }
}

async fn finish_run(
    core: &super::controller::ControllerCore,
    live: LiveFinalOutcome,
    check: Option<(String, VerificationCandidate)>,
) -> RunReport {
    let mut completed_claims = 0;
    let inspected_snapshot = check.as_ref().map(|(id, _)| id.clone());
    let outcome = if live.child_exit != Some(0) {
        AgentRunOutcome::Failed
    } else if live.attention.is_some() {
        AgentRunOutcome::Blocked
    } else if live.offline
        || !live.settled
        || live.deferred_count != 0
        || live.settled_snapshot.is_none()
    {
        AgentRunOutcome::Pending
    } else {
        let inspected = inspected_snapshot
            .as_deref()
            .or(live.settled_snapshot.as_deref());
        let verified = check.is_some();
        let (summary, verification) = if let Some((id, candidate)) = check {
            let unchanged = (live.settled_snapshot.as_ref() == Some(&id)
                || VerificationCandidate::same_tree(
                    &core.sync_ctx(),
                    &id,
                    live.settled_snapshot.as_deref().unwrap_or_default(),
                )
                .await
                .unwrap_or(false))
                && matches!(
                    tokio::task::spawn_blocking(move || candidate.check_inputs()).await,
                    Ok(Ok(()))
                );
            if !unchanged {
                return RunReport {
                    reconciliation: live,
                    outcome: AgentRunOutcome::Blocked,
                    inspected_snapshot,
                    completed_claims: 0,
                };
            }
            (
                "fixed check passed on pinned snapshot (credential paths excluded)",
                Some(feanorfs_common::WorkVerificationStatus::Passed),
            )
        } else {
            (
                "finished when `agent run` exited; no verification reported",
                None,
            )
        };
        let result = feanorfs_agent_core::finish_work_at(
            &core.sync_ctx(),
            &core.agent,
            Some(summary),
            verification,
            Duration::ZERO,
            inspected,
        )
        .await;
        match result {
            Ok(done) => {
                completed_claims = done.completed.len();
                if verified {
                    AgentRunOutcome::Verified
                } else {
                    AgentRunOutcome::Completed
                }
            }
            Err(error) => {
                tracing::warn!(agent = core.agent, "could not confirm claim completion");
                if feanorfs_agent_core::messages::signal_may_have_been_sent(&error) {
                    AgentRunOutcome::Ambiguous
                } else {
                    AgentRunOutcome::Pending
                }
            }
        }
    };
    RunReport {
        reconciliation: live,
        outcome,
        inspected_snapshot,
        completed_claims,
    }
}

/// Interactive lifecycle for `agent run` with opt-in OS write-boundary confinement.
pub async fn run_agent_interactive_with_run_options(
    workspace_root: &Path,
    name: &str,
    command: &[String],
    options: InteractiveRunOptions,
) -> Result<RunReport> {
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
    let check = if options.verify {
        runtime.core.refresh_before_check().await;
        let prepared = async {
            let id = runtime
                .core
                .settled_snapshot
                .clone()
                .context("settle this agent before running a pinned check")?;
            let candidate = VerificationCandidate::prepare(&runtime.core.sync_ctx(), &id).await?;
            Ok::<_, anyhow::Error>((id, candidate))
        }
        .await;
        Some(prepared.inspect_err(|_| {
            runtime.core.active = false;
            runtime.core.publish_status();
        })?)
    } else {
        None
    };
    let agent_path = check
        .as_ref()
        .map_or(agent_path.as_path(), |(_, candidate)| candidate.path());
    let agent_dir_abs = agent_path
        .canonicalize()
        .unwrap_or_else(|_| agent_path.to_path_buf());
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
        agent_path,
        shared_target_dir.as_deref().filter(|_| !options.verify),
    ) {
        Ok(command_line) => command_line,
        Err(error) => {
            runtime.core.active = false;
            runtime.core.publish_status();
            return Err(error).with_context(|| format!("prepare agent command '{}'", command[0]));
        }
    };
    command_line
        .current_dir(agent_path)
        .env("FEANORFS_AGENT", name)
        .env("FEANORFS_AGENT_DIR", agent_dir_abs)
        .env("FEANORFS_WORKSPACE_ROOT", workspace_abs)
        .stdin(Stdio::inherit())
        .stdout(if options.json {
            Stdio::from(std::io::stderr())
        } else {
            Stdio::inherit()
        })
        .stderr(Stdio::inherit());
    if options.verify {
        super::checker_environment(&mut command_line);
    } else if let Some(target_dir) = &shared_target_dir {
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
        &mut runtime,
        shutdown_rx,
        control_rx,
        generation_tx,
        Some(&mut child),
    )
    .await
    {
        Ok(outcome) => {
            // Keep the exclusive owner through settlement. Another process
            // must not replace the status or start a new task mid-finish.
            let report = finish_run(&runtime.core, outcome, check).await;
            let mut status = runtime.core.current_status();
            status.outcome = Some(report.outcome);
            feanorfs_agent_core::write_continuous_status(workspace_root, name, &status)?;
            if ephemeral
                && matches!(
                    report.outcome,
                    AgentRunOutcome::Completed | AgentRunOutcome::Verified
                )
            {
                let Owner::Interactive(owner) = runtime.core.owner else {
                    unreachable!("interactive runs always own their worktree");
                };
                if let Err(error) = maybe_clean_ephemeral_worktree(
                    workspace_root,
                    name,
                    owner,
                    &report.reconciliation,
                )
                .await
                {
                    tracing::warn!(
                        ?error,
                        agent = name,
                        "ephemeral agent cleanup failed; worktree retained"
                    );
                }
            }
            Ok(report)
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
    owner: ContinuousOwnerLock,
    outcome: &LiveFinalOutcome,
) -> Result<()> {
    match ephemeral_cleanup_gate(outcome) {
        Ok(()) => owner.clean_owned(workspace_root, name).await,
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
