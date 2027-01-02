//! Agent workspace lifecycle: spawn, land, refresh, clean, run, hibernate.

use anyhow::Result;
use feanorfs_agent_core::{hibernate_agent, prune_idle_agents};
use feanorfs_client::{
    clean_agent, invalidate_agent_cache, land_agent, refresh_agent_with_options, spawn_agent,
    AgentCleanResult, RefreshOptions, SpawnResult,
};
use std::path::{Path, PathBuf};
use std::time::Duration;

use super::terminal_line;

pub(super) async fn spawn(
    current_dir: &Path,
    name: String,
    no_sync: bool,
    replace: bool,
    json: bool,
) -> Result<()> {
    let (config, db, api) = crate::open_workspace(current_dir).await?;
    let count = spawn_agent(
        current_dir,
        &db,
        &api,
        &config.workspace_id,
        &name,
        config.encryption_password.as_deref(),
        no_sync,
        replace,
    )
    .await?;
    if json {
        super::output_json(&SpawnResult {
            agent: name.clone(),
            files_copied: count,
        })?;
    } else {
        let path = feanorfs_agent_core::agent_dir(current_dir, &name)?;
        println!(
            "Agent '{name}' spawned with {count} files at {}",
            path.display()
        );
    }
    Ok(())
}

pub(super) async fn land(
    current_dir: &Path,
    name: String,
    clean: bool,
    propose: bool,
    json: bool,
) -> Result<()> {
    let (_, db, api) = crate::open_workspace(current_dir).await?;
    let result = land_agent(current_dir, &db, &api, &name, clean, propose).await?;
    invalidate_agent_cache(current_dir);
    if json {
        super::output_json(&result)?;
    } else {
        println!("{}", result.message);
    }
    Ok(())
}

pub(super) async fn refresh(
    current_dir: &Path,
    name: String,
    replace: bool,
    json: bool,
) -> Result<()> {
    let (_, db, api) = crate::open_workspace(current_dir).await?;
    let result =
        refresh_agent_with_options(current_dir, &db, &api, &name, RefreshOptions { replace })
            .await?;
    if json {
        super::output_json(&result)?;
    } else {
        println!("Refreshed: {:?}", result.refreshed);
        if !result.deferred.is_empty() {
            println!("Deferred overlapping paths: {:?}", result.deferred);
            println!(
                "Reconcile those agent-local edits manually, or use `agent refresh {name} --replace` only to discard them in favor of the shared head."
            );
        }
    }
    Ok(())
}

pub(super) async fn clean(current_dir: &Path, name: String, json: bool) -> Result<()> {
    let db = crate::open_client_db(current_dir).await?;
    clean_agent(current_dir, &db, &name).await?;
    if json {
        super::output_json(&AgentCleanResult { cleaned: name })?;
    } else {
        println!("Agent '{name}' removed.");
    }
    Ok(())
}

pub(super) async fn hibernate(current_dir: &Path, name: String, json: bool) -> Result<()> {
    let root = control_workspace_root(current_dir)?;
    let result = hibernate_agent(&root, &name).await?;
    if json {
        super::output_json(&result)?;
    } else {
        println!(
            "Agent '{}' hibernated: {} directories removed, {} bytes freed.",
            result.agent, result.dirs_removed, result.bytes_freed
        );
    }
    Ok(())
}

pub(super) async fn prune(current_dir: &Path, idle_minutes: u64, json: bool) -> Result<()> {
    let root = control_workspace_root(current_dir)?;
    let idle = Duration::from_secs(idle_minutes.saturating_mul(60));
    let results = prune_idle_agents(&root, idle).await?;
    if json {
        super::output_json(&results)?;
    } else if results.is_empty() {
        println!("No agents were idle for at least {idle_minutes} minute(s).");
    } else {
        println!("Hibernated {} agent(s):", results.len());
        for result in &results {
            println!(
                "  {}: {} directories removed, {} bytes freed",
                result.agent, result.dirs_removed, result.bytes_freed
            );
        }
    }
    Ok(())
}

pub(super) async fn runner(
    current_dir: &Path,
    action: crate::cli::runner::RunnerAction,
    json: bool,
) -> Result<()> {
    let control_root = control_workspace_root(current_dir)?;
    crate::cli::runner::run(&control_root, action, json).await?;
    Ok(())
}

#[allow(clippy::too_many_arguments)]
pub(super) async fn agent_run(
    current_dir: &Path,
    name: String,
    capabilities: Vec<String>,
    ephemeral: bool,
    child_exit: bool,
    verify: bool,
    jail: bool,
    readonly: bool,
    command: Vec<String>,
    json: bool,
) -> Result<()> {
    if command.is_empty() {
        anyhow::bail!("`agent run` requires a command after `--`");
    }
    feanorfs_client::agent::validate_name(&name)?;
    let workspace_root = current_dir.canonicalize().map_err(|error| {
        anyhow::anyhow!(
            "Could not resolve shared workspace root '{}': {error}",
            current_dir.display()
        )
    })?;
    if !workspace_root.is_dir() {
        anyhow::bail!(
            "Shared workspace root '{}' is not a directory.",
            workspace_root.display()
        );
    }
    let root = feanorfs_agent_core::paths::agent_root(&workspace_root, &name)?;
    match std::fs::symlink_metadata(&root) {
        Err(err) if err.kind() == std::io::ErrorKind::NotFound => {
            let (config, db, api) = crate::open_workspace(&workspace_root).await?;
            spawn_agent(
                &workspace_root,
                &db,
                &api,
                &config.workspace_id,
                &name,
                config.encryption_password.as_deref(),
                false,
                false,
            )
            .await?;
        }
        Ok(metadata) if metadata.is_dir() => {
            feanorfs_agent_core::verify_agent_worktree(&workspace_root, &name)?;
        }
        Ok(_) => anyhow::bail!("agent root must be a real directory"),
        Err(err) => return Err(err.into()),
    }
    if !capabilities.is_empty() {
        crate::cli::coordination::announce_quietly(current_dir, &name, capabilities).await?;
    }
    let jail_mode = if readonly {
        crate::cli::agent_live::AgentJailMode::ReadOnly
    } else if jail {
        crate::cli::agent_live::AgentJailMode::Worktree
    } else {
        crate::cli::agent_live::AgentJailMode::None
    };
    let report = crate::cli::agent_live::run_agent_interactive_with_run_options(
        current_dir,
        &name,
        &command,
        crate::cli::agent_live::InteractiveRunOptions {
            ephemeral,
            verify,
            json,
            jail: jail_mode,
        },
    )
    .await?;
    if json {
        super::output_json(&report)?;
    } else {
        eprintln!("{}", render_live_outcome(&name, &report.reconciliation));
        if report.completed_claims > 0 {
            eprintln!(
                "Completed {} claimed task(s) for '{name}'.",
                report.completed_claims
            );
        }
        match report.outcome {
            feanorfs_common::AgentRunOutcome::Failed =>
                eprintln!("The command failed. Its worktree was retained and no claims were automatically completed."),
            feanorfs_common::AgentRunOutcome::Verified =>
                eprintln!("Verified the snapshot with the configured check (credential paths excluded)."),
            feanorfs_common::AgentRunOutcome::Blocked if verify && report.reconciliation.attention.is_none() =>
                eprintln!("Verification blocked. The candidate changed or its inputs could not be confirmed."),
            feanorfs_common::AgentRunOutcome::Pending if report.reconciliation.settled =>
                eprintln!("Claim completion pending. Inspect `feanorfs agent next --for {name}` before retrying `agent done`."),
            feanorfs_common::AgentRunOutcome::Ambiguous =>
                eprintln!("Claim delivery uncertain. Check `feanorfs agent next --for {name}` before taking any action."),
            _ => {}
        }
    }
    let code = report.exit_code(child_exit);
    if code != 0 {
        std::process::exit(code);
    }
    Ok(())
}

/// Human-readable continuous-run summary: settled, offline, or attention.
fn render_live_outcome(name: &str, outcome: &crate::cli::agent_live::LiveFinalOutcome) -> String {
    let settled = outcome
        .settled_snapshot
        .as_deref()
        .map(|id| format!(" (snapshot {id})"))
        .unwrap_or_default();
    if let Some(attention) = &outcome.attention {
        format!(
            "Agent '{name}' needs attention ({reason}): {detail}",
            reason = terminal_line(&attention.reason),
            detail = terminal_line(&attention.detail)
        )
    } else if outcome.offline {
        format!(
            "Agent '{name}' stopped before reconciliation was confirmed. Its worktree is preserved. Check `feanorfs agent status {name}` and `feanorfs agent next --for {name}` before publishing edits or repeating the command."
        )
    } else if outcome.settled {
        format!("Agent '{name}' settled{settled}.")
    } else {
        format!("Agent '{name}' stopped with pending work{settled}.")
    }
}

pub(crate) fn control_workspace_root(current_dir: &Path) -> anyhow::Result<PathBuf> {
    let Some(value) = std::env::var_os("FEANORFS_WORKSPACE_ROOT") else {
        return Ok(current_dir.to_path_buf());
    };
    let root = PathBuf::from(value);
    if !root.is_absolute() {
        anyhow::bail!(
            "FEANORFS_WORKSPACE_ROOT must be an absolute workspace path; got '{}'. Unset it or rerun `feanorfs agent run` from the shared workspace.",
            root.display()
        );
    }
    let root = root.canonicalize().map_err(|error| {
        anyhow::anyhow!(
            "FEANORFS_WORKSPACE_ROOT '{}' is unavailable: {error}. Unset it or rerun `feanorfs agent run` from the shared workspace.",
            root.display()
        )
    })?;
    if !root.is_dir() {
        anyhow::bail!(
            "FEANORFS_WORKSPACE_ROOT '{}' must identify a workspace directory.",
            root.display()
        );
    }
    Ok(root)
}
