//! Agent workspace lifecycle: spawn, land, refresh, clean, run, hibernate.

use anyhow::Result;
use feanorfs_agent_core::{hibernate_agent, prune_idle_agents};
use feanorfs_client::{
    clean_agent, invalidate_agent_cache, land_agent, load_config, refresh_agent_with_options,
    spawn_agent, AgentCleanResult, RefreshOptions, SpawnResult,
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
    let config = load_config(current_dir)?;
    let db = crate::open_client_db(current_dir).await?;
    let api = crate::open_api_client(current_dir, &config).await?;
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
    let config = load_config(current_dir)?;
    let db = crate::open_client_db(current_dir).await?;
    let api = crate::open_api_client(current_dir, &config).await?;
    let result = land_agent(
        current_dir,
        &db,
        &api,
        &config.workspace_id,
        &name,
        config.encryption_password.as_deref(),
        clean,
        propose,
    )
    .await?;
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
    let config = load_config(current_dir)?;
    let db = crate::open_client_db(current_dir).await?;
    let api = crate::open_api_client(current_dir, &config).await?;
    let result = refresh_agent_with_options(
        current_dir,
        &db,
        &api,
        &config.workspace_id,
        &name,
        config.encryption_password.as_deref(),
        RefreshOptions { replace },
    )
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
    jail: bool,
    readonly: bool,
    command: Vec<String>,
    json: bool,
) -> Result<()> {
    if command.is_empty() {
        anyhow::bail!("`agent run` requires a command after `--`");
    }
    feanorfs_client::agent::validate_name(&name)?;
    if !capabilities.is_empty() {
        crate::cli::coordination::announce_quietly(current_dir, &name, capabilities).await?;
    }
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
    let agent_path = feanorfs_client::agent::agent_dir(current_dir, &name)?;
    if !agent_path.exists() {
        anyhow::bail!(
            "Agent workspace '{name}' not found. Run `feanorfs agent spawn {name}` first."
        );
    }
    let jail_mode = if readonly {
        crate::cli::agent_live::AgentJailMode::ReadOnly
    } else if jail {
        crate::cli::agent_live::AgentJailMode::Worktree
    } else {
        crate::cli::agent_live::AgentJailMode::None
    };
    let outcome = crate::cli::agent_live::run_agent_interactive_with_run_options(
        current_dir,
        &name,
        &command,
        crate::cli::agent_live::InteractiveRunOptions {
            ephemeral,
            jail: jail_mode,
        },
    )
    .await?;
    if json {
        super::output_json(&outcome)?;
    } else {
        eprintln!("{}", render_live_outcome(&name, &outcome));
    }
    if outcome.child_exit == Some(0)
        && outcome.settled
        && !outcome.offline
        && outcome.attention.is_none()
    {
        crate::cli::coordination::finish_quietly(current_dir, &name).await;
    }
    if let Some(code) = outcome.child_exit {
        if code != 0 {
            std::process::exit(code);
        }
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
            "Agent '{name}' finished with changes that have not landed: they are preserved in its worktree. Run `feanorfs agent run {name} -- <command>` again once the hub is reachable and their scope is accepted."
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
