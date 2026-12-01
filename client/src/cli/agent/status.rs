//! Read-only agent status projections.

use anyhow::Result;
use feanorfs_client::{
    check_agent, list_agents, load_config, AgentListEntry, AgentListOfflineResult, AgentListResult,
    ApiClient, ClientDb,
};
use std::path::Path;

use super::terminal_line;

pub(super) async fn run_agent_check(current_dir: &Path, name: &str, json: bool) -> Result<()> {
    let config = load_config(current_dir)?;
    let db = crate::open_client_db(current_dir).await?;
    let api = crate::open_api_client(current_dir, &config).await?;
    let result = check_agent(
        current_dir,
        &db,
        &api,
        &config.workspace_id,
        name,
        config.encryption_password.as_deref(),
    )
    .await?;
    if json {
        super::output_json(&result)?;
    } else {
        println!("Agent '{name}':");
        println!("  Changes to land: {}", result.our_changes.len());
        println!("  Cloud changes:   {}", result.their_changes.len());
        println!("  Needs attention: {}", result.conflicts.len());
        if let Some(live) = &result.live {
            println!("  Live: {}", render_live_line(live));
        }
        if !result.conflict_risk.is_empty() {
            println!("  Consider refresh: {}", result.conflict_risk.join(", "));
        }
        if !result.conflicts.is_empty() {
            println!("  Conflicting paths:");
            for c in &result.conflicts {
                println!("    ! {}", c.path);
            }
        }
    }
    Ok(())
}

/// One bounded human line for the live continuous projection.
fn render_live_line(live: &feanorfs_common::ContinuousAgentStatus) -> String {
    let phase = live.phase.as_str();
    let head = live
        .observed_head
        .as_deref()
        .map(|id| format!(" head={}", id.chars().take(8).collect::<String>()))
        .unwrap_or_default();
    let settled = live
        .settled_snapshot
        .as_deref()
        .map(|id| format!(" settled={}", id.chars().take(8).collect::<String>()))
        .unwrap_or_default();
    let attention = live
        .attention
        .as_ref()
        .map(|attention| {
            format!(
                " !{}: {}",
                terminal_line(&attention.reason),
                terminal_line(&attention.detail)
            )
        })
        .unwrap_or_default();
    format!(
        "{phase}{head}{settled} pending_local={} deferred={}{attention}",
        live.pending_local, live.deferred_count
    )
}

async fn agent_one_line_state(
    current_dir: &Path,
    db: &ClientDb,
    api: &ApiClient,
    workspace_id: &str,
    password: Option<&str>,
    name: &str,
) -> String {
    let live = match feanorfs_agent_core::live_continuous_status(current_dir, name) {
        Ok(Some(status)) if status.active => Some(status),
        _ => None,
    };
    match check_agent(current_dir, db, api, workspace_id, name, password).await {
        Ok(check) => {
            let state = if !check.conflicts.is_empty() {
                format!("{} conflict(s)", check.conflicts.len())
            } else if !check.our_changes.is_empty() {
                format!("{} change(s)", check.our_changes.len())
            } else {
                "clean".into()
            };
            match live {
                Some(live) => format!("{state} [{}]", live.phase.as_str()),
                None => state,
            }
        }
        Err(_) => "(offline)".into(),
    }
}

pub(super) async fn run_agent_status_list(current_dir: &Path, json: bool) -> Result<()> {
    let db = crate::open_client_db(current_dir).await?;
    let names = list_agents(current_dir, &db).await?;

    let enriched = match load_config(current_dir) {
        Ok(config) => match crate::open_api_client(current_dir, &config).await {
            Ok(api) => Some((config, api)),
            Err(_) => None,
        },
        Err(_) => None,
    };

    if json {
        if let Some((config, api)) = enriched {
            let mut agents = Vec::new();
            for name in &names {
                let state = agent_one_line_state(
                    current_dir,
                    &db,
                    &api,
                    &config.workspace_id,
                    config.encryption_password.as_deref(),
                    name,
                )
                .await;
                agents.push(AgentListEntry {
                    name: name.clone(),
                    state,
                });
            }
            super::output_json(&AgentListResult { agents })?;
        } else {
            super::output_json(&AgentListOfflineResult { agents: names })?;
        }
    } else if names.is_empty() {
        println!("No agent workspaces.");
    } else if let Some((config, api)) = enriched {
        for name in &names {
            let state = agent_one_line_state(
                current_dir,
                &db,
                &api,
                &config.workspace_id,
                config.encryption_password.as_deref(),
                name,
            )
            .await;
            println!("  {name}: {state}");
        }
    } else {
        for name in &names {
            println!("  {name}");
        }
    }
    Ok(())
}
