use clap::{Subcommand, ValueEnum};
use feanorfs_agent_core::{hibernate_agent, prune_idle_agents};
use feanorfs_client::{
    check_agent, clean_agent, invalidate_agent_cache, land_agent, list_agents, load_config,
    refresh_agent_with_options, spawn_agent, AgentCleanResult, AgentInboxQuery, AgentListEntry,
    AgentListOfflineResult, AgentListResult, AgentMessageInput, AgentMessageKind, ApiClient,
    ClientDb, RefreshOptions, SpawnResult,
};
use feanorfs_common::{
    encode_flow_signal, FlowSignalKind, FlowSignalProfile, PeerDirection, PresenceEntry,
    FLEET_DEFAULT_PRESENCE_TTL_MS,
};
use std::path::{Path, PathBuf};
use std::time::Duration;

use super::util::{output_json, terminal_line};

#[derive(Debug, Clone, Copy, ValueEnum)]
pub enum MessageKindArg {
    Request,
    Status,
    Result,
    Blocked,
}

impl From<MessageKindArg> for AgentMessageKind {
    fn from(value: MessageKindArg) -> Self {
        match value {
            MessageKindArg::Request => AgentMessageKind::Request,
            MessageKindArg::Status => AgentMessageKind::Status,
            MessageKindArg::Result => AgentMessageKind::Result,
            MessageKindArg::Blocked => AgentMessageKind::Blocked,
        }
    }
}

struct SendSignalArgs {
    recipient: String,
    kind: MessageKindArg,
    about: Option<String>,
    about_workspace: Option<String>,
    reply_to: Option<String>,
    from: Option<String>,
    body: String,
}

struct NotifyArgs {
    downstream: bool,
    upstream: bool,
    about: Option<String>,
    about_workspace: Option<String>,
    summary: String,
}

struct AskArgs {
    target: Option<String>,
    upstream: bool,
    downstream: bool,
    wait: bool,
    question: String,
}

#[derive(Subcommand)]
pub enum AgentAction {
    /// List agents or preview one agent's changes (read-only)
    Status {
        /// Agent name. If omitted, lists all agents with a one-line summary.
        name: Option<String>,
    },
    /// Spawn a new isolated agent workspace under global FeanorFS state.
    Spawn {
        name: String,
        /// Skip pre-spawn sync (requires folder to match last synced state).
        #[arg(long)]
        no_sync: bool,
        /// Replace an existing agent with the same name.
        #[arg(long)]
        replace: bool,
    },
    /// Integrate agent work into your folder (applies clean changes, registers conflicts).
    #[command(alias = "commit", hide = true)]
    Land {
        name: String,
        /// Remove agent workspace after a successful land.
        #[arg(long)]
        clean: bool,
        /// Write diff3 `.proposed` artifacts for conflicts (never auto-applied).
        #[arg(long)]
        propose: bool,
    },
    /// Pull cloud changes into the agent for paths the agent hasn't edited.
    Refresh {
        name: String,
        #[arg(long)]
        replace: bool,
    },
    /// Remove an agent workspace and its snapshot rows.
    Clean { name: String },
    /// Run a command with the agent workspace as its working directory.
    Run {
        name: String,
        /// Announce a capability of this machine for the agent before the
        /// command starts (repeatable), e.g. `--capability ios-build`.
        #[arg(long = "capability", value_name = "CAPABILITY")]
        capabilities: Vec<String>,
        /// Remove the agent worktree after a clean settled run with no
        /// conflicts or unlanded edits.
        #[arg(long)]
        ephemeral: bool,
        #[arg(trailing_var_arg = true, allow_hyphen_values = true)]
        command: Vec<String>,
    },
    /// Remove regeneratable build artifacts from one dormant agent worktree.
    Hibernate { name: String },
    /// Hibernate agents idle for at least the given number of minutes.
    Prune {
        #[arg(long, default_value_t = 30)]
        idle_minutes: u64,
    },
    /// Send an encrypted agent signal tied to a snapshot (no file changes).
    Send {
        /// Recipient agent name, or `*` to broadcast.
        recipient: String,
        /// Signal kind: request, status, result, or blocked.
        #[arg(long)]
        kind: MessageKindArg,
        /// Snapshot this signal concerns; defaults to the current workspace head.
        #[arg(long)]
        about: Option<String>,
        /// Foreign peer workspace the snapshot belongs to (bounded alias).
        #[arg(long = "about-workspace", value_name = "ALIAS")]
        about_workspace: Option<String>,
        /// Signal snapshot being answered.
        #[arg(long)]
        reply_to: Option<String>,
        /// Explicit sender for controlled automation; otherwise FEANORFS_AGENT or human.
        #[arg(long)]
        from: Option<String>,
        /// Message body (bounded at 8 KiB).
        body: String,
    },
    /// Notify upstream providers or downstream consumers of a WIP change.
    Notify {
        /// Notify downstream consumers.
        #[arg(long, conflicts_with = "upstream")]
        downstream: bool,
        /// Notify upstream providers.
        #[arg(long)]
        upstream: bool,
        /// Snapshot the change is based on.
        #[arg(long)]
        about: Option<String>,
        /// Foreign peer workspace the snapshot belongs to (bounded alias).
        #[arg(long = "about-workspace", value_name = "ALIAS")]
        about_workspace: Option<String>,
        /// One-line change summary.
        summary: String,
    },
    /// Ask one service, or every upstream/downstream peer, a bounded question.
    Ask {
        /// Target service alias. Omit when using `--upstream`/`--downstream`.
        target: Option<String>,
        /// Ask every upstream provider.
        #[arg(long, conflicts_with = "downstream")]
        upstream: bool,
        /// Ask every downstream consumer.
        #[arg(long)]
        downstream: bool,
        /// Wait up to 300 seconds for an answer.
        #[arg(long)]
        wait: bool,
        /// Question about endpoints, payloads, error codes, or business rules.
        question: String,
    },
    /// Record this agent's active presence, or display active fleet presence.
    Presence {
        /// Workspace-relative paths this agent is touching (records presence).
        #[arg(long = "paths", value_name = "PATHS", num_args = 1..)]
        paths: Vec<String>,
    },
    /// Read encrypted agent signals addressed to you.
    Inbox {
        /// Recipient identity; defaults to FEANORFS_AGENT or human.
        #[arg(long = "for")]
        for_recipient: Option<String>,
        /// Previous inbox cursor (workspace head) to read the delta after.
        #[arg(long)]
        after: Option<String>,
        /// Bounded result count; default 50, maximum 1000.
        #[arg(long)]
        limit: Option<usize>,
    },
    /// Show what is in flight across work intent, integrator assignment,
    /// and conflict resolution, with the exact next command for each actor.
    Next {
        /// Agent identity; defaults to FEANORFS_AGENT or human.
        #[arg(long = "for")]
        for_agent: Option<String>,
        /// Block until your own next actions change (a decision arrives,
        /// your edits land), up to `--timeout` seconds. Use instead of
        /// polling when nothing is yours to do.
        #[arg(long)]
        wait: bool,
        /// Seconds to wait with `--wait` (default 300, maximum 600).
        #[arg(long, default_value_t = 300)]
        timeout: u64,
    },
    /// Show which agents advertise which capabilities, or announce this
    /// agent's complete capability set with `--set` (repeatable). Route a
    /// request to the capable agent with `agent send cap:<capability>`.
    Capabilities {
        /// Agent identity; defaults to FEANORFS_AGENT or human.
        #[arg(long = "for")]
        for_agent: Option<String>,
        /// Capability to announce (repeatable; replaces the previous set).
        #[arg(long = "set", value_name = "CAPABILITY")]
        set: Vec<String>,
    },
    /// Claim scope in one call: propose the paths and wait for the
    /// coordinator's decision. Exits 0 when held or accepted, 3 when still
    /// pending, 1 when rejected.
    Claim {
        /// Workspace paths or `dir/**` globs you are about to edit.
        #[arg(required = true)]
        paths: Vec<String>,
        /// Agent identity; defaults to FEANORFS_AGENT or human.
        #[arg(long = "for")]
        for_agent: Option<String>,
        /// Coordinator whose decision to wait for (default human).
        #[arg(long)]
        coordinator: Option<String>,
        /// Seconds to wait for a decision (default 300, maximum 600).
        #[arg(long, default_value_t = 300)]
        timeout: u64,
    },
    /// Finish in one call: wait for your edits to land, then settle and
    /// complete every task you hold.
    Done {
        /// Agent identity; defaults to FEANORFS_AGENT or human.
        #[arg(long = "for")]
        for_agent: Option<String>,
        /// One-line outcome.
        #[arg(long)]
        summary: Option<String>,
        /// Verification you actually ran: passed, failed, or skipped (default).
        #[arg(long)]
        verification: Option<String>,
        /// Seconds to wait for edits to land (default 300, maximum 600).
        #[arg(long, default_value_t = 300)]
        timeout: u64,
        /// Run as a harness Stop hook (reads its JSON payload from stdin).
        #[arg(long)]
        hook: bool,
    },
    /// Act as an automatic coordinator: accept proposals addressed to you
    /// whose scope overlaps no other agent's live scope; overlapping ones
    /// wait until that scope finishes. Nothing is ever rejected.
    Coordinate {
        /// Coordinator identity to decide for (default human).
        #[arg(long = "for")]
        for_agent: Option<String>,
        /// Keep coordinating until interrupted.
        #[arg(long)]
        watch: bool,
    },
    /// Check whether paths may be edited now (other agents' accepted scope,
    /// pending conflicts, superseded integrator attempts). Exits 2 on deny.
    Guard {
        /// Workspace paths (absolute or relative) about to be written.
        paths: Vec<String>,
        /// Agent identity; defaults to FEANORFS_AGENT or human.
        #[arg(long = "for")]
        for_agent: Option<String>,
        /// Also deny paths outside your own accepted scope.
        #[arg(long)]
        require_scope: bool,
        /// Read a harness PreToolUse JSON payload from stdin (Claude Code
        /// hooks); internal errors allow the edit.
        #[arg(long)]
        hook: bool,
        /// Claim unclaimed paths first and wait for the decision, so agents
        /// never run claim themselves.
        #[arg(long)]
        claim: bool,
        /// Seconds a claim may wait (default 240; keep below the hook timeout).
        #[arg(long, default_value_t = 240)]
        claim_timeout: u64,
    },
    /// Random integrator assignment (dispatcher assign/status/revoke/resume
    /// and candidate reply).
    Integrator {
        #[command(subcommand)]
        action: super::integrator::IntegratorAction,
    },
    /// Encrypted work-intent coordination (propose, decide, amend, yield,
    /// settle, complete, block, status).
    Work {
        #[command(subcommand)]
        action: super::work::WorkAction,
    },
    /// Exact-fingerprint automatic conflict resolution (prepare, status,
    /// submit, apply). Submit never applies; apply revalidates every
    /// identity field immediately before a single CAS.
    Resolution {
        #[command(subcommand)]
        action: super::resolution::ResolutionAction,
    },
    /// Configure and control the workspace's unattended agent runner.
    Runner {
        #[command(subcommand)]
        action: super::runner::RunnerAction,
    },
    /// Preview agent changes (legacy — prefer `agent status <name>`)
    #[command(hide = true)]
    Check { name: String },
    /// List agent workspaces (legacy — prefer `agent status`)
    #[command(hide = true)]
    List,
}

pub async fn run(current_dir: &Path, action: AgentAction, json: bool) -> anyhow::Result<()> {
    match action {
        // Read-only views resolve the shared root so live agents (whose cwd is
        // their worktree) can read their own status, as the skill instructs.
        AgentAction::Status { name: Some(name) } | AgentAction::Check { name } => {
            run_agent_check(&control_workspace_root(current_dir)?, &name, json).await?
        }
        AgentAction::Next {
            for_agent,
            wait,
            timeout,
        } => {
            let wait = wait.then(|| std::time::Duration::from_secs(timeout));
            super::coordination::run_next(current_dir, for_agent.as_deref(), wait, json).await?
        }
        AgentAction::Guard {
            paths,
            for_agent,
            require_scope,
            hook,
            claim,
            claim_timeout,
        } => {
            super::coordination::run_guard(
                current_dir,
                super::coordination::GuardArgs {
                    paths,
                    agent: for_agent,
                    require_scope,
                    hook,
                    claim: claim.then(|| feanorfs_client::bounded_wait(Some(claim_timeout))),
                },
                json,
            )
            .await?
        }
        AgentAction::Claim {
            paths,
            for_agent,
            coordinator,
            timeout,
        } => {
            super::coordination::run_claim(
                current_dir,
                for_agent.as_deref(),
                paths,
                coordinator.as_deref(),
                feanorfs_client::bounded_wait(Some(timeout)),
                json,
            )
            .await?
        }
        AgentAction::Done {
            for_agent,
            summary,
            verification,
            timeout,
            hook,
        } => {
            let verification = verification
                .map(|value| {
                    serde_json::from_value(serde_json::Value::String(value.clone())).map_err(|_| {
                        anyhow::anyhow!("--verification must be passed, failed, or skipped")
                    })
                })
                .transpose()?;
            super::coordination::run_done(
                current_dir,
                super::coordination::DoneArgs {
                    agent: for_agent,
                    summary,
                    verification,
                    wait: feanorfs_client::bounded_wait(Some(timeout)),
                    hook,
                },
                json,
            )
            .await?
        }
        AgentAction::Coordinate { for_agent, watch } => {
            super::coordination::run_coordinate(current_dir, for_agent.as_deref(), watch, json)
                .await?
        }
        AgentAction::Integrator { action } => {
            super::integrator::run(current_dir, action, json).await?
        }
        AgentAction::Work { action } => super::work::run(current_dir, action, json).await?,
        AgentAction::Resolution { action } => {
            super::resolution::run(current_dir, action, json).await?
        }
        AgentAction::Runner { action } => {
            let control_root = control_workspace_root(current_dir)?;
            super::runner::run(&control_root, action, json).await?
        }
        AgentAction::Status { name: None } => {
            run_agent_status_list(&control_workspace_root(current_dir)?, json).await?
        }
        AgentAction::List => run_agent_list_legacy(current_dir, json).await?,
        AgentAction::Spawn {
            name,
            no_sync,
            replace,
        } => {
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
                output_json(&SpawnResult {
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
        }
        AgentAction::Land {
            name,
            clean,
            propose,
        } => {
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
                output_json(&result)?;
            } else {
                println!("{}", result.message);
            }
        }
        AgentAction::Refresh { name, replace } => {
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
                output_json(&result)?;
            } else {
                println!("Refreshed: {:?}", result.refreshed);
                if !result.deferred.is_empty() {
                    println!("Deferred overlapping paths: {:?}", result.deferred);
                    println!(
                        "Reconcile those agent-local edits manually, or use `agent refresh {name} --replace` only to discard them in favor of the shared head."
                    );
                }
            }
        }
        AgentAction::Clean { name } => {
            let db = crate::open_client_db(current_dir).await?;
            clean_agent(current_dir, &db, &name).await?;
            if json {
                output_json(&AgentCleanResult { cleaned: name })?;
            } else {
                println!("Agent '{name}' removed.");
            }
        }
        AgentAction::Hibernate { name } => {
            let root = control_workspace_root(current_dir)?;
            let result = hibernate_agent(&root, &name).await?;
            if json {
                output_json(&result)?;
            } else {
                println!(
                    "Agent '{}' hibernated: {} directories removed, {} bytes freed.",
                    result.agent, result.dirs_removed, result.bytes_freed
                );
            }
        }
        AgentAction::Prune { idle_minutes } => {
            let root = control_workspace_root(current_dir)?;
            let idle = Duration::from_secs(idle_minutes.saturating_mul(60));
            let results = prune_idle_agents(&root, idle).await?;
            if json {
                output_json(&results)?;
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
        }
        AgentAction::Capabilities { for_agent, set } => {
            super::coordination::run_capabilities(
                current_dir,
                for_agent.as_deref(),
                (!set.is_empty()).then_some(set),
                json,
            )
            .await?
        }
        AgentAction::Run {
            name,
            capabilities,
            ephemeral,
            command,
        } => {
            if command.is_empty() {
                anyhow::bail!("`agent run` requires a command after `--`");
            }
            feanorfs_client::agent::validate_name(&name)?;
            if !capabilities.is_empty() {
                super::coordination::announce_quietly(current_dir, &name, capabilities).await?;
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
            let outcome = super::agent_live::run_agent_interactive_with_options(
                current_dir,
                &name,
                &command,
                ephemeral,
            )
            .await?;
            if json {
                output_json(&outcome)?;
            } else {
                eprintln!("{}", render_live_outcome(&name, &outcome));
            }
            if outcome.child_exit == Some(0)
                && outcome.settled
                && !outcome.offline
                && outcome.attention.is_none()
            {
                super::coordination::finish_quietly(current_dir, &name).await;
            }
            if let Some(code) = outcome.child_exit {
                if code != 0 {
                    std::process::exit(code);
                }
            }
        }
        AgentAction::Send {
            recipient,
            kind,
            about,
            about_workspace,
            reply_to,
            from,
            body,
        } => {
            run_agent_send(
                current_dir,
                json,
                SendSignalArgs {
                    recipient,
                    kind,
                    about,
                    about_workspace,
                    reply_to,
                    from,
                    body,
                },
            )
            .await?
        }
        AgentAction::Notify {
            downstream,
            upstream,
            about,
            about_workspace,
            summary,
        } => {
            run_agent_notify(
                current_dir,
                json,
                NotifyArgs {
                    downstream,
                    upstream,
                    about,
                    about_workspace,
                    summary,
                },
            )
            .await?
        }
        AgentAction::Ask {
            target,
            upstream,
            downstream,
            wait,
            question,
        } => {
            run_agent_ask(
                current_dir,
                json,
                AskArgs {
                    target,
                    upstream,
                    downstream,
                    wait,
                    question,
                },
            )
            .await?
        }
        AgentAction::Presence { paths } => run_agent_presence(current_dir, json, paths).await?,
        AgentAction::Inbox {
            for_recipient,
            after,
            limit,
        } => {
            run_agent_inbox(
                current_dir,
                json,
                for_recipient.as_deref(),
                after.as_deref(),
                limit,
            )
            .await?
        }
    }
    Ok(())
}
/// Human-readable continuous-run summary: settled, offline, or attention.
fn render_live_outcome(name: &str, outcome: &super::agent_live::LiveFinalOutcome) -> String {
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
            "Agent '{name}' finished offline: changes are preserved. Run `feanorfs agent run {name} -- <command>` again when the hub is reachable to reconcile them."
        )
    } else if outcome.settled {
        format!("Agent '{name}' settled{settled}.")
    } else {
        format!("Agent '{name}' stopped with pending work{settled}.")
    }
}

fn agent_sender(explicit: Option<String>) -> String {
    explicit
        .or_else(|| std::env::var("FEANORFS_AGENT").ok())
        .filter(|value| !value.trim().is_empty())
        .unwrap_or_else(|| "human".to_string())
}

pub(super) fn control_workspace_root(current_dir: &Path) -> anyhow::Result<PathBuf> {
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

async fn run_agent_send(
    current_dir: &Path,
    json: bool,
    args: SendSignalArgs,
) -> anyhow::Result<()> {
    let control_root = control_workspace_root(current_dir)?;
    let config = load_config(&control_root)?;
    let db = crate::open_client_db(&control_root).await?;
    let api = crate::open_api_client(&control_root, &config).await?;
    let ctx = feanorfs_client::SyncCtx::from_config(&api, &db, &control_root, &config)?;
    let sender = agent_sender(args.from);
    let result = feanorfs_client::send_message(
        &ctx,
        AgentMessageInput {
            to: args.recipient.clone(),
            kind: args.kind.into(),
            body: args.body,
            about_snapshot: args.about,
            about_workspace: args.about_workspace,
            reply_to: args.reply_to,
            from: Some(sender),
        },
    )
    .await?;
    if json {
        output_json(&result)?;
    } else {
        let kind_name = AgentMessageKind::from(args.kind).as_str();
        println!(
            "Sent {kind_name} signal {} to '{}' (about {}).",
            &result.message_id[..8],
            args.recipient,
            &result.about_snapshot[..8]
        );
    }
    Ok(())
}

/// Resolve flow recipients: explicit downstream/upstream peers, or broadcast.
fn flow_targets(state_dir: &Path, downstream: bool, upstream: bool) -> anyhow::Result<Vec<String>> {
    if !downstream && !upstream {
        return Ok(vec!["*".to_string()]);
    }
    let direction = if downstream {
        PeerDirection::Downstream
    } else {
        PeerDirection::Upstream
    };
    let registry = feanorfs_agent_core::fleet::list_peers(state_dir)?;
    let targets = registry
        .peers
        .into_iter()
        .filter(|peer| peer.direction == direction)
        .map(|peer| peer.alias)
        .collect::<Vec<_>>();
    if targets.is_empty() {
        anyhow::bail!(
            "no {} peers are configured in the fleet registry",
            if downstream { "downstream" } else { "upstream" }
        );
    }
    Ok(targets)
}

async fn run_agent_notify(current_dir: &Path, json: bool, args: NotifyArgs) -> anyhow::Result<()> {
    let control_root = control_workspace_root(current_dir)?;
    let config = load_config(&control_root)?;
    let state = feanorfs_agent_core::ensure_workspace_state(&control_root)?;
    let db = crate::open_client_db(&control_root).await?;
    let api = crate::open_api_client(&control_root, &config).await?;
    let ctx = feanorfs_client::SyncCtx::from_config(&api, &db, &control_root, &config)?;
    let sender = agent_sender(None);
    let profile = FlowSignalProfile {
        kind: FlowSignalKind::Notify,
        alias: sender.clone(),
        workspace: config.workspace_id.clone(),
        topic: Some(args.summary),
        about_snapshot: args.about,
        detail: None,
        ttl_ms: None,
    };
    let body = encode_flow_signal(&profile)?;
    let mut sent = Vec::new();
    for to in flow_targets(&state, args.downstream, args.upstream)? {
        sent.push(
            feanorfs_client::send_message(
                &ctx,
                AgentMessageInput {
                    to,
                    kind: AgentMessageKind::Status,
                    body: body.clone(),
                    about_snapshot: profile.about_snapshot.clone(),
                    about_workspace: args.about_workspace.clone(),
                    reply_to: None,
                    from: Some(sender.clone()),
                },
            )
            .await?,
        );
    }
    if json {
        output_json(&sent)?;
    } else {
        println!("Sent {} change notification(s).", sent.len());
        for result in &sent {
            println!("  {}", &result.message_id[..8]);
        }
    }
    Ok(())
}

async fn run_agent_ask(current_dir: &Path, json: bool, args: AskArgs) -> anyhow::Result<()> {
    let control_root = control_workspace_root(current_dir)?;
    let config = load_config(&control_root)?;
    let state = feanorfs_agent_core::ensure_workspace_state(&control_root)?;
    let db = crate::open_client_db(&control_root).await?;
    let api = crate::open_api_client(&control_root, &config).await?;
    let ctx = feanorfs_client::SyncCtx::from_config(&api, &db, &control_root, &config)?;
    let sender = agent_sender(None);
    if args.target.is_some() && (args.upstream || args.downstream) {
        anyhow::bail!("pass a target alias or --upstream/--downstream, not both");
    }
    let targets = match args.target {
        Some(target) => vec![target],
        None => flow_targets(&state, args.downstream, args.upstream)?,
    };
    let mut sent = Vec::new();
    for to in &targets {
        let topic = if to == "*" { "fleet" } else { to.as_str() };
        let profile = FlowSignalProfile {
            kind: FlowSignalKind::Ask,
            alias: sender.clone(),
            workspace: config.workspace_id.clone(),
            topic: Some(topic.to_string()),
            about_snapshot: None,
            detail: Some(args.question.clone()),
            ttl_ms: None,
        };
        let body = encode_flow_signal(&profile)?;
        sent.push(
            feanorfs_client::send_message(
                &ctx,
                AgentMessageInput {
                    to: to.clone(),
                    kind: AgentMessageKind::Request,
                    body,
                    about_snapshot: None,
                    about_workspace: None,
                    reply_to: None,
                    from: Some(sender.clone()),
                },
            )
            .await?,
        );
    }
    if args.wait {
        let message_ids = sent
            .iter()
            .map(|result| result.message_id.clone())
            .collect::<Vec<_>>();
        let deadline = std::time::Instant::now() + Duration::from_secs(300);
        loop {
            let inbox = feanorfs_client::inbox(
                &ctx,
                AgentInboxQuery {
                    recipient: sender.clone(),
                    after: None,
                    limit: 100,
                },
            )
            .await?;
            if let Some(answer) = inbox.messages.into_iter().find(|message| {
                message
                    .reply_to
                    .as_deref()
                    .is_some_and(|reply| message_ids.iter().any(|id| id == reply))
            }) {
                if json {
                    output_json(&answer)?;
                } else {
                    println!(
                        "Answer from '{}': {}",
                        terminal_line(&answer.from),
                        terminal_line(&answer.body)
                    );
                }
                return Ok(());
            }
            if std::time::Instant::now() >= deadline {
                anyhow::bail!("no answer arrived within 300 seconds");
            }
            tokio::time::sleep(Duration::from_secs(1)).await;
        }
    }
    if json {
        output_json(&sent)?;
    } else {
        println!("Asked {} peer(s).", sent.len());
        for result in &sent {
            println!("  {}", &result.message_id[..8]);
        }
    }
    Ok(())
}

async fn run_agent_presence(
    current_dir: &Path,
    json: bool,
    paths: Vec<String>,
) -> anyhow::Result<()> {
    let control_root = control_workspace_root(current_dir)?;
    let config = load_config(&control_root)?;
    let state = feanorfs_agent_core::ensure_workspace_state(&control_root)?;
    let now = feanorfs_common::now_unix_ms();
    if paths.is_empty() {
        let entries = feanorfs_agent_core::fleet::active_presence(&state, now)?;
        if json {
            output_json(&entries)?;
        } else if entries.is_empty() {
            println!("No active fleet presence.");
        } else {
            for entry in &entries {
                println!(
                    "{} @ {} (expires in {}s)",
                    terminal_line(&entry.alias),
                    terminal_line(&entry.workspace),
                    (entry.expires_at_ms() - now).max(0) / 1000
                );
            }
        }
        return Ok(());
    }
    for path in &paths {
        if !feanorfs_common::is_safe_rel_path(path) {
            anyhow::bail!("presence path {path:?} is not a safe workspace-relative path");
        }
    }
    let db = crate::open_client_db(&control_root).await?;
    let api = crate::open_api_client(&control_root, &config).await?;
    let ctx = feanorfs_client::SyncCtx::from_config(&api, &db, &control_root, &config)?;
    let sender = agent_sender(None);
    let entry = PresenceEntry {
        alias: sender.clone(),
        workspace: config.workspace_id.clone(),
        heartbeat_ms: now,
        ttl_ms: FLEET_DEFAULT_PRESENCE_TTL_MS,
    };
    let snapshot = feanorfs_agent_core::fleet::update_presence(&state, entry, now)?;
    let profile = FlowSignalProfile {
        kind: FlowSignalKind::Presence,
        alias: sender.clone(),
        workspace: config.workspace_id.clone(),
        topic: None,
        about_snapshot: None,
        detail: None,
        ttl_ms: Some(FLEET_DEFAULT_PRESENCE_TTL_MS),
    };
    let body = encode_flow_signal(&profile)?;
    let sent = feanorfs_client::send_message(
        &ctx,
        AgentMessageInput {
            to: "*".to_string(),
            kind: AgentMessageKind::Status,
            body,
            about_snapshot: None,
            about_workspace: None,
            reply_to: None,
            from: Some(sender.clone()),
        },
    )
    .await?;
    if json {
        output_json(&snapshot)?;
    } else {
        println!(
            "Presence recorded for '{}' across {} path(s); {} active entr{} (signal {}).",
            sender,
            paths.len(),
            snapshot.entries.len(),
            if snapshot.entries.len() == 1 {
                "y"
            } else {
                "ies"
            },
            &sent.message_id[..8]
        );
    }
    Ok(())
}

async fn run_agent_inbox(
    current_dir: &Path,
    json: bool,
    for_recipient: Option<&str>,
    after: Option<&str>,
    limit: Option<usize>,
) -> anyhow::Result<()> {
    let control_root = control_workspace_root(current_dir)?;
    let config = load_config(&control_root)?;
    let db = crate::open_client_db(&control_root).await?;
    let api = crate::open_api_client(&control_root, &config).await?;
    let ctx = feanorfs_client::SyncCtx::from_config(&api, &db, &control_root, &config)?;
    let recipient = agent_sender(for_recipient.map(str::to_string));
    let result = feanorfs_client::inbox(
        &ctx,
        AgentInboxQuery {
            recipient: recipient.clone(),
            after: after.map(str::to_string),
            limit: limit.unwrap_or(50),
        },
    )
    .await?;
    if json {
        output_json(&result)?;
        return Ok(());
    }
    if result.messages.is_empty() {
        println!("No signals for '{recipient}'.");
    } else {
        for message in &result.messages {
            let about = &message.about_snapshot[..8];
            let reply = message
                .reply_to
                .as_deref()
                .map(|id| format!(" reply {}", &id[..8]))
                .unwrap_or_default();
            println!(
                "{} {} -> {} {} about {}{}: {}",
                &message.message_id[..8],
                message.from,
                message.to,
                message.kind.as_str(),
                about,
                reply,
                terminal_line(&message.body)
            );
        }
    }
    if result.cursor_reset {
        println!(
            "Warning: the previous cursor or result bound could not cover all history; older signals may have been missed."
        );
    }
    if !result.cursor.is_empty() {
        println!(
            "New signals since this read: run with --after {} ",
            result.cursor
        );
    }
    Ok(())
}

async fn run_agent_check(current_dir: &Path, name: &str, json: bool) -> anyhow::Result<()> {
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
        output_json(&result)?;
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

async fn run_agent_list_legacy(current_dir: &Path, json: bool) -> anyhow::Result<()> {
    let db = crate::open_client_db(current_dir).await?;
    let names = list_agents(current_dir, &db).await?;
    if json {
        output_json(&AgentListOfflineResult { agents: names })?;
    } else if names.is_empty() {
        println!("No agent workspaces.");
    } else {
        for n in &names {
            println!("  * {n}");
        }
    }
    Ok(())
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
async fn run_agent_status_list(current_dir: &Path, json: bool) -> anyhow::Result<()> {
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
            output_json(&AgentListResult { agents })?;
        } else {
            output_json(&AgentListOfflineResult { agents: names })?;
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
