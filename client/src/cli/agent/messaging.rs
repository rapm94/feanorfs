//! Encrypted agent signals: send, notify, ask, presence, and inbox.

use anyhow::Result;
use feanorfs_client::{load_config, AgentInboxQuery, AgentMessageInput, AgentMessageKind, Config};
use feanorfs_common::{
    encode_flow_signal, FlowSignalKind, FlowSignalProfile, PeerDirection, PresenceEntry,
    FLEET_DEFAULT_PRESENCE_TTL_MS,
};
use serde::Deserialize;
use std::collections::BTreeSet;
use std::path::{Path, PathBuf};
use std::time::Duration;

use super::args::{AskArgs, NotifyArgs, SendSignalArgs};
use super::{control_workspace_root, output_json, terminal_line};

pub(super) fn agent_sender(explicit: Option<String>) -> String {
    explicit
        .or_else(|| std::env::var("FEANORFS_AGENT").ok())
        .filter(|value| !value.trim().is_empty())
        .unwrap_or_else(|| "human".to_string())
}

/// Resolve flow recipients across the supplied fleet state directories,
/// deduplicating aliases across directories.
pub(super) fn flow_targets_in(
    dirs: &[&Path],
    downstream: bool,
    upstream: bool,
) -> Result<Vec<String>> {
    if !downstream && !upstream {
        return Ok(vec!["*".to_string()]);
    }
    let direction = if downstream {
        PeerDirection::Downstream
    } else {
        PeerDirection::Upstream
    };
    let mut targets = BTreeSet::new();
    for dir in dirs {
        let registry = feanorfs_agent_core::fleet::list_peers(dir)?;
        for peer in registry.peers {
            if peer.direction == direction {
                targets.insert(peer.alias);
            }
        }
    }
    if targets.is_empty() {
        anyhow::bail!(
            "no {} peers are configured in the fleet registry",
            if downstream { "downstream" } else { "upstream" }
        );
    }
    Ok(targets.into_iter().collect())
}

/// Resolve flow recipients: explicit downstream/upstream peers across global and
/// workspace fleet state, or broadcast.
fn flow_targets(state_dir: &Path, downstream: bool, upstream: bool) -> Result<Vec<String>> {
    match feanorfs_agent_core::workspace_layout::global_state_root() {
        Ok(global) if global != state_dir => {
            flow_targets_in(&[global.as_path(), state_dir], downstream, upstream)
        }
        _ => flow_targets_in(&[state_dir], downstream, upstream),
    }
}

/// Fleet service alias that designates a dedicated signal workspace.
pub(super) const FLEET_SIGNAL_ALIAS: &str = "fleet-signal";

/// The subset of the persisted `PeerConnection` needed to reach the dedicated
/// fleet-signal workspace; the rest of the secret stays unread.
#[derive(Deserialize)]
struct SignalPeerConnection {
    config: Config,
    #[serde(default)]
    base: Option<PathBuf>,
}

/// Resolves the dedicated `fleet-signal` workspace config and optional base path
/// when the local manifest declares the service and its peer secret is a
/// usable connection.
pub(super) fn signal_workspace_config(state_dir: &Path) -> Option<(Config, Option<PathBuf>)> {
    let manifest = feanorfs_agent_core::fleet::load_fleet_manifest(state_dir).ok()?;
    if !manifest
        .services
        .iter()
        .any(|service| service.alias == FLEET_SIGNAL_ALIAS)
    {
        return None;
    }
    let secret =
        feanorfs_agent_core::fleet::load_peer_secret(state_dir, FLEET_SIGNAL_ALIAS).ok()??;
    serde_json::from_str::<SignalPeerConnection>(&secret)
        .ok()
        .map(|connection| (connection.config, connection.base))
}

/// Resolves the first usable `fleet-signal` config across candidate state
/// directories.
pub(super) fn resolve_signal_workspace_config(dirs: &[&Path]) -> Option<(Config, Option<PathBuf>)> {
    dirs.iter().find_map(|dir| signal_workspace_config(dir))
}

fn fleet_signal_workspace_config(workspace_state: &Path) -> Option<(Config, Option<PathBuf>)> {
    match feanorfs_agent_core::workspace_layout::global_state_root() {
        Ok(global) if global != workspace_state => {
            resolve_signal_workspace_config(&[global.as_path(), workspace_state])
        }
        _ => signal_workspace_config(workspace_state),
    }
}

/// Tags `about_workspace` with the local workspace ID when a dedicated
/// `fleet-signal` workspace carries a local `--about` snapshot reference.
pub(super) fn notify_about_workspace(
    explicit: Option<&str>,
    has_about: bool,
    using_signal_workspace: bool,
    local_workspace_id: &str,
) -> Option<String> {
    if let Some(workspace) = explicit {
        return Some(workspace.to_string());
    }
    if using_signal_workspace && has_about {
        return Some(local_workspace_id.to_string());
    }
    None
}

/// Canonicalizes validated presence paths: forward slashes, sorted, deduped.
pub(super) fn canonical_presence_paths(paths: &[String]) -> Result<Vec<String>> {
    let mut canonical = Vec::with_capacity(paths.len());
    for path in paths {
        let normalized = feanorfs_common::normalize_path(path);
        if !feanorfs_common::is_safe_rel_path(&normalized) {
            anyhow::bail!("presence path {path:?} is not a safe workspace-relative path");
        }
        canonical.push(normalized);
    }
    canonical.sort();
    canonical.dedup();
    Ok(canonical)
}

pub(super) fn summarize_paths(paths: &[String], limit: usize) -> String {
    let mut shown: Vec<String> = paths
        .iter()
        .take(limit)
        .map(|path| terminal_line(path))
        .collect();
    if paths.len() > limit {
        shown.push(format!("+{} more", paths.len() - limit));
    }
    shown.join(", ")
}

pub(super) async fn send(current_dir: &Path, json: bool, args: SendSignalArgs) -> Result<()> {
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

pub(super) async fn notify(current_dir: &Path, json: bool, args: NotifyArgs) -> Result<()> {
    let control_root = control_workspace_root(current_dir)?;
    let config = load_config(&control_root)?;
    let state = feanorfs_agent_core::ensure_workspace_state(&control_root)?;
    let signal_config = fleet_signal_workspace_config(&state);
    let (transport_root, transport) = match signal_config.as_ref() {
        Some((sig_cfg, sig_base)) => (sig_base.as_deref().unwrap_or(&control_root), sig_cfg),
        None => (control_root.as_path(), &config),
    };
    let db = crate::open_client_db(transport_root).await?;
    let api = crate::open_api_client(transport_root, transport).await?;
    let ctx = feanorfs_client::SyncCtx::from_config(&api, &db, transport_root, transport)?;
    let sender = agent_sender(None);
    let profile = FlowSignalProfile {
        kind: FlowSignalKind::Notify,
        alias: sender.clone(),
        workspace: config.workspace_id.clone(),
        topic: Some(args.summary),
        about_snapshot: args.about,
        detail: None,
        ttl_ms: None,
        paths: Vec::new(),
    };
    let about_workspace = notify_about_workspace(
        args.about_workspace.as_deref(),
        profile.about_snapshot.is_some(),
        signal_config.is_some(),
        &config.workspace_id,
    );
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
                    about_workspace: about_workspace.clone(),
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

pub(super) async fn ask(current_dir: &Path, json: bool, args: AskArgs) -> Result<()> {
    let control_root = control_workspace_root(current_dir)?;
    let config = load_config(&control_root)?;
    let state = feanorfs_agent_core::ensure_workspace_state(&control_root)?;
    let signal_config = fleet_signal_workspace_config(&state);
    let (transport_root, transport) = match signal_config.as_ref() {
        Some((sig_cfg, sig_base)) => (sig_base.as_deref().unwrap_or(&control_root), sig_cfg),
        None => (control_root.as_path(), &config),
    };
    let db = crate::open_client_db(transport_root).await?;
    let api = crate::open_api_client(transport_root, transport).await?;
    let ctx = feanorfs_client::SyncCtx::from_config(&api, &db, transport_root, transport)?;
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
            paths: Vec::new(),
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

pub(super) async fn presence(current_dir: &Path, json: bool, paths: Vec<String>) -> Result<()> {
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
                let touched = if entry.paths.is_empty() {
                    String::new()
                } else {
                    format!(" [{}]", summarize_paths(&entry.paths, 3))
                };
                println!(
                    "{} @ {} (expires in {}s){}",
                    terminal_line(&entry.alias),
                    terminal_line(&entry.workspace),
                    (entry.expires_at_ms() - now).max(0) / 1000,
                    touched
                );
            }
        }
        return Ok(());
    }
    let touch_paths = canonical_presence_paths(&paths)?;
    let signal_config = fleet_signal_workspace_config(&state);
    let (transport_root, transport) = match signal_config.as_ref() {
        Some((sig_cfg, sig_base)) => (sig_base.as_deref().unwrap_or(&control_root), sig_cfg),
        None => (control_root.as_path(), &config),
    };
    let db = crate::open_client_db(transport_root).await?;
    let api = crate::open_api_client(transport_root, transport).await?;
    let ctx = feanorfs_client::SyncCtx::from_config(&api, &db, transport_root, transport)?;
    let sender = agent_sender(None);
    let entry = PresenceEntry {
        alias: sender.clone(),
        workspace: config.workspace_id.clone(),
        heartbeat_ms: now,
        ttl_ms: FLEET_DEFAULT_PRESENCE_TTL_MS,
        paths: touch_paths.clone(),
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
        paths: touch_paths.clone(),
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
            touch_paths.len(),
            snapshot.entries.len(),
            if snapshot.entries.len() == 1 {
                "y"
            } else {
                "ies"
            },
            &sent.message_id[..8]
        );
        if !touch_paths.is_empty() {
            println!("Touched: {}", summarize_paths(&touch_paths, 5));
        }
    }
    Ok(())
}

pub(super) async fn inbox(
    current_dir: &Path,
    json: bool,
    for_recipient: Option<&str>,
    after: Option<&str>,
    limit: Option<usize>,
) -> Result<()> {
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
