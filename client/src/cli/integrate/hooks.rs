use anyhow::{bail, Context, Result};
use feanorfs_agent_core::fleet::{active_presence, check_path_presence_overlap, read_peer_events};
use feanorfs_common::PeerEventKind;
use std::collections::{BTreeMap, BTreeSet};
use std::path::{Path, PathBuf};

use super::atomic_write_file;
use super::{EnvironmentContext, HostKind};

/// Tools whose writes the guard hook checks.
pub(super) const GUARD_HOOK_MATCHER: &str = "Edit|Write|MultiEdit|NotebookEdit";
pub(super) const GUARD_HOOK_ARGS: &str = "agent guard --hook";
const CLAIM_HOOK_ARGS: &str = "agent guard --hook --claim";
const DONE_HOOK_ARGS: &str = "agent done --hook";

/// Seconds Claude Code allows a claiming or finishing hook; their own waits
/// stay below it (claims 240 s).
const COORDINATION_HOOK_TIMEOUT_SECONDS: u64 = 300;
const HOOK_EVENTS: [&str; 2] = ["PreToolUse", "Stop"];

/// File holding the host's hooks for the scope: Claude Code's
/// `.claude/settings.json` or Codex's `.codex/hooks.json` (same schema;
/// Codex matches `apply_patch` edits as `Edit`/`Write`).
pub(super) fn hook_settings_path(
    host: HostKind,
    env: &EnvironmentContext,
    project: Option<&Path>,
) -> Option<PathBuf> {
    let root = project.unwrap_or(&env.home_dir);
    match host {
        HostKind::Claude => Some(root.join(".claude").join("settings.json")),
        HostKind::Codex => Some(root.join(".codex").join("hooks.json")),
        HostKind::Cursor | HostKind::Gemini | HostKind::OpenCode => None,
    }
}

/// Only events inside this window are worth injecting into a session.
pub(super) const FLEET_HOOK_RECENT_MS: i64 = 15 * 60 * 1000;
const FLEET_HOOK_MAX_EVENTS: usize = 3;
const FLEET_HOOK_MAX_DETAIL_CHARS: usize = 100;

/// Formats the local fleet context injected by an `integrate` session-start or
/// rate-limited `PreToolUse` hook.
///
/// Reads only the workspace and global private `peer-events.json` and
/// workspace `presence.json` through `feanorfs_agent_core::fleet`; it performs
/// no network I/O, so it is safe inside a hook timeout. Returns `None` when the
/// workspace is not configured, either projection is unreadable, or nothing
/// recent/active exists. The result is a bounded 3–5 line summary of recent
/// watched-path changes plus aliases and paths claimed by more than one live
/// agent.
pub(crate) fn format_fleet_hook_context(workspace_root: &Path, now_ms: i64) -> Option<String> {
    let state_dir = feanorfs_agent_core::find_workspace_state(workspace_root)
        .ok()
        .flatten()?;
    let mut all_events = read_peer_events(&state_dir).ok()?.events;
    if let Ok(global_dir) = feanorfs_agent_core::workspace_layout::global_state_root() {
        if global_dir != state_dir {
            if let Ok(global_events) = read_peer_events(&global_dir) {
                all_events.extend(global_events.events);
            }
        }
    }
    let presence = active_presence(&state_dir, now_ms).ok()?;
    let path_overlaps = check_path_presence_overlap(&state_dir, now_ms).unwrap_or_default();

    let mut recent: Vec<_> = all_events
        .iter()
        .filter(|event| {
            event.at_ms <= now_ms && now_ms.saturating_sub(event.at_ms) <= FLEET_HOOK_RECENT_MS
        })
        .collect();
    recent.sort_by(|left, right| {
        right
            .at_ms
            .cmp(&left.at_ms)
            .then_with(|| right.seq.cmp(&left.seq))
    });
    recent.truncate(FLEET_HOOK_MAX_EVENTS);

    let mut workspaces_by_alias: BTreeMap<&str, BTreeSet<&str>> = BTreeMap::new();
    for entry in &presence {
        workspaces_by_alias
            .entry(entry.alias.as_str())
            .or_default()
            .insert(entry.workspace.as_str());
    }
    let overlaps: Vec<(&str, Vec<&str>)> = workspaces_by_alias
        .into_iter()
        .filter(|(_, workspaces)| workspaces.len() > 1)
        .map(|(alias, workspaces)| (alias, workspaces.into_iter().collect()))
        .collect();

    if recent.is_empty() && overlaps.is_empty() && path_overlaps.is_empty() {
        return None;
    }

    let mut lines = vec![format!(
        "FeanorFS fleet: {} recent watched change(s), {} presence overlap(s).",
        recent.len(),
        overlaps.len()
    )];
    for event in &recent {
        let alias = event.alias.as_deref().unwrap_or("peer");
        let detail = event
            .detail
            .as_deref()
            .map(sanitize_hook_text)
            .unwrap_or_else(|| peer_event_label(event.kind).to_string());
        lines.push(format!(
            "- {alias}: {detail} ({} ago)",
            format_hook_age(now_ms, event.at_ms)
        ));
    }
    let mut overlap_parts = Vec::new();
    if !overlaps.is_empty() {
        let joined: String = overlaps
            .iter()
            .take(3)
            .map(|(alias, workspaces)| format!("{alias} in {}", workspaces.join(" + ")))
            .collect::<Vec<_>>()
            .join("; ");
        overlap_parts.push(format!("presence overlap: {joined}"));
    }
    if !path_overlaps.is_empty() {
        let joined: String = path_overlaps
            .iter()
            .take(2)
            .map(|overlap| {
                let aliases = overlap
                    .aliases
                    .iter()
                    .map(|alias| sanitize_hook_text(alias))
                    .collect::<Vec<_>>()
                    .join(" + ");
                format!(
                    "{}: {} ({aliases})",
                    sanitize_hook_text(&overlap.workspace),
                    sanitize_hook_text(&overlap.path)
                )
            })
            .collect::<Vec<_>>()
            .join("; ");
        overlap_parts.push(format!("path overlap: {joined}"));
    }
    if !overlap_parts.is_empty() {
        let joined: String = overlap_parts.join("; ").chars().take(300).collect();
        lines.push(format!("- {joined}."));
    }
    if lines.len() < 3 {
        lines.push("- run `feanorfs agent next` for the full flow view.".to_string());
    }
    Some(lines.join("\n"))
}

fn peer_event_label(kind: PeerEventKind) -> &'static str {
    match kind {
        PeerEventKind::Added => "peer added",
        PeerEventKind::Removed => "peer removed",
        PeerEventKind::Connected => "peer connected",
        PeerEventKind::Disconnected => "peer disconnected",
        PeerEventKind::ManifestUpdated => "manifest updated",
    }
}

fn format_hook_age(now_ms: i64, at_ms: i64) -> String {
    let age_ms = now_ms.saturating_sub(at_ms);
    if age_ms < 1_000 {
        "now".to_string()
    } else if age_ms < 60_000 {
        format!("{}s", age_ms / 1_000)
    } else {
        format!("{}m", age_ms / 60_000)
    }
}

fn sanitize_hook_text(text: &str) -> String {
    let cleaned: String = text
        .chars()
        .filter(|character| !character.is_control())
        .collect();
    let cleaned = cleaned.trim();
    let mut bounded: String = cleaned.chars().take(FLEET_HOOK_MAX_DETAIL_CHARS).collect();
    if cleaned.chars().count() > FLEET_HOOK_MAX_DETAIL_CHARS {
        bounded.push('…');
    }
    bounded
}

pub(super) fn hook_command(exe_path: &Path, args: &str) -> Result<String> {
    let exe = exe_path
        .to_str()
        .with_context(|| format!("executable path is not valid UTF-8: {}", exe_path.display()))?;
    Ok(if exe.contains(char::is_whitespace) {
        format!("\"{exe}\" {args}")
    } else {
        format!("{exe} {args}")
    })
}

/// Whether a hook entry is one FeanorFS installed (guard or done).
fn is_feanorfs_hook(entry: &serde_json::Value) -> bool {
    entry
        .get("hooks")
        .and_then(|hooks| hooks.as_array())
        .is_some_and(|hooks| {
            hooks.iter().any(|hook| {
                hook.get("command")
                    .and_then(|command| command.as_str())
                    .is_some_and(|command| {
                        command.contains("feanorfs")
                            && (command.contains(GUARD_HOOK_ARGS)
                                || command.contains(DONE_HOOK_ARGS))
                    })
            })
        })
}

fn read_settings(path: &Path) -> Result<serde_json::Map<String, serde_json::Value>> {
    if !path.exists() {
        return Ok(serde_json::Map::new());
    }
    let content = std::fs::read_to_string(path)
        .with_context(|| format!("failed to read {}", path.display()))?;
    match serde_json::from_str(&content)
        .with_context(|| format!("invalid JSON in {}", path.display()))?
    {
        serde_json::Value::Object(map) => Ok(map),
        _ => bail!("{} is not a JSON object", path.display()),
    }
}

fn hook_array<'a>(
    root: &'a mut serde_json::Map<String, serde_json::Value>,
    event: &str,
    settings_path: &Path,
) -> Result<&'a mut Vec<serde_json::Value>> {
    root.entry("hooks")
        .or_insert_with(|| serde_json::json!({}))
        .as_object_mut()
        .with_context(|| format!("'hooks' in {} is not an object", settings_path.display()))?
        .entry(event)
        .or_insert_with(|| serde_json::json!([]))
        .as_array_mut()
        .with_context(|| {
            format!(
                "'hooks.{event}' in {} is not an array",
                settings_path.display()
            )
        })
}

/// Installs the guard PreToolUse hook (with `auto_claim`, a claiming guard
/// plus a Stop hook that finishes the agent's work), replacing earlier
/// FeanorFS hooks and preserving every other setting.
pub(super) fn install_guard_hook(
    settings_path: &Path,
    exe_path: &Path,
    auto_claim: bool,
) -> Result<bool> {
    let mut root = read_settings(settings_path)?;
    for event in HOOK_EVENTS {
        hook_array(&mut root, event, settings_path)?.retain(|entry| !is_feanorfs_hook(entry));
    }
    let guard = if auto_claim {
        serde_json::json!({
            "type": "command",
            "command": hook_command(exe_path, CLAIM_HOOK_ARGS)?,
            "timeout": COORDINATION_HOOK_TIMEOUT_SECONDS
        })
    } else {
        serde_json::json!({ "type": "command", "command": hook_command(exe_path, GUARD_HOOK_ARGS)? })
    };
    hook_array(&mut root, "PreToolUse", settings_path)?
        .push(serde_json::json!({ "matcher": GUARD_HOOK_MATCHER, "hooks": [guard] }));
    if auto_claim {
        hook_array(&mut root, "Stop", settings_path)?.push(serde_json::json!({
            "hooks": [{
                "type": "command",
                "command": hook_command(exe_path, DONE_HOOK_ARGS)?,
                "timeout": COORDINATION_HOOK_TIMEOUT_SECONDS
            }]
        }));
    }
    atomic_write_file(
        settings_path,
        serde_json::to_string_pretty(&root)?.as_bytes(),
    )?;
    Ok(true)
}

/// Removes only FeanorFS guard and done hook entries.
pub(super) fn remove_guard_hook(settings_path: &Path) -> Result<bool> {
    if !settings_path.exists() {
        return Ok(false);
    }
    let mut root = read_settings(settings_path)?;
    let mut changed = false;
    for event in HOOK_EVENTS {
        let Some(entries) = root
            .get_mut("hooks")
            .and_then(|hooks| hooks.get_mut(event))
            .and_then(|entries| entries.as_array_mut())
        else {
            continue;
        };
        let before = entries.len();
        entries.retain(|entry| !is_feanorfs_hook(entry));
        changed |= entries.len() != before;
    }
    if changed {
        atomic_write_file(
            settings_path,
            serde_json::to_string_pretty(&root)?.as_bytes(),
        )?;
    }
    Ok(changed)
}
