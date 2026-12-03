//! Read-only unified workspace, sync, agent, coordination, and fleet overview.

use std::collections::{BTreeMap, BTreeSet, HashMap, HashSet};
use std::io::Read as _;
use std::path::{Path, PathBuf};
use std::time::Duration;

use serde::Serialize;

use super::peer;
use super::service::{self, BackgroundStatus};
use super::supervisor;
use super::util::{output_json, terminal_line};
use feanorfs_agent_core::fleet::{
    active_presence, check_path_presence_overlap, check_presence_overlap, read_peer_events,
};
use feanorfs_agent_core::git_baseline::read_git_baseline;
use feanorfs_agent_core::local::{
    build_workspace_walker_with_ignore_policy, is_always_excluded, normalize_path_nfc, CacheEntry,
    ClientDb, DEFAULT_IGNORES,
};
use feanorfs_agent_core::{
    agent_identity, find_workspace_state, global_state_root, read_continuous_status, runner_status,
    validate_name, workspace_is_configured, workspace_state_path, RunnerAttention, RunnerPhase,
};
use feanorfs_client::{
    coordination_status, list_recent_workspaces, load_config, open_agent_runtime_db,
    open_client_db, Config, SyncCtx,
};
use feanorfs_common::{
    is_safe_rel_path, normalize_path, now_unix_ms, PeerDirection, PresenceEntry,
    WorkerStatusSnapshot,
};

const MAX_CONFLICT_PATHS: usize = 20;
const MAX_LOCAL_CHANGE_SAMPLES: usize = 10;
const MAX_TOP_ACTIONABLE_ITEMS: usize = 5;
const MAX_WORKER_STATUS_BYTES: u64 = 256 * 1024;
const COORDINATION_TIMEOUT: Duration = Duration::from_secs(5);

#[derive(Debug, Clone, Serialize, PartialEq, Eq)]
pub struct OverviewReport {
    pub configured: bool,
    pub workspace: String,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub workspace_id: Option<String>,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub format_version: Option<u32>,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub git_baseline: Option<GitBaselineOverview>,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub service_status: Option<BackgroundStatus>,
    pub tray_running: bool,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub pending_conflicts: Option<PendingConflictsOverview>,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub local_changes: Option<LocalChangesOverview>,
    pub agents: Vec<AgentOverview>,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub runner: Option<RunnerOverview>,
    pub next_items: usize,
    pub actionable_items: Vec<ActionableItemOverview>,
    pub peers: Vec<PeerOverview>,
    pub recent_peer_events: usize,
    pub active_presence: Vec<PresenceEntry>,
    pub presence_overlaps: Vec<String>,
    pub registered_workspaces: Vec<RegisteredWorkspaceOverview>,
    pub warnings: Vec<String>,
}

#[derive(Debug, Clone, Serialize, PartialEq, Eq)]
pub struct RegisteredWorkspaceOverview {
    pub path: String,
    pub workspace_id: String,
    pub label: String,
    pub active: bool,
}

#[derive(Debug, Clone, Serialize, PartialEq, Eq)]
pub struct GitBaselineOverview {
    #[serde(skip_serializing_if = "Option::is_none")]
    pub branch: Option<String>,
    pub commit: String,
}

#[derive(Debug, Clone, Serialize, PartialEq, Eq)]
pub struct PendingConflictsOverview {
    pub count: usize,
    pub paths: Vec<String>,
}

#[derive(Debug, Clone, Serialize, PartialEq, Eq)]
pub struct LocalChangesOverview {
    pub total: usize,
    pub added: usize,
    pub modified: usize,
    pub deleted: usize,
    pub sample_paths: Vec<String>,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub mirror_state: Option<String>,
}

#[derive(Debug, Clone, Serialize, PartialEq, Eq)]
pub struct AgentOverview {
    pub name: String,
    pub active: bool,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub phase: Option<String>,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub attention: Option<String>,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub dirty_count: Option<usize>,
}

#[derive(Debug, Clone, Serialize, PartialEq, Eq)]
pub struct RunnerOverview {
    pub agent: String,
    pub enabled: bool,
    pub phase: RunnerPhase,
    pub pending_count: usize,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub attention: Option<RunnerAttention>,
}

#[derive(Debug, Clone, Serialize, PartialEq, Eq)]
pub struct ActionableItemOverview {
    pub actor: String,
    pub summary: String,
    pub next_command: String,
}

#[derive(Debug, Clone, Serialize, PartialEq, Eq)]
pub struct PeerOverview {
    pub alias: String,
    pub direction: PeerDirection,
    pub watch_globs: Vec<String>,
}

pub async fn run_overview(current_dir: &Path, json: bool) -> anyhow::Result<()> {
    let report = build_overview(current_dir).await;
    if json {
        output_json(&report)
    } else {
        render_human_to(std::io::stdout().lock(), &report)
    }
}

async fn build_overview(current_dir: &Path) -> OverviewReport {
    let canonical_workspace = current_dir
        .canonicalize()
        .unwrap_or_else(|_| current_dir.to_path_buf());
    let workspace_str = canonical_workspace.display().to_string();
    let mut warnings = Vec::new();
    let tray_running = probe_tray_running(&mut warnings);

    if !workspace_is_configured(&canonical_workspace) {
        return unconfigured_overview(workspace_str, tray_running, warnings);
    }

    let config = match load_config(&canonical_workspace) {
        Ok(config) => config,
        Err(error) => {
            warnings.push(format!("workspace config unavailable: {error:#}"));
            return unconfigured_overview(workspace_str, tray_running, warnings);
        }
    };

    let git_baseline =
        read_git_baseline(&canonical_workspace).map(|baseline| GitBaselineOverview {
            branch: baseline.branch,
            commit: baseline.commit.chars().take(7).collect(),
        });

    let service_status = match service::status_for_workspace(&canonical_workspace) {
        Ok(status) => Some(status),
        Err(error) => {
            warnings.push(format!("service status unavailable: {error:#}"));
            None
        }
    };

    let state_dir = resolve_state_dir(&canonical_workspace, &mut warnings);
    let ignore_policy = state_dir
        .as_deref()
        .and_then(|state| std::fs::read_to_string(state.join("ignore")).ok())
        .unwrap_or_default();

    let db = open_existing_db(&canonical_workspace, state_dir.as_deref(), &mut warnings).await;
    let pending_conflicts = probe_pending_conflicts(db.as_ref(), &mut warnings).await;
    let local_changes = probe_workspace_local_changes(
        &canonical_workspace,
        state_dir.as_deref(),
        db.as_ref(),
        &ignore_policy,
        &mut warnings,
    )
    .await;

    let agents = probe_agents(
        &canonical_workspace,
        state_dir.as_deref(),
        &ignore_policy,
        &mut warnings,
    )
    .await;
    let runner = probe_runner(&canonical_workspace, &mut warnings);

    let (next_items, actionable_items) = probe_coordination(
        &canonical_workspace,
        &config,
        state_dir.as_deref(),
        db.as_ref(),
        &mut warnings,
    )
    .await;

    let (peers, mut recent_peer_events) = probe_peers(&mut warnings).await;
    let global_root = global_state_root().ok();
    if let Some(ws_state) = state_dir.as_deref() {
        if global_root.as_deref() != Some(ws_state) && ws_state.join("peer-events.json").is_file() {
            match read_peer_events(ws_state) {
                Ok(events) => {
                    recent_peer_events = recent_peer_events.saturating_add(events.events.len());
                }
                Err(error) => {
                    warnings.push(format!("workspace peer events unavailable: {error:#}"));
                }
            }
        }
    }

    let (active_presence, presence_overlaps) =
        probe_presence(state_dir.as_deref(), global_root.as_deref(), &mut warnings);

    OverviewReport {
        configured: true,
        workspace: workspace_str,
        workspace_id: Some(config.workspace_id),
        format_version: Some(config.format_version),
        git_baseline,
        service_status,
        tray_running,
        pending_conflicts,
        local_changes,
        agents,
        runner,
        next_items,
        actionable_items,
        peers,
        recent_peer_events,
        active_presence,
        presence_overlaps,
        registered_workspaces: Vec::new(),
        warnings,
    }
}

fn unconfigured_overview(
    workspace: String,
    tray_running: bool,
    mut warnings: Vec<String>,
) -> OverviewReport {
    let registered_workspaces = collect_registered_workspaces(&mut warnings);
    OverviewReport {
        configured: false,
        workspace,
        workspace_id: None,
        format_version: None,
        git_baseline: None,
        service_status: None,
        tray_running,
        pending_conflicts: None,
        local_changes: None,
        agents: Vec::new(),
        runner: None,
        next_items: 0,
        actionable_items: Vec::new(),
        peers: Vec::new(),
        recent_peer_events: 0,
        active_presence: Vec::new(),
        presence_overlaps: Vec::new(),
        registered_workspaces,
        warnings,
    }
}

fn collect_registered_workspaces(warnings: &mut Vec<String>) -> Vec<RegisteredWorkspaceOverview> {
    match list_recent_workspaces() {
        Ok(recent) => recent
            .workspaces
            .into_iter()
            .map(|entry| {
                let active = recent.active.as_deref() == Some(entry.path.as_str());
                RegisteredWorkspaceOverview {
                    path: entry.path,
                    workspace_id: entry.workspace_id,
                    label: entry.label,
                    active,
                }
            })
            .collect(),
        Err(error) => {
            warnings.push(format!("recent workspaces unavailable: {error:#}"));
            Vec::new()
        }
    }
}

fn probe_tray_running(warnings: &mut Vec<String>) -> bool {
    let Ok(exe) = std::env::current_exe() else {
        return false;
    };
    let Some(tray) = service::find_tray_program(&exe) else {
        return false;
    };
    let sup_status = match supervisor::supervisor_job_running() {
        Ok(true) => match supervisor::read_status() {
            Ok(status) => status,
            Err(error) => {
                warnings.push(format!("supervisor status unavailable: {error:#}"));
                None
            }
        },
        Ok(false) => None,
        Err(error) => {
            warnings.push(format!("supervisor tray state unavailable: {error:#}"));
            None
        }
    };
    let state_root = std::env::var_os("HOME")
        .or_else(|| std::env::var_os("USERPROFILE"))
        .map(PathBuf::from)
        .map(|home| home.join(".feanorfs"));
    service::tray_state_at(Some(&tray), state_root.as_deref(), sup_status.as_ref())
        == BackgroundStatus::Running
}

fn resolve_state_dir(workspace: &Path, warnings: &mut Vec<String>) -> Option<PathBuf> {
    match find_workspace_state(workspace) {
        Ok(Some(state)) => Some(state),
        Ok(None) => {
            let legacy = workspace.join(".feanorfs");
            if legacy.join("config.json").is_file() {
                Some(legacy)
            } else {
                match workspace_state_path(workspace) {
                    Ok(state) if state.is_dir() => Some(state),
                    Ok(_) => None,
                    Err(error) => {
                        warnings.push(format!("workspace state unavailable: {error:#}"));
                        None
                    }
                }
            }
        }
        Err(error) => {
            warnings.push(format!("workspace state unavailable: {error:#}"));
            None
        }
    }
}

async fn open_existing_db(
    workspace: &Path,
    state_dir: Option<&Path>,
    warnings: &mut Vec<String>,
) -> Option<ClientDb> {
    let state_dir = state_dir?;
    if !state_dir.join("local_state.json").is_file() {
        return None;
    }
    match open_client_db(workspace).await {
        Ok(db) => Some(db),
        Err(error) => {
            warnings.push(format!("local sync state unavailable: {error:#}"));
            None
        }
    }
}

async fn probe_pending_conflicts(
    db: Option<&ClientDb>,
    warnings: &mut Vec<String>,
) -> Option<PendingConflictsOverview> {
    let Some(db) = db else {
        return Some(PendingConflictsOverview {
            count: 0,
            paths: Vec::new(),
        });
    };
    match db.list_conflict_records().await {
        Ok(records) => {
            let mut paths: Vec<String> = records.into_iter().map(|record| record.path).collect();
            paths.sort();
            let count = paths.len();
            paths.truncate(MAX_CONFLICT_PATHS);
            Some(PendingConflictsOverview { count, paths })
        }
        Err(error) => {
            warnings.push(format!("pending conflicts unavailable: {error:#}"));
            None
        }
    }
}

fn read_worker_mirror_state(state_dir: Option<&Path>) -> Option<String> {
    let path = state_dir?.join("worker-status.json");
    let file = std::fs::File::open(path).ok()?;
    let mut bytes = Vec::new();
    file.take(MAX_WORKER_STATUS_BYTES.saturating_add(1))
        .read_to_end(&mut bytes)
        .ok()?;
    if bytes.len() as u64 > MAX_WORKER_STATUS_BYTES {
        return None;
    }
    let snapshot: WorkerStatusSnapshot = serde_json::from_slice(&bytes).ok()?;
    Some(snapshot.mirror_state)
}

async fn probe_workspace_local_changes(
    workspace: &Path,
    state_dir: Option<&Path>,
    db: Option<&ClientDb>,
    ignore_policy: &str,
    warnings: &mut Vec<String>,
) -> Option<LocalChangesOverview> {
    let cached = match db {
        Some(db) => match db.get_cache_entries().await {
            Ok(entries) => entries,
            Err(error) => {
                warnings.push(format!("local file cache unavailable: {error:#}"));
                return None;
            }
        },
        None => HashMap::new(),
    };
    let workspace_owned = workspace.to_path_buf();
    let ignore_owned = ignore_policy.to_string();
    let mirror_state = read_worker_mirror_state(state_dir);

    match tokio::task::spawn_blocking(move || {
        scan_local_changes_readonly(&workspace_owned, &cached, &ignore_owned, mirror_state)
    })
    .await
    {
        Ok(Ok(changes)) => Some(changes),
        Ok(Err(error)) => {
            warnings.push(format!("local workspace scan unavailable: {error:#}"));
            None
        }
        Err(error) => {
            warnings.push(format!("local workspace scan interrupted: {error:#}"));
            None
        }
    }
}

fn scan_local_changes_readonly(
    root: &Path,
    cached: &HashMap<String, CacheEntry>,
    ignore_policy: &str,
    mirror_state: Option<String>,
) -> anyhow::Result<LocalChangesOverview> {
    let mut added = 0usize;
    let mut modified = 0usize;
    let mut deleted = 0usize;
    let mut seen = HashSet::new();
    let mut sample_paths = BTreeSet::new();

    for result in
        build_workspace_walker_with_ignore_policy(root, false, Some(ignore_policy)).build()
    {
        let entry = result?;
        if !entry
            .file_type()
            .is_some_and(|file_type| file_type.is_file() && !file_type.is_symlink())
        {
            continue;
        }
        let Ok(native_rel) = entry.path().strip_prefix(root) else {
            continue;
        };
        let Some(rel_str) = native_rel.to_str() else {
            continue;
        };
        let Some(path) = portable_rel_path(rel_str) else {
            continue;
        };
        let Ok(metadata) = std::fs::symlink_metadata(entry.path()) else {
            continue;
        };
        if !metadata.file_type().is_file() || metadata.file_type().is_symlink() {
            continue;
        }
        seen.insert(path.clone());

        let size = metadata.len();
        let mtime = modified_millis(&metadata);
        let mode = portable_mode(&metadata);

        match cached.get(&path) {
            None => {
                added = added.saturating_add(1);
                sample_paths.insert(path);
            }
            Some(entry) if entry.deleted_at.is_some() => {
                added = added.saturating_add(1);
                sample_paths.insert(path);
            }
            Some(entry) if !entry.hydrated => {}
            Some(entry) => {
                let mode_changed = cfg!(unix) && entry.mode != mode;
                if entry.size != size || entry.mtime != mtime || mode_changed {
                    modified = modified.saturating_add(1);
                    sample_paths.insert(path);
                }
            }
        }
    }

    let ignore_matcher = build_ignore_matcher(root, ignore_policy);
    for (path, entry) in cached {
        if seen.contains(path) {
            continue;
        }
        if entry.deleted_at.is_some() || !is_path_excluded(Path::new(path), ignore_matcher.as_ref())
        {
            deleted = deleted.saturating_add(1);
            sample_paths.insert(path.clone());
        }
    }

    let total = added.saturating_add(modified).saturating_add(deleted);
    let sample_paths = sample_paths
        .into_iter()
        .take(MAX_LOCAL_CHANGE_SAMPLES)
        .collect();

    Ok(LocalChangesOverview {
        total,
        added,
        modified,
        deleted,
        sample_paths,
        mirror_state,
    })
}

fn build_ignore_matcher(root: &Path, ignore_policy: &str) -> Option<ignore::gitignore::Gitignore> {
    let mut builder = ignore::gitignore::GitignoreBuilder::new(root);
    for pattern in DEFAULT_IGNORES {
        let _ = builder.add_line(None, pattern);
    }
    for line in ignore_policy.lines().map(str::trim) {
        if !line.is_empty() && !line.starts_with('#') {
            let _ = builder.add_line(None, line);
        }
    }
    builder.build().ok()
}

fn is_path_excluded(relative: &Path, matcher: Option<&ignore::gitignore::Gitignore>) -> bool {
    if is_always_excluded(relative) {
        return true;
    }
    let Some(matcher) = matcher else {
        return false;
    };
    let Some(rel_str) = relative.to_str() else {
        return false;
    };
    if matcher.matched(rel_str, false).is_ignore() {
        return true;
    }
    let mut ancestor = relative.parent();
    while let Some(directory) = ancestor {
        if !directory.as_os_str().is_empty() && matcher.matched(directory, true).is_ignore() {
            return true;
        }
        ancestor = directory.parent();
    }
    false
}

fn portable_rel_path(path: &str) -> Option<String> {
    #[cfg(not(windows))]
    if path.contains('\\') {
        return None;
    }
    let normalized = if path.is_ascii() {
        normalize_path(path)
    } else {
        normalize_path_nfc(path)
    };
    is_safe_rel_path(&normalized).then_some(normalized)
}

fn modified_millis(metadata: &std::fs::Metadata) -> i64 {
    metadata
        .modified()
        .ok()
        .and_then(|time| time.duration_since(std::time::UNIX_EPOCH).ok())
        .map(|duration| i64::try_from(duration.as_millis()).unwrap_or(i64::MAX))
        .unwrap_or(0)
}

#[cfg(unix)]
fn portable_mode(metadata: &std::fs::Metadata) -> u32 {
    use std::os::unix::fs::PermissionsExt as _;
    u32::from(metadata.permissions().mode() & 0o111 != 0)
}

#[cfg(not(unix))]
fn portable_mode(_metadata: &std::fs::Metadata) -> u32 {
    0
}

async fn probe_agents(
    workspace: &Path,
    state_dir: Option<&Path>,
    ignore_policy: &str,
    warnings: &mut Vec<String>,
) -> Vec<AgentOverview> {
    let Some(state_dir) = state_dir else {
        return Vec::new();
    };
    let agents_root = state_dir.join("agents");
    let entries = match std::fs::read_dir(&agents_root) {
        Ok(entries) => entries,
        Err(error) if error.kind() == std::io::ErrorKind::NotFound => return Vec::new(),
        Err(error) => {
            warnings.push(format!("agent list unavailable: {error:#}"));
            return Vec::new();
        }
    };

    let mut names = Vec::new();
    for entry in entries.flatten() {
        let Ok(name) = entry.file_name().into_string() else {
            continue;
        };
        if validate_name(&name).is_err() {
            continue;
        }
        if entry.file_type().is_ok_and(|kind| kind.is_dir())
            && agents_root
                .join(&name)
                .join("state/base-snapshot")
                .is_file()
        {
            names.push(name);
        }
    }
    names.sort();

    let mut agents = Vec::with_capacity(names.len());
    for name in names {
        let (active, phase, attention) = match read_continuous_status(workspace, &name) {
            Ok(Some(status)) => {
                let alive = status.active
                    && status
                        .owner_pid
                        .is_none_or(feanorfs_agent_core::lock::pid_alive);
                let attention = status
                    .attention
                    .map(|att| format!("{}: {}", att.reason, att.detail));
                (alive, Some(status.phase.as_str().to_string()), attention)
            }
            Ok(None) => (false, None, None),
            Err(error) => {
                warnings.push(format!("agent '{name}' status unavailable: {error:#}"));
                (false, None, None)
            }
        };

        let dirty_count = probe_agent_dirty_count(workspace, state_dir, &name, ignore_policy).await;
        agents.push(AgentOverview {
            name,
            active,
            phase,
            attention,
            dirty_count,
        });
    }
    agents
}

async fn probe_agent_dirty_count(
    workspace: &Path,
    state_dir: &Path,
    name: &str,
    ignore_policy: &str,
) -> Option<usize> {
    let agent_root = state_dir.join("agents").join(name);
    let runtime_dir = agent_root.join("state/runtime");
    let worktree = agent_root.join("worktree");
    if !runtime_dir.join("local_state.json").is_file() || !worktree.is_dir() {
        return None;
    }
    let db = open_agent_runtime_db(workspace, name).await.ok()?;
    let cached = db.get_cache_entries().await.ok()?;
    let ignore_owned = ignore_policy.to_string();
    tokio::task::spawn_blocking(move || {
        scan_local_changes_readonly(&worktree, &cached, &ignore_owned, None).map(|c| c.total)
    })
    .await
    .ok()
    .and_then(Result::ok)
}

fn probe_runner(workspace: &Path, warnings: &mut Vec<String>) -> Option<RunnerOverview> {
    match runner_status(workspace) {
        Ok(Some(status)) => Some(RunnerOverview {
            agent: status.agent,
            enabled: status.enabled,
            phase: status.phase,
            pending_count: status.pending_count,
            attention: status.attention,
        }),
        Ok(None) => None,
        Err(error) => {
            warnings.push(format!("runner status unavailable: {error:#}"));
            None
        }
    }
}

async fn probe_coordination(
    workspace: &Path,
    config: &Config,
    state_dir: Option<&Path>,
    db: Option<&ClientDb>,
    warnings: &mut Vec<String>,
) -> (usize, Vec<ActionableItemOverview>) {
    let Some(db) = db else {
        return (0, Vec::new());
    };
    if config.is_local_hub() && !state_dir.is_some_and(|dir| dir.join("hub-data").is_dir()) {
        warnings.push("local hub not initialized yet; coordination status skipped".to_string());
        return (0, Vec::new());
    }

    let fut = async {
        let api = crate::open_api_client(workspace, config).await?;
        let ctx = SyncCtx::from_config(&api, db, workspace, config)?;
        let actor = agent_identity(None);
        coordination_status(&ctx, &actor).await
    };

    match tokio::time::timeout(COORDINATION_TIMEOUT, fut).await {
        Ok(Ok(status)) => {
            for warning in &status.warnings {
                warnings.push(warning.clone());
            }
            if status.projection_incomplete && status.warnings.is_empty() {
                warnings.push("coordination projection is incomplete".to_string());
            }
            let next_items = status.next_actions.len();
            let actionable_items = status
                .next_actions
                .into_iter()
                .take(MAX_TOP_ACTIONABLE_ITEMS)
                .map(|action| ActionableItemOverview {
                    actor: action.actor,
                    summary: action.reason,
                    next_command: action.cli,
                })
                .collect();
            (next_items, actionable_items)
        }
        Ok(Err(error)) => {
            warnings.push(format!("coordination unavailable (offline): {error:#}"));
            (0, Vec::new())
        }
        Err(_) => {
            warnings.push("coordination unavailable (timed out)".to_string());
            (0, Vec::new())
        }
    }
}

async fn probe_peers(warnings: &mut Vec<String>) -> (Vec<PeerOverview>, usize) {
    match peer::status_view().await {
        Ok(view) => {
            let peers = view
                .peers
                .into_iter()
                .map(|entry| PeerOverview {
                    alias: entry.alias,
                    direction: entry.direction,
                    watch_globs: entry.watch,
                })
                .collect();
            (peers, view.events.len())
        }
        Err(error) => {
            warnings.push(format!("peer registry unavailable: {error:#}"));
            (Vec::new(), 0)
        }
    }
}

fn probe_presence(
    ws_state: Option<&Path>,
    global_root: Option<&Path>,
    warnings: &mut Vec<String>,
) -> (Vec<PresenceEntry>, Vec<String>) {
    let now_ms = now_unix_ms();
    let mut dirs = Vec::new();
    if let Some(dir) = ws_state {
        dirs.push(dir);
    }
    if let Some(global) = global_root {
        if Some(global) != ws_state && global.join("presence.json").is_file() {
            dirs.push(global);
        }
    }

    let mut by_key: BTreeMap<(String, String), PresenceEntry> = BTreeMap::new();
    let mut overlaps = BTreeSet::new();

    for dir in dirs {
        match active_presence(dir, now_ms) {
            Ok(entries) => {
                for entry in entries {
                    let key = (entry.alias.clone(), entry.workspace.clone());
                    let replace = by_key
                        .get(&key)
                        .is_none_or(|prev| entry.heartbeat_ms >= prev.heartbeat_ms);
                    if replace {
                        by_key.insert(key, entry);
                    }
                }
            }
            Err(error) => warnings.push(format!("fleet presence unavailable: {error:#}")),
        }
        match check_presence_overlap(dir, now_ms) {
            Ok(aliases) => {
                for alias in aliases {
                    overlaps.insert(format!("alias '{alias}' active in multiple workspaces"));
                }
            }
            Err(error) => warnings.push(format!("presence overlap check unavailable: {error:#}")),
        }
        match check_path_presence_overlap(dir, now_ms) {
            Ok(path_overlaps) => {
                for overlap in path_overlaps {
                    overlaps.insert(format!(
                        "path '{}' in {} claimed by {}",
                        overlap.path,
                        overlap.workspace,
                        overlap.aliases.join(", ")
                    ));
                }
            }
            Err(error) => warnings.push(format!(
                "path presence overlap check unavailable: {error:#}"
            )),
        }
    }

    let entries: Vec<PresenceEntry> = by_key.into_values().collect();
    let mut workspaces_by_alias: BTreeMap<&str, BTreeSet<&str>> = BTreeMap::new();
    for entry in &entries {
        workspaces_by_alias
            .entry(entry.alias.as_str())
            .or_default()
            .insert(entry.workspace.as_str());
    }
    for (alias, workspaces) in workspaces_by_alias {
        if workspaces.len() > 1 {
            overlaps.insert(format!("alias '{alias}' active in multiple workspaces"));
        }
    }

    (entries, overlaps.into_iter().collect())
}

fn write_line(writer: &mut impl std::io::Write, line: &str) -> anyhow::Result<bool> {
    match writeln!(writer, "{line}") {
        Ok(()) => Ok(true),
        Err(error) if error.kind() == std::io::ErrorKind::BrokenPipe => Ok(false),
        Err(error) => Err(error.into()),
    }
}

fn finish_writer(writer: &mut impl std::io::Write) -> anyhow::Result<()> {
    match writer.flush() {
        Ok(()) => Ok(()),
        Err(error) if error.kind() == std::io::ErrorKind::BrokenPipe => Ok(()),
        Err(error) => Err(error.into()),
    }
}

fn render_human_to(mut writer: impl std::io::Write, report: &OverviewReport) -> anyhow::Result<()> {
    if !report.configured {
        if !render_unconfigured_human(&mut writer, report)? {
            return Ok(());
        }
        return finish_writer(&mut writer);
    }
    if !render_configured_human(&mut writer, report)? {
        return Ok(());
    }
    finish_writer(&mut writer)
}

fn render_unconfigured_human(
    writer: &mut impl std::io::Write,
    report: &OverviewReport,
) -> anyhow::Result<bool> {
    let tray = if report.tray_running {
        "running"
    } else {
        "stopped"
    };
    for line in [
        "FeanorFS Overview".to_string(),
        "Status:     not configured (folder is not mirrored)".to_string(),
        format!("Folder:     {}", terminal_line(&report.workspace)),
        format!("Tray:       {tray}"),
        String::new(),
    ] {
        if !write_line(writer, &line)? {
            return Ok(false);
        }
    }

    if report.registered_workspaces.is_empty() {
        if !write_line(
            writer,
            "Registered mirrored folders: none on this machine yet.",
        )? {
            return Ok(false);
        }
    } else {
        if !write_line(writer, "Registered mirrored folders:")? {
            return Ok(false);
        }
        for entry in &report.registered_workspaces {
            let marker = if entry.active { "* " } else { "  " };
            let line = format!(
                "  {marker}{} ({})",
                terminal_line(&entry.label),
                terminal_line(&entry.path)
            );
            if !write_line(writer, &line)? {
                return Ok(false);
            }
        }
    }

    if !write_line(writer, "")? {
        return Ok(false);
    }
    if !write_line(
        writer,
        "Next: run `feanorfs start [folder]` to create or resume a mirrored folder.",
    )? {
        return Ok(false);
    }

    render_warnings_section(writer, &report.warnings)
}

fn render_configured_human(
    writer: &mut impl std::io::Write,
    report: &OverviewReport,
) -> anyhow::Result<bool> {
    let id = report.workspace_id.as_deref().unwrap_or("unknown");
    let version = report.format_version.unwrap_or(0);
    let service_label = match report.service_status {
        Some(BackgroundStatus::Running) => "running",
        Some(BackgroundStatus::Stopped) => "stopped",
        Some(BackgroundStatus::NotInstalled) => "not installed",
        None => "unknown",
    };
    let tray_label = if report.tray_running {
        "running"
    } else {
        "stopped"
    };

    if !write_line(writer, "FeanorFS Overview")? {
        return Ok(false);
    }
    if !write_line(
        writer,
        &format!("Workspace:  {}", terminal_line(&report.workspace)),
    )? {
        return Ok(false);
    }
    if !write_line(
        writer,
        &format!("ID:         {} (format v{version})", terminal_line(id)),
    )? {
        return Ok(false);
    }
    if let Some(git) = &report.git_baseline {
        let short = match &git.branch {
            Some(branch) => format!("{}@{}", terminal_line(branch), terminal_line(&git.commit)),
            None => terminal_line(&git.commit),
        };
        if !write_line(writer, &format!("Git:        {short}"))? {
            return Ok(false);
        }
    }
    if !write_line(
        writer,
        &format!("Service:    {service_label} (tray: {tray_label})"),
    )? {
        return Ok(false);
    }

    if !render_sync_section(writer, report)? {
        return Ok(false);
    }
    if !render_agents_section(writer, report)? {
        return Ok(false);
    }
    if !render_coordination_section(writer, report)? {
        return Ok(false);
    }
    if !render_fleet_section(writer, report)? {
        return Ok(false);
    }
    render_warnings_section(writer, &report.warnings)
}

fn render_sync_section(
    writer: &mut impl std::io::Write,
    report: &OverviewReport,
) -> anyhow::Result<bool> {
    if !write_line(writer, "")? || !write_line(writer, "Sync & Conflicts:")? {
        return Ok(false);
    }
    if let Some(local) = &report.local_changes {
        if let Some(state) = &local.mirror_state {
            if !write_line(writer, &format!("  Mirror:    {}", terminal_line(state)))? {
                return Ok(false);
            }
        }
        let summary = if local.total == 0 {
            "clean (no local changes)".to_string()
        } else {
            format!(
                "{} pending ({} added, {} modified, {} deleted)",
                local.total, local.added, local.modified, local.deleted
            )
        };
        if !write_line(writer, &format!("  Local:     {summary}"))? {
            return Ok(false);
        }
        if !local.sample_paths.is_empty() {
            let paths = local
                .sample_paths
                .iter()
                .map(|path| terminal_line(path))
                .collect::<Vec<_>>()
                .join(", ");
            if !write_line(writer, &format!("             {paths}"))? {
                return Ok(false);
            }
        }
    }
    if let Some(conflicts) = &report.pending_conflicts {
        if conflicts.count == 0 {
            if !write_line(writer, "  Conflicts: none")? {
                return Ok(false);
            }
        } else {
            if !write_line(writer, &format!("  Conflicts: {} pending", conflicts.count))? {
                return Ok(false);
            }
            for path in &conflicts.paths {
                if !write_line(writer, &format!("    ! {}", terminal_line(path)))? {
                    return Ok(false);
                }
            }
        }
    }
    Ok(true)
}

fn render_agents_section(
    writer: &mut impl std::io::Write,
    report: &OverviewReport,
) -> anyhow::Result<bool> {
    if !write_line(writer, "")? || !write_line(writer, "Agents & Runner:")? {
        return Ok(false);
    }
    if report.agents.is_empty() {
        if !write_line(writer, "  Agents:    none")? {
            return Ok(false);
        }
    } else {
        if !write_line(writer, &format!("  Agents:    {}", report.agents.len()))? {
            return Ok(false);
        }
        for agent in &report.agents {
            let activity = if agent.active { "active" } else { "inactive" };
            let phase = agent.phase.as_deref().unwrap_or("dormant");
            let dirty = agent
                .dirty_count
                .map(|count| format!(", {count} dirty"))
                .unwrap_or_default();
            let attention = agent
                .attention
                .as_deref()
                .map(|att| format!(" — !{}", terminal_line(att)))
                .unwrap_or_default();
            let line = format!(
                "    - {}: {activity} ({}){dirty}{attention}",
                terminal_line(&agent.name),
                terminal_line(phase)
            );
            if !write_line(writer, &line)? {
                return Ok(false);
            }
        }
    }
    if let Some(runner) = &report.runner {
        let enabled = if runner.enabled {
            "enabled"
        } else {
            "disabled"
        };
        let phase = runner_phase_label(runner.phase);
        let attention = runner
            .attention
            .map(|att| format!(" — !{}", runner_attention_label(att)))
            .unwrap_or_default();
        let line = format!(
            "  Runner:    {} ({enabled}, {phase}, {} pending){attention}",
            terminal_line(&runner.agent),
            runner.pending_count
        );
        if !write_line(writer, &line)? {
            return Ok(false);
        }
    }
    Ok(true)
}

fn render_coordination_section(
    writer: &mut impl std::io::Write,
    report: &OverviewReport,
) -> anyhow::Result<bool> {
    if !write_line(writer, "")? || !write_line(writer, "Coordination:")? {
        return Ok(false);
    }
    if !write_line(
        writer,
        &format!("  Next:      {} actionable item(s)", report.next_items),
    )? {
        return Ok(false);
    }
    for item in &report.actionable_items {
        if !write_line(
            writer,
            &format!(
                "    - [{}] {}",
                terminal_line(&item.actor),
                terminal_line(&item.summary)
            ),
        )? {
            return Ok(false);
        }
        if !write_line(
            writer,
            &format!("      {}", terminal_line(&item.next_command)),
        )? {
            return Ok(false);
        }
    }
    Ok(true)
}

fn render_fleet_section(
    writer: &mut impl std::io::Write,
    report: &OverviewReport,
) -> anyhow::Result<bool> {
    if !write_line(writer, "")? || !write_line(writer, "Fleet & Presence:")? {
        return Ok(false);
    }
    if report.peers.is_empty() {
        if !write_line(writer, "  Peers:     none")? {
            return Ok(false);
        }
    } else {
        if !write_line(writer, &format!("  Peers:     {}", report.peers.len()))? {
            return Ok(false);
        }
        for peer in &report.peers {
            let globs = if peer.watch_globs.is_empty() {
                String::new()
            } else {
                let joined = peer
                    .watch_globs
                    .iter()
                    .map(|glob| terminal_line(glob))
                    .collect::<Vec<_>>()
                    .join(", ");
                format!(" [watching: {joined}]")
            };
            let line = format!(
                "    - {} ({}){globs}",
                terminal_line(&peer.alias),
                direction_label(peer.direction)
            );
            if !write_line(writer, &line)? {
                return Ok(false);
            }
        }
    }
    if !write_line(
        writer,
        &format!(
            "  Events:    {} recent peer event(s)",
            report.recent_peer_events
        ),
    )? {
        return Ok(false);
    }
    if report.active_presence.is_empty() {
        if !write_line(writer, "  Presence:  none")? {
            return Ok(false);
        }
    } else {
        let now_ms = now_unix_ms();
        if !write_line(
            writer,
            &format!("  Presence:  {} active", report.active_presence.len()),
        )? {
            return Ok(false);
        }
        for entry in &report.active_presence {
            let ttl_secs = entry.expires_at_ms().saturating_sub(now_ms).max(0) / 1000;
            let paths = if entry.paths.is_empty() {
                String::new()
            } else {
                let joined = entry
                    .paths
                    .iter()
                    .take(5)
                    .map(|path| terminal_line(path))
                    .collect::<Vec<_>>()
                    .join(", ");
                if entry.paths.len() > 5 {
                    format!(" [{joined}, +{} more]", entry.paths.len() - 5)
                } else {
                    format!(" [{joined}]")
                }
            };
            let line = format!(
                "    - {} @ {} ({ttl_secs}s left){paths}",
                terminal_line(&entry.alias),
                terminal_line(&entry.workspace)
            );
            if !write_line(writer, &line)? {
                return Ok(false);
            }
        }
    }
    for overlap in &report.presence_overlaps {
        if !write_line(writer, &format!("  Overlap:   {}", terminal_line(overlap)))? {
            return Ok(false);
        }
    }
    Ok(true)
}

fn render_warnings_section(
    writer: &mut impl std::io::Write,
    warnings: &[String],
) -> anyhow::Result<bool> {
    if warnings.is_empty() {
        return Ok(true);
    }
    if !write_line(writer, "")? || !write_line(writer, "Warnings:")? {
        return Ok(false);
    }
    for warning in warnings {
        if !write_line(writer, &format!("  ! {}", terminal_line(warning)))? {
            return Ok(false);
        }
    }
    Ok(true)
}

const fn direction_label(direction: PeerDirection) -> &'static str {
    match direction {
        PeerDirection::Upstream => "upstream",
        PeerDirection::Downstream => "downstream",
        PeerDirection::Peer => "peer",
    }
}

const fn runner_phase_label(phase: RunnerPhase) -> &'static str {
    match phase {
        RunnerPhase::Idle => "idle",
        RunnerPhase::Launching => "launching",
        RunnerPhase::Running => "running",
        RunnerPhase::NeedsAttention => "needs_attention",
    }
}

const fn runner_attention_label(attention: RunnerAttention) -> &'static str {
    match attention {
        RunnerAttention::CursorReset => "cursor_reset",
        RunnerAttention::PendingOverflow => "pending_overflow",
        RunnerAttention::AmbiguousExecution => "ambiguous_execution",
        RunnerAttention::DeliveryUnknown => "delivery_unknown",
        RunnerAttention::PreparationFailed => "preparation_failed",
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    struct BrokenPipeAfterNewlines(usize);

    impl std::io::Write for BrokenPipeAfterNewlines {
        fn write(&mut self, buf: &[u8]) -> std::io::Result<usize> {
            if self.0 == 0 {
                return Err(std::io::Error::from(std::io::ErrorKind::BrokenPipe));
            }
            if buf.contains(&b'\n') {
                self.0 = self.0.saturating_sub(1);
            }
            Ok(buf.len())
        }

        fn flush(&mut self) -> std::io::Result<()> {
            Ok(())
        }
    }

    fn sample_configured_report() -> OverviewReport {
        OverviewReport {
            configured: true,
            workspace: "/tmp/example-workspace".to_string(),
            workspace_id: Some("fsw1-example".to_string()),
            format_version: Some(3),
            git_baseline: Some(GitBaselineOverview {
                branch: Some("main".to_string()),
                commit: "1234567".to_string(),
            }),
            service_status: Some(BackgroundStatus::Running),
            tray_running: true,
            pending_conflicts: Some(PendingConflictsOverview {
                count: 1,
                paths: vec!["src/lib.rs".to_string()],
            }),
            local_changes: Some(LocalChangesOverview {
                total: 2,
                added: 1,
                modified: 1,
                deleted: 0,
                sample_paths: vec!["README.md".to_string(), "src/main.rs".to_string()],
                mirror_state: Some("out_of_sync".to_string()),
            }),
            agents: vec![AgentOverview {
                name: "alpha".to_string(),
                active: true,
                phase: Some("idle".to_string()),
                attention: None,
                dirty_count: Some(0),
            }],
            runner: Some(RunnerOverview {
                agent: "alpha".to_string(),
                enabled: true,
                phase: RunnerPhase::Idle,
                pending_count: 1,
                attention: None,
            }),
            next_items: 1,
            actionable_items: vec![ActionableItemOverview {
                actor: "human".to_string(),
                summary: "decide alpha's proposal".to_string(),
                next_command: "feanorfs agent work decide abcdef --kind accept".to_string(),
            }],
            peers: vec![PeerOverview {
                alias: "upstream-repo".to_string(),
                direction: PeerDirection::Upstream,
                watch_globs: vec!["src/**".to_string()],
            }],
            recent_peer_events: 1,
            active_presence: vec![PresenceEntry {
                alias: "human".to_string(),
                workspace: "fsw1-example".to_string(),
                heartbeat_ms: now_unix_ms(),
                ttl_ms: 60_000,
                paths: vec!["src/main.rs".to_string()],
            }],
            presence_overlaps: vec![
                "path 'src/main.rs' in fsw1-example claimed by human, alpha".to_string()
            ],
            registered_workspaces: Vec::new(),
            warnings: vec!["offline warning".to_string()],
        }
    }

    #[test]
    fn human_output_exits_cleanly_on_broken_pipe() {
        let configured = sample_configured_report();
        render_human_to(BrokenPipeAfterNewlines(0), &configured)
            .expect("broken pipe before line 1 exits cleanly");
        render_human_to(BrokenPipeAfterNewlines(3), &configured)
            .expect("broken pipe mid-report exits cleanly");

        let unconfigured = OverviewReport {
            configured: false,
            workspace: "/tmp/unconfigured".to_string(),
            workspace_id: None,
            format_version: None,
            git_baseline: None,
            service_status: None,
            tray_running: false,
            pending_conflicts: None,
            local_changes: None,
            agents: Vec::new(),
            runner: None,
            next_items: 0,
            actionable_items: Vec::new(),
            peers: Vec::new(),
            recent_peer_events: 0,
            active_presence: Vec::new(),
            presence_overlaps: Vec::new(),
            registered_workspaces: vec![RegisteredWorkspaceOverview {
                path: "/tmp/mirrored".to_string(),
                workspace_id: "fsw1-mirrored".to_string(),
                label: "mirrored".to_string(),
                active: true,
            }],
            warnings: Vec::new(),
        };
        render_human_to(BrokenPipeAfterNewlines(0), &unconfigured)
            .expect("broken pipe in unconfigured report exits cleanly");
        render_human_to(BrokenPipeAfterNewlines(2), &unconfigured)
            .expect("broken pipe mid unconfigured report exits cleanly");
    }

    #[test]
    fn unconfigured_and_configured_human_rendering_sanitize_control_chars() {
        let mut report = sample_configured_report();
        report.warnings.push("bad\n\u{1b}[31mwarning".to_string());
        let mut buffer = Vec::new();
        render_human_to(&mut buffer, &report).unwrap();
        let text = String::from_utf8(buffer).unwrap();
        assert!(text.contains("fsw1-example"));
        assert!(text.contains("main@1234567"));
        assert!(text.contains("alpha: active (idle), 0 dirty"));
        assert!(text.contains("upstream-repo (upstream) [watching: src/**]"));
        assert!(text.contains("human @ fsw1-example"));
        assert!(text.contains("bad\\n\\u{1b}[31mwarning"));
        assert!(!text.contains('\u{1b}'));
    }
}
