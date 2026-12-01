//! Checkout-free peer reads: ls, find, grep, cat, diff, and watch.

use anyhow::{bail, Context, Result};
use feanorfs_agent_core::fleet::record_peer_event;
use feanorfs_agent_core::objects::{
    is_peer_secret_path, ObjectStore, VirtualGrepBudget, VirtualGrepMatch,
};
use feanorfs_agent_core::{wait_for_head_change, ApiClient, ClientDb, HeadWaitOutcome};
use feanorfs_client::{open_api_client, open_client_db, SyncCtx};
use feanorfs_common::git_baseline::GitBaseline;
use feanorfs_common::{PeerEvent, PeerEventKind, TreeChangeKind, TreeEntry, MAX_TREE_OUTPUT_PATHS};
use serde::Serialize;
use std::collections::HashSet;
use std::io::Write as _;
use std::path::{Path, PathBuf};
use std::time::{Duration, Instant};
use tokio::time::sleep;

use super::fleet_state;
use super::manage::{load_connection, PeerConnection};
use super::now_ms;
use super::terminal_line;

/// Largest file `peer cat` reads into memory in one call.
const MAX_CAT_BYTES: usize = 64 * 1024 * 1024;
/// Largest side of one `peer diff` unified patch.
const MAX_DIFF_BYTES: usize = 8 * 1024 * 1024;
/// First-parent snapshots scanned when locating the Git baseline for `--wip`.
const BASELINE_SCAN_DEPTH: usize = 32;
/// Bounded peer-event detail text.
pub(super) const MAX_EVENT_DETAIL_BYTES: usize = 500;

#[derive(Serialize)]
pub(crate) struct PeerDirEntry {
    pub path: String,
    pub kind: &'static str,
    pub size: u64,
    pub mode: u32,
}

#[derive(Serialize)]
pub(crate) struct PeerDirView {
    pub snapshot: String,
    pub prefix: String,
    pub entries: Vec<PeerDirEntry>,
}

#[derive(Serialize)]
pub(crate) struct PeerFindView {
    pub snapshot: String,
    pub glob: String,
    pub paths: Vec<String>,
}

#[derive(Serialize)]
pub(crate) struct PeerGrepView {
    pub snapshot: String,
    pub pattern: String,
    pub matches: Vec<VirtualGrepMatch>,
}

#[derive(Serialize)]
pub(crate) struct PeerCatView {
    pub path: String,
    pub size: usize,
    pub text: Option<String>,
    pub base64: Option<String>,
    #[serde(skip)]
    pub(crate) raw: Vec<u8>,
}

#[derive(Serialize)]
pub(crate) struct PeerChangeView {
    pub path: String,
    pub kind: TreeChangeKind,
}

#[derive(Serialize)]
pub(crate) struct PeerDiffView {
    pub snapshot: String,
    pub base: String,
    pub patch: Option<String>,
    pub changes: Vec<PeerChangeView>,
}

#[derive(Serialize)]
pub(crate) struct PeerWatchView {
    pub alias: String,
    pub snapshot: Option<String>,
    pub changed: bool,
    pub paths: Vec<String>,
    pub event: Option<PeerEvent>,
}

/// Opens the peer's transport plus the local state store used for CAS caching.
async fn open_peer(
    current_dir: &Path,
    alias: &str,
) -> Result<(ApiClient, ClientDb, PathBuf, PeerConnection)> {
    let state = fleet_state()?;
    let connection = load_connection(&state, alias)?;
    let local = crate::cli::agent::control_workspace_root(current_dir)?;
    let base = connection.base.clone().unwrap_or(local);
    let api = open_api_client(&base, &connection.config).await?;
    let db = open_client_db(&base).await?;
    Ok((api, db, base, connection))
}

async fn snapshot_root(
    store: &ObjectStore<'_, '_>,
    api: &ApiClient,
    workspace: &str,
    at: Option<&str>,
) -> Result<(String, String)> {
    let snapshot_id = match at {
        Some(id) => id.to_string(),
        None => api
            .get_head(workspace)
            .await?
            .context("peer workspace has no snapshots")?,
    };
    let root = store.get_snapshot(&snapshot_id).await?.root;
    Ok((snapshot_id, root))
}

fn join_path(prefix: &str, name: &str) -> String {
    if prefix.is_empty() {
        name.to_string()
    } else {
        format!("{prefix}/{name}")
    }
}

fn entry_kind(entry: &TreeEntry) -> &'static str {
    match &entry.kind {
        feanorfs_common::TreeEntryKind::Dir => "dir",
        feanorfs_common::TreeEntryKind::File => "file",
        feanorfs_common::TreeEntryKind::Conflict { .. } => "conflict",
    }
}

pub(crate) async fn dir_view(
    current_dir: &Path,
    alias: &str,
    prefix: Option<&str>,
    at: Option<&str>,
) -> Result<PeerDirView> {
    let (api, db, base, connection) = open_peer(current_dir, alias).await?;
    let ctx = SyncCtx::from_config(&api, &db, &base, &connection.config)?;
    let store = ObjectStore::new(&ctx);
    let (snapshot, root) = snapshot_root(&store, &api, &connection.config.workspace_id, at).await?;
    let prefix = prefix.unwrap_or("").trim_end_matches('/');
    let mut entries = Vec::new();
    for entry in store.list_dir(&root, prefix).await? {
        let path = join_path(prefix, &entry.name);
        if is_peer_secret_path(&path) {
            continue;
        }
        entries.push(PeerDirEntry {
            path,
            kind: entry_kind(&entry),
            size: entry.size,
            mode: entry.mode,
        });
    }
    entries.sort_by(|left, right| left.path.cmp(&right.path));
    Ok(PeerDirView {
        snapshot,
        prefix: prefix.to_string(),
        entries,
    })
}

pub(super) async fn run_ls(
    current_dir: &Path,
    alias: &str,
    prefix: Option<&str>,
    at: Option<&str>,
    json: bool,
) -> Result<()> {
    let view = dir_view(current_dir, alias, prefix, at).await?;
    if json {
        return super::output_json(&view);
    }
    for entry in &view.entries {
        let suffix = if entry.kind == "dir" { "/" } else { "" };
        println!("{}{}", terminal_line(&entry.path), suffix);
    }
    Ok(())
}

pub(crate) async fn find_view(
    current_dir: &Path,
    alias: &str,
    glob: &str,
    at: Option<&str>,
    limit: usize,
) -> Result<PeerFindView> {
    let (api, db, base, connection) = open_peer(current_dir, alias).await?;
    let ctx = SyncCtx::from_config(&api, &db, &base, &connection.config)?;
    let store = ObjectStore::new(&ctx);
    let (snapshot, root) = snapshot_root(&store, &api, &connection.config.workspace_id, at).await?;
    let paths = store.find_paths(&root, glob, true, limit).await?;
    Ok(PeerFindView {
        snapshot,
        glob: glob.to_string(),
        paths,
    })
}

pub(super) async fn run_find(
    current_dir: &Path,
    alias: &str,
    glob: &str,
    at: Option<&str>,
    limit: usize,
    json: bool,
) -> Result<()> {
    let view = find_view(current_dir, alias, glob, at, limit).await?;
    if json {
        return super::output_json(&view);
    }
    for path in &view.paths {
        println!("{}", terminal_line(path));
    }
    Ok(())
}

pub(crate) async fn grep_view(
    current_dir: &Path,
    alias: &str,
    pattern: &str,
    path: Option<&str>,
    at: Option<&str>,
    limit: usize,
) -> Result<PeerGrepView> {
    let (api, db, base, connection) = open_peer(current_dir, alias).await?;
    let ctx = SyncCtx::from_config(&api, &db, &base, &connection.config)?;
    let store = ObjectStore::new(&ctx);
    let (snapshot, root) = snapshot_root(&store, &api, &connection.config.workspace_id, at).await?;
    let budget = VirtualGrepBudget {
        max_matches: limit.max(1),
        ..VirtualGrepBudget::default()
    };
    let matches = store.grep_tree(&root, pattern, path, true, budget).await?;
    Ok(PeerGrepView {
        snapshot,
        pattern: pattern.to_string(),
        matches,
    })
}

pub(super) async fn run_grep(
    current_dir: &Path,
    alias: &str,
    pattern: &str,
    path: Option<&str>,
    at: Option<&str>,
    limit: usize,
    json: bool,
) -> Result<()> {
    let view = grep_view(current_dir, alias, pattern, path, at, limit).await?;
    if json {
        return super::output_json(&view);
    }
    for hit in &view.matches {
        println!(
            "{}:{}: {}",
            terminal_line(&hit.path),
            hit.line_number,
            terminal_line(&hit.line)
        );
    }
    Ok(())
}

pub(crate) async fn cat_view(
    current_dir: &Path,
    alias: &str,
    path: &str,
    at: Option<&str>,
    allow_secrets: bool,
) -> Result<PeerCatView> {
    if !allow_secrets && is_peer_secret_path(path) {
        bail!(
            "refusing to read peer secret path {path:?}; rerun with --allow-secrets to override \
             the client-side redaction default"
        );
    }
    let (api, db, base, connection) = open_peer(current_dir, alias).await?;
    let ctx = SyncCtx::from_config(&api, &db, &base, &connection.config)?;
    let store = ObjectStore::new(&ctx);
    let (_, root) = snapshot_root(&store, &api, &connection.config.workspace_id, at).await?;
    let entry = store
        .resolve_path(&root, path)
        .await?
        .with_context(|| format!("path {path:?} was not found in the peer snapshot"))?;
    let raw = store.read_entry_bytes(&entry, path, MAX_CAT_BYTES).await?;
    let text = String::from_utf8(raw.clone()).ok();
    let base64 = text.is_none().then(|| {
        use base64::Engine as _;
        base64::engine::general_purpose::STANDARD.encode(&raw)
    });
    Ok(PeerCatView {
        path: path.to_string(),
        size: raw.len(),
        text,
        base64,
        raw,
    })
}

pub(super) async fn run_cat(
    current_dir: &Path,
    alias: &str,
    path: &str,
    at: Option<&str>,
    allow_secrets: bool,
    json: bool,
) -> Result<()> {
    let view = cat_view(current_dir, alias, path, at, allow_secrets).await?;
    if json {
        return super::output_json(&view);
    }
    let mut stdout = std::io::stdout();
    stdout.write_all(&view.raw)?;
    stdout.flush()?;
    Ok(())
}

/// Root of the newest snapshot carrying a Git baseline label at or behind
/// `head`, so `--wip` shows work done since the peer last anchored a commit.
async fn wip_baseline_root(store: &ObjectStore<'_, '_>, head: &str) -> Result<String> {
    let mut cursor = head.to_string();
    for _ in 0..BASELINE_SCAN_DEPTH {
        let snapshot = store.get_snapshot(&cursor).await?;
        if snapshot
            .message
            .as_deref()
            .and_then(GitBaseline::parse)
            .is_some()
        {
            return Ok(snapshot.root);
        }
        match snapshot.parents.first() {
            Some(parent) => cursor = parent.clone(),
            None => break,
        }
    }
    bail!("peer history has no Git baseline label; pass --since <snapshot>")
}

pub(super) fn path_under_prefix(path: &str, prefix: &str) -> bool {
    prefix.is_empty()
        || path == prefix
        || path
            .strip_prefix(prefix)
            .is_some_and(|r| r.starts_with('/'))
}

pub(crate) async fn diff_view(
    current_dir: &Path,
    alias: &str,
    path: Option<&str>,
    since: Option<&str>,
    wip: bool,
) -> Result<PeerDiffView> {
    let (api, db, base, connection) = open_peer(current_dir, alias).await?;
    let ctx = SyncCtx::from_config(&api, &db, &base, &connection.config)?;
    let store = ObjectStore::new(&ctx);
    let (snapshot, head_root) =
        snapshot_root(&store, &api, &connection.config.workspace_id, None).await?;

    let baseline_root = if let Some(since) = since {
        store.get_snapshot(since).await?.root
    } else if wip {
        wip_baseline_root(&store, &snapshot).await?
    } else {
        let head = store.get_snapshot(&snapshot).await?;
        let parent = head
            .parents
            .first()
            .context("peer head has no parent snapshot; pass --since <snapshot>")?;
        store.get_snapshot(parent).await?.root
    };

    let changes = store
        .diff_tree_roots(&baseline_root, &head_root, true)
        .await?;
    let changes = changes
        .into_iter()
        .filter(|change| path.is_none_or(|path| path_under_prefix(&change.path, path)))
        .map(|change| PeerChangeView {
            path: change.path,
            kind: change.kind,
        })
        .collect::<Vec<_>>();

    let patch = match path {
        Some(path) => {
            store
                .unified_diff_path(&baseline_root, &head_root, path, MAX_DIFF_BYTES)
                .await?
        }
        None => None,
    };
    Ok(PeerDiffView {
        snapshot,
        base: baseline_root,
        patch,
        changes,
    })
}

pub(super) async fn run_diff(
    current_dir: &Path,
    alias: &str,
    path: Option<&str>,
    since: Option<&str>,
    wip: bool,
    json: bool,
) -> Result<()> {
    let view = diff_view(current_dir, alias, path, since, wip).await?;
    if json {
        return super::output_json(&view);
    }
    if let Some(patch) = &view.patch {
        print!("{patch}");
        return Ok(());
    }
    if view.changes.is_empty() {
        println!("No changes.");
        return Ok(());
    }
    for change in &view.changes {
        println!("{:?} {}", change.kind, terminal_line(&change.path));
    }
    Ok(())
}

/// Paths matched by the peer's watch (or expose) globs in both snapshots, so
/// deletions are still reported. `None` means every changed path is watched.
async fn watched_paths(
    store: &ObjectStore<'_, '_>,
    before_root: &str,
    after_root: &str,
    globs: &[String],
) -> Result<Option<HashSet<String>>> {
    if globs.is_empty() {
        return Ok(None);
    }
    let mut paths = HashSet::new();
    for glob in globs {
        for root in [before_root, after_root] {
            for path in store
                .find_paths(root, glob, true, MAX_TREE_OUTPUT_PATHS)
                .await?
            {
                paths.insert(path);
            }
        }
    }
    Ok(Some(paths))
}

pub(super) fn summarize_paths(paths: &[String]) -> String {
    let mut detail = String::new();
    for path in paths {
        if !detail.is_empty() {
            if detail.len() + path.len() + 2 > MAX_EVENT_DETAIL_BYTES {
                detail.push_str(", ...");
                break;
            }
            detail.push_str(", ");
        }
        detail.push_str(path);
    }
    if detail.is_empty() {
        "watched paths changed".to_string()
    } else {
        detail
    }
}

pub(crate) async fn watch_view(
    current_dir: &Path,
    alias: &str,
    timeout_secs: u64,
) -> Result<PeerWatchView> {
    let (api, db, base, connection) = open_peer(current_dir, alias).await?;
    let ctx = SyncCtx::from_config(&api, &db, &base, &connection.config)?;
    let store = ObjectStore::new(&ctx);
    let workspace = &connection.config.workspace_id;
    let head = api
        .get_head(workspace)
        .await?
        .context("peer workspace has no snapshots")?;
    let head_root = store.get_snapshot(&head).await?.root;
    let globs = connection.selected_globs();
    let deadline = Instant::now() + Duration::from_secs(timeout_secs.max(1));

    let next = loop {
        let remaining = deadline.saturating_duration_since(Instant::now());
        if remaining.is_zero() {
            break None;
        }
        let wait = remaining.min(Duration::from_millis(feanorfs_agent_core::MAX_HEAD_WAIT_MS));
        match wait_for_head_change(&api, workspace, Some(&head), wait).await? {
            HeadWaitOutcome::Changed(next) => break Some(next),
            HeadWaitOutcome::Unchanged(_) => continue,
            HeadWaitOutcome::Unsupported(_) => {
                sleep(remaining.min(Duration::from_secs(2))).await;
                let current = api.get_head(workspace).await?;
                if current.as_deref() != Some(head.as_str()) {
                    break Some(current);
                }
                continue;
            }
        }
    };

    let Some(Some(next)) = next else {
        return Ok(PeerWatchView {
            alias: alias.to_string(),
            snapshot: Some(head),
            changed: false,
            paths: Vec::new(),
            event: None,
        });
    };
    let next_root = store.get_snapshot(&next).await?.root;
    let changes = store.diff_tree_roots(&head_root, &next_root, true).await?;
    let watched = watched_paths(&store, &head_root, &next_root, globs).await?;
    let paths = changes
        .into_iter()
        .filter(|change| {
            watched
                .as_ref()
                .is_none_or(|set| set.contains(&change.path))
        })
        .map(|change| change.path)
        .collect::<Vec<_>>();

    let event = if paths.is_empty() {
        None
    } else {
        let state = fleet_state()?;
        let detail = summarize_paths(&paths);
        let events = record_peer_event(
            &state,
            PeerEventKind::Connected,
            Some(alias),
            Some(&detail),
            now_ms(),
        )?;
        events.events.last().cloned()
    };
    Ok(PeerWatchView {
        alias: alias.to_string(),
        snapshot: Some(next),
        changed: event.is_some(),
        paths,
        event,
    })
}

pub(super) async fn run_watch(
    current_dir: &Path,
    alias: &str,
    timeout_secs: u64,
    json: bool,
) -> Result<()> {
    let view = watch_view(current_dir, alias, timeout_secs).await?;
    if json {
        return super::output_json(&view);
    }
    if !view.changed {
        println!("No watched peer changes within {timeout_secs}s.");
        return Ok(());
    }
    println!(
        "Peer {alias} changed at snapshot {}:",
        view.snapshot.as_deref().unwrap_or("-")
    );
    for path in &view.paths {
        println!("  {}", terminal_line(path));
    }
    Ok(())
}
