//! Linked peer workspaces, the fleet flow graph, and fleet manifests.
//!
//! Peers are read without a checkout: every verb resolves the peer's snapshot
//! root and then uses the checkout-free `ObjectStore` reads (`resolve_path`,
//! `list_dir`, `find_paths`, `grep_tree`, `read_entry_bytes`, `diff_tree_roots`).
//! Peer secrets (E2EE key, hub token, relay route) live only in the credential
//! store through `fleet::set_peer_secret`; `peers.json` holds an opaque
//! reference and never the secret itself.

use anyhow::{bail, ensure, Context, Result};
use clap::{Subcommand, ValueEnum};
use feanorfs_agent_core::fleet::{
    add_peer, build_flow_view, list_peers, load_fleet_manifest, load_peer_secret, read_peer_events,
    record_peer_event, remove_peer, save_fleet_manifest, set_peer_secret,
};
use feanorfs_agent_core::objects::{
    is_peer_secret_path, ObjectStore, VirtualGrepBudget, VirtualGrepMatch,
};
use feanorfs_agent_core::{wait_for_head_change, ApiClient, ClientDb, HeadWaitOutcome};
use feanorfs_client::{load_config, open_api_client, open_client_db, Config, SyncCtx};
use feanorfs_common::git_baseline::GitBaseline;
use feanorfs_common::{
    decode_invite, is_valid_workspace_ref, FleetManifest, FleetService, PeerDirection, PeerEntry,
    PeerEvent, PeerEventKind, TreeChangeKind, TreeEntry, WorkspaceInvite, MAX_TREE_OUTPUT_PATHS,
};
use serde::{Deserialize, Serialize};
use std::collections::HashSet;
use std::io::Write as _;
use std::path::{Path, PathBuf};
use std::time::{Duration, Instant, SystemTime, UNIX_EPOCH};
use tokio::time::sleep;

use super::util::{output_json, terminal_line};

/// Largest file `peer cat` reads into memory in one call.
const MAX_CAT_BYTES: usize = 64 * 1024 * 1024;
/// Largest side of one `peer diff` unified patch.
const MAX_DIFF_BYTES: usize = 8 * 1024 * 1024;
/// First-parent snapshots scanned when locating the Git baseline for `--wip`.
const BASELINE_SCAN_DEPTH: usize = 32;
/// Bounded peer-event detail text.
const MAX_EVENT_DETAIL_BYTES: usize = 500;
/// A joined manifest file is small topology, never content.
const MAX_MANIFEST_FILE_BYTES: u64 = 1024 * 1024;
/// Service alias used for an optional dedicated fleet signal workspace.
const SIGNAL_SERVICE_ALIAS: &str = "fleet-signal";

/// Direction of a peer relationship relative to this workspace.
#[derive(Debug, Clone, Copy, Default, PartialEq, Eq, ValueEnum)]
pub enum DirectionArg {
    /// This workspace consumes work from the peer.
    Upstream,
    /// This workspace feeds work to the peer.
    Downstream,
    /// Symmetric collaboration.
    #[default]
    Peer,
}

impl std::fmt::Display for DirectionArg {
    fn fmt(&self, formatter: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        formatter.write_str(match self {
            Self::Upstream => "upstream",
            Self::Downstream => "downstream",
            Self::Peer => "peer",
        })
    }
}

impl From<DirectionArg> for PeerDirection {
    fn from(direction: DirectionArg) -> Self {
        match direction {
            DirectionArg::Upstream => Self::Upstream,
            DirectionArg::Downstream => Self::Downstream,
            DirectionArg::Peer => Self::Peer,
        }
    }
}

/// Linked peer workspace commands.
#[derive(Subcommand)]
pub enum PeerAction {
    /// Link a peer by local workspace folder or `fnr1-…` invite.
    Add {
        /// Local alias used by every other `peer` verb.
        alias: String,
        /// Local workspace folder path or `fnr1-…` workspace invite.
        target: String,
        /// Relationship of this workspace to the peer.
        #[arg(long, value_enum, default_value_t = DirectionArg::Peer)]
        direction: DirectionArg,
        /// Globs whose changes raise a peer watch event.
        #[arg(long = "watch")]
        watch: Vec<String>,
        /// Globs this workspace exposes to the peer.
        #[arg(long = "expose")]
        expose: Vec<String>,
    },
    /// Forget a linked peer (never its files or snapshots).
    Remove { alias: String },
    /// Report linked peers without contacting them.
    Status,
    /// List one peer directory without a checkout.
    Ls {
        alias: String,
        prefix: Option<String>,
        /// Snapshot id; defaults to the peer head.
        #[arg(long)]
        at: Option<String>,
    },
    /// Glob-search peer paths without a checkout.
    Find {
        alias: String,
        glob: String,
        /// Snapshot id; defaults to the peer head.
        #[arg(long)]
        at: Option<String>,
        #[arg(long, default_value_t = 200)]
        limit: usize,
    },
    /// Search peer file contents without a checkout.
    Grep {
        alias: String,
        pattern: String,
        /// Only paths under this prefix.
        #[arg(long)]
        path: Option<String>,
        /// Snapshot id; defaults to the peer head.
        #[arg(long)]
        at: Option<String>,
        #[arg(long, default_value_t = 100)]
        limit: usize,
    },
    /// Read one peer file without a checkout.
    Cat {
        alias: String,
        path: String,
        /// Snapshot id; defaults to the peer head.
        #[arg(long)]
        at: Option<String>,
        /// Allow reading a credential-looking path (redacted by default).
        #[arg(long)]
        allow_secrets: bool,
    },
    /// Changed paths or a unified diff for one peer.
    Diff {
        alias: String,
        /// File path for a unified patch; omitted lists changed paths.
        path: Option<String>,
        /// Explicit baseline snapshot id.
        #[arg(long)]
        since: Option<String>,
        /// Diff uncommitted work since the peer's Git baseline anchor.
        #[arg(long)]
        wip: bool,
    },
    /// Long-poll one peer head and record a watched-path change event.
    Watch {
        alias: String,
        #[arg(long, default_value_t = 30)]
        timeout_secs: u64,
    },
}

/// Fleet manifest commands.
#[derive(Subcommand)]
pub enum FleetAction {
    /// Create or extend the fleet manifest from this workspace.
    Init {
        /// Service alias for this workspace inside the fleet.
        fleet_id: String,
        /// Optional dedicated fleet signal workspace (`fsw1-…`).
        #[arg(long)]
        signal_workspace: Option<String>,
    },
    /// Import a fleet manifest and choose which services to materialize.
    Join {
        manifest_file: PathBuf,
        /// Service aliases to materialize; every other service stays virtual.
        #[arg(long)]
        materialize: Vec<String>,
    },
    /// Report which manifest services are materialized and which stay virtual.
    Status,
}

/// Everything needed to reach one peer again, persisted only as a secret.
#[derive(Serialize, Deserialize)]
struct PeerConnection {
    config: Config,
    /// Local workspace folder for folder-linked peers; `None` for invites.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    base: Option<PathBuf>,
    #[serde(default)]
    watch: Vec<String>,
    #[serde(default)]
    expose: Vec<String>,
}

impl PeerConnection {
    fn peer_entry(&self, alias: &str, direction: DirectionArg) -> PeerEntry {
        PeerEntry {
            alias: alias.to_string(),
            workspace: self.config.workspace_id.clone(),
            direction: direction.into(),
            endpoint: Some(self.config.server_url.clone()),
            credential_ref: None,
        }
    }

    fn selected_globs(&self) -> &[String] {
        if self.watch.is_empty() {
            &self.expose
        } else {
            &self.watch
        }
    }
}

#[derive(Serialize)]
pub(crate) struct PeerStatusView {
    pub peers: Vec<PeerStatusEntry>,
    pub events: Vec<PeerEvent>,
}

#[derive(Serialize)]
pub(crate) struct PeerStatusEntry {
    pub alias: String,
    pub workspace: String,
    pub direction: PeerDirection,
    pub endpoint: Option<String>,
    pub has_secret: bool,
    pub watch: Vec<String>,
    pub expose: Vec<String>,
}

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

#[derive(Serialize)]
pub(crate) struct FleetStatusView {
    pub services: Vec<FleetServiceView>,
    pub materialized: Vec<String>,
    pub virtual_services: Vec<String>,
}

#[derive(Serialize)]
pub(crate) struct FleetServiceView {
    pub alias: String,
    pub workspace: String,
    pub materialized: bool,
}

/// Dispatches one `feanorfs peer` action.
pub async fn run(current_dir: &Path, action: PeerAction, json: bool) -> Result<()> {
    match action {
        PeerAction::Add {
            alias,
            target,
            direction,
            watch,
            expose,
        } => run_add(&alias, &target, direction, watch, expose, json).await,
        PeerAction::Remove { alias } => run_remove(&alias, json),
        PeerAction::Status => run_status(json).await,
        PeerAction::Ls { alias, prefix, at } => {
            run_ls(current_dir, &alias, prefix.as_deref(), at.as_deref(), json).await
        }
        PeerAction::Find {
            alias,
            glob,
            at,
            limit,
        } => run_find(current_dir, &alias, &glob, at.as_deref(), limit, json).await,
        PeerAction::Grep {
            alias,
            pattern,
            path,
            at,
            limit,
        } => {
            run_grep(
                current_dir,
                &alias,
                &pattern,
                path.as_deref(),
                at.as_deref(),
                limit,
                json,
            )
            .await
        }
        PeerAction::Cat {
            alias,
            path,
            at,
            allow_secrets,
        } => {
            run_cat(
                current_dir,
                &alias,
                &path,
                at.as_deref(),
                allow_secrets,
                json,
            )
            .await
        }
        PeerAction::Diff {
            alias,
            path,
            since,
            wip,
        } => {
            run_diff(
                current_dir,
                &alias,
                path.as_deref(),
                since.as_deref(),
                wip,
                json,
            )
            .await
        }
        PeerAction::Watch {
            alias,
            timeout_secs,
        } => run_watch(current_dir, &alias, timeout_secs, json).await,
    }
}

fn fleet_state() -> Result<PathBuf> {
    feanorfs_agent_core::workspace_layout::global_state_root()
}

fn now_ms() -> i64 {
    SystemTime::now()
        .duration_since(UNIX_EPOCH)
        .ok()
        .and_then(|elapsed| i64::try_from(elapsed.as_millis()).ok())
        .unwrap_or(0)
}

/// Builds a connection from a local folder or a `fnr1-…` invite.
fn connection_from_target(
    target: &str,
    watch: Vec<String>,
    expose: Vec<String>,
) -> Result<PeerConnection> {
    if feanorfs_common::looks_like_hub_invite(target) {
        bail!("a hub invite (fnh1-…) does not identify a workspace; use a fnr1-… workspace invite");
    }
    if feanorfs_common::looks_like_invite(target) {
        return connection_from_invite(decode_invite(target)?, watch, expose);
    }
    let base = Path::new(target)
        .canonicalize()
        .with_context(|| format!("resolve peer workspace folder {target}"))?;
    let config = load_config(&base)
        .with_context(|| format!("read workspace config under {}", base.display()))?;
    Ok(PeerConnection {
        config,
        base: Some(base),
        watch,
        expose,
    })
}

fn connection_from_invite(
    invite: WorkspaceInvite,
    watch: Vec<String>,
    expose: Vec<String>,
) -> Result<PeerConnection> {
    ensure!(
        is_valid_workspace_ref(&invite.workspace_id),
        "invite workspace id is not a bounded opaque reference"
    );
    Ok(PeerConnection {
        config: Config {
            server_url: invite.server_url,
            workspace_id: invite.workspace_id,
            encryption_password: Some(invite.encryption_key),
            server_password: invite.server_token,
            tls_ca_pem: invite.tls_ca_pem,
            format_version: 3,
            hub_local: invite.hub_local,
            relay: invite.relay,
            mesh: invite.mesh,
        },
        base: None,
        watch,
        expose,
    })
}

fn connection_secret(connection: &PeerConnection) -> Result<String> {
    serde_json::to_string(connection).context("encode peer connection secret")
}

fn load_connection(state: &Path, alias: &str) -> Result<PeerConnection> {
    let registry = list_peers(state)?;
    let peer = registry
        .peers
        .into_iter()
        .find(|peer| peer.alias == alias)
        .with_context(|| format!("peer {alias:?} is not registered"))?;
    let secret = load_peer_secret(state, alias)?
        .with_context(|| format!("peer {alias:?} has no stored connection secret"))?;
    let connection: PeerConnection =
        serde_json::from_str(&secret).context("decode peer connection secret")?;
    ensure!(
        connection.config.workspace_id == peer.workspace,
        "peer secret workspace does not match peers.json"
    );
    Ok(connection)
}

async fn run_add(
    alias: &str,
    target: &str,
    direction: DirectionArg,
    watch: Vec<String>,
    expose: Vec<String>,
    json: bool,
) -> Result<()> {
    let state = fleet_state()?;
    let connection = connection_from_target(target, watch, expose)?;
    let entry = connection.peer_entry(alias, direction);
    add_peer(&state, entry.clone())?;
    set_peer_secret(&state, alias, &connection_secret(&connection)?)?;
    record_peer_event(
        &state,
        PeerEventKind::Added,
        Some(alias),
        Some("peer linked"),
        now_ms(),
    )?;
    if json {
        return output_json(&entry);
    }
    println!(
        "Linked peer {alias} (workspace {}, direction {}, {}).",
        entry.workspace,
        direction,
        match &connection.base {
            Some(base) => format!("folder {}", base.display()),
            None => "invite".to_string(),
        }
    );
    Ok(())
}

fn run_remove(alias: &str, json: bool) -> Result<()> {
    let state = fleet_state()?;
    let registry = remove_peer(&state, alias)?;
    record_peer_event(
        &state,
        PeerEventKind::Removed,
        Some(alias),
        Some("peer unlinked"),
        now_ms(),
    )?;
    if json {
        return output_json(&registry);
    }
    println!("Removed peer {alias}.");
    Ok(())
}

pub(crate) async fn status_view() -> Result<PeerStatusView> {
    let state = fleet_state()?;
    let registry = list_peers(&state)?;
    let events = read_peer_events(&state)?.events;
    let mut peers = Vec::with_capacity(registry.peers.len());
    for peer in registry.peers {
        let connection = load_connection(&state, &peer.alias).ok();
        peers.push(PeerStatusEntry {
            alias: peer.alias,
            workspace: peer.workspace,
            direction: peer.direction,
            endpoint: peer.endpoint,
            has_secret: peer.credential_ref.is_some(),
            watch: connection
                .as_ref()
                .map(|connection| connection.watch.clone())
                .unwrap_or_default(),
            expose: connection
                .as_ref()
                .map(|connection| connection.expose.clone())
                .unwrap_or_default(),
        });
    }
    Ok(PeerStatusView { peers, events })
}

async fn run_status(json: bool) -> Result<()> {
    let view = status_view().await?;
    if json {
        return output_json(&view);
    }
    if view.peers.is_empty() {
        println!("No linked peers. Link one with `feanorfs peer add <alias> <folder|fnr1-…>`.");
    }
    for peer in &view.peers {
        println!(
            "{}: workspace {} ({}), {}",
            peer.alias,
            peer.workspace,
            direction_name(peer.direction),
            peer.endpoint.as_deref().unwrap_or("no endpoint")
        );
        if !peer.watch.is_empty() {
            println!("  watching: {}", peer.watch.join(", "));
        }
        if !peer.expose.is_empty() {
            println!("  exposing: {}", peer.expose.join(", "));
        }
    }
    if !view.events.is_empty() {
        println!("Recent events:");
        for event in &view.events {
            println!(
                "  #{} {:?} {}",
                event.seq,
                event.kind,
                event.alias.as_deref().unwrap_or("-")
            );
        }
    }
    Ok(())
}

/// Opens the peer's transport plus the local state store used for CAS caching.
async fn open_peer(
    current_dir: &Path,
    alias: &str,
) -> Result<(ApiClient, ClientDb, PathBuf, PeerConnection)> {
    let state = fleet_state()?;
    let connection = load_connection(&state, alias)?;
    let local = super::agent::control_workspace_root(current_dir)?;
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

fn direction_name(direction: PeerDirection) -> &'static str {
    match direction {
        PeerDirection::Upstream => "upstream",
        PeerDirection::Downstream => "downstream",
        PeerDirection::Peer => "peer",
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

async fn run_ls(
    current_dir: &Path,
    alias: &str,
    prefix: Option<&str>,
    at: Option<&str>,
    json: bool,
) -> Result<()> {
    let view = dir_view(current_dir, alias, prefix, at).await?;
    if json {
        return output_json(&view);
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

async fn run_find(
    current_dir: &Path,
    alias: &str,
    glob: &str,
    at: Option<&str>,
    limit: usize,
    json: bool,
) -> Result<()> {
    let view = find_view(current_dir, alias, glob, at, limit).await?;
    if json {
        return output_json(&view);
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

async fn run_grep(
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
        return output_json(&view);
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

async fn run_cat(
    current_dir: &Path,
    alias: &str,
    path: &str,
    at: Option<&str>,
    allow_secrets: bool,
    json: bool,
) -> Result<()> {
    let view = cat_view(current_dir, alias, path, at, allow_secrets).await?;
    if json {
        return output_json(&view);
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

fn path_under_prefix(path: &str, prefix: &str) -> bool {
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

async fn run_diff(
    current_dir: &Path,
    alias: &str,
    path: Option<&str>,
    since: Option<&str>,
    wip: bool,
    json: bool,
) -> Result<()> {
    let view = diff_view(current_dir, alias, path, since, wip).await?;
    if json {
        return output_json(&view);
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

fn summarize_paths(paths: &[String]) -> String {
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

async fn run_watch(current_dir: &Path, alias: &str, timeout_secs: u64, json: bool) -> Result<()> {
    let view = watch_view(current_dir, alias, timeout_secs).await?;
    if json {
        return output_json(&view);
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

/// Renders the deterministic fleet flow graph.
pub(crate) async fn flow_view_data() -> Result<feanorfs_common::FlowView> {
    let state = fleet_state()?;
    let manifest = load_fleet_manifest(&state)?;
    let registry = list_peers(&state)?;
    build_flow_view(&manifest, &registry)
}

pub async fn run_flow(_current_dir: &Path, json: bool) -> Result<()> {
    let view = flow_view_data().await?;
    if json {
        return output_json(&view);
    }
    if view.nodes.is_empty() {
        println!("No fleet nodes. Run `feanorfs fleet init <fleet-id>` or `feanorfs fleet join <manifest>`.");
        return Ok(());
    }
    println!("Nodes: {}", view.nodes.join(", "));
    for edge in &view.edges {
        println!(
            "{} -> {} ({:?}){}",
            edge.from,
            edge.to,
            edge.direction,
            if edge.capabilities.is_empty() {
                String::new()
            } else {
                format!(" [{}]", edge.capabilities.join(", "))
            }
        );
    }
    Ok(())
}

fn upsert_service(manifest: &mut FleetManifest, service: FleetService) {
    match manifest
        .services
        .iter_mut()
        .find(|existing| existing.alias == service.alias)
    {
        Some(existing) => *existing = service,
        None => manifest.services.push(service),
    }
    manifest
        .services
        .sort_by(|left, right| left.alias.cmp(&right.alias));
}

/// Splits manifest services into materialized and virtual aliases.
fn classify_services(
    manifest: &FleetManifest,
    local_workspace: Option<&str>,
    requested: &[String],
) -> (Vec<String>, Vec<String>) {
    let mut materialized = Vec::new();
    let mut virtual_services = Vec::new();
    for service in &manifest.services {
        let local = local_workspace == Some(service.workspace.as_str());
        if local || requested.iter().any(|alias| alias == &service.alias) {
            materialized.push(service.alias.clone());
        } else {
            virtual_services.push(service.alias.clone());
        }
    }
    (materialized, virtual_services)
}

fn fleet_status_view(
    manifest: &FleetManifest,
    local_workspace: Option<&str>,
    requested: &[String],
) -> FleetStatusView {
    let (materialized, virtual_services) = classify_services(manifest, local_workspace, requested);
    FleetStatusView {
        services: manifest
            .services
            .iter()
            .map(|service| FleetServiceView {
                alias: service.alias.clone(),
                workspace: service.workspace.clone(),
                materialized: materialized.contains(&service.alias),
            })
            .collect(),
        materialized,
        virtual_services,
    }
}

fn print_fleet_status(view: &FleetStatusView) {
    if view.services.is_empty() {
        println!("No fleet services. Run `feanorfs fleet init <fleet-id>` first.");
        return;
    }
    for service in &view.services {
        println!(
            "{}{}: workspace {}",
            service.alias,
            if service.materialized {
                " (materialized)"
            } else {
                " (virtual)"
            },
            service.workspace
        );
    }
}

/// Dispatches one `feanorfs fleet` action.
pub async fn run_fleet(current_dir: &Path, action: FleetAction, json: bool) -> Result<()> {
    let state = fleet_state()?;
    match action {
        FleetAction::Init {
            fleet_id,
            signal_workspace,
        } => {
            let local = super::agent::control_workspace_root(current_dir)?;
            let config = load_config(&local).with_context(|| {
                format!(
                    "read workspace config under {} before initializing a fleet",
                    local.display()
                )
            })?;
            let mut manifest = load_fleet_manifest(&state)?;
            let existing = manifest
                .services
                .iter()
                .find(|service| service.alias == fleet_id)
                .cloned();
            let mut peers = existing
                .as_ref()
                .map(|service| service.peers.clone())
                .unwrap_or_default();
            if let Some(signal_workspace) = signal_workspace.as_deref() {
                ensure!(
                    is_valid_workspace_ref(signal_workspace),
                    "--signal-workspace is not a bounded opaque workspace reference"
                );
                upsert_service(
                    &mut manifest,
                    FleetService {
                        alias: SIGNAL_SERVICE_ALIAS.to_string(),
                        workspace: signal_workspace.to_string(),
                        capabilities: Vec::new(),
                        scope: Vec::new(),
                        peers: Vec::new(),
                    },
                );
                if !peers.iter().any(|peer| peer == SIGNAL_SERVICE_ALIAS) {
                    peers.push(SIGNAL_SERVICE_ALIAS.to_string());
                    peers.sort();
                }
            }
            upsert_service(
                &mut manifest,
                FleetService {
                    alias: fleet_id.clone(),
                    workspace: config.workspace_id.clone(),
                    capabilities: existing
                        .as_ref()
                        .map(|service| service.capabilities.clone())
                        .unwrap_or_default(),
                    scope: existing.map(|service| service.scope).unwrap_or_default(),
                    peers,
                },
            );
            save_fleet_manifest(&state, &manifest)?;
            record_peer_event(
                &state,
                PeerEventKind::ManifestUpdated,
                Some(&fleet_id),
                Some("fleet initialized"),
                now_ms(),
            )?;
            let view = fleet_status_view(&manifest, Some(&config.workspace_id), &[]);
            if json {
                return output_json(&view);
            }
            println!(
                "Fleet service {fleet_id} -> workspace {}.",
                config.workspace_id
            );
            print_fleet_status(&view);
            Ok(())
        }
        FleetAction::Join {
            manifest_file,
            materialize,
        } => {
            let bytes = std::fs::read(&manifest_file)
                .with_context(|| format!("read fleet manifest {}", manifest_file.display()))?;
            ensure!(
                bytes.len() as u64 <= MAX_MANIFEST_FILE_BYTES,
                "fleet manifest exceeds {MAX_MANIFEST_FILE_BYTES} bytes"
            );
            let manifest: FleetManifest =
                serde_json::from_slice(&bytes).context("parse fleet manifest")?;
            for alias in &materialize {
                ensure!(
                    manifest
                        .services
                        .iter()
                        .any(|service| &service.alias == alias),
                    "manifest has no service named {alias:?}"
                );
            }
            save_fleet_manifest(&state, &manifest)?;
            record_peer_event(
                &state,
                PeerEventKind::ManifestUpdated,
                None,
                Some("fleet manifest joined"),
                now_ms(),
            )?;
            let local = super::agent::control_workspace_root(current_dir)?;
            let local_workspace = load_config(&local).ok().map(|config| config.workspace_id);
            let view = fleet_status_view(&manifest, local_workspace.as_deref(), &materialize);
            if json {
                return output_json(&view);
            }
            println!(
                "Imported {} fleet service(s); {} materialized, {} virtual.",
                manifest.services.len(),
                view.materialized.len(),
                view.virtual_services.len()
            );
            print_fleet_status(&view);
            Ok(())
        }
        FleetAction::Status => {
            let manifest = load_fleet_manifest(&state)?;
            let local = super::agent::control_workspace_root(current_dir)?;
            let local_workspace = load_config(&local).ok().map(|config| config.workspace_id);
            let view = fleet_status_view(&manifest, local_workspace.as_deref(), &[]);
            if json {
                return output_json(&view);
            }
            print_fleet_status(&view);
            Ok(())
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    fn config(workspace: &str) -> Config {
        Config {
            server_url: "http://127.0.0.1:3030".to_string(),
            workspace_id: workspace.to_string(),
            encryption_password: Some("11".repeat(32)),
            server_password: Some("server-token".to_string()),
            tls_ca_pem: None,
            format_version: 3,
            hub_local: true,
            relay: None,
            mesh: None,
        }
    }

    fn invite() -> WorkspaceInvite {
        WorkspaceInvite {
            server_url: "https://peer.example:3030".to_string(),
            workspace_id: "fsw1-peer".to_string(),
            server_token: Some("hub-token".to_string()),
            encryption_key: "22".repeat(32),
            tls_ca_pem: Some("-----BEGIN CERTIFICATE-----test".to_string()),
            hub_local: false,
            relay: None,
            mesh: None,
            ignore_policy: None,
        }
    }

    #[test]
    fn direction_names_map_to_peer_directions() {
        assert_eq!(DirectionArg::default(), DirectionArg::Peer);
        assert_eq!(DirectionArg::Upstream.to_string(), "upstream");
        assert_eq!(DirectionArg::Downstream.to_string(), "downstream");
        assert_eq!(DirectionArg::Peer.to_string(), "peer");
        assert_eq!(
            PeerDirection::from(DirectionArg::Upstream),
            PeerDirection::Upstream
        );
        assert_eq!(
            PeerDirection::from(DirectionArg::Downstream),
            PeerDirection::Downstream
        );
        assert_eq!(PeerDirection::from(DirectionArg::Peer), PeerDirection::Peer);
    }

    #[test]
    fn invite_connection_keeps_secrets_out_of_the_peer_entry() {
        let invite = feanorfs_common::encode_invite(&invite()).unwrap();
        let connection = connection_from_target(&invite, vec!["src/**".into()], Vec::new())
            .expect("decode invite connection");
        assert_eq!(connection.config.workspace_id, "fsw1-peer");
        assert_eq!(connection.config.server_url, "https://peer.example:3030");
        assert_eq!(
            connection.config.encryption_password.as_deref(),
            Some("22".repeat(32).as_str())
        );
        assert!(connection.base.is_none());
        assert_eq!(connection.selected_globs(), ["src/**"]);

        let entry = connection.peer_entry("orders", DirectionArg::Downstream);
        assert_eq!(entry.workspace, "fsw1-peer");
        assert_eq!(entry.direction, PeerDirection::Downstream);
        let rendered = serde_json::to_string(&entry).unwrap();
        assert!(!rendered.contains(&"22".repeat(32)));
        assert!(!rendered.contains("hub-token"));

        // The secret package survives a roundtrip and still parses as a Config.
        let secret = connection_secret(&connection).unwrap();
        let decoded: PeerConnection = serde_json::from_str(&secret).unwrap();
        assert_eq!(decoded.config.workspace_id, "fsw1-peer");
        assert_eq!(decoded.config.server_password.as_deref(), Some("hub-token"));
    }

    #[test]
    fn local_folder_connection_reads_the_workspace_config() {
        let base = tempfile::tempdir().unwrap();
        feanorfs_client::save_config(base.path(), &config("fsw1-local")).unwrap();
        let target = base.path().to_string_lossy().into_owned();
        let connection =
            connection_from_target(&target, Vec::new(), vec!["docs/**".into()]).unwrap();
        assert_eq!(connection.config.workspace_id, "fsw1-local");
        assert_eq!(
            connection.base.as_deref(),
            Some(base.path().canonicalize().unwrap().as_path())
        );
        // No watch globs means the exposed contract defines the scope.
        assert_eq!(connection.selected_globs(), ["docs/**"]);
    }

    #[test]
    fn hub_invites_are_refused_as_peers() {
        let error = connection_from_target("fnh1-deadbeef", Vec::new(), Vec::new())
            .err()
            .expect("hub invite must be refused");
        assert!(error.to_string().contains("hub invite"));
    }

    #[test]
    fn fleet_classification_separates_materialized_and_virtual_services() {
        let manifest = FleetManifest {
            services: vec![
                FleetService {
                    alias: "alpha".into(),
                    workspace: "fsw1-alpha".into(),
                    capabilities: Vec::new(),
                    scope: Vec::new(),
                    peers: Vec::new(),
                },
                FleetService {
                    alias: "beta".into(),
                    workspace: "fsw1-beta".into(),
                    capabilities: Vec::new(),
                    scope: Vec::new(),
                    peers: Vec::new(),
                },
            ],
        };
        let (materialized, virtual_services) =
            classify_services(&manifest, Some("fsw1-alpha"), &["beta".to_string()]);
        assert_eq!(materialized, vec!["alpha", "beta"]);
        assert!(virtual_services.is_empty());

        let (materialized, virtual_services) =
            classify_services(&manifest, Some("fsw1-alpha"), &[]);
        assert_eq!(materialized, vec!["alpha"]);
        assert_eq!(virtual_services, vec!["beta"]);
    }

    #[test]
    fn diff_path_filter_matches_exact_and_nested_paths_only() {
        assert!(path_under_prefix("src/main.rs", "src"));
        assert!(path_under_prefix("src", "src"));
        assert!(!path_under_prefix("srcs/main.rs", "src"));
        assert!(path_under_prefix("anything", ""));
        assert!(!path_under_prefix("docs/readme.md", "src"));
    }

    #[test]
    fn watch_event_detail_stays_bounded() {
        let paths = (0..40)
            .map(|index| format!("src/directory-{index}/file-with-a-fairly-long-name.rs"))
            .collect::<Vec<_>>();
        let detail = summarize_paths(&paths);
        assert!(detail.len() <= MAX_EVENT_DETAIL_BYTES + 5);
        assert!(detail.ends_with("..."));
        assert_eq!(summarize_paths(&[]), "watched paths changed");
    }
}
