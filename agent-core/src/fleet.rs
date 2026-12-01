//! Durable private fleet state: peers, topology, peer events, and presence.
//!
//! Every file lives inside the caller's private workspace/global state
//! directory and is written with the private durable-replacement policy
//! (0600, atomic rename, parent sync). `peers.json` never stores a raw secret:
//! [`set_peer_secret`] persists an opaque reference and keeps the secret in the
//! OS credential store (or the protected-file fallback) instead.

use crate::workspace_layout::{private_dir, write_private};
use anyhow::{bail, ensure, Context, Result};
use feanorfs_common::{
    is_valid_credential_ref, validate_fleet_manifest, validate_peer_entry, validate_peer_events,
    validate_peer_registry, validate_presence_snapshot, FleetManifest, FlowEdge, FlowView,
    PeerDirection, PeerEntry, PeerEvent, PeerEventKind, PeerEventsFile, PeerRegistry,
    PresenceEntry, PresenceSnapshot, FLEET_MAX_PEERS, FLEET_MAX_PEER_EVENTS,
};
use serde::de::DeserializeOwned;
use serde::{Deserialize, Serialize};
use std::collections::{BTreeMap, BTreeSet};
use std::io::ErrorKind;
use std::path::Path;

const PEERS_FILE: &str = "peers.json";
const MANIFEST_FILE: &str = "fleet-manifest.json";
const EVENTS_FILE: &str = "peer-events.json";
const PRESENCE_FILE: &str = "presence.json";
const SECRETS_FILE: &str = "peer-secrets.json";
const LOCK_FILE: &str = "fleet.lock";
const PEER_SECRET_SERVICE: &str = "com.feanorfs.fleet";
const MAX_STATE_FILE_BYTES: u64 = 1024 * 1024;
const MAX_PEER_SECRET_BYTES: usize = 32 * 1024;

type PeerSecrets = BTreeMap<String, String>;

fn lock(state_dir: &Path) -> Result<std::fs::File> {
    private_dir(state_dir)?;
    crate::durable::create_lock_acquire_exclusive(&state_dir.join(LOCK_FILE))
}

fn read_json<T: DeserializeOwned + Default>(state_dir: &Path, file: &str) -> Result<T> {
    let path = state_dir.join(file);
    match std::fs::metadata(&path) {
        Ok(metadata) => {
            ensure!(
                metadata.len() <= MAX_STATE_FILE_BYTES,
                "{} exceeds the {} byte fleet state bound",
                path.display(),
                MAX_STATE_FILE_BYTES
            );
        }
        Err(error) if error.kind() == ErrorKind::NotFound => return Ok(T::default()),
        Err(error) => return Err(error).with_context(|| format!("stat {}", path.display())),
    }
    let bytes = std::fs::read(&path).with_context(|| format!("read {}", path.display()))?;
    serde_json::from_slice(&bytes).with_context(|| format!("parse {}", path.display()))
}

fn write_json<T: Serialize>(state_dir: &Path, file: &str, value: &T) -> Result<()> {
    private_dir(state_dir)?;
    let content = serde_json::to_string_pretty(value)?;
    write_private(&state_dir.join(file), content.as_bytes())
}

fn sorted_registry(registry: &mut PeerRegistry) {
    registry
        .peers
        .sort_by(|left, right| left.alias.cmp(&right.alias));
}

/// Adds or replaces one peer and returns the persisted registry.
///
/// # Errors
/// Returns an error for an invalid entry, a full registry, or a failed write.
pub fn add_peer(state_dir: &Path, entry: PeerEntry) -> Result<PeerRegistry> {
    validate_peer_entry(&entry)?;
    let _guard = lock(state_dir)?;
    let mut registry: PeerRegistry = read_json(state_dir, PEERS_FILE)?;
    match registry
        .peers
        .iter_mut()
        .find(|peer| peer.alias == entry.alias)
    {
        Some(existing) => *existing = entry,
        None => registry.peers.push(entry),
    }
    sorted_registry(&mut registry);
    validate_peer_registry(&registry)?;
    write_json(state_dir, PEERS_FILE, &registry)?;
    Ok(registry)
}

/// Removes one peer by alias and returns the persisted registry.
///
/// # Errors
/// Returns an error for a failed read or write.
pub fn remove_peer(state_dir: &Path, alias: &str) -> Result<PeerRegistry> {
    let _guard = lock(state_dir)?;
    let mut registry: PeerRegistry = read_json(state_dir, PEERS_FILE)?;
    registry.peers.retain(|peer| peer.alias != alias);
    write_json(state_dir, PEERS_FILE, &registry)?;
    Ok(registry)
}

/// Reads and validates the persisted peer registry.
///
/// # Errors
/// Returns an error for an unreadable, malformed, or out-of-bounds registry.
pub fn list_peers(state_dir: &Path) -> Result<PeerRegistry> {
    let registry: PeerRegistry = read_json(state_dir, PEERS_FILE)?;
    validate_peer_registry(&registry)?;
    Ok(registry)
}

/// Validates and persists a fleet manifest.
///
/// # Errors
/// Returns an error for an invalid manifest or a failed write.
pub fn save_fleet_manifest(state_dir: &Path, manifest: &FleetManifest) -> Result<()> {
    validate_fleet_manifest(manifest)?;
    let _guard = lock(state_dir)?;
    write_json(state_dir, MANIFEST_FILE, manifest)
}

/// Reads and validates the persisted fleet manifest (empty when absent).
///
/// # Errors
/// Returns an error for an unreadable, malformed, or invalid manifest.
pub fn load_fleet_manifest(state_dir: &Path) -> Result<FleetManifest> {
    let manifest: FleetManifest = read_json(state_dir, MANIFEST_FILE)?;
    validate_fleet_manifest(&manifest)?;
    Ok(manifest)
}

/// Derives the deterministic flow graph from a manifest and peer registry.
///
/// # Errors
/// Returns an error when either input or the derived view violates its bounds.
pub fn build_flow_view(manifest: &FleetManifest, registry: &PeerRegistry) -> Result<FlowView> {
    validate_fleet_manifest(manifest)?;
    validate_peer_registry(registry)?;
    let directions: BTreeMap<&str, PeerDirection> = registry
        .peers
        .iter()
        .map(|peer| (peer.alias.as_str(), peer.direction))
        .collect();
    let capabilities: BTreeMap<&str, &Vec<String>> = manifest
        .services
        .iter()
        .map(|service| (service.alias.as_str(), &service.capabilities))
        .collect();
    let mut nodes = BTreeSet::new();
    let mut edges = BTreeMap::new();
    for service in &manifest.services {
        nodes.insert(service.alias.as_str());
        for peer_alias in &service.peers {
            nodes.insert(peer_alias.as_str());
            edges.insert(
                (service.alias.clone(), peer_alias.clone()),
                FlowEdge {
                    from: service.alias.clone(),
                    to: peer_alias.clone(),
                    direction: directions
                        .get(peer_alias.as_str())
                        .copied()
                        .unwrap_or(PeerDirection::Peer),
                    capabilities: capabilities
                        .get(peer_alias.as_str())
                        .map_or_else(Vec::new, |caps| (*caps).clone()),
                },
            );
        }
    }
    for peer in &registry.peers {
        nodes.insert(peer.alias.as_str());
    }
    let view = FlowView {
        nodes: nodes.into_iter().map(str::to_string).collect(),
        edges: edges.into_values().collect(),
    };
    feanorfs_common::validate_flow_view(&view)?;
    Ok(view)
}

/// Appends one bounded peer event, evicting the oldest when full.
///
/// # Errors
/// Returns an error for invalid alias/detail text or a failed write.
pub fn record_peer_event(
    state_dir: &Path,
    kind: PeerEventKind,
    alias: Option<&str>,
    detail: Option<&str>,
    at_ms: i64,
) -> Result<PeerEventsFile> {
    let _guard = lock(state_dir)?;
    let mut file: PeerEventsFile = read_json(state_dir, EVENTS_FILE)?;
    let seq = file
        .events
        .last()
        .map_or(0, |event| event.seq.saturating_add(1));
    file.events.push(PeerEvent {
        seq,
        at_ms,
        kind,
        alias: alias.map(str::to_string),
        detail: detail.map(str::to_string),
    });
    let excess = file.events.len().saturating_sub(FLEET_MAX_PEER_EVENTS);
    if excess > 0 {
        file.events.drain(0..excess);
    }
    validate_peer_events(&file)?;
    write_json(state_dir, EVENTS_FILE, &file)?;
    Ok(file)
}

/// Reads and validates the bounded peer-event log.
///
/// # Errors
/// Returns an error for an unreadable, malformed, or out-of-bounds log.
pub fn read_peer_events(state_dir: &Path) -> Result<PeerEventsFile> {
    let file: PeerEventsFile = read_json(state_dir, EVENTS_FILE)?;
    validate_peer_events(&file)?;
    Ok(file)
}

/// Records one presence heartbeat, pruning expired entries relative to
/// `now_ms`, and returns the persisted snapshot.
///
/// # Errors
/// Returns an error for an invalid entry, a full snapshot, or a failed write.
pub fn update_presence(
    state_dir: &Path,
    entry: PresenceEntry,
    now_ms: i64,
) -> Result<PresenceSnapshot> {
    let _guard = lock(state_dir)?;
    let mut snapshot: PresenceSnapshot = read_json(state_dir, PRESENCE_FILE)?;
    snapshot.prune_expired(now_ms);
    match snapshot
        .entries
        .iter_mut()
        .find(|existing| existing.alias == entry.alias && existing.workspace == entry.workspace)
    {
        Some(existing) => *existing = entry,
        None => snapshot.entries.push(entry),
    }
    snapshot.entries.sort_by(|left, right| {
        left.alias
            .cmp(&right.alias)
            .then_with(|| left.workspace.cmp(&right.workspace))
    });
    validate_presence_snapshot(&snapshot)?;
    write_json(state_dir, PRESENCE_FILE, &snapshot)?;
    Ok(snapshot)
}

/// Returns every presence entry still live at `now_ms`, sorted by alias and
/// workspace.
///
/// # Errors
/// Returns an error for an unreadable, malformed, or out-of-bounds snapshot.
pub fn active_presence(state_dir: &Path, now_ms: i64) -> Result<Vec<PresenceEntry>> {
    let snapshot: PresenceSnapshot = read_json(state_dir, PRESENCE_FILE)?;
    validate_presence_snapshot(&snapshot)?;
    Ok(snapshot
        .entries
        .into_iter()
        .filter(|entry| entry.is_active(now_ms))
        .collect())
}

/// Returns the aliases simultaneously active in more than one workspace at
/// `now_ms` (overlap detection).
///
/// # Errors
/// Returns an error for an unreadable, malformed, or out-of-bounds snapshot.
pub fn check_presence_overlap(state_dir: &Path, now_ms: i64) -> Result<Vec<String>> {
    let mut workspaces: BTreeMap<String, BTreeSet<String>> = BTreeMap::new();
    for entry in active_presence(state_dir, now_ms)? {
        workspaces
            .entry(entry.alias)
            .or_default()
            .insert(entry.workspace);
    }
    Ok(workspaces
        .into_iter()
        .filter(|(_, seen)| seen.len() > 1)
        .map(|(alias, _)| alias)
        .collect())
}

/// One workspace-relative path claimed by two or more live aliases.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct PathPresenceOverlap {
    pub workspace: String,
    pub path: String,
    pub aliases: Vec<String>,
}

/// Returns every `(workspace, path)` claimed by two or more aliases whose
/// presence is still live at `now_ms`, sorted by workspace and path with
/// sorted aliases.
///
/// # Errors
/// Returns an error for an unreadable, malformed, or out-of-bounds snapshot.
pub fn check_path_presence_overlap(
    state_dir: &Path,
    now_ms: i64,
) -> Result<Vec<PathPresenceOverlap>> {
    let mut claims: BTreeMap<(String, String), BTreeSet<String>> = BTreeMap::new();
    for entry in active_presence(state_dir, now_ms)? {
        for path in &entry.paths {
            claims
                .entry((entry.workspace.clone(), path.clone()))
                .or_default()
                .insert(entry.alias.clone());
        }
    }
    Ok(claims
        .into_iter()
        .filter(|(_, aliases)| aliases.len() > 1)
        .map(|((workspace, path), aliases)| PathPresenceOverlap {
            workspace,
            path,
            aliases: aliases.into_iter().collect(),
        })
        .collect())
}

/// Stores one peer secret and updates the peer's opaque credential reference.
///
/// The secret is written to the OS credential store when available and to the
/// protected `peer-secrets.json` fallback otherwise; `peers.json` only ever
/// contains the returned reference.
///
/// # Errors
/// Returns an error for an unknown alias, an invalid secret, or a failed write.
pub fn set_peer_secret(state_dir: &Path, alias: &str, secret: &str) -> Result<PeerEntry> {
    ensure!(
        !secret.is_empty() && secret.len() <= MAX_PEER_SECRET_BYTES,
        "peer secret must be non-empty and at most {MAX_PEER_SECRET_BYTES} bytes"
    );
    ensure!(
        !secret.chars().any(char::is_control),
        "peer secret must not contain control characters"
    );
    let _guard = lock(state_dir)?;
    let mut registry: PeerRegistry = read_json(state_dir, PEERS_FILE)?;
    let index = registry
        .peers
        .iter()
        .position(|peer| peer.alias == alias)
        .with_context(|| format!("peer {alias:?} is not registered"))?;
    let reference = store_secret(state_dir, secret)?;
    registry.peers[index].credential_ref = Some(reference);
    validate_peer_registry(&registry)?;
    write_json(state_dir, PEERS_FILE, &registry)?;
    Ok(registry.peers[index].clone())
}

/// Resolves the secret behind one peer's opaque credential reference.
///
/// # Errors
/// Returns an error for a malformed reference or an unavailable credential
/// store.
pub fn load_peer_secret(state_dir: &Path, alias: &str) -> Result<Option<String>> {
    let registry = list_peers(state_dir)?;
    let Some(peer) = registry.peers.into_iter().find(|peer| peer.alias == alias) else {
        return Ok(None);
    };
    let Some(reference) = peer.credential_ref else {
        return Ok(None);
    };
    ensure!(
        is_valid_credential_ref(&reference),
        "peer credential reference is malformed"
    );
    if let Some(id) = reference.strip_prefix("os:") {
        let entry = keyring::Entry::new(PEER_SECRET_SERVICE, id)
            .context("open peer OS credential entry")?;
        return Ok(Some(
            entry
                .get_password()
                .context("read peer secret from the OS credential store")?,
        ));
    }
    if let Some(id) = reference.strip_prefix("file:") {
        let secrets: PeerSecrets = read_json(state_dir, SECRETS_FILE)?;
        return Ok(secrets.get(id).cloned());
    }
    bail!("unsupported peer credential reference")
}

fn store_secret(state_dir: &Path, secret: &str) -> Result<String> {
    let id = generate_credential_id()?;
    if os_store_enabled() {
        if let Ok(entry) = keyring::Entry::new(PEER_SECRET_SERVICE, &id) {
            if entry.set_password(secret).is_ok() {
                return Ok(format!("os:{id}"));
            }
        }
    }
    let mut secrets: PeerSecrets = read_json(state_dir, SECRETS_FILE)?;
    ensure!(
        secrets.len() < FLEET_MAX_PEERS,
        "peer secret store exceeds {FLEET_MAX_PEERS} entries"
    );
    secrets.insert(id.clone(), secret.to_string());
    write_json(state_dir, SECRETS_FILE, &secrets)?;
    Ok(format!("file:{id}"))
}

fn os_store_enabled() -> bool {
    match std::env::var("FEANORFS_CREDENTIAL_STORE").as_deref() {
        Ok("file") => false,
        Ok("os") => true,
        _ => !cfg!(target_os = "macos"),
    }
}

fn generate_credential_id() -> Result<String> {
    let mut bytes = [0_u8; 16];
    getrandom::fill(&mut bytes).context("generate peer credential identifier")?;
    let mut id = String::with_capacity(39);
    id.push_str("fpeer1-");
    for byte in bytes {
        use std::fmt::Write as _;
        write!(id, "{byte:02x}").expect("writing to String cannot fail");
    }
    Ok(id)
}

#[cfg(test)]
mod tests {
    use super::*;
    use feanorfs_common::{FleetService, PresenceEntry, FLEET_DEFAULT_PRESENCE_TTL_MS};
    use tempfile::TempDir;

    fn peer(alias: &str, direction: PeerDirection) -> PeerEntry {
        PeerEntry {
            alias: alias.to_string(),
            workspace: format!("fsw1-{alias}"),
            direction,
            endpoint: None,
            credential_ref: None,
        }
    }

    fn store() -> TempDir {
        tempfile::tempdir().unwrap()
    }

    fn service(alias: &str, peers: &[&str]) -> FleetService {
        FleetService {
            alias: alias.to_string(),
            workspace: format!("fsw1-{alias}"),
            capabilities: Vec::new(),
            scope: Vec::new(),
            peers: peers.iter().map(|peer| (*peer).to_string()).collect(),
        }
    }

    fn presence(alias: &str, workspace: &str, heartbeat_ms: i64) -> PresenceEntry {
        PresenceEntry {
            alias: alias.to_string(),
            workspace: workspace.to_string(),
            heartbeat_ms,
            ttl_ms: FLEET_DEFAULT_PRESENCE_TTL_MS,
            paths: Vec::new(),
        }
    }

    fn presence_with_paths(
        alias: &str,
        workspace: &str,
        heartbeat_ms: i64,
        paths: &[&str],
    ) -> PresenceEntry {
        let mut entry = presence(alias, workspace, heartbeat_ms);
        entry.paths = paths.iter().map(|path| (*path).to_string()).collect();
        entry
    }

    #[test]
    fn peers_persist_sorted_and_remove() {
        let dir = store();
        add_peer(dir.path(), peer("beta", PeerDirection::Downstream)).unwrap();
        add_peer(dir.path(), peer("alpha", PeerDirection::Upstream)).unwrap();
        let registry = list_peers(dir.path()).unwrap();
        assert_eq!(
            registry
                .peers
                .iter()
                .map(|peer| peer.alias.as_str())
                .collect::<Vec<_>>(),
            vec!["alpha", "beta"]
        );

        let registry = remove_peer(dir.path(), "alpha").unwrap();
        assert_eq!(registry.peers.len(), 1);
        assert_eq!(registry.peers[0].alias, "beta");

        // Re-adding an alias replaces the entry instead of duplicating it.
        add_peer(dir.path(), peer("beta", PeerDirection::Peer)).unwrap();
        let registry = list_peers(dir.path()).unwrap();
        assert_eq!(registry.peers.len(), 1);
        assert_eq!(registry.peers[0].direction, PeerDirection::Peer);
    }

    #[test]
    fn peer_secret_is_indirected_through_the_private_store() {
        let dir = store();
        add_peer(dir.path(), peer("alpha", PeerDirection::Peer)).unwrap();
        let entry = set_peer_secret(dir.path(), "alpha", "super-secret-token").unwrap();
        let reference = entry.credential_ref.clone().unwrap();
        assert!(reference.starts_with("file:"));

        let raw = std::fs::read_to_string(dir.path().join(PEERS_FILE)).unwrap();
        assert!(!raw.contains("super-secret-token"));
        assert!(raw.contains(&reference));

        assert_eq!(
            load_peer_secret(dir.path(), "alpha").unwrap().as_deref(),
            Some("super-secret-token")
        );
        assert_eq!(load_peer_secret(dir.path(), "missing").unwrap(), None);
    }

    #[test]
    fn flow_view_is_deterministic_without_self_edges() {
        let dir = store();
        let manifest = FleetManifest {
            services: vec![
                service("alpha", &["beta"]),
                service("beta", &["gamma"]),
                service("gamma", &[]),
            ],
        };
        let registry = PeerRegistry {
            peers: vec![
                peer("beta", PeerDirection::Upstream),
                peer("gamma", PeerDirection::Downstream),
            ],
        };
        save_fleet_manifest(dir.path(), &manifest).unwrap();
        let loaded = load_fleet_manifest(dir.path()).unwrap();
        let view = build_flow_view(&loaded, &registry).unwrap();
        assert_eq!(view.nodes, vec!["alpha", "beta", "gamma"]);
        assert_eq!(view.edges.len(), 2);
        assert_eq!(view.edges[0].from, "alpha");
        assert_eq!(view.edges[0].to, "beta");
        assert_eq!(view.edges[0].direction, PeerDirection::Upstream);
        assert_eq!(view.edges[1].to, "gamma");
        assert!(view.edges.iter().all(|edge| edge.from != edge.to));
    }

    #[test]
    fn peer_events_are_bounded_and_keep_newest() {
        let dir = store();
        for index in 0..(FLEET_MAX_PEER_EVENTS + 6) {
            record_peer_event(
                dir.path(),
                PeerEventKind::Added,
                Some("alpha"),
                Some("added"),
                index as i64,
            )
            .unwrap();
        }
        let file = read_peer_events(dir.path()).unwrap();
        assert_eq!(file.events.len(), FLEET_MAX_PEER_EVENTS);
        assert_eq!(file.events.first().unwrap().seq, 6);
        assert_eq!(
            file.events.last().unwrap().seq,
            (FLEET_MAX_PEER_EVENTS + 5) as u64
        );
        assert!(file.events.windows(2).all(|pair| pair[0].seq < pair[1].seq));
    }

    #[test]
    fn presence_overlap_detects_aliases_in_multiple_workspaces() {
        let dir = store();
        update_presence(dir.path(), presence("alpha", "fsw1-a", 1_000), 1_000).unwrap();
        update_presence(dir.path(), presence("alpha", "fsw1-b", 1_000), 1_000).unwrap();
        update_presence(dir.path(), presence("beta", "fsw1-a", 1_000), 1_000).unwrap();

        assert_eq!(active_presence(dir.path(), 1_000).unwrap().len(), 3);
        assert_eq!(
            check_presence_overlap(dir.path(), 1_000).unwrap(),
            vec!["alpha"]
        );

        // At exactly heartbeat + ttl every entry is expired.
        let expired_at = 1_000 + FLEET_DEFAULT_PRESENCE_TTL_MS;
        assert!(active_presence(dir.path(), expired_at).unwrap().is_empty());
        assert!(check_presence_overlap(dir.path(), expired_at)
            .unwrap()
            .is_empty());
    }

    #[test]
    fn update_presence_prunes_expired_entries() {
        let dir = store();
        update_presence(dir.path(), presence("alpha", "fsw1-a", 1_000), 1_000).unwrap();
        let later = 1_000 + FLEET_DEFAULT_PRESENCE_TTL_MS;
        let snapshot =
            update_presence(dir.path(), presence("beta", "fsw1-a", later), later).unwrap();
        assert_eq!(snapshot.entries.len(), 1);
        assert_eq!(snapshot.entries[0].alias, "beta");
    }

    #[test]
    fn path_presence_overlap_lists_only_shared_live_paths() {
        let dir = store();
        let now = 1_000;
        update_presence(
            dir.path(),
            presence_with_paths("alpha", "fsw1-a", now, &["src/a.rs", "src/b.rs"]),
            now,
        )
        .unwrap();
        update_presence(
            dir.path(),
            presence_with_paths("beta", "fsw1-a", now, &["src/a.rs", "src/c.rs"]),
            now,
        )
        .unwrap();
        update_presence(
            dir.path(),
            presence_with_paths("gamma", "fsw1-a", now, &["src/b.rs"]),
            now,
        )
        .unwrap();

        assert_eq!(
            check_path_presence_overlap(dir.path(), now).unwrap(),
            vec![
                PathPresenceOverlap {
                    workspace: "fsw1-a".to_string(),
                    path: "src/a.rs".to_string(),
                    aliases: vec!["alpha".to_string(), "beta".to_string()],
                },
                PathPresenceOverlap {
                    workspace: "fsw1-a".to_string(),
                    path: "src/b.rs".to_string(),
                    aliases: vec!["alpha".to_string(), "gamma".to_string()],
                },
            ]
        );
    }

    #[test]
    fn path_presence_overlap_ignores_distinct_paths_and_workspaces() {
        let dir = store();
        let now = 1_000;
        update_presence(
            dir.path(),
            presence_with_paths("alpha", "fsw1-a", now, &["src/a.rs"]),
            now,
        )
        .unwrap();
        // Same workspace, different path: no collision.
        update_presence(
            dir.path(),
            presence_with_paths("beta", "fsw1-a", now, &["src/b.rs"]),
            now,
        )
        .unwrap();
        // Same path, different workspace: no collision.
        update_presence(
            dir.path(),
            presence_with_paths("alpha", "fsw1-b", now, &["src/a.rs"]),
            now,
        )
        .unwrap();
        assert!(check_path_presence_overlap(dir.path(), now)
            .unwrap()
            .is_empty());

        update_presence(
            dir.path(),
            presence_with_paths("beta", "fsw1-b", now, &["src/a.rs"]),
            now,
        )
        .unwrap();
        assert_eq!(
            check_path_presence_overlap(dir.path(), now).unwrap(),
            vec![PathPresenceOverlap {
                workspace: "fsw1-b".to_string(),
                path: "src/a.rs".to_string(),
                aliases: vec!["alpha".to_string(), "beta".to_string()],
            }]
        );
    }

    #[test]
    fn path_presence_overlap_ignores_expired_entries() {
        let dir = store();
        let now = 1_000;
        update_presence(
            dir.path(),
            presence_with_paths("alpha", "fsw1-a", now, &["src/a.rs"]),
            now,
        )
        .unwrap();
        update_presence(
            dir.path(),
            presence_with_paths("beta", "fsw1-a", now, &["src/a.rs"]),
            now,
        )
        .unwrap();
        assert_eq!(
            check_path_presence_overlap(dir.path(), now).unwrap().len(),
            1
        );

        let expired_at = now + FLEET_DEFAULT_PRESENCE_TTL_MS;
        assert!(check_path_presence_overlap(dir.path(), expired_at)
            .unwrap()
            .is_empty());
    }
}
