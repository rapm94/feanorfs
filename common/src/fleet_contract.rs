//! Fleet contracts: peer registry, service manifest, flow graph, peer events,
//! presence, and the `fflow1` flow-signal profile carried in `ffmsg1` bodies.
//!
//! The module is pure: no I/O, no wall clocks, no side effects. Every
//! persisted collection is bounded and validated before it is written or
//! accepted, and every parser accepts only canonical compact JSON so unknown
//! or malformed profiles stay ordinary message text.

use crate::{
    is_safe_rel_path, is_valid_agent_name, is_valid_capability, is_valid_hash,
    is_valid_scope_entry, AGENT_MESSAGE_MAX_BODY_BYTES,
};
use anyhow::{ensure, Result};
use serde::{Deserialize, Serialize};
use std::collections::BTreeSet;

/// Discriminator prefix for flow-signal profiles carried inside `ffmsg1.body`.
pub const FLEET_FLOW_DISCRIMINATOR: &str = "fflow1";

/// Maximum peers retained in one peer registry.
pub const FLEET_MAX_PEERS: usize = 64;
/// Maximum services described by one fleet manifest.
pub const FLEET_MAX_SERVICES: usize = 64;
/// Maximum peer events retained locally (newest win).
pub const FLEET_MAX_PEER_EVENTS: usize = 64;
/// Maximum presence entries retained locally.
pub const FLEET_MAX_PRESENCE: usize = 256;
/// Maximum nodes rendered into one flow view.
pub const FLEET_MAX_FLOW_NODES: usize = 256;
/// Maximum edges rendered into one flow view.
pub const FLEET_MAX_FLOW_EDGES: usize = 256;
/// Maximum UTF-8 byte length of one opaque workspace reference.
pub const FLEET_MAX_WORKSPACE_BYTES: usize = 255;
/// Maximum UTF-8 byte length of one peer endpoint hint.
pub const FLEET_MAX_ENDPOINT_BYTES: usize = 512;
/// Maximum UTF-8 byte length of one credential reference.
pub const FLEET_MAX_CREDENTIAL_REF_BYTES: usize = 128;
/// Maximum UTF-8 byte length of one flow-signal topic.
pub const FLEET_MAX_TOPIC_BYTES: usize = 256;
/// Maximum UTF-8 byte length of one flow-signal detail.
pub const FLEET_MAX_DETAIL_BYTES: usize = 1024;
/// Maximum UTF-8 byte length of one peer-event detail.
pub const FLEET_MAX_EVENT_DETAIL_BYTES: usize = 512;
/// Maximum UTF-8 byte length of one path/glob scope entry.
pub const FLEET_MAX_SERVICE_PATH_BYTES: usize = 1024;
/// Maximum aggregate UTF-8 bytes across one service scope.
pub const FLEET_MAX_SERVICE_SCOPE_BYTES: usize = 4096;
/// Maximum path/glob entries in one service scope.
pub const FLEET_MAX_SERVICE_SCOPE: usize = 64;
/// Maximum capability entries in one service definition.
pub const FLEET_MAX_SERVICE_CAPABILITIES: usize = 64;
/// Maximum encoded `fflow1` profile bytes (bounded by the `ffmsg1` body cap).
pub const FLEET_MAX_FLOW_PROFILE_BYTES: usize = AGENT_MESSAGE_MAX_BODY_BYTES;
/// Minimum accepted presence time-to-live.
pub const FLEET_MIN_PRESENCE_TTL_MS: i64 = 1_000;
/// Maximum accepted presence time-to-live (one hour).
pub const FLEET_MAX_PRESENCE_TTL_MS: i64 = 3_600_000;
/// Default presence time-to-live.
pub const FLEET_DEFAULT_PRESENCE_TTL_MS: i64 = 60_000;

/// Whether `value` is a bounded opaque workspace reference (`fsw1-…` shape or
/// any portable identifier token). Never a filesystem path.
#[must_use]
pub fn is_valid_workspace_ref(value: &str) -> bool {
    !value.is_empty()
        && value.len() <= FLEET_MAX_WORKSPACE_BYTES
        && !value.starts_with('.')
        && value
            .bytes()
            .all(|byte| byte.is_ascii_alphanumeric() || matches!(byte, b'-' | b'_' | b'.'))
}

/// Whether `value` is a bounded credential *reference* persisted in JSON.
/// The reference never contains the secret itself.
#[must_use]
pub fn is_valid_credential_ref(value: &str) -> bool {
    !value.is_empty()
        && value.len() <= FLEET_MAX_CREDENTIAL_REF_BYTES
        && value.bytes().all(|byte| {
            byte.is_ascii_lowercase() || byte.is_ascii_digit() || matches!(byte, b'-' | b'_' | b':')
        })
}

fn ensure_bounded_text(value: &str, label: &str, maximum: usize) -> Result<()> {
    ensure!(
        !value.is_empty() && value.len() <= maximum,
        "{label} must be non-empty and at most {maximum} bytes"
    );
    ensure!(
        !value.chars().any(char::is_control),
        "{label} must not contain control characters"
    );
    Ok(())
}

fn ensure_sorted_unique(list: &[String], label: &str, maximum: usize) -> Result<()> {
    ensure!(list.len() <= maximum, "{label} exceeds {maximum} entries");
    for pair in list.windows(2) {
        ensure!(
            pair[0] < pair[1],
            "{label} must be sorted ascending with no duplicates"
        );
    }
    Ok(())
}

/// Direction of one peer relationship relative to the local service.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum PeerDirection {
    /// The local service consumes work/snapshots from the peer.
    Upstream,
    /// The local service feeds work/snapshots to the peer.
    Downstream,
    /// Symmetric collaboration.
    Peer,
}

/// One configured remote peer. Contains a credential *reference* only.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct PeerEntry {
    /// Local alias used to address this peer.
    pub alias: String,
    /// Opaque workspace reference of the peer.
    pub workspace: String,
    pub direction: PeerDirection,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub endpoint: Option<String>,
    /// Opaque reference resolved by the credential store; never a secret.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub credential_ref: Option<String>,
}

/// Validates one peer entry.
///
/// # Errors
/// Returns an error for an invalid alias, workspace, endpoint, or credential
/// reference.
pub fn validate_peer_entry(entry: &PeerEntry) -> Result<()> {
    ensure!(
        is_valid_agent_name(&entry.alias),
        "peer alias {:?} is not a valid agent name",
        entry.alias
    );
    ensure!(
        is_valid_workspace_ref(&entry.workspace),
        "peer workspace {:?} is not a bounded opaque reference",
        entry.workspace
    );
    if let Some(endpoint) = &entry.endpoint {
        ensure_bounded_text(endpoint, "peer endpoint", FLEET_MAX_ENDPOINT_BYTES)?;
        ensure!(
            !endpoint.chars().any(char::is_whitespace),
            "peer endpoint must not contain whitespace"
        );
    }
    if let Some(reference) = &entry.credential_ref {
        ensure!(
            is_valid_credential_ref(reference),
            "peer credential_ref {reference:?} is not a bounded reference"
        );
    }
    Ok(())
}

/// Bounded peer routing registry persisted as `peers.json`.
#[derive(Debug, Clone, Default, PartialEq, Eq, Serialize, Deserialize)]
pub struct PeerRegistry {
    #[serde(default)]
    pub peers: Vec<PeerEntry>,
}

/// Validates a peer registry (bound, unique aliases, per-entry rules).
///
/// # Errors
/// Returns an error for an oversized registry, duplicate alias, or invalid
/// entry.
pub fn validate_peer_registry(registry: &PeerRegistry) -> Result<()> {
    ensure!(
        registry.peers.len() <= FLEET_MAX_PEERS,
        "peer registry exceeds {FLEET_MAX_PEERS} entries"
    );
    let mut aliases = BTreeSet::new();
    for peer in &registry.peers {
        validate_peer_entry(peer)?;
        ensure!(
            aliases.insert(peer.alias.as_str()),
            "peer registry contains duplicate alias {:?}",
            peer.alias
        );
    }
    Ok(())
}

/// One service described by a fleet manifest.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct FleetService {
    pub alias: String,
    pub workspace: String,
    #[serde(default)]
    pub capabilities: Vec<String>,
    /// Exact portable paths or supported `dir/**` containment globs.
    #[serde(default)]
    pub scope: Vec<String>,
    /// Aliases of related services; never the service itself.
    #[serde(default)]
    pub peers: Vec<String>,
}

fn validate_service_scope(scope: &[String]) -> Result<()> {
    ensure_sorted_unique(scope, "service scope", FLEET_MAX_SERVICE_SCOPE)?;
    let mut total = 0usize;
    for entry in scope {
        ensure!(
            is_valid_scope_entry(entry),
            "service scope entry {entry:?} is not a canonical path or supported `dir/**` glob"
        );
        ensure!(
            entry.len() <= FLEET_MAX_SERVICE_PATH_BYTES,
            "service scope entry {entry:?} exceeds {FLEET_MAX_SERVICE_PATH_BYTES} bytes"
        );
        total = total.saturating_add(entry.len());
    }
    ensure!(
        total <= FLEET_MAX_SERVICE_SCOPE_BYTES,
        "service scope exceeds {FLEET_MAX_SERVICE_SCOPE_BYTES} aggregate bytes"
    );
    Ok(())
}

/// Validates a set of canonical workspace-relative paths carried by a
/// presence heartbeat or flow-signal profile.
fn validate_presence_paths(paths: &[String]) -> Result<()> {
    ensure_sorted_unique(paths, "presence paths", FLEET_MAX_SERVICE_SCOPE)?;
    let mut total = 0usize;
    for entry in paths {
        ensure!(
            is_safe_rel_path(entry),
            "presence path {entry:?} is not a canonical workspace-relative path"
        );
        ensure!(
            entry.len() <= FLEET_MAX_SERVICE_PATH_BYTES,
            "presence path {entry:?} exceeds {FLEET_MAX_SERVICE_PATH_BYTES} bytes"
        );
        total = total.saturating_add(entry.len());
    }
    ensure!(
        total <= FLEET_MAX_SERVICE_SCOPE_BYTES,
        "presence paths exceed {FLEET_MAX_SERVICE_SCOPE_BYTES} aggregate bytes"
    );
    Ok(())
}

fn validate_service(service: &FleetService) -> Result<()> {
    ensure!(
        is_valid_agent_name(&service.alias),
        "service alias {:?} is not a valid agent name",
        service.alias
    );
    ensure!(
        is_valid_workspace_ref(&service.workspace),
        "service workspace {:?} is not a bounded opaque reference",
        service.workspace
    );
    ensure_sorted_unique(
        &service.capabilities,
        "service capabilities",
        FLEET_MAX_SERVICE_CAPABILITIES,
    )?;
    for capability in &service.capabilities {
        ensure!(
            is_valid_capability(capability),
            "service capability {capability:?} is not a valid lowercase identifier"
        );
    }
    validate_service_scope(&service.scope)?;
    ensure_sorted_unique(&service.peers, "service peers", FLEET_MAX_PEERS)?;
    for peer in &service.peers {
        ensure!(
            is_valid_agent_name(peer),
            "service peer {peer:?} is not a valid agent name"
        );
        ensure!(
            peer != &service.alias,
            "service {:?} must not list itself as a peer",
            service.alias
        );
    }
    Ok(())
}

/// Bounded fleet topology persisted as `fleet-manifest.json`.
#[derive(Debug, Clone, Default, PartialEq, Eq, Serialize, Deserialize)]
pub struct FleetManifest {
    #[serde(default)]
    pub services: Vec<FleetService>,
}

/// Validates a fleet manifest: bounds, unique aliases, no self-edges, valid
/// globs, and referential integrity for every declared peer alias.
///
/// # Errors
/// Returns an error for any out-of-bounds, duplicate, self-referential, or
/// dangling service relationship.
pub fn validate_fleet_manifest(manifest: &FleetManifest) -> Result<()> {
    ensure!(
        manifest.services.len() <= FLEET_MAX_SERVICES,
        "fleet manifest exceeds {FLEET_MAX_SERVICES} services"
    );
    let mut aliases = BTreeSet::new();
    for service in &manifest.services {
        validate_service(service)?;
        ensure!(
            aliases.insert(service.alias.as_str()),
            "fleet manifest contains duplicate service alias {:?}",
            service.alias
        );
    }
    for service in &manifest.services {
        for peer in &service.peers {
            ensure!(
                aliases.contains(peer.as_str()),
                "service {:?} references unknown peer {peer:?}",
                service.alias
            );
        }
    }
    Ok(())
}

/// One directed flow relationship rendered from the manifest and registry.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct FlowEdge {
    pub from: String,
    pub to: String,
    pub direction: PeerDirection,
    #[serde(default, skip_serializing_if = "Vec::is_empty")]
    pub capabilities: Vec<String>,
}

/// Deterministic derived flow graph. Compute on read; never persisted.
#[derive(Debug, Clone, Default, PartialEq, Eq, Serialize, Deserialize)]
pub struct FlowView {
    #[serde(default)]
    pub nodes: Vec<String>,
    #[serde(default)]
    pub edges: Vec<FlowEdge>,
}

/// Validates one flow view (sorted unique nodes, bounded edges, no self-edges,
/// known endpoints).
///
/// # Errors
/// Returns an error for an out-of-bounds or inconsistent flow view.
pub fn validate_flow_view(view: &FlowView) -> Result<()> {
    ensure_sorted_unique(&view.nodes, "flow nodes", FLEET_MAX_FLOW_NODES)?;
    for node in &view.nodes {
        ensure!(
            is_valid_agent_name(node),
            "flow node {node:?} is not a valid agent name"
        );
    }
    ensure!(
        view.edges.len() <= FLEET_MAX_FLOW_EDGES,
        "flow view exceeds {FLEET_MAX_FLOW_EDGES} edges"
    );
    for pair in view.edges.windows(2) {
        let left = (&pair[0].from, &pair[0].to);
        let right = (&pair[1].from, &pair[1].to);
        ensure!(left < right, "flow edges must be sorted by endpoints");
    }
    for edge in &view.edges {
        ensure!(
            edge.from != edge.to,
            "flow edge {} must not be a self-edge",
            edge.from
        );
        ensure!(
            view.nodes.binary_search(&edge.from).is_ok()
                && view.nodes.binary_search(&edge.to).is_ok(),
            "flow edge {} -> {} references an unknown node",
            edge.from,
            edge.to
        );
        ensure_sorted_unique(
            &edge.capabilities,
            "flow edge capabilities",
            FLEET_MAX_SERVICE_CAPABILITIES,
        )?;
        for capability in &edge.capabilities {
            ensure!(
                is_valid_capability(capability),
                "flow edge capability {capability:?} is not a valid identifier"
            );
        }
    }
    Ok(())
}

/// Kind of one local peer-lifecycle event.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum PeerEventKind {
    Added,
    Removed,
    Connected,
    Disconnected,
    ManifestUpdated,
}

/// One bounded peer-lifecycle event.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct PeerEvent {
    /// Strictly increasing sequence number assigned by the recorder.
    pub seq: u64,
    pub at_ms: i64,
    pub kind: PeerEventKind,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub alias: Option<String>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub detail: Option<String>,
}

/// Bounded peer-event log persisted as `peer-events.json` (oldest evicted).
#[derive(Debug, Clone, Default, PartialEq, Eq, Serialize, Deserialize)]
pub struct PeerEventsFile {
    #[serde(default)]
    pub events: Vec<PeerEvent>,
}

/// Validates a bounded peer-event log.
///
/// # Errors
/// Returns an error for too many entries, non-increasing sequence numbers, or
/// invalid alias/detail text.
pub fn validate_peer_events(file: &PeerEventsFile) -> Result<()> {
    ensure!(
        file.events.len() <= FLEET_MAX_PEER_EVENTS,
        "peer event log exceeds {FLEET_MAX_PEER_EVENTS} entries"
    );
    let mut previous: Option<u64> = None;
    for event in &file.events {
        if let Some(previous) = previous {
            ensure!(
                event.seq > previous,
                "peer event sequence numbers must strictly increase"
            );
        }
        previous = Some(event.seq);
        if let Some(alias) = &event.alias {
            ensure!(
                is_valid_agent_name(alias),
                "peer event alias {alias:?} is not a valid agent name"
            );
        }
        if let Some(detail) = &event.detail {
            ensure_bounded_text(detail, "peer event detail", FLEET_MAX_EVENT_DETAIL_BYTES)?;
        }
    }
    Ok(())
}

/// One live presence heartbeat for an alias in a workspace.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct PresenceEntry {
    pub alias: String,
    pub workspace: String,
    pub heartbeat_ms: i64,
    pub ttl_ms: i64,
    /// Canonical workspace-relative paths this alias is touching.
    #[serde(default, skip_serializing_if = "Vec::is_empty")]
    pub paths: Vec<String>,
}

impl PresenceEntry {
    /// Whether this heartbeat is still live at `now_ms`.
    #[must_use]
    pub fn is_active(&self, now_ms: i64) -> bool {
        now_ms.saturating_sub(self.heartbeat_ms) < self.ttl_ms
    }

    /// Absolute expiry instant in Unix milliseconds.
    #[must_use]
    pub fn expires_at_ms(&self) -> i64 {
        self.heartbeat_ms.saturating_add(self.ttl_ms)
    }
}

/// Bounded presence projection persisted as `presence.json`.
#[derive(Debug, Clone, Default, PartialEq, Eq, Serialize, Deserialize)]
pub struct PresenceSnapshot {
    #[serde(default)]
    pub entries: Vec<PresenceEntry>,
}

impl PresenceSnapshot {
    /// Drops every expired entry and returns how many were removed.
    pub fn prune_expired(&mut self, now_ms: i64) -> usize {
        let before = self.entries.len();
        self.entries.retain(|entry| entry.is_active(now_ms));
        before - self.entries.len()
    }
}

/// Validates a presence snapshot: bounds, per-entry rules, and one heartbeat
/// per (alias, workspace) pair.
///
/// # Errors
/// Returns an error for an out-of-bounds snapshot, invalid TTL, or duplicate
/// (alias, workspace) pair.
pub fn validate_presence_snapshot(snapshot: &PresenceSnapshot) -> Result<()> {
    ensure!(
        snapshot.entries.len() <= FLEET_MAX_PRESENCE,
        "presence snapshot exceeds {FLEET_MAX_PRESENCE} entries"
    );
    let mut pairs = BTreeSet::new();
    for entry in &snapshot.entries {
        ensure!(
            is_valid_agent_name(&entry.alias),
            "presence alias {:?} is not a valid agent name",
            entry.alias
        );
        ensure!(
            is_valid_workspace_ref(&entry.workspace),
            "presence workspace {:?} is not a bounded opaque reference",
            entry.workspace
        );
        ensure!(
            (FLEET_MIN_PRESENCE_TTL_MS..=FLEET_MAX_PRESENCE_TTL_MS).contains(&entry.ttl_ms),
            "presence ttl_ms must be between {FLEET_MIN_PRESENCE_TTL_MS} and {FLEET_MAX_PRESENCE_TTL_MS}"
        );
        validate_presence_paths(&entry.paths)?;
        ensure!(
            pairs.insert((entry.alias.as_str(), entry.workspace.as_str())),
            "presence snapshot contains duplicate alias/workspace pair"
        );
    }
    Ok(())
}

/// Kind of one `fflow1` flow signal.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum FlowSignalKind {
    /// Fire-and-forget notification about a topic.
    Notify,
    /// Bounded question expecting an answer.
    Ask,
    /// Bounded answer to an earlier question.
    Answer,
    /// Presence heartbeat carrying a TTL.
    Presence,
}

/// `fflow1` profile carried inside an `ffmsg1` body.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct FlowSignalProfile {
    pub kind: FlowSignalKind,
    /// Sender service alias.
    pub alias: String,
    /// Sender (or presence) workspace reference.
    pub workspace: String,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub topic: Option<String>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub about_snapshot: Option<String>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub detail: Option<String>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub ttl_ms: Option<i64>,
    /// Canonical workspace-relative paths a presence heartbeat covers.
    #[serde(default, skip_serializing_if = "Vec::is_empty")]
    pub paths: Vec<String>,
}

/// Validates one flow-signal profile against its kind-specific shape.
///
/// # Errors
/// Returns an error for an invalid alias/workspace, a missing kind-specific
/// field, a field not allowed for the kind, or an out-of-bounds value.
pub fn validate_flow_signal(profile: &FlowSignalProfile) -> Result<()> {
    ensure!(
        is_valid_agent_name(&profile.alias),
        "flow signal alias {:?} is not a valid agent name",
        profile.alias
    );
    ensure!(
        is_valid_workspace_ref(&profile.workspace),
        "flow signal workspace {:?} is not a bounded opaque reference",
        profile.workspace
    );
    if let Some(topic) = &profile.topic {
        ensure_bounded_text(topic, "flow signal topic", FLEET_MAX_TOPIC_BYTES)?;
    }
    if let Some(detail) = &profile.detail {
        ensure_bounded_text(detail, "flow signal detail", FLEET_MAX_DETAIL_BYTES)?;
    }
    if let Some(snapshot) = &profile.about_snapshot {
        ensure!(
            is_valid_hash(snapshot),
            "flow signal about_snapshot must be a full snapshot id"
        );
    }
    match profile.kind {
        FlowSignalKind::Notify => {
            ensure!(profile.topic.is_some(), "notify requires a topic");
            ensure!(
                profile.ttl_ms.is_none(),
                "notify must not carry a presence ttl"
            );
            ensure!(
                profile.paths.is_empty(),
                "notify must not carry presence paths"
            );
        }
        FlowSignalKind::Ask => {
            ensure!(profile.topic.is_some(), "ask requires a topic");
            ensure!(profile.detail.is_some(), "ask requires a question detail");
            ensure!(
                profile.ttl_ms.is_none(),
                "ask must not carry a presence ttl"
            );
            ensure!(
                profile.paths.is_empty(),
                "ask must not carry presence paths"
            );
        }
        FlowSignalKind::Answer => {
            ensure!(profile.topic.is_some(), "answer requires a topic");
            ensure!(profile.detail.is_some(), "answer requires an answer detail");
            ensure!(
                profile.ttl_ms.is_none(),
                "answer must not carry a presence ttl"
            );
            ensure!(
                profile.paths.is_empty(),
                "answer must not carry presence paths"
            );
        }
        FlowSignalKind::Presence => {
            let ttl = profile
                .ttl_ms
                .ok_or_else(|| anyhow::anyhow!("presence requires a ttl_ms"))?;
            ensure!(
                (FLEET_MIN_PRESENCE_TTL_MS..=FLEET_MAX_PRESENCE_TTL_MS).contains(&ttl),
                "presence ttl_ms must be between {FLEET_MIN_PRESENCE_TTL_MS} and {FLEET_MAX_PRESENCE_TTL_MS}"
            );
            ensure!(
                profile.topic.is_none()
                    && profile.detail.is_none()
                    && profile.about_snapshot.is_none(),
                "presence must not carry topic, detail, or about_snapshot"
            );
            validate_presence_paths(&profile.paths)?;
        }
    }
    Ok(())
}

/// Encodes one flow signal as `fflow1:` followed by canonical compact JSON.
///
/// # Errors
/// Returns an error for an invalid profile or an encoding that exceeds the
/// `ffmsg1` body bound.
pub fn encode_flow_signal(profile: &FlowSignalProfile) -> Result<String> {
    validate_flow_signal(profile)?;
    let encoded = format!(
        "{FLEET_FLOW_DISCRIMINATOR}:{}",
        serde_json::to_string(profile)?
    );
    ensure!(
        encoded.len() <= FLEET_MAX_FLOW_PROFILE_BYTES,
        "encoded flow signal exceeds the {FLEET_MAX_FLOW_PROFILE_BYTES}-byte body bound"
    );
    Ok(encoded)
}

/// Parses one `fflow1` flow signal. Returns `None` for unknown discriminators,
/// malformed payloads, non-canonical JSON, or out-of-bounds profiles.
#[must_use]
pub fn parse_flow_signal(body: &str) -> Option<FlowSignalProfile> {
    if body.len() > FLEET_MAX_FLOW_PROFILE_BYTES {
        return None;
    }
    let json = body.strip_prefix(FLEET_FLOW_DISCRIMINATOR)?;
    let json = json.strip_prefix(':')?;
    let profile: FlowSignalProfile = serde_json::from_str(json).ok()?;
    // Canonical compact JSON: a payload that does not re-encode to the exact
    // same bytes (whitespace, reordered or unknown fields) is not canonical.
    if serde_json::to_string(&profile).ok()? != json {
        return None;
    }
    validate_flow_signal(&profile).ok()?;
    Some(profile)
}

#[cfg(test)]
mod tests {
    use super::*;

    fn notify() -> FlowSignalProfile {
        FlowSignalProfile {
            kind: FlowSignalKind::Notify,
            alias: "worker".to_string(),
            workspace: "fsw1-abc".to_string(),
            topic: Some("build".to_string()),
            about_snapshot: Some("a".repeat(64)),
            detail: Some("build finished".to_string()),
            ttl_ms: None,
            paths: Vec::new(),
        }
    }

    fn ask() -> FlowSignalProfile {
        FlowSignalProfile {
            kind: FlowSignalKind::Ask,
            alias: "worker".to_string(),
            workspace: "fsw1-abc".to_string(),
            topic: Some("review".to_string()),
            about_snapshot: None,
            detail: Some("who owns src/main.rs?".to_string()),
            ttl_ms: None,
            paths: Vec::new(),
        }
    }

    fn answer() -> FlowSignalProfile {
        FlowSignalProfile {
            kind: FlowSignalKind::Answer,
            alias: "reviewer".to_string(),
            workspace: "fsw1-def".to_string(),
            topic: Some("review".to_string()),
            about_snapshot: None,
            detail: Some("worker owns it".to_string()),
            ttl_ms: None,
            paths: Vec::new(),
        }
    }

    fn presence() -> FlowSignalProfile {
        FlowSignalProfile {
            kind: FlowSignalKind::Presence,
            alias: "worker".to_string(),
            workspace: "fsw1-abc".to_string(),
            topic: None,
            about_snapshot: None,
            detail: None,
            ttl_ms: Some(FLEET_DEFAULT_PRESENCE_TTL_MS),
            paths: Vec::new(),
        }
    }

    #[test]
    fn flow_signal_roundtrips_every_kind() {
        for profile in [notify(), ask(), answer(), presence()] {
            let encoded = encode_flow_signal(&profile).unwrap();
            assert!(encoded.starts_with("fflow1:"));
            assert_eq!(parse_flow_signal(&encoded), Some(profile));
        }
    }

    #[test]
    fn flow_signal_is_exact_canonical_compact_json() {
        let mut profile = notify();
        profile.about_snapshot = None;
        assert_eq!(
            encode_flow_signal(&profile).unwrap(),
            concat!(
                "fflow1:{\"kind\":\"notify\",\"alias\":\"worker\",\"workspace\":\"fsw1-abc\",",
                "\"topic\":\"build\",\"detail\":\"build finished\"}"
            )
        );
    }

    #[test]
    fn flow_signal_rejects_unknown_or_noncanonical_profiles() {
        assert!(parse_flow_signal("fflow2:{}").is_none());
        assert!(parse_flow_signal("plain text").is_none());
        assert!(parse_flow_signal("").is_none());
        let encoded = encode_flow_signal(&notify()).unwrap();
        let spaced = format!("fflow1:{}", " {");
        assert!(parse_flow_signal(&spaced).is_none());
        let padded = encoded.replacen('{', "{ ", 1);
        assert!(parse_flow_signal(&padded).is_none());
        assert!(parse_flow_signal(&format!(
            "fflow1:{}",
            "x".repeat(FLEET_MAX_FLOW_PROFILE_BYTES)
        ))
        .is_none());
    }

    #[test]
    fn flow_signal_enforces_kind_specific_fields() {
        let mut missing_topic = notify();
        missing_topic.topic = None;
        assert!(encode_flow_signal(&missing_topic).is_err());

        let mut ask_without_detail = ask();
        ask_without_detail.detail = None;
        assert!(encode_flow_signal(&ask_without_detail).is_err());

        let mut answer_without_detail = answer();
        answer_without_detail.detail = None;
        assert!(encode_flow_signal(&answer_without_detail).is_err());

        let mut presence_with_topic = presence();
        presence_with_topic.topic = Some("unexpected".to_string());
        assert!(encode_flow_signal(&presence_with_topic).is_err());

        let mut presence_without_ttl = presence();
        presence_without_ttl.ttl_ms = None;
        assert!(encode_flow_signal(&presence_without_ttl).is_err());

        for ttl in [FLEET_MIN_PRESENCE_TTL_MS - 1, FLEET_MAX_PRESENCE_TTL_MS + 1] {
            let mut out_of_bounds = presence();
            out_of_bounds.ttl_ms = Some(ttl);
            assert!(encode_flow_signal(&out_of_bounds).is_err());
        }
    }

    #[test]
    fn flow_signal_rejects_invalid_identity_and_bounds() {
        let mut bad_alias = notify();
        bad_alias.alias = "bad/alias".to_string();
        assert!(encode_flow_signal(&bad_alias).is_err());

        let mut bad_workspace = notify();
        bad_workspace.workspace = "../escape".to_string();
        assert!(encode_flow_signal(&bad_workspace).is_err());

        let mut bad_snapshot = notify();
        bad_snapshot.about_snapshot = Some("short".to_string());
        assert!(encode_flow_signal(&bad_snapshot).is_err());

        let mut oversized_detail = notify();
        oversized_detail.detail = Some("x".repeat(FLEET_MAX_DETAIL_BYTES + 1));
        assert!(encode_flow_signal(&oversized_detail).is_err());

        let mut control_detail = notify();
        control_detail.detail = Some("bad\nline".to_string());
        assert!(encode_flow_signal(&control_detail).is_err());
    }

    #[test]
    fn flow_signal_encoding_stays_bounded() {
        let mut profile = notify();
        profile.detail = Some("x".repeat(FLEET_MAX_DETAIL_BYTES));
        assert!(encode_flow_signal(&profile).is_ok());
    }

    fn peer(alias: &str) -> PeerEntry {
        PeerEntry {
            alias: alias.to_string(),
            workspace: format!("fsw1-{alias}"),
            direction: PeerDirection::Peer,
            endpoint: None,
            credential_ref: None,
        }
    }

    #[test]
    fn peer_registry_validates_bounds_and_unique_aliases() {
        let registry = PeerRegistry {
            peers: vec![peer("alpha"), peer("beta")],
        };
        assert!(validate_peer_registry(&registry).is_ok());

        let duplicate = PeerRegistry {
            peers: vec![peer("alpha"), peer("alpha")],
        };
        assert!(validate_peer_registry(&duplicate).is_err());

        let too_many = PeerRegistry {
            peers: (0..=FLEET_MAX_PEERS)
                .map(|index| peer(&format!("peer{index}")))
                .collect(),
        };
        assert!(validate_peer_registry(&too_many).is_err());
    }

    #[test]
    fn peer_entry_rejects_secret_shaped_references() {
        let mut entry = peer("alpha");
        entry.credential_ref = Some("RAW-SECRET-TOKEN".to_string());
        // Uppercase and punctuation are not part of the reference alphabet.
        assert!(validate_peer_entry(&entry).is_err());
        entry.credential_ref = Some("file:fpeer1-abc".to_string());
        assert!(validate_peer_entry(&entry).is_ok());
    }

    #[test]
    fn peer_direction_wire_names_are_stable() {
        for (direction, name) in [
            (PeerDirection::Upstream, "upstream"),
            (PeerDirection::Downstream, "downstream"),
            (PeerDirection::Peer, "peer"),
        ] {
            assert_eq!(
                serde_json::to_value(direction).unwrap(),
                serde_json::json!(name)
            );
        }
    }

    fn service(alias: &str, peers: &[&str], scope: &[&str]) -> FleetService {
        FleetService {
            alias: alias.to_string(),
            workspace: format!("fsw1-{alias}"),
            capabilities: Vec::new(),
            scope: scope.iter().map(|entry| entry.to_string()).collect(),
            peers: peers.iter().map(|entry| entry.to_string()).collect(),
        }
    }

    fn manifest(services: Vec<FleetService>) -> FleetManifest {
        FleetManifest { services }
    }

    #[test]
    fn fleet_manifest_accepts_canonical_topology() {
        let topology = manifest(vec![
            service("alpha", &["beta"], &["Cargo.toml", "src/**"]),
            service("beta", &[], &["docs/**"]),
        ]);
        assert!(validate_fleet_manifest(&topology).is_ok());
    }

    #[test]
    fn fleet_manifest_rejects_self_edges_and_dangling_peers() {
        let self_edge = manifest(vec![service("alpha", &["alpha"], &[])]);
        assert!(validate_fleet_manifest(&self_edge).is_err());

        let dangling = manifest(vec![service("alpha", &["missing"], &[])]);
        assert!(validate_fleet_manifest(&dangling).is_err());
    }

    #[test]
    fn fleet_manifest_rejects_duplicates_bounds_and_bad_globs() {
        let duplicate = manifest(vec![service("alpha", &[], &[]), service("alpha", &[], &[])]);
        assert!(validate_fleet_manifest(&duplicate).is_err());

        let too_many = manifest(
            (0..=FLEET_MAX_SERVICES)
                .map(|index| service(&format!("service{index}"), &[], &[]))
                .collect(),
        );
        assert!(validate_fleet_manifest(&too_many).is_err());

        for glob in ["src/*.rs", "../escape", "", "src/**/deep"] {
            let bad = manifest(vec![service("alpha", &[], &[glob])]);
            assert!(
                validate_fleet_manifest(&bad).is_err(),
                "glob {glob:?} must be rejected"
            );
        }

        let unsorted_scope = FleetService {
            alias: "alpha".to_string(),
            workspace: "fsw1-alpha".to_string(),
            capabilities: Vec::new(),
            scope: vec!["zeta".to_string(), "alpha".to_string()],
            peers: Vec::new(),
        };
        assert!(validate_fleet_manifest(&manifest(vec![unsorted_scope])).is_err());
    }

    #[test]
    fn flow_view_validates_nodes_edges_and_self_edges() {
        let view = FlowView {
            nodes: vec!["alpha".to_string(), "beta".to_string()],
            edges: vec![FlowEdge {
                from: "alpha".to_string(),
                to: "beta".to_string(),
                direction: PeerDirection::Downstream,
                capabilities: Vec::new(),
            }],
        };
        assert!(validate_flow_view(&view).is_ok());

        let self_edge = FlowView {
            nodes: vec!["alpha".to_string()],
            edges: vec![FlowEdge {
                from: "alpha".to_string(),
                to: "alpha".to_string(),
                direction: PeerDirection::Peer,
                capabilities: Vec::new(),
            }],
        };
        assert!(validate_flow_view(&self_edge).is_err());

        let unknown = FlowView {
            nodes: vec!["alpha".to_string()],
            edges: vec![FlowEdge {
                from: "alpha".to_string(),
                to: "gamma".to_string(),
                direction: PeerDirection::Peer,
                capabilities: Vec::new(),
            }],
        };
        assert!(validate_flow_view(&unknown).is_err());
    }

    fn event(seq: u64, at_ms: i64) -> PeerEvent {
        PeerEvent {
            seq,
            at_ms,
            kind: PeerEventKind::Added,
            alias: Some("alpha".to_string()),
            detail: None,
        }
    }

    #[test]
    fn peer_events_validate_bounds_and_sequence() {
        let file = PeerEventsFile {
            events: vec![event(1, 10), event(2, 11)],
        };
        assert!(validate_peer_events(&file).is_ok());

        let unsorted = PeerEventsFile {
            events: vec![event(2, 10), event(1, 11)],
        };
        assert!(validate_peer_events(&unsorted).is_err());

        let too_many = PeerEventsFile {
            events: (0..=FLEET_MAX_PEER_EVENTS as u64)
                .map(|seq| event(seq, seq as i64))
                .collect(),
        };
        assert!(validate_peer_events(&too_many).is_err());

        let mut too_long = event(1, 10);
        too_long.detail = Some("x".repeat(FLEET_MAX_EVENT_DETAIL_BYTES + 1));
        assert!(validate_peer_events(&PeerEventsFile {
            events: vec![too_long],
        })
        .is_err());
    }

    fn presence_entry(alias: &str, workspace: &str, heartbeat_ms: i64) -> PresenceEntry {
        PresenceEntry {
            alias: alias.to_string(),
            workspace: workspace.to_string(),
            heartbeat_ms,
            ttl_ms: FLEET_DEFAULT_PRESENCE_TTL_MS,
            paths: Vec::new(),
        }
    }

    #[test]
    fn presence_ttl_prunes_expired_entries() {
        let mut snapshot = PresenceSnapshot {
            entries: vec![
                presence_entry("alpha", "fsw1-a", 1_000),
                presence_entry("beta", "fsw1-b", 1_000),
            ],
        };
        assert_eq!(snapshot.prune_expired(1_000), 0);
        assert_eq!(
            snapshot.prune_expired(1_000 + FLEET_DEFAULT_PRESENCE_TTL_MS),
            2
        );
        assert!(snapshot.entries.is_empty());
    }

    #[test]
    fn presence_snapshot_rejects_duplicates_and_bad_ttl() {
        let duplicate = PresenceSnapshot {
            entries: vec![
                presence_entry("alpha", "fsw1-a", 1_000),
                presence_entry("alpha", "fsw1-a", 2_000),
            ],
        };
        assert!(validate_presence_snapshot(&duplicate).is_err());

        // One alias may appear in two distinct workspaces.
        let multi_workspace = PresenceSnapshot {
            entries: vec![
                presence_entry("alpha", "fsw1-a", 1_000),
                presence_entry("alpha", "fsw1-b", 1_000),
            ],
        };
        assert!(validate_presence_snapshot(&multi_workspace).is_ok());

        let mut bad_ttl = presence_entry("alpha", "fsw1-a", 1_000);
        bad_ttl.ttl_ms = FLEET_MAX_PRESENCE_TTL_MS + 1;
        assert!(validate_presence_snapshot(&PresenceSnapshot {
            entries: vec![bad_ttl],
        })
        .is_err());
    }

    fn presence_entry_with_paths(
        alias: &str,
        workspace: &str,
        heartbeat_ms: i64,
        paths: &[&str],
    ) -> PresenceEntry {
        let mut entry = presence_entry(alias, workspace, heartbeat_ms);
        entry.paths = paths.iter().map(|path| (*path).to_string()).collect();
        entry
    }

    #[test]
    fn presence_paths_roundtrip_and_omit_empty() {
        let mut profile = presence();
        profile.paths = vec!["src/lib.rs".to_string(), "src/main.rs".to_string()];
        let encoded = encode_flow_signal(&profile).unwrap();
        assert_eq!(parse_flow_signal(&encoded), Some(profile));

        let entry =
            presence_entry_with_paths("alpha", "fsw1-a", 1_000, &["src/lib.rs", "src/main.rs"]);
        let snapshot = PresenceSnapshot {
            entries: vec![entry],
        };
        assert!(validate_presence_snapshot(&snapshot).is_ok());
        let encoded = serde_json::to_string(&snapshot).unwrap();
        let reparsed: PresenceSnapshot = serde_json::from_str(&encoded).unwrap();
        assert_eq!(reparsed, snapshot);

        // Old JSON without "paths" deserializes to an empty list and empty
        // lists are omitted again on encode.
        let old: PresenceEntry = serde_json::from_str(
            r#"{"alias":"alpha","workspace":"fsw1-a","heartbeat_ms":1,"ttl_ms":60000}"#,
        )
        .unwrap();
        assert!(old.paths.is_empty());
        assert!(!serde_json::to_string(&old).unwrap().contains("paths"));
        let old_profile: FlowSignalProfile = serde_json::from_str(
            r#"{"kind":"presence","alias":"worker","workspace":"fsw1-abc","ttl_ms":60000}"#,
        )
        .unwrap();
        assert!(old_profile.paths.is_empty());
        let legacy = parse_flow_signal(
            r#"fflow1:{"kind":"presence","alias":"worker","workspace":"fsw1-abc","ttl_ms":60000}"#,
        )
        .expect("legacy presence without paths must still parse");
        assert!(legacy.paths.is_empty());
    }

    #[test]
    fn presence_paths_reject_non_presence_kinds() {
        for mut profile in [notify(), ask(), answer()] {
            profile.paths = vec!["src/main.rs".to_string()];
            assert!(encode_flow_signal(&profile).is_err());
        }
    }

    #[test]
    fn presence_paths_reject_bad_shapes_and_bounds() {
        let oversized_entry = vec!["a".repeat(250); 5].join("/");
        assert!(oversized_entry.len() > FLEET_MAX_SERVICE_PATH_BYTES);
        let aggregate = (b'a'..=b'e')
            .map(|letter| {
                let component = format!("{}{}", letter as char, "x".repeat(248));
                vec![component; 4].join("/")
            })
            .collect::<Vec<_>>();
        assert!(aggregate
            .iter()
            .all(|path| path.len() <= FLEET_MAX_SERVICE_PATH_BYTES));
        assert!(aggregate.iter().map(String::len).sum::<usize>() > FLEET_MAX_SERVICE_SCOPE_BYTES);

        let bad_sets: Vec<Vec<String>> = vec![
            // Unsorted.
            vec!["src/main.rs".to_string(), "src/lib.rs".to_string()],
            // Duplicate.
            vec!["src/main.rs".to_string(), "src/main.rs".to_string()],
            // Unsafe spellings.
            vec!["../escape".to_string()],
            vec!["/absolute".to_string()],
            vec!["src/*.rs".to_string()],
            // Per-entry byte bound.
            vec![oversized_entry],
            // Aggregate byte bound.
            aggregate,
            // Entry count bound.
            (0..=FLEET_MAX_SERVICE_SCOPE)
                .map(|index| format!("p{index:03}"))
                .collect(),
        ];
        for paths in bad_sets {
            let mut profile = presence();
            profile.paths = paths.clone();
            assert!(encode_flow_signal(&profile).is_err(), "{paths:?}");
            let entry = PresenceEntry {
                alias: "alpha".to_string(),
                workspace: "fsw1-a".to_string(),
                heartbeat_ms: 1_000,
                ttl_ms: FLEET_DEFAULT_PRESENCE_TTL_MS,
                paths,
            };
            assert!(validate_presence_snapshot(&PresenceSnapshot {
                entries: vec![entry],
            })
            .is_err());
        }
    }
}
