//! Deterministic mutation smoke test over every untrusted-input parser.
//!
//! Runs the same properties as the libFuzzer targets in `/fuzz` on stable
//! Rust in every `cargo test`: valid seeds plus Blake3-driven bit flips,
//! byte insertions/deletions, truncations, and splices. Coverage-guided
//! fuzzing lives in CI (`.github/workflows/security.yml`).

#[path = "fuzz/properties.rs"]
mod properties;

use feanorfs_common::git_baseline::GitBaseline;
use feanorfs_common::resolution_contract::resolution_fixtures;
use feanorfs_common::work_contract::work_fixtures;
use feanorfs_common::{
    encode_agent_message, encode_capability_announcement, encode_flow_signal, encode_hub_invite,
    encode_integrator_profile, encode_invite, encode_resolution_profile, flat_to_tree, pack_bytes,
    parse_flow_signal, validate_fleet_manifest, validate_presence_snapshot, AgentMessageKind,
    AgentMessagePayload, FileState, FleetManifest, FleetService, FlowSignalKind, FlowSignalProfile,
    HubInvite, IntegratorProfile, PresenceEntry, PresenceSnapshot, ResolutionProfile, Snapshot,
    WorkspaceInvite, FLEET_DEFAULT_PRESENCE_TTL_MS,
};
use std::collections::HashMap;

const MUTATIONS_PER_SEED: u64 = 3_000;

fn tree_seeds() -> Vec<Vec<u8>> {
    let files: HashMap<String, FileState> = ["src/main.rs", "src/lib/mod.rs", "README.md"]
        .iter()
        .map(|path| {
            (
                (*path).to_string(),
                FileState {
                    path: (*path).to_string(),
                    hash: "a".repeat(64),
                    size: 12,
                    mtime: 0,
                    deleted: false,
                    mode: 0,
                },
            )
        })
        .collect();
    let bundle = flat_to_tree(&files).unwrap();
    let mut seeds: Vec<Vec<u8>> = bundle
        .trees
        .values()
        .map(feanorfs_common::Tree::to_canonical_bytes)
        .collect();
    seeds.push(
        Snapshot {
            root: bundle.root,
            parents: vec!["b".repeat(64)],
            author: "linux".into(),
            created_at_ms: 1,
            message: Some(
                GitBaseline::new(&"c".repeat(40), Some("main"))
                    .unwrap()
                    .encode(),
            ),
        }
        .to_canonical_bytes(),
    );
    seeds
}

fn invite_seeds() -> Vec<Vec<u8>> {
    let workspace = WorkspaceInvite {
        server_url: "https://hub.example:3030".into(),
        workspace_id: "fsw1-demo".into(),
        server_token: Some("t".repeat(64)),
        encryption_key: "0".repeat(64),
        tls_ca_pem: None,
        hub_local: false,
        relay: None,
        mesh: None,
        ignore_policy: Some(String::new()),
    };
    let hub = HubInvite {
        server_url: "https://hub.example:3030".into(),
        server_token: Some("t".repeat(64)),
        tls_ca_pem: None,
        relay: None,
        mesh: None,
    };
    vec![
        encode_invite(&workspace).unwrap().into_bytes(),
        encode_hub_invite(&hub).unwrap().into_bytes(),
    ]
}

fn signal_seeds() -> Vec<Vec<u8>> {
    let message = encode_agent_message(&AgentMessagePayload {
        to: "mac-test".into(),
        kind: AgentMessageKind::Request,
        body: "Run iOS simulator tests".into(),
        about_snapshot: "a".repeat(64),
        reply_to: None,
        about_workspace: None,
    })
    .unwrap();
    let assignment = encode_integrator_profile(&IntegratorProfile::Accepted {
        assignment_id: "0123456789abcdef0123456789abcdef".into(),
        attempt: 0,
        about_snapshot: "a".repeat(64),
    })
    .unwrap();
    let resolution =
        encode_resolution_profile(&ResolutionProfile::Result(resolution_fixtures::result()))
            .unwrap();
    [
        message,
        assignment,
        work_fixtures::work_intent_json(),
        resolution,
        encode_capability_announcement(&["ios-build".into()]).unwrap(),
        "opencode:default:provider/model:tag".into(),
        r#"ffqueue1:{"event":"submit","spec":{"task":"code","target":"mac","paths":["src/lib.rs"]}}"#.into(),
        r#"ffqueue1:{"event":"cancel"}"#.into(),
        feanorfs_common::queue_contract::QueueEvent::Pick { profile:None, ticket: "c".repeat(64) }.encode().unwrap(),
        feanorfs_common::coordination_contract::WorkerReply {
            tasks: Default::default(), profiles:Default::default(),
            capabilities: vec!["linux".into()],
            state: feanorfs_common::coordination_contract::Availability::Busy,
            pending: 1,
            active_request: Some("a".repeat(64)),
        }
        .encode()
        .unwrap(),
        GitBaseline::new(&"d".repeat(64), None).unwrap().encode(),
    ]
    .into_iter()
    .map(String::into_bytes)
    .collect()
}

fn aead_seeds() -> Vec<Vec<u8>> {
    vec![pack_bytes(b"fn main() {}", &"0".repeat(64), "src/main.rs").unwrap()]
}

/// Canonical `fflow1` profiles for every flow-signal kind.
fn flow_signal_seeds() -> Vec<Vec<u8>> {
    let profile =
        |kind, alias: &str, topic: Option<&str>, detail: Option<&str>, ttl, paths: Vec<String>| {
            FlowSignalProfile {
                kind,
                alias: alias.into(),
                workspace: format!("fsw1-{alias}"),
                topic: topic.map(Into::into),
                about_snapshot: None,
                detail: detail.map(Into::into),
                ttl_ms: ttl,
                paths,
            }
        };
    [
        profile(
            FlowSignalKind::Notify,
            "service-orders",
            Some("dto"),
            Some("OrderDTO exposes currency"),
            None,
            Vec::new(),
        ),
        profile(
            FlowSignalKind::Ask,
            "bff-gateway",
            Some("dto"),
            Some("is OrderDTO.currency optional?"),
            None,
            Vec::new(),
        ),
        profile(
            FlowSignalKind::Answer,
            "service-orders",
            Some("dto"),
            Some("optional, defaults to USD"),
            None,
            Vec::new(),
        ),
        profile(
            FlowSignalKind::Presence,
            "mfe-checkout",
            None,
            None,
            Some(FLEET_DEFAULT_PRESENCE_TTL_MS),
            Vec::new(),
        ),
        profile(
            FlowSignalKind::Presence,
            "mfe-checkout",
            None,
            None,
            Some(FLEET_DEFAULT_PRESENCE_TTL_MS),
            vec!["src/app.tsx".into(), "src/routes/checkout.tsx".into()],
        ),
    ]
    .into_iter()
    .map(|profile| encode_flow_signal(&profile).unwrap().into_bytes())
    .collect()
}

/// A `presence.json` projection carrying touched paths.
fn presence_snapshot_seed() -> Vec<u8> {
    let snapshot = PresenceSnapshot {
        entries: vec![
            PresenceEntry {
                alias: "worker".into(),
                workspace: "fsw1-demo".into(),
                heartbeat_ms: 1,
                ttl_ms: FLEET_DEFAULT_PRESENCE_TTL_MS,
                paths: vec!["src/lib.rs".into(), "src/main.rs".into()],
            },
            PresenceEntry {
                alias: "planner".into(),
                workspace: "fsw1-demo".into(),
                heartbeat_ms: 2,
                ttl_ms: FLEET_DEFAULT_PRESENCE_TTL_MS,
                paths: Vec::new(),
            },
        ],
    };
    serde_json::to_vec(&snapshot).unwrap()
}

/// One valid directed three-service fleet manifest.
fn fleet_manifest_seed() -> Vec<u8> {
    let service = |alias: &str, peers: &[&str]| FleetService {
        alias: alias.into(),
        workspace: format!("fsw1-{alias}"),
        capabilities: vec!["rust".into()],
        scope: vec!["Cargo.toml".into(), "src/**".into()],
        peers: peers.iter().map(|peer| (*peer).into()).collect(),
    };
    let manifest = FleetManifest {
        services: vec![
            service("service-orders", &["bff-gateway"]),
            service("bff-gateway", &["mfe-checkout"]),
            service("mfe-checkout", &[]),
        ],
    };
    serde_json::to_vec(&manifest).unwrap()
}

/// `fflow1` must never panic, and any accepted profile must re-encode to the
/// exact same bytes.
fn flow_signal_property(data: &[u8]) {
    let Ok(text) = std::str::from_utf8(data) else {
        return;
    };
    if let Some(profile) = parse_flow_signal(text) {
        assert_eq!(
            encode_flow_signal(&profile).ok().as_deref(),
            Some(text),
            "fflow1 profile does not roundtrip"
        );
    }
}

/// `validate_fleet_manifest` must never panic on attacker-shaped JSON; an
/// accepted manifest must survive a JSON roundtrip unchanged.
fn fleet_manifest_property(data: &[u8]) {
    let Ok(manifest) = serde_json::from_slice::<FleetManifest>(data) else {
        return;
    };
    if validate_fleet_manifest(&manifest).is_ok() {
        let encoded =
            serde_json::to_vec(&manifest).expect("validated fleet manifest must serialize");
        let reparsed: FleetManifest =
            serde_json::from_slice(&encoded).expect("serialized fleet manifest must parse");
        assert_eq!(reparsed, manifest, "fleet manifest does not roundtrip");
        assert!(validate_fleet_manifest(&reparsed).is_ok());
    }
}

/// `validate_presence_snapshot` must never panic on attacker-shaped JSON; an
/// accepted snapshot must survive a JSON roundtrip unchanged.
fn presence_snapshot_property(data: &[u8]) {
    let Ok(snapshot) = serde_json::from_slice::<PresenceSnapshot>(data) else {
        return;
    };
    if validate_presence_snapshot(&snapshot).is_ok() {
        let encoded =
            serde_json::to_vec(&snapshot).expect("validated presence snapshot must serialize");
        let reparsed: PresenceSnapshot =
            serde_json::from_slice(&encoded).expect("serialized presence snapshot must parse");
        assert_eq!(reparsed, snapshot, "presence snapshot does not roundtrip");
        assert!(validate_presence_snapshot(&reparsed).is_ok());
    }
}

/// Deterministic mutation stream: Blake3 XOF keyed by seed and round.
fn mutate(seed: &[u8], round: u64) -> Vec<u8> {
    let mut hasher = blake3::Hasher::new();
    hasher.update(&round.to_le_bytes());
    hasher.update(seed);
    let mut rng = hasher.finalize_xof();
    let mut next = |bound: usize| -> usize {
        let mut bytes = [0u8; 8];
        rng.fill(&mut bytes);
        (u64::from_le_bytes(bytes) % bound.max(1) as u64) as usize
    };
    let mut data = seed.to_vec();
    for _ in 0..=next(4) {
        match next(5) {
            0 if !data.is_empty() => {
                let index = next(data.len());
                data[index] ^= 1 << next(8);
            }
            1 => {
                let index = next(data.len() + 1);
                data.insert(index, next(256) as u8);
            }
            2 if !data.is_empty() => {
                data.remove(next(data.len()));
            }
            3 => data.truncate(next(data.len() + 1)),
            _ => {
                let start = next(data.len() + 1);
                let copy: Vec<u8> = data[start..].iter().take(next(16)).copied().collect();
                let at = next(data.len() + 1);
                data.splice(at..at, copy);
            }
        }
    }
    data
}

fn exercise(seeds: Vec<Vec<u8>>, property: fn(&[u8])) {
    for seed in &seeds {
        property(seed);
        for round in 0..MUTATIONS_PER_SEED {
            property(&mutate(seed, round));
        }
    }
}

#[test]
fn tree_codec_survives_mutation() {
    exercise(tree_seeds(), properties::tree_codec);
}

#[test]
fn invites_survive_mutation() {
    exercise(invite_seeds(), properties::invites);
}

#[test]
fn signal_profiles_survive_mutation() {
    exercise(signal_seeds(), properties::signals);
}

#[test]
fn aead_rejects_mutated_ciphertext_without_panicking() {
    exercise(aead_seeds(), properties::aead);
}

#[test]
fn flow_signals_survive_mutation() {
    exercise(flow_signal_seeds(), flow_signal_property);
}

#[test]
fn flow_signals_roundtrip_valid_seeds() {
    for seed in flow_signal_seeds() {
        let text = std::str::from_utf8(&seed).unwrap();
        let profile = parse_flow_signal(text).expect("valid fflow1 seed must parse");
        assert_eq!(encode_flow_signal(&profile).unwrap(), text);
    }
}

#[test]
fn fleet_manifests_survive_mutation() {
    exercise(vec![fleet_manifest_seed()], fleet_manifest_property);
}

#[test]
fn fleet_manifests_roundtrip_valid_seed() {
    let manifest: FleetManifest = serde_json::from_slice(&fleet_manifest_seed()).unwrap();
    assert!(validate_fleet_manifest(&manifest).is_ok());
    let encoded = serde_json::to_vec(&manifest).unwrap();
    let reparsed: FleetManifest = serde_json::from_slice(&encoded).unwrap();
    assert_eq!(reparsed, manifest);
    assert!(validate_fleet_manifest(&reparsed).is_ok());
}

#[test]
fn presence_snapshots_survive_mutation() {
    exercise(vec![presence_snapshot_seed()], presence_snapshot_property);
}

#[test]
fn presence_snapshots_roundtrip_valid_seed() {
    let snapshot: PresenceSnapshot = serde_json::from_slice(&presence_snapshot_seed()).unwrap();
    assert!(validate_presence_snapshot(&snapshot).is_ok());
    assert!(!snapshot.entries[0].paths.is_empty());
    let encoded = serde_json::to_vec(&snapshot).unwrap();
    let reparsed: PresenceSnapshot = serde_json::from_slice(&encoded).unwrap();
    assert_eq!(reparsed, snapshot);
    assert!(validate_presence_snapshot(&reparsed).is_ok());
}
