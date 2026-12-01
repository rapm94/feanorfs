use super::messaging::{
    canonical_presence_paths, notify_about_workspace, signal_workspace_config, FLEET_SIGNAL_ALIAS,
};
use feanorfs_client::Config;
use feanorfs_common::{
    encode_flow_signal, FleetManifest, FleetService, FlowSignalKind, FlowSignalProfile,
    PeerDirection, PeerEntry, PresenceEntry, PresenceSnapshot, FLEET_DEFAULT_PRESENCE_TTL_MS,
};
use std::path::Path;

fn signal_manifest(with_signal: bool) -> FleetManifest {
    let mut services = vec![FleetService {
        alias: "alpha".to_string(),
        workspace: "fsw1-alpha".to_string(),
        capabilities: Vec::new(),
        scope: Vec::new(),
        peers: Vec::new(),
    }];
    if with_signal {
        services.push(FleetService {
            alias: FLEET_SIGNAL_ALIAS.to_string(),
            workspace: "fsw1-signal".to_string(),
            capabilities: Vec::new(),
            scope: Vec::new(),
            peers: Vec::new(),
        });
    }
    FleetManifest { services }
}

fn signal_peer() -> PeerEntry {
    PeerEntry {
        alias: FLEET_SIGNAL_ALIAS.to_string(),
        workspace: "fsw1-signal".to_string(),
        direction: PeerDirection::Peer,
        endpoint: None,
        credential_ref: None,
    }
}

fn signal_config() -> Config {
    Config {
        server_url: "https://hub.example:3030".to_string(),
        workspace_id: "fsw1-signal".to_string(),
        encryption_password: Some("0".repeat(64)),
        server_password: None,
        tls_ca_pem: None,
        format_version: 3,
        hub_local: false,
        relay: None,
        mesh: None,
    }
}

#[test]
fn signal_peer_connection_resolves_dedicated_config_or_falls_back() {
    let dir = tempfile::tempdir().unwrap();
    let state = dir.path();
    assert!(signal_workspace_config(state).is_none());

    // A declared service without a registered peer falls back.
    feanorfs_agent_core::fleet::save_fleet_manifest(state, &signal_manifest(true)).unwrap();
    assert!(signal_workspace_config(state).is_none());

    // A registered peer without a credential falls back.
    feanorfs_agent_core::fleet::add_peer(state, signal_peer()).unwrap();
    assert!(signal_workspace_config(state).is_none());

    let secret = serde_json::json!({
        "config": signal_config(),
        "base": "/tmp/fleet-signal"
    })
    .to_string();
    feanorfs_agent_core::fleet::set_peer_secret(state, FLEET_SIGNAL_ALIAS, &secret).unwrap();
    let (resolved, resolved_base) =
        signal_workspace_config(state).expect("dedicated config must resolve");
    assert_eq!(resolved.workspace_id, "fsw1-signal");
    assert_eq!(resolved.server_url, "https://hub.example:3030");
    assert_eq!(
        resolved_base.as_deref(),
        Some(Path::new("/tmp/fleet-signal"))
    );

    // A malformed connection or a manifest without the service falls back
    // to the current workspace instead of failing the command.
    feanorfs_agent_core::fleet::set_peer_secret(state, FLEET_SIGNAL_ALIAS, "not-json").unwrap();
    assert!(signal_workspace_config(state).is_none());

    feanorfs_agent_core::fleet::set_peer_secret(state, FLEET_SIGNAL_ALIAS, &secret).unwrap();
    feanorfs_agent_core::fleet::save_fleet_manifest(state, &signal_manifest(false)).unwrap();
    assert!(signal_workspace_config(state).is_none());

    feanorfs_agent_core::fleet::save_fleet_manifest(state, &signal_manifest(true)).unwrap();
    let (restored, restored_base) =
        signal_workspace_config(state).expect("restored manifest must resolve");
    assert_eq!(restored.workspace_id, "fsw1-signal");
    assert_eq!(
        restored_base.as_deref(),
        Some(Path::new("/tmp/fleet-signal"))
    );
}

#[test]
fn notify_about_workspace_defaults_to_local_workspace_over_signal_channel() {
    assert_eq!(
        notify_about_workspace(None, true, true, "fsw1-orders").as_deref(),
        Some("fsw1-orders")
    );
    assert_eq!(
        notify_about_workspace(Some("fsw1-custom"), true, true, "fsw1-orders").as_deref(),
        Some("fsw1-custom")
    );
    assert_eq!(
        notify_about_workspace(None, false, true, "fsw1-orders"),
        None
    );
    assert_eq!(
        notify_about_workspace(None, true, false, "fsw1-orders"),
        None
    );
}

#[test]
fn presence_paths_canonicalize_for_entries_and_signal_profiles() {
    let canonical = canonical_presence_paths(&[
        "src\\main.rs".to_string(),
        "src/main.rs".to_string(),
        "b.rs".to_string(),
    ])
    .unwrap();
    assert_eq!(canonical, vec!["b.rs", "src/main.rs"]);

    let entry = PresenceEntry {
        alias: "worker".to_string(),
        workspace: "fsw1-abc".to_string(),
        heartbeat_ms: 1_000,
        ttl_ms: FLEET_DEFAULT_PRESENCE_TTL_MS,
        paths: canonical.clone(),
    };
    let snapshot = PresenceSnapshot {
        entries: vec![entry],
    };
    assert!(feanorfs_common::validate_presence_snapshot(&snapshot).is_ok());

    let profile = FlowSignalProfile {
        kind: FlowSignalKind::Presence,
        alias: "worker".to_string(),
        workspace: "fsw1-abc".to_string(),
        topic: None,
        about_snapshot: None,
        detail: None,
        ttl_ms: Some(FLEET_DEFAULT_PRESENCE_TTL_MS),
        paths: canonical,
    };
    let encoded = encode_flow_signal(&profile).unwrap();
    assert_eq!(feanorfs_common::parse_flow_signal(&encoded), Some(profile));
}

#[test]
fn presence_paths_reject_unsafe_spellings() {
    for path in ["../escape", "/absolute", "src/*.rs", "src/\nmain.rs"] {
        assert!(
            canonical_presence_paths(&[path.to_string()]).is_err(),
            "{path:?} must be rejected"
        );
    }
}
