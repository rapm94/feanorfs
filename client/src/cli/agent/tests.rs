use super::messaging::{
    canonical_presence_paths, flow_targets_in, notify_about_workspace,
    resolve_signal_workspace_config, signal_workspace_config, FLEET_SIGNAL_ALIAS,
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

fn peer_entry(alias: &str, workspace: &str, direction: PeerDirection) -> PeerEntry {
    PeerEntry {
        alias: alias.to_string(),
        workspace: workspace.to_string(),
        direction,
        endpoint: None,
        credential_ref: None,
    }
}

#[test]
fn flow_targets_resolves_across_global_and_workspace_state() {
    let global = tempfile::tempdir().unwrap();
    let workspace = tempfile::tempdir().unwrap();
    let dirs = [global.path(), workspace.path()];

    // Neither directory has downstream peers yet.
    assert!(flow_targets_in(&dirs, true, false).is_err());

    // Downstream peer registered in global state resolves even when workspace state is empty.
    feanorfs_agent_core::fleet::add_peer(
        global.path(),
        peer_entry("gateway", "fsw1-gw", PeerDirection::Downstream),
    )
    .unwrap();
    assert_eq!(
        flow_targets_in(&dirs, true, false).unwrap(),
        vec!["gateway".to_string()]
    );

    // Duplicate alias across global and workspace state deduplicates cleanly.
    feanorfs_agent_core::fleet::add_peer(
        workspace.path(),
        peer_entry("gateway", "fsw1-gw", PeerDirection::Downstream),
    )
    .unwrap();
    feanorfs_agent_core::fleet::add_peer(
        workspace.path(),
        peer_entry("worker", "fsw1-worker", PeerDirection::Downstream),
    )
    .unwrap();
    assert_eq!(
        flow_targets_in(&dirs, true, false).unwrap(),
        vec!["gateway".to_string(), "worker".to_string()]
    );

    // Falls back to workspace state when global has no peers of the requested direction.
    feanorfs_agent_core::fleet::add_peer(
        workspace.path(),
        peer_entry("orders", "fsw1-orders", PeerDirection::Upstream),
    )
    .unwrap();
    assert_eq!(
        flow_targets_in(&dirs, false, true).unwrap(),
        vec!["orders".to_string()]
    );
}

#[test]
fn resolve_signal_workspace_config_prefers_primary_then_falls_back() {
    let global = tempfile::tempdir().unwrap();
    let workspace = tempfile::tempdir().unwrap();
    let dirs = [global.path(), workspace.path()];

    assert!(resolve_signal_workspace_config(&dirs).is_none());

    // Configure fleet-signal in workspace fallback first.
    let mut ws_cfg = signal_config();
    ws_cfg.workspace_id = "fsw1-signal-ws".to_string();
    let ws_secret = serde_json::json!({
        "config": ws_cfg,
        "base": "/tmp/ws-signal"
    })
    .to_string();
    feanorfs_agent_core::fleet::save_fleet_manifest(workspace.path(), &signal_manifest(true))
        .unwrap();
    feanorfs_agent_core::fleet::add_peer(workspace.path(), signal_peer()).unwrap();
    feanorfs_agent_core::fleet::set_peer_secret(workspace.path(), FLEET_SIGNAL_ALIAS, &ws_secret)
        .unwrap();

    let (fallback_cfg, fallback_base) =
        resolve_signal_workspace_config(&dirs).expect("workspace fallback must resolve");
    assert_eq!(fallback_cfg.workspace_id, "fsw1-signal-ws");
    assert_eq!(fallback_base.as_deref(), Some(Path::new("/tmp/ws-signal")));

    // Configure fleet-signal in primary (global) state and confirm it wins over workspace.
    let mut global_cfg = signal_config();
    global_cfg.workspace_id = "fsw1-signal-global".to_string();
    let global_secret = serde_json::json!({
        "config": global_cfg,
        "base": "/tmp/global-signal"
    })
    .to_string();
    feanorfs_agent_core::fleet::save_fleet_manifest(global.path(), &signal_manifest(true)).unwrap();
    feanorfs_agent_core::fleet::add_peer(global.path(), signal_peer()).unwrap();
    feanorfs_agent_core::fleet::set_peer_secret(global.path(), FLEET_SIGNAL_ALIAS, &global_secret)
        .unwrap();

    let (primary_cfg, primary_base) =
        resolve_signal_workspace_config(&dirs).expect("primary global config must win");
    assert_eq!(primary_cfg.workspace_id, "fsw1-signal-global");
    assert_eq!(
        primary_base.as_deref(),
        Some(Path::new("/tmp/global-signal"))
    );
}
