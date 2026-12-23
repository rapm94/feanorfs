use super::args::{parse_links, DirectionArg, LinkRequest};
use super::fleet::{apply_explicit_links, auto_link_siblings, classify_services, LocalWorkspace};
use super::inspect::path_under_prefix;
use super::manage::{connection_from_target, connection_secret, link_peer, PeerConnection};
use feanorfs_agent_core::fleet::list_peers;
use feanorfs_client::watch::{summarize_peer_paths, MAX_PEER_EVENT_DETAIL_BYTES};
use feanorfs_client::Config;
use feanorfs_common::{FleetManifest, FleetService, PeerDirection, WorkspaceInvite};
use std::path::Path;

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

fn service(alias: &str, workspace: &str) -> FleetService {
    FleetService {
        alias: alias.to_string(),
        workspace: workspace.to_string(),
        capabilities: Vec::new(),
        scope: Vec::new(),
        peers: Vec::new(),
    }
}

fn local(path: &Path, workspace_id: &str) -> LocalWorkspace {
    LocalWorkspace {
        path: path.to_string_lossy().into_owned(),
        workspace_id: workspace_id.to_string(),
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
    let connection = connection_from_target(&target, Vec::new(), vec!["docs/**".into()]).unwrap();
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
        services: vec![service("alpha", "fsw1-alpha"), service("beta", "fsw1-beta")],
    };
    let (materialized, virtual_services) =
        classify_services(&manifest, Some("fsw1-alpha"), &["beta".to_string()]);
    assert_eq!(materialized, vec!["alpha", "beta"]);
    assert!(virtual_services.is_empty());

    let (materialized, virtual_services) = classify_services(&manifest, Some("fsw1-alpha"), &[]);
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
    let detail = summarize_peer_paths(&paths);
    assert!(detail.len() <= MAX_PEER_EVENT_DETAIL_BYTES + 5);
    assert!(detail.ends_with("..."));
    assert_eq!(summarize_peer_paths(&[]), "watched paths changed");
}

#[test]
fn fleet_join_auto_links_registered_siblings_and_skips_current_workspace() {
    let state = tempfile::tempdir().unwrap();
    let alpha = tempfile::tempdir().unwrap();
    let current = tempfile::tempdir().unwrap();
    feanorfs_client::save_config(alpha.path(), &config("fsw1-alpha")).unwrap();
    feanorfs_client::save_config(current.path(), &config("fsw1-current")).unwrap();

    let manifest = FleetManifest {
        services: vec![
            service("alpha", "fsw1-alpha"),
            service("current", "fsw1-current"),
            service("missing", "fsw1-missing"),
        ],
    };
    let locals = vec![
        local(alpha.path(), "fsw1-alpha"),
        local(current.path(), "fsw1-current"),
        local(Path::new("/nonexistent/unrelated"), "fsw1-unrelated"),
    ];

    let (auto_linked, skipped) =
        auto_link_siblings(state.path(), &manifest, Some("fsw1-current"), &locals).unwrap();
    assert_eq!(auto_linked.len(), 1);
    assert_eq!(auto_linked[0].alias, "alpha");
    assert_eq!(auto_linked[0].workspace, "fsw1-alpha");
    // The current workspace is excluded before matching; unmatched siblings
    // are simply not candidates.
    assert!(skipped.is_empty());

    let registry = list_peers(state.path()).unwrap();
    assert_eq!(registry.peers.len(), 1);
    assert_eq!(registry.peers[0].alias, "alpha");
    assert_eq!(registry.peers[0].workspace, "fsw1-alpha");
}

#[test]
fn fleet_join_auto_linking_is_idempotent() {
    let state = tempfile::tempdir().unwrap();
    let alpha = tempfile::tempdir().unwrap();
    feanorfs_client::save_config(alpha.path(), &config("fsw1-alpha")).unwrap();
    let manifest = FleetManifest {
        services: vec![service("alpha", "fsw1-alpha")],
    };
    let locals = vec![local(alpha.path(), "fsw1-alpha")];

    let (linked, skipped) = auto_link_siblings(state.path(), &manifest, None, &locals).unwrap();
    assert_eq!(linked.len(), 1);
    assert!(skipped.is_empty());

    let (linked, skipped) = auto_link_siblings(state.path(), &manifest, None, &locals).unwrap();
    assert!(linked.is_empty());
    assert_eq!(skipped.len(), 1);
    assert_eq!(skipped[0].alias, "alpha");
    assert!(skipped[0].reason.contains("already linked"));
    assert_eq!(list_peers(state.path()).unwrap().peers.len(), 1);
}

#[test]
fn fleet_join_auto_linking_never_overwrites_an_incompatible_alias() {
    let state = tempfile::tempdir().unwrap();
    let existing = tempfile::tempdir().unwrap();
    let alpha = tempfile::tempdir().unwrap();
    feanorfs_client::save_config(existing.path(), &config("fsw1-existing")).unwrap();
    feanorfs_client::save_config(alpha.path(), &config("fsw1-alpha")).unwrap();
    link_peer(
        state.path(),
        "alpha",
        &existing.path().to_string_lossy(),
        DirectionArg::Peer,
        Vec::new(),
        Vec::new(),
    )
    .unwrap();

    let manifest = FleetManifest {
        services: vec![service("alpha", "fsw1-alpha")],
    };
    let locals = vec![local(alpha.path(), "fsw1-alpha")];
    let (linked, skipped) = auto_link_siblings(state.path(), &manifest, None, &locals).unwrap();
    assert!(linked.is_empty());
    assert_eq!(skipped.len(), 1);
    assert!(skipped[0].reason.contains("different workspace"));

    let registry = list_peers(state.path()).unwrap();
    assert_eq!(registry.peers.len(), 1);
    assert_eq!(registry.peers[0].workspace, "fsw1-existing");
}

#[test]
fn explicit_link_values_parse_and_reject_malformed_input() {
    let parsed = parse_links(&["beta=/workspace/beta".to_string()]).unwrap();
    assert_eq!(parsed[0].alias, "beta");
    assert_eq!(parsed[0].target, "/workspace/beta");

    for malformed in ["beta", "=target", "beta=", "../escape=target", ""] {
        let error = parse_links(&[malformed.to_string()]).unwrap_err();
        assert!(
            error.to_string().contains("--link"),
            "{malformed:?} must fail with an actionable --link error: {error}"
        );
    }

    let duplicate = parse_links(&["beta=a".to_string(), "beta=b".to_string()]).unwrap_err();
    assert!(duplicate.to_string().contains("more than once"));
}

#[test]
fn explicit_links_apply_idempotently_and_refuse_conflicting_targets() {
    let state = tempfile::tempdir().unwrap();
    let beta = tempfile::tempdir().unwrap();
    feanorfs_client::save_config(beta.path(), &config("fsw1-beta")).unwrap();
    let beta_target = beta.path().to_string_lossy().into_owned();

    let request = |alias: &str, target: String| LinkRequest {
        alias: alias.to_string(),
        target,
    };
    let requests = vec![request("beta", beta_target.clone())];
    let (linked, skipped) = apply_explicit_links(state.path(), &requests).unwrap();
    assert_eq!(linked.len(), 1);
    assert_eq!(linked[0].alias, "beta");
    assert!(skipped.is_empty());
    assert_eq!(
        list_peers(state.path()).unwrap().peers[0].workspace,
        "fsw1-beta"
    );

    // Repeating the same explicit link is a clean skip, not a rewrite.
    let (linked, skipped) = apply_explicit_links(state.path(), &requests).unwrap();
    assert!(linked.is_empty());
    assert_eq!(skipped.len(), 1);
    assert!(skipped[0].reason.contains("already linked"));

    // Reusing a workspace under another alias is also a skip.
    let alias_conflict = vec![request("gamma", beta_target.clone())];
    let (linked, skipped) = apply_explicit_links(state.path(), &alias_conflict).unwrap();
    assert!(linked.is_empty());
    assert_eq!(skipped.len(), 1);
    assert!(skipped[0].reason.contains("workspace already linked"));

    // Relinking an existing alias to a different workspace fails closed.
    let other = tempfile::tempdir().unwrap();
    feanorfs_client::save_config(other.path(), &config("fsw1-other")).unwrap();
    let conflicting = vec![request("beta", other.path().to_string_lossy().into_owned())];
    let error = apply_explicit_links(state.path(), &conflicting).unwrap_err();
    assert!(error.to_string().contains("already linked"));
    assert_eq!(list_peers(state.path()).unwrap().peers.len(), 1);
}

#[test]
fn fleet_manifest_stays_secret_free() {
    let state = tempfile::tempdir().unwrap();
    let manifest = FleetManifest {
        services: vec![service("alpha", "fsw1-alpha")],
    };
    feanorfs_agent_core::fleet::save_fleet_manifest(state.path(), &manifest).unwrap();
    let rendered = std::fs::read_to_string(state.path().join("fleet-manifest.json")).unwrap();
    let key = "22".repeat(32);
    let local_path = state.path().to_string_lossy().into_owned();
    for needle in [
        "server-token",
        "encryption_password",
        "fnr1-",
        "fnh1-",
        key.as_str(),
        local_path.as_str(),
    ] {
        assert!(
            !rendered.contains(needle),
            "fleet-manifest.json must not contain {needle:?}: {rendered}"
        );
    }
}
