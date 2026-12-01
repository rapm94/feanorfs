use crate::local::validate_e2ee_key;

#[test]
fn generated_key_shape_is_accepted_for_encrypted_formats() {
    let key = feanorfs_common::generate_password().expect("generate key");
    validate_e2ee_key(&key, 2).expect("format v2 key");
    validate_e2ee_key(&key, 3).expect("format v3 key");
}

#[test]
fn encrypted_formats_reject_human_or_noncanonical_keys() {
    for key in [
        "correct horse battery staple".to_string(),
        "A".repeat(64),
        "g".repeat(64),
        "0".repeat(63),
        "0".repeat(65),
    ] {
        let error = validate_e2ee_key(&key, 3).expect_err("weak key must be rejected");
        assert!(error.to_string().contains("brute-forced offline"));
    }
}

#[test]
fn legacy_format_keeps_loading_historical_keys() {
    validate_e2ee_key("historical-human-passphrase", 1).expect("legacy key remains readable");
}

#[test]
fn workspace_id_probe_does_not_resolve_os_credentials() {
    let workspace = tempfile::tempdir().unwrap();
    let state = crate::workspace_layout::ensure_workspace_state(workspace.path()).unwrap();
    std::fs::write(
        state.join("config.json"),
        serde_json::to_vec(&serde_json::json!({
            "server_url": "https://hub.example",
            "workspace_id": "public-workspace-id",
            "format_version": 3,
            "hub_local": false,
            "credential_store": "os",
            "credential_id": "fsc1-unavailable-in-test"
        }))
        .unwrap(),
    )
    .unwrap();

    assert_eq!(
        crate::local::load_workspace_id(workspace.path()).unwrap(),
        "public-workspace-id"
    );
    assert_eq!(
        crate::local::load_workspace_id_from_state(&state).unwrap(),
        "public-workspace-id"
    );
    let error = crate::local::load_config(workspace.path())
        .expect_err("full config loading must still fail closed");
    let message = error.to_string();
    assert!(message.contains("credential") || message.contains("Keychain"));
}

#[cfg(unix)]
#[test]
fn workspace_credentials_are_private() {
    use std::os::unix::fs::PermissionsExt as _;

    let workspace = tempfile::tempdir().unwrap();
    let config = crate::local::Config {
        server_url: "https://example.test".into(),
        workspace_id: "private".into(),
        encryption_password: Some("a".repeat(64)),
        server_password: Some("server-token".into()),
        tls_ca_pem: Some("public-ca".into()),
        format_version: 3,
        hub_local: false,
        relay: None,
        mesh: None,
    };

    crate::local::save_config(workspace.path(), &config).unwrap();

    let state = crate::workspace_layout::ensure_workspace_state(workspace.path()).unwrap();
    assert!(!workspace.path().join(".feanorfs").exists());
    assert_eq!(
        std::fs::metadata(&state).unwrap().permissions().mode() & 0o777,
        0o700
    );
    let config_path = state.join("config.json");
    assert_eq!(
        std::fs::metadata(&config_path)
            .unwrap()
            .permissions()
            .mode()
            & 0o777,
        0o600
    );

    std::fs::set_permissions(&config_path, std::fs::Permissions::from_mode(0o644)).unwrap();
    crate::local::save_config(workspace.path(), &config).unwrap();
    assert_eq!(
        std::fs::metadata(config_path).unwrap().permissions().mode() & 0o777,
        0o600
    );
}

#[test]
fn resuming_unchanged_workspace_preserves_config_bytes() {
    let workspace = tempfile::tempdir().unwrap();
    let config = crate::local::Config {
        server_url: "feanorfs+local://hub".into(),
        workspace_id: "upgrade-ws".into(),
        encryption_password: Some("e".repeat(64)),
        server_password: None,
        tls_ca_pem: None,
        format_version: 3,
        hub_local: true,
        relay: None,
        mesh: None,
    };
    crate::local::save_config(workspace.path(), &config).unwrap();
    let state = crate::workspace_layout::ensure_workspace_state(workspace.path()).unwrap();
    let path = state.join("config.json");
    // Bytes as written by a release whose serializer sorted object keys; an
    // upgrade must preserve them instead of rewriting the same configuration.
    let upgraded = serde_json::to_string_pretty(&serde_json::json!({
        "encryption_password": config.encryption_password.clone(),
        "format_version": config.format_version,
        "hub_local": config.hub_local,
        "server_url": config.server_url.clone(),
        "workspace_id": config.workspace_id.clone(),
    }))
    .unwrap();
    std::fs::write(&path, &upgraded).unwrap();

    crate::local::save_config(workspace.path(), &config).unwrap();
    assert_eq!(std::fs::read_to_string(&path).unwrap(), upgraded);
    crate::local::save_config_secure(workspace.path(), &config)
        .expect("resume saves the unchanged config");
    assert_eq!(std::fs::read_to_string(&path).unwrap(), upgraded);

    let mut changed = config;
    changed.server_url = "feanorfs+local://changed".into();
    crate::local::save_config(workspace.path(), &changed).unwrap();
    assert_ne!(std::fs::read_to_string(&path).unwrap(), upgraded);
}

#[test]
fn legacy_configs_without_tls_ca_still_decode() {
    let workspace: crate::local::Config = serde_json::from_str(
        r#"{"server_url":"http://127.0.0.1:3030","workspace_id":"legacy","encryption_password":null}"#,
    )
    .unwrap();
    assert_eq!(workspace.tls_ca_pem, None);
    assert_eq!(workspace.format_version, 1);
    assert!(!workspace.hub_local);
    assert_eq!(workspace.relay, None);

    let global: crate::local::GlobalConfig =
        serde_json::from_str(r#"{"server_url":"https://hub.example","server_password":"token"}"#)
            .unwrap();
    assert_eq!(global.tls_ca_pem, None);
    assert_eq!(global.relay, None);
}

#[test]
fn config_debug_redacts_credentials_and_capabilities() {
    let config = crate::local::Config {
        server_url: "https://hub.example".into(),
        workspace_id: "workspace".into(),
        encryption_password: Some("secret-e2ee-key".into()),
        server_password: Some("secret-bearer-token".into()),
        tls_ca_pem: Some("public-ca-body".into()),
        format_version: 3,
        hub_local: false,
        relay: Some(feanorfs_common::RelayConfig {
            url: "wss://relay.example".into(),
            route: "secret-relay-route".into(),
        }),
        mesh: None,
    };
    let rendered = format!("{config:?}");
    for secret in [
        "secret-e2ee-key",
        "secret-bearer-token",
        "public-ca-body",
        "secret-relay-route",
    ] {
        assert!(!rendered.contains(secret));
    }
    assert!(rendered.contains("<redacted>"));
}
