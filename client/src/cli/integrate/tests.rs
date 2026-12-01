use super::hooks::{
    hook_command, hook_settings_path, install_guard_hook, remove_guard_hook, FLEET_HOOK_RECENT_MS,
    GUARD_HOOK_ARGS, GUARD_HOOK_MATCHER,
};
use super::hosts::{remove_mcp_config, remove_skill_files, MANAGED_MARKER, SKILL_MD};
use super::*;
use feanorfs_common::PeerEventKind;

#[tokio::test]
async fn install_and_uninstall_global_scope_roundtrip() {
    let temp = tempfile::tempdir().unwrap();
    let env = EnvironmentContext::mock(temp.path());
    let fake_exe = temp.path().join("bin").join("feanorfs");

    for &host in HostKind::ALL {
        let paths = HostPaths::for_host(host, &env, None);
        assert!(!check_skill_installed(&paths));

        let (mcp_done, skill_done) = install_host_integration(&paths, &fake_exe, false)
            .await
            .unwrap();
        assert!(mcp_done);
        assert!(skill_done);
        assert!(check_skill_installed(&paths));
        assert!(check_mcp_registered(&paths).unwrap());

        // A copy from an older release is not the installed skill.
        let skill_md = paths.skill_dir.join("feanorfs-collaboration/SKILL.md");
        std::fs::write(&skill_md, "older release\n").unwrap();
        assert!(!check_skill_installed(&paths));

        let (mcp_second, skill_second) = install_host_integration(&paths, &fake_exe, false)
            .await
            .unwrap();
        assert!(mcp_second);
        assert!(skill_second);

        let (mcp_removed, skill_removed) = uninstall_host_integration(&paths).await.unwrap();
        assert!(mcp_removed);
        assert!(skill_removed);
        assert!(!check_skill_installed(&paths));
        assert!(!check_mcp_registered(&paths).unwrap());
    }
}

#[tokio::test]
async fn project_scope_configures_explicit_directory() {
    let temp = tempfile::tempdir().unwrap();
    let project_dir = temp.path().join("my-project");
    let env = EnvironmentContext::mock(temp.path());
    let fake_exe = temp.path().join("bin").join("feanorfs");

    for &host in HostKind::ALL {
        let paths = HostPaths::for_host(host, &env, Some(&project_dir));
        assert!(paths.mcp_config_path.starts_with(&project_dir));
        assert!(paths.skill_dir.starts_with(&project_dir));

        let (mcp_done, skill_done) = install_host_integration(&paths, &fake_exe, false)
            .await
            .unwrap();
        assert!(mcp_done);
        assert!(skill_done);
        assert!(paths.mcp_config_path.exists());
        assert!(paths
            .skill_dir
            .join("feanorfs-collaboration")
            .join("SKILL.md")
            .exists());
    }
}

#[test]
fn host_skill_directories_match_supported_host_conventions() {
    let temp = tempfile::tempdir().unwrap();
    let env = EnvironmentContext::mock(temp.path());
    let project = temp.path().join("project");

    let cases = [
        (HostKind::Claude, ".claude/skills", ".claude/skills"),
        (HostKind::Cursor, ".cursor/skills", ".cursor/skills"),
        (HostKind::Gemini, ".gemini/skills", ".gemini/skills"),
        (
            HostKind::OpenCode,
            ".config/opencode/skills",
            ".opencode/skills",
        ),
        (HostKind::Codex, ".agents/skills", ".agents/skills"),
    ];

    for (host, global_suffix, project_suffix) in cases {
        let global = HostPaths::for_host(host, &env, None);
        assert_eq!(global.skill_dir, temp.path().join(global_suffix));

        let scoped = HostPaths::for_host(host, &env, Some(&project));
        assert_eq!(scoped.skill_dir, project.join(project_suffix));
    }
}

#[test]
fn shared_agents_skill_directory_does_not_detect_codex() {
    let temp = tempfile::tempdir().unwrap();
    let env = EnvironmentContext::mock(temp.path());
    std::fs::create_dir_all(temp.path().join(".agents").join("skills")).unwrap();

    let paths = HostPaths::for_host(HostKind::Codex, &env, None);
    assert!(!paths.has_host_marker());
}

#[tokio::test]
async fn preserves_unrelated_mcp_entries_and_flags_conflict() {
    let temp = tempfile::tempdir().unwrap();
    let env = EnvironmentContext::mock(temp.path());
    let fake_exe = temp.path().join("bin").join("feanorfs");

    let paths = HostPaths::for_host(HostKind::Claude, &env, None);

    tokio::fs::create_dir_all(paths.mcp_config_path.parent().unwrap())
        .await
        .unwrap();
    let initial_json = serde_json::json!({
        "mcpServers": {
            "sqlite": {
                "command": "sqlite-mcp",
                "args": ["--db", "test.db"]
            }
        },
        "unrelatedSetting": true
    });
    std::fs::write(
        &paths.mcp_config_path,
        serde_json::to_string_pretty(&initial_json).unwrap(),
    )
    .unwrap();

    install_host_integration(&paths, &fake_exe, false)
        .await
        .unwrap();

    let updated: serde_json::Value =
        serde_json::from_str(&std::fs::read_to_string(&paths.mcp_config_path).unwrap()).unwrap();
    assert!(updated.get("unrelatedSetting").unwrap().as_bool().unwrap());
    assert!(updated["mcpServers"].get("sqlite").is_some());
    assert_eq!(
        updated["mcpServers"]["feanorfs"]["command"]
            .as_str()
            .unwrap(),
        fake_exe.to_str().unwrap()
    );

    let conflicting_json = serde_json::json!({
        "mcpServers": {
            "feanorfs": {
                "command": "python /foreign/tool.py",
                "args": []
            }
        }
    });
    std::fs::write(
        &paths.mcp_config_path,
        serde_json::to_string_pretty(&conflicting_json).unwrap(),
    )
    .unwrap();

    let err = install_host_integration(&paths, &fake_exe, false)
        .await
        .unwrap_err();
    assert!(err.to_string().contains("use --force to overwrite"));

    install_host_integration(&paths, &fake_exe, true)
        .await
        .unwrap();
    let forced: serde_json::Value =
        serde_json::from_str(&std::fs::read_to_string(&paths.mcp_config_path).unwrap()).unwrap();
    assert_eq!(
        forced["mcpServers"]["feanorfs"]["command"]
            .as_str()
            .unwrap(),
        fake_exe.to_str().unwrap()
    );
}

#[tokio::test]
async fn uninstall_preserves_unmanaged_skill_directory() {
    let temp = tempfile::tempdir().unwrap();
    let env = EnvironmentContext::mock(temp.path());
    let paths = HostPaths::for_host(HostKind::Cursor, &env, None);
    let skill_root = paths.skill_dir.join("feanorfs-collaboration");
    std::fs::create_dir_all(&skill_root).unwrap();
    std::fs::write(skill_root.join("SKILL.md"), "user-owned\n").unwrap();

    assert!(!remove_skill_files(&paths).await.unwrap());
    assert_eq!(
        std::fs::read_to_string(skill_root.join("SKILL.md")).unwrap(),
        "user-owned\n"
    );
}

#[tokio::test]
async fn install_requires_force_for_unmanaged_skill_directory() {
    let temp = tempfile::tempdir().unwrap();
    let env = EnvironmentContext::mock(temp.path());
    let paths = HostPaths::for_host(HostKind::Cursor, &env, None);
    let skill_root = paths.skill_dir.join("feanorfs-collaboration");
    std::fs::create_dir_all(&skill_root).unwrap();
    std::fs::write(skill_root.join("SKILL.md"), "user-owned\n").unwrap();
    let executable = temp.path().join("feanorfs");

    let error = install_host_integration(&paths, &executable, false)
        .await
        .unwrap_err();
    assert!(error.to_string().contains("use --force to overwrite"));
    assert!(!paths.mcp_config_path.exists());
    assert_eq!(
        std::fs::read_to_string(skill_root.join("SKILL.md")).unwrap(),
        "user-owned\n"
    );

    install_host_integration(&paths, &executable, true)
        .await
        .unwrap();
    assert!(skill_root.join(MANAGED_MARKER).exists());
    assert_eq!(
        std::fs::read_to_string(skill_root.join("SKILL.md")).unwrap(),
        SKILL_MD
    );
}

#[test]
fn uninstall_refuses_foreign_mcp_entry() {
    let temp = tempfile::tempdir().unwrap();
    let env = EnvironmentContext::mock(temp.path());
    let paths = HostPaths::for_host(HostKind::Cursor, &env, None);
    std::fs::create_dir_all(paths.mcp_config_path.parent().unwrap()).unwrap();
    let config = serde_json::json!({
        "mcpServers": {
            "feanorfs": {
                "command": "python",
                "args": ["foreign-feanorfs.py"]
            }
        }
    });
    std::fs::write(
        &paths.mcp_config_path,
        serde_json::to_vec_pretty(&config).unwrap(),
    )
    .unwrap();

    let error = remove_mcp_config(&paths).unwrap_err();
    assert!(error.to_string().contains("refusing to remove it"));
    let preserved: serde_json::Value =
        serde_json::from_slice(&std::fs::read(&paths.mcp_config_path).unwrap()).unwrap();
    assert_eq!(preserved, config);
}
#[test]
fn hooks_install_into_claude_settings_and_codex_hooks_files() {
    let temp = tempfile::tempdir().unwrap();
    let env = EnvironmentContext::mock(temp.path());
    let project = temp.path().join("ws");
    assert_eq!(
        hook_settings_path(HostKind::Codex, &env, Some(&project)),
        Some(project.join(".codex").join("hooks.json"))
    );
    assert_eq!(
        hook_settings_path(HostKind::Claude, &env, None),
        Some(temp.path().join(".claude").join("settings.json"))
    );
    assert_eq!(hook_settings_path(HostKind::Cursor, &env, None), None);

    // A Codex hooks.json keeps the user's other hooks.
    let hooks = hook_settings_path(HostKind::Codex, &env, None).unwrap();
    std::fs::create_dir_all(hooks.parent().unwrap()).unwrap();
    std::fs::write(
        &hooks,
        r#"{"hooks":{"PreToolUse":[{"matcher":"Bash","hooks":[{"type":"command","command":"headroom hook"}]}]}}"#,
    )
    .unwrap();
    let exe = Path::new("/opt/feanorfs/bin/feanorfs");
    assert!(install_guard_hook(&hooks, exe, true).unwrap());
    let value: serde_json::Value =
        serde_json::from_str(&std::fs::read_to_string(&hooks).unwrap()).unwrap();
    let pre = value["hooks"]["PreToolUse"].as_array().unwrap();
    assert_eq!(pre[0]["hooks"][0]["command"], "headroom hook");
    assert_eq!(pre[1]["matcher"], GUARD_HOOK_MATCHER);
    assert_eq!(
        value["hooks"]["Stop"][0]["hooks"][0]["command"],
        "/opt/feanorfs/bin/feanorfs agent done --hook"
    );
    assert!(remove_guard_hook(&hooks).unwrap());
    let value: serde_json::Value =
        serde_json::from_str(&std::fs::read_to_string(&hooks).unwrap()).unwrap();
    assert_eq!(value["hooks"]["PreToolUse"].as_array().unwrap().len(), 1);
}

#[test]
fn guard_hook_install_is_idempotent_preserves_settings_and_uninstalls() {
    let dir = tempfile::tempdir().unwrap();
    let settings = dir.path().join(".claude").join("settings.json");
    std::fs::create_dir_all(settings.parent().unwrap()).unwrap();
    std::fs::write(
        &settings,
        r#"{"model":"opus","hooks":{"PreToolUse":[{"matcher":"Bash","hooks":[{"type":"command","command":"echo hi"}]}]}}"#,
    )
    .unwrap();
    let exe = Path::new("/opt/feanorfs/bin/feanorfs");
    let read = || -> serde_json::Value {
        serde_json::from_str(&std::fs::read_to_string(&settings).unwrap()).unwrap()
    };
    assert!(install_guard_hook(&settings, exe, false).unwrap());
    assert!(install_guard_hook(&settings, exe, false).unwrap());
    let value = read();
    assert_eq!(value["model"], "opus");
    let pre = value["hooks"]["PreToolUse"].as_array().unwrap();
    assert_eq!(pre.len(), 2);
    assert_eq!(pre[1]["matcher"], GUARD_HOOK_MATCHER);
    assert_eq!(
        pre[1]["hooks"][0]["command"],
        "/opt/feanorfs/bin/feanorfs agent guard --hook"
    );
    assert!(value["hooks"]["Stop"].as_array().unwrap().is_empty());

    // Upgrading to auto-claim replaces the guard and adds the Stop hook.
    assert!(install_guard_hook(&settings, exe, true).unwrap());
    let value = read();
    let pre = value["hooks"]["PreToolUse"].as_array().unwrap();
    assert_eq!(pre.len(), 2);
    assert_eq!(
        pre[1]["hooks"][0]["command"],
        "/opt/feanorfs/bin/feanorfs agent guard --hook --claim"
    );
    assert_eq!(pre[1]["hooks"][0]["timeout"], 300);
    assert_eq!(
        value["hooks"]["Stop"][0]["hooks"][0]["command"],
        "/opt/feanorfs/bin/feanorfs agent done --hook"
    );

    assert!(remove_guard_hook(&settings).unwrap());
    assert!(!remove_guard_hook(&settings).unwrap());
    let value = read();
    assert_eq!(value["hooks"]["PreToolUse"].as_array().unwrap().len(), 1);
    assert!(value["hooks"]["Stop"].as_array().unwrap().is_empty());
    assert_eq!(
        hook_command(Path::new("/Program Files/feanorfs"), GUARD_HOOK_ARGS).unwrap(),
        "\"/Program Files/feanorfs\" agent guard --hook"
    );
}

fn presence(alias: &str, workspace: &str, heartbeat_ms: i64) -> feanorfs_common::PresenceEntry {
    feanorfs_common::PresenceEntry {
        alias: alias.to_string(),
        workspace: workspace.to_string(),
        heartbeat_ms,
        ttl_ms: feanorfs_common::FLEET_DEFAULT_PRESENCE_TTL_MS,
        paths: Vec::new(),
    }
}

fn presence_with_paths(
    alias: &str,
    workspace: &str,
    heartbeat_ms: i64,
    paths: &[&str],
) -> feanorfs_common::PresenceEntry {
    let mut entry = presence(alias, workspace, heartbeat_ms);
    entry.paths = paths.iter().map(|path| (*path).to_string()).collect();
    entry
}

#[test]
fn fleet_hook_context_is_none_without_recent_activity() {
    let dir = tempfile::tempdir().unwrap();
    assert!(format_fleet_hook_context(dir.path(), 1_000_000).is_none());
}

#[test]
fn fleet_hook_context_summarizes_recent_events_and_presence_overlap() {
    let dir = tempfile::tempdir().unwrap();
    let now = 1_000_000;
    let state = feanorfs_agent_core::ensure_workspace_state(dir.path()).unwrap();
    feanorfs_agent_core::fleet::record_peer_event(
        &state,
        PeerEventKind::ManifestUpdated,
        Some("service-orders"),
        Some("exposes OrderDTO.currency"),
        now - 5_000,
    )
    .unwrap();
    feanorfs_agent_core::fleet::record_peer_event(
        &state,
        PeerEventKind::Connected,
        Some("bff-gateway"),
        None,
        now - 2_000,
    )
    .unwrap();
    feanorfs_agent_core::fleet::update_presence(
        &state,
        presence("worker", "service-orders", now - 1_000),
        now,
    )
    .unwrap();
    feanorfs_agent_core::fleet::update_presence(
        &state,
        presence("worker", "bff-gateway", now - 1_000),
        now,
    )
    .unwrap();

    let context = format_fleet_hook_context(dir.path(), now).unwrap();
    let lines: Vec<&str> = context.lines().collect();
    assert!(
        (3..=5).contains(&lines.len()),
        "context must be 3-5 lines: {context}"
    );
    assert!(context.contains("2 recent watched change(s)"));
    assert!(context.contains("service-orders: exposes OrderDTO.currency (5s ago)"));
    assert!(context.contains("bff-gateway: peer connected (2s ago)"));
    assert!(context.contains("presence overlap: worker in bff-gateway + service-orders."));
}

#[test]
fn fleet_hook_context_ignores_stale_events_and_expired_presence() {
    let dir = tempfile::tempdir().unwrap();
    let now = 1_000_000;
    let state = feanorfs_agent_core::ensure_workspace_state(dir.path()).unwrap();
    feanorfs_agent_core::fleet::record_peer_event(
        &state,
        PeerEventKind::Added,
        Some("service-orders"),
        Some("old event"),
        now - FLEET_HOOK_RECENT_MS - 1,
    )
    .unwrap();
    feanorfs_agent_core::fleet::update_presence(
        &state,
        presence("worker", "service-orders", now - 120_000),
        now,
    )
    .unwrap();

    assert!(format_fleet_hook_context(dir.path(), now).is_none());
}

#[test]
fn fleet_hook_context_surfaces_path_presence_overlap() {
    let dir = tempfile::tempdir().unwrap();
    let now = 1_000_000;
    let state = feanorfs_agent_core::ensure_workspace_state(dir.path()).unwrap();
    feanorfs_agent_core::fleet::update_presence(
        &state,
        presence_with_paths("worker", "service-orders", now - 1_000, &["src/lib.rs"]),
        now,
    )
    .unwrap();
    feanorfs_agent_core::fleet::update_presence(
        &state,
        presence_with_paths("planner", "service-orders", now - 1_000, &["src/lib.rs"]),
        now,
    )
    .unwrap();
    // Two aliases in the same workspace on distinct paths do not collide.
    feanorfs_agent_core::fleet::update_presence(
        &state,
        presence_with_paths("reviewer", "service-orders", now - 1_000, &["src/other.rs"]),
        now,
    )
    .unwrap();

    let context = format_fleet_hook_context(dir.path(), now).unwrap();
    let lines: Vec<&str> = context.lines().collect();
    assert!(
        (3..=5).contains(&lines.len()),
        "context must be 3-5 lines: {context}"
    );
    assert!(
        context.contains("path overlap: service-orders: src/lib.rs (planner + worker)"),
        "path overlap must be surfaced: {context}"
    );
    assert!(!context.contains("src/other.rs"));
}

#[test]
fn fleet_hook_context_is_none_when_paths_do_not_overlap() {
    let dir = tempfile::tempdir().unwrap();
    let now = 1_000_000;
    let state = feanorfs_agent_core::ensure_workspace_state(dir.path()).unwrap();
    feanorfs_agent_core::fleet::update_presence(
        &state,
        presence_with_paths("worker", "service-orders", now - 1_000, &["src/lib.rs"]),
        now,
    )
    .unwrap();
    feanorfs_agent_core::fleet::update_presence(
        &state,
        presence_with_paths("planner", "service-orders", now - 1_000, &["src/main.rs"]),
        now,
    )
    .unwrap();

    assert!(format_fleet_hook_context(dir.path(), now).is_none());
}
