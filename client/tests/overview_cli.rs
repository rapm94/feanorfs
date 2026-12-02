feanorfs_test_support::isolate_test_process!();

mod support;

use feanorfs_client::local::save_config;
use feanorfs_client::{ClientDb, Config};
use feanorfs_common::ConflictKind;
use feanorfs_server::{build_router, init_app_state};
use serde_json::Value;
use std::path::Path;
use std::process::{Command, Output};
use std::sync::atomic::{AtomicBool, Ordering};
use std::sync::Arc;
use tempfile::TempDir;

const MAIN_E2EE_KEY: &str = "aaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaa";
const PEER_E2EE_KEY: &str = "bbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbb";
const BEARER_TOKEN: &str = "overview-bearer-token-secret-912a";

struct AuthServer {
    url: String,
    _data_dir: TempDir,
    _handle: tokio::task::JoinHandle<()>,
}

async fn spawn_authenticated_server(token: &str) -> AuthServer {
    let data_dir = TempDir::new().unwrap();
    let state = init_app_state(data_dir.path().to_path_buf(), Some(token.to_string()))
        .await
        .unwrap();
    let app = build_router(state);
    let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
    let addr = listener.local_addr().unwrap();
    let handle = tokio::spawn(async move {
        axum::serve(listener, app).await.unwrap();
    });
    AuthServer {
        url: format!("http://{addr}"),
        _data_dir: data_dir,
        _handle: handle,
    }
}

fn run_feanorfs(cwd: &Path, home: &Path, args: &[&str], agent: Option<&str>) -> Output {
    let mut cmd = Command::new(env!("CARGO_BIN_EXE_feanorfs"));
    cmd.args(args)
        .current_dir(cwd)
        .env("HOME", home)
        .env("USERPROFILE", home)
        .env("FEANORFS_HOME", home.join(".feanorfs"))
        .env("FEANORFS_CREDENTIAL_STORE", "file")
        .env_remove("FEANORFS_AGENT")
        .env_remove("FEANORFS_AGENT_DIR")
        .env_remove("FEANORFS_WORKSPACE_ROOT");
    if let Some(agent) = agent {
        cmd.env("FEANORFS_AGENT", agent);
    }
    cmd.output().unwrap()
}

fn run_feanorfs_inherited_home(cwd: &Path, args: &[&str]) -> Output {
    Command::new(env!("CARGO_BIN_EXE_feanorfs"))
        .args(args)
        .current_dir(cwd)
        .env_remove("FEANORFS_AGENT")
        .env_remove("FEANORFS_AGENT_DIR")
        .env_remove("FEANORFS_WORKSPACE_ROOT")
        .output()
        .unwrap()
}

fn assert_success(output: &Output, context: &str) {
    assert!(
        output.status.success(),
        "{context} failed (status {:?}):\nstdout:\n{}\nstderr:\n{}",
        output.status.code(),
        String::from_utf8_lossy(&output.stdout),
        String::from_utf8_lossy(&output.stderr)
    );
}

#[tokio::test(flavor = "multi_thread")]
async fn unconfigured_directory_reports_not_configured_and_registered_workspaces() {
    let root = tempfile::tempdir().unwrap();
    let home = root.path().join("home");
    let empty_dir = root.path().join("unconfigured-folder");
    std::fs::create_dir_all(&home).unwrap();
    std::fs::create_dir_all(&empty_dir).unwrap();

    // First run in an unconfigured directory with no registered workspaces yet.
    let human_empty = run_feanorfs(&empty_dir, &home, &["overview"], None);
    assert_success(&human_empty, "unconfigured overview");
    let human_empty_stdout = String::from_utf8(human_empty.stdout).unwrap();
    assert!(human_empty_stdout.contains("not configured"));
    assert!(human_empty_stdout.contains("feanorfs start"));

    let json_empty = run_feanorfs(&empty_dir, &home, &["--json", "overview"], None);
    assert_success(&json_empty, "unconfigured --json overview");
    let json_empty_val: Value = serde_json::from_slice(&json_empty.stdout).unwrap();
    assert_eq!(json_empty_val["configured"], Value::Bool(false));
    assert_eq!(
        json_empty_val["registered_workspaces"]
            .as_array()
            .unwrap()
            .len(),
        0
    );
    assert!(!empty_dir.join(".feanorfs").exists());

    // Register a real mirrored workspace elsewhere and verify `overview` in `empty_dir`
    // summarizes it cleanly while still reporting `configured: false`.
    let server = support::spawn_test_server().await;
    let mirrored = root.path().join("mirrored-project");
    std::fs::create_dir_all(&mirrored).unwrap();
    std::fs::write(mirrored.join("hello.txt"), b"hello").unwrap();

    let started = run_feanorfs(
        &mirrored,
        &home,
        &[
            "start",
            "--no-watch",
            "--workspace",
            "fsw1-registered-example",
            "--encryption-key",
            MAIN_E2EE_KEY,
            "--",
            &server.url,
        ],
        None,
    );
    assert_success(&started, "start mirrored workspace");

    let human_with_recent = run_feanorfs(&empty_dir, &home, &["overview"], None);
    assert_success(
        &human_with_recent,
        "unconfigured overview with recent workspace",
    );
    let human_recent_stdout = String::from_utf8(human_with_recent.stdout).unwrap();
    let canonical_mirrored = mirrored.canonicalize().unwrap();
    assert!(human_recent_stdout.contains("not configured"));
    assert!(human_recent_stdout.contains(canonical_mirrored.to_str().unwrap()));
    assert!(human_recent_stdout.contains("feanorfs start"));

    let json_with_recent = run_feanorfs(&empty_dir, &home, &["--json", "overview"], None);
    assert_success(
        &json_with_recent,
        "unconfigured --json overview with recent workspace",
    );
    let json_recent_val: Value = serde_json::from_slice(&json_with_recent.stdout).unwrap();
    assert_eq!(json_recent_val["configured"], Value::Bool(false));
    let registered = json_recent_val["registered_workspaces"].as_array().unwrap();
    assert_eq!(registered.len(), 1);
    assert_eq!(
        registered[0]["path"].as_str().unwrap(),
        canonical_mirrored.to_str().unwrap()
    );
    assert_eq!(registered[0]["active"], Value::Bool(true));
}

#[tokio::test(flavor = "multi_thread")]
async fn configured_workspace_reports_agent_peer_and_presence_without_leaking_secrets() {
    let server = spawn_authenticated_server(BEARER_TOKEN).await;
    let root = tempfile::tempdir().unwrap();
    let home = root.path().join("home");
    let workspace = root.path().join("workspace");
    let peer_dir = root.path().join("peer-docs");
    std::fs::create_dir_all(&home).unwrap();
    std::fs::create_dir_all(workspace.join("src")).unwrap();
    std::fs::create_dir_all(peer_dir.join("docs")).unwrap();

    // Seed a read-only Git baseline on `workspace`.
    std::fs::create_dir_all(workspace.join(".git/refs/heads")).unwrap();
    std::fs::write(workspace.join(".git/HEAD"), "ref: refs/heads/main\n").unwrap();
    std::fs::write(
        workspace.join(".git/refs/heads/main"),
        "0123456789abcdef0123456789abcdef01234567\n",
    )
    .unwrap();
    std::fs::write(workspace.join("src/lib.rs"), b"pub fn init() {}\n").unwrap();
    std::fs::write(peer_dir.join("docs/spec.md"), b"# Spec\n").unwrap();

    let start_main = run_feanorfs(
        &workspace,
        &home,
        &[
            "start",
            "--no-watch",
            "--workspace",
            "fsw1-overview-main",
            "--encryption-key",
            MAIN_E2EE_KEY,
            "--server-token",
            BEARER_TOKEN,
            "--",
            &server.url,
        ],
        None,
    );
    assert_success(&start_main, "start main workspace");

    let start_peer = run_feanorfs(
        &peer_dir,
        &home,
        &[
            "start",
            "--no-watch",
            "--workspace",
            "fsw1-overview-peer",
            "--encryption-key",
            PEER_E2EE_KEY,
            "--server-token",
            BEARER_TOKEN,
            "--",
            &server.url,
        ],
        None,
    );
    assert_success(&start_peer, "start peer workspace");

    let spawned = run_feanorfs(&workspace, &home, &["agent", "spawn", "alpha"], None);
    assert_success(&spawned, "spawn agent alpha");

    let peer_add = run_feanorfs(
        &workspace,
        &home,
        &[
            "peer",
            "add",
            "upstream-docs",
            peer_dir.to_str().unwrap(),
            "--direction",
            "upstream",
            "--watch",
            "docs/**",
        ],
        None,
    );
    assert_success(&peer_add, "peer add upstream-docs");

    let presence = run_feanorfs(
        &workspace,
        &home,
        &["agent", "presence", "--paths", "src/lib.rs"],
        Some("alpha"),
    );
    assert_success(&presence, "agent presence");

    let propose = run_feanorfs(
        &workspace,
        &home,
        &[
            "agent",
            "work",
            "propose",
            "--task",
            "task-overview",
            "--agent",
            "alpha",
            "--coordinator",
            "human",
            "--path",
            "src/**",
        ],
        Some("alpha"),
    );
    assert_success(&propose, "agent work propose");

    // Introduce an unsynced local file after `start` to verify read-only local-change probing.
    std::fs::write(workspace.join("local-draft.txt"), b"draft").unwrap();

    let json_out = run_feanorfs(&workspace, &home, &["--json", "overview"], None);
    assert_success(&json_out, "configured --json overview");
    let json_stdout = String::from_utf8(json_out.stdout.clone()).unwrap();
    let json_stderr = String::from_utf8(json_out.stderr.clone()).unwrap();
    let report: Value = serde_json::from_str(&json_stdout).unwrap();

    assert_eq!(report["configured"], Value::Bool(true));
    assert_eq!(
        report["workspace"].as_str().unwrap(),
        workspace.canonicalize().unwrap().to_str().unwrap()
    );
    assert_eq!(report["workspace_id"], "fsw1-overview-main");
    assert_eq!(report["format_version"], 3);
    assert_eq!(report["git_baseline"]["branch"], "main");
    assert_eq!(report["git_baseline"]["commit"], "0123456");
    assert!(
        report["local_changes"]["total"].as_u64().unwrap() >= 1,
        "expected unsynced local-draft.txt to be detected: {report}"
    );
    assert!(
        report["agents"]
            .as_array()
            .unwrap()
            .iter()
            .any(|agent| agent["name"] == "alpha"),
        "expected agent alpha in {report}"
    );
    assert!(
        report["next_items"].as_u64().unwrap() >= 1,
        "expected coordination next_items >= 1 in {report}"
    );
    assert!(
        report["actionable_items"]
            .as_array()
            .unwrap()
            .iter()
            .any(|item| item["actor"] == "human"),
        "expected actionable item for human in {report}"
    );
    let peers = report["peers"].as_array().unwrap();
    assert!(
        peers.iter().any(|peer| {
            peer["alias"] == "upstream-docs"
                && peer["direction"] == "upstream"
                && peer["watch_globs"] == serde_json::json!(["docs/**"])
        }),
        "expected peer upstream-docs in {report}"
    );
    assert!(report["recent_peer_events"].as_u64().unwrap() >= 1);
    let presence_entries = report["active_presence"].as_array().unwrap();
    assert!(
        presence_entries.iter().any(|entry| {
            entry["alias"] == "alpha"
                && entry["workspace"] == "fsw1-overview-main"
                && entry["paths"] == serde_json::json!(["src/lib.rs"])
        }),
        "expected presence entry for alpha in {report}"
    );

    let human_out = run_feanorfs(&workspace, &home, &["overview"], None);
    assert_success(&human_out, "configured human overview");
    let human_stdout = String::from_utf8(human_out.stdout).unwrap();
    let human_stderr = String::from_utf8(human_out.stderr).unwrap();

    for expected in [
        "fsw1-overview-main",
        "main@0123456",
        "alpha",
        "upstream-docs",
        "src/lib.rs",
        "local-draft.txt",
    ] {
        assert!(
            human_stdout.contains(expected),
            "human output missing {expected:?}:\n{human_stdout}"
        );
    }

    for secret in [
        MAIN_E2EE_KEY,
        PEER_E2EE_KEY,
        BEARER_TOKEN,
        support::TEST_PASSWORD,
        "fnr1-",
        "fnh1-",
    ] {
        for text in [&json_stdout, &json_stderr, &human_stdout, &human_stderr] {
            assert!(
                !text.contains(secret),
                "secret {secret:?} leaked in overview output:\n{text}"
            );
        }
    }
}

#[tokio::test(flavor = "multi_thread")]
async fn offline_hub_fails_soft_and_never_leaks_test_password() {
    let online = Arc::new(AtomicBool::new(true));
    let server = support::spawn_test_server_with_gate(Some(Arc::clone(&online))).await;
    let client = support::spawn_test_client_with_server(&server).await;
    let workspace = client.workspace.path();

    // Seed an authenticated config carrying `support::TEST_PASSWORD` + bearer token.
    let state_dir = support::state_path(workspace);
    let cfg = Config {
        server_url: server.url.clone(),
        workspace_id: support::WORKSPACE_ID.to_string(),
        encryption_password: Some(support::TEST_PASSWORD.to_string()),
        server_password: Some(BEARER_TOKEN.to_string()),
        tls_ca_pem: None,
        format_version: 2,
        hub_local: false,
        relay: None,
        mesh: None,
    };
    save_config(workspace, &cfg).unwrap();
    let db = ClientDb::new(&state_dir).await.unwrap();
    db.upsert_conflict(
        "conflict.txt",
        &ConflictKind::EditEdit,
        state_dir.join("conflicts").to_str().unwrap(),
        1,
        feanorfs_agent_core::ConflictRecordStatus::Pending,
    )
    .await
    .unwrap();
    drop(db);

    std::fs::write(workspace.join("offline-edit.txt"), b"local work").unwrap();

    // Flip the hub offline before running overview.
    online.store(false, Ordering::SeqCst);

    let json_out = run_feanorfs_inherited_home(workspace, &["--json", "overview"]);
    assert_success(&json_out, "offline --json overview");
    let json_stdout = String::from_utf8(json_out.stdout).unwrap();
    let json_stderr = String::from_utf8(json_out.stderr).unwrap();
    let report: Value = serde_json::from_str(&json_stdout).unwrap();

    assert_eq!(report["configured"], Value::Bool(true));
    assert_eq!(report["workspace_id"], support::WORKSPACE_ID);
    assert_eq!(report["pending_conflicts"]["count"], 1);
    assert_eq!(
        report["pending_conflicts"]["paths"],
        serde_json::json!(["conflict.txt"])
    );
    assert!(report["local_changes"]["total"].as_u64().unwrap() >= 1);
    assert!(
        !report["warnings"].as_array().unwrap().is_empty(),
        "expected non-empty warnings when hub is offline: {report}"
    );

    let human_out = run_feanorfs_inherited_home(workspace, &["overview"]);
    assert_success(&human_out, "offline human overview");
    let human_stdout = String::from_utf8(human_out.stdout).unwrap();
    let human_stderr = String::from_utf8(human_out.stderr).unwrap();
    assert!(human_stdout.contains(support::WORKSPACE_ID));
    assert!(human_stdout.contains("conflict.txt"));
    assert!(human_stdout.contains("Warnings:"));

    for secret in [support::TEST_PASSWORD, BEARER_TOKEN, "fnr1-", "fnh1-"] {
        for text in [&json_stdout, &json_stderr, &human_stdout, &human_stderr] {
            assert!(
                !text.contains(secret),
                "secret {secret:?} leaked in offline overview output:\n{text}"
            );
        }
    }
}
