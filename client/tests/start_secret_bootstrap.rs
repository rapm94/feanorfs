//! Real-process coverage for non-interactive invite bootstrap from a secret
//! file or stdin. The capability itself must never appear in argv or output.

feanorfs_test_support::isolate_test_process!();

mod support;

use feanorfs_client::Config;
use std::io::Write as _;
use std::path::{Path, PathBuf};
use std::process::{Command, Output, Stdio};

const E2EE_KEY: &str = "bbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbb";
const PAYLOAD: &[u8] = b"secret bootstrap payload";

fn run_cli(home: &Path, cwd: &Path, args: &[&str]) -> Output {
    run_cli_with_stdin(home, cwd, args, None)
}

fn run_cli_with_stdin(home: &Path, cwd: &Path, args: &[&str], stdin: Option<&str>) -> Output {
    let mut child = Command::new(env!("CARGO_BIN_EXE_feanorfs"))
        .args(args)
        .current_dir(cwd)
        .env("HOME", home)
        .env("USERPROFILE", home)
        .env("FEANORFS_HOME", home.join(".feanorfs"))
        .env("FEANORFS_CREDENTIAL_STORE", "file")
        .env_remove("FEANORFS_AGENT")
        .env_remove("FEANORFS_AGENT_DIR")
        .env_remove("FEANORFS_WORKSPACE_ROOT")
        .stdin(Stdio::piped())
        .stdout(Stdio::piped())
        .stderr(Stdio::piped())
        .spawn()
        .unwrap();
    let mut input = child.stdin.take().unwrap();
    if let Some(stdin) = stdin {
        input.write_all(stdin.as_bytes()).unwrap();
    }
    drop(input);
    child.wait_with_output().unwrap()
}

fn workspace_config(home: &Path, workspace: &Path) -> Config {
    let state = home
        .join(".feanorfs/workspaces")
        .join(feanorfs_agent_core::workspace_state_id(workspace).unwrap());
    serde_json::from_slice(&std::fs::read(state.join("config.json")).unwrap()).unwrap()
}

/// Create a source workspace on the in-process HTTP hub and return the encoded
/// invite that a headless sibling would receive through its secret mount.
async fn seed_workspace(root: &Path, home: &Path, server_url: &str) -> String {
    let source = root.join("source");
    std::fs::create_dir_all(&source).unwrap();
    std::fs::write(source.join("hello.txt"), PAYLOAD).unwrap();

    let started = run_cli(
        home,
        &source,
        &[
            "start",
            "--no-watch",
            "--workspace",
            "fsw1-secret-bootstrap",
            "--encryption-key",
            E2EE_KEY,
            "--",
            server_url,
        ],
    );
    assert!(
        started.status.success(),
        "source start failed: {}",
        String::from_utf8_lossy(&started.stderr)
    );

    let config = workspace_config(home, &source);
    let invite = feanorfs_client::WorkspaceInvite {
        server_url: config.server_url,
        workspace_id: config.workspace_id,
        server_token: config.server_password,
        encryption_key: config.encryption_password.unwrap(),
        tls_ca_pem: config.tls_ca_pem,
        hub_local: false,
        relay: config.relay,
        mesh: config.mesh,
        ignore_policy: None,
    };
    feanorfs_client::encode_invite(&invite).unwrap()
}

fn write_secret(root: &Path, encoded: &str) -> (PathBuf, PathBuf) {
    let secret_file = root.join("feanorfs-invite");
    std::fs::write(&secret_file, format!("{encoded}\r\n")).unwrap();
    #[cfg(unix)]
    let mounted = {
        let link = root.join("mounted-invite");
        std::os::unix::fs::symlink(&secret_file, &link).unwrap();
        link
    };
    #[cfg(not(unix))]
    let mounted = secret_file.clone();

    (secret_file, mounted)
}

#[tokio::test(flavor = "multi_thread")]
async fn invite_file_secret_join_configures_folder_without_argv_secret() {
    let root = tempfile::tempdir().unwrap();
    let home = root.path().join("home");
    std::fs::create_dir_all(&home).unwrap();

    let server = support::spawn_test_server().await;
    let encoded = seed_workspace(root.path(), &home, &server.url).await;
    let (_secret_file, mounted) = write_secret(root.path(), &encoded);
    let destination = root.path().join("joined-from-file");

    let joined = run_cli(
        &home,
        root.path(),
        &[
            "start",
            "--invite-file",
            mounted.to_str().unwrap(),
            destination.to_str().unwrap(),
            "--no-watch",
            "--accept-join",
        ],
    );
    assert!(
        joined.status.success(),
        "secret-file join failed: {}",
        String::from_utf8_lossy(&joined.stderr)
    );
    assert_eq!(
        std::fs::read(destination.join("hello.txt")).unwrap(),
        PAYLOAD
    );

    let config = workspace_config(&home, &destination);
    assert_eq!(config.workspace_id, "fsw1-secret-bootstrap");
    assert_eq!(config.encryption_password.as_deref(), Some(E2EE_KEY));

    for stream in [&joined.stdout, &joined.stderr] {
        assert!(!String::from_utf8_lossy(stream).contains(&encoded));
    }
}

#[tokio::test(flavor = "multi_thread")]
async fn invite_stdin_secret_join_configures_folder_without_argv_secret() {
    let root = tempfile::tempdir().unwrap();
    let home = root.path().join("home");
    std::fs::create_dir_all(&home).unwrap();

    let server = support::spawn_test_server().await;
    let encoded = seed_workspace(root.path(), &home, &server.url).await;
    let (_secret_file, _mounted) = write_secret(root.path(), &encoded);
    let destination = root.path().join("joined-from-stdin");

    let joined = run_cli_with_stdin(
        &home,
        root.path(),
        &[
            "start",
            "--invite-stdin",
            destination.to_str().unwrap(),
            "--no-watch",
            "--accept-join",
        ],
        Some(&format!("{encoded}\n")),
    );
    assert!(
        joined.status.success(),
        "stdin join failed: {}",
        String::from_utf8_lossy(&joined.stderr)
    );
    assert_eq!(
        std::fs::read(destination.join("hello.txt")).unwrap(),
        PAYLOAD
    );

    let config = workspace_config(&home, &destination);
    assert_eq!(config.workspace_id, "fsw1-secret-bootstrap");
    assert_eq!(config.encryption_password.as_deref(), Some(E2EE_KEY));

    for stream in [&joined.stdout, &joined.stderr] {
        assert!(!String::from_utf8_lossy(stream).contains(&encoded));
    }
}

#[tokio::test(flavor = "multi_thread")]
async fn argv_invite_cannot_be_combined_with_invite_file() {
    let root = tempfile::tempdir().unwrap();
    let home = root.path().join("home");
    std::fs::create_dir_all(&home).unwrap();

    let server = support::spawn_test_server().await;
    let encoded = seed_workspace(root.path(), &home, &server.url).await;
    let (secret_file, _mounted) = write_secret(root.path(), &encoded);
    let destination = root.path().join("conflicting-join");

    let joined = run_cli(
        &home,
        root.path(),
        &[
            "start",
            encoded.as_str(),
            "--invite-file",
            secret_file.to_str().unwrap(),
            destination.to_str().unwrap(),
        ],
    );
    assert!(!joined.status.success());
    let stderr = String::from_utf8_lossy(&joined.stderr);
    assert!(stderr.contains("cannot combine"), "{stderr}");
    assert!(!stderr.contains(&encoded), "{stderr}");
    assert!(!destination.exists());
}
