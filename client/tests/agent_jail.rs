//! End-to-end macOS Seatbelt write-boundary coverage for `agent run --jail`.
//!
//! `run_agent_interactive_with_run_options` lives in the `feanorfs` binary, not
//! the `feanorfs_client` library, so an integration test cannot name it. This
//! file compiles the exact production `jail` module into the test crate and
//! drives the same command it builds through a real `/usr/bin/sandbox-exec`
//! child, which is the security-relevant end of the interactive lifecycle.

feanorfs_test_support::isolate_test_process!();

#[cfg(any(target_os = "macos", target_os = "linux"))]
#[path = "../src/cli/agent_live/jail.rs"]
mod jail;

#[cfg(any(target_os = "macos", target_os = "linux"))]
use jail::{build_command, AgentJailMode};
#[cfg(any(target_os = "macos", target_os = "linux"))]
use std::path::Path;
#[cfg(any(target_os = "macos", target_os = "linux"))]
use std::process::Stdio;
#[cfg(any(target_os = "macos", target_os = "linux"))]
use std::time::Duration;

#[cfg(target_os = "macos")]
fn outside_temp_dir() -> tempfile::TempDir {
    tempfile::Builder::new()
        .prefix("feanorfs-agent-jail-outside-")
        .tempdir_in("/private/var/tmp")
        .expect("create outside directory")
}

/// Mirrors the interactive lifecycle: build the confined command, run it in
/// the agent worktree with inherited-style stdio, and wait for it.
#[cfg(any(target_os = "macos", target_os = "linux"))]
async fn run_confined(
    worktree: &Path,
    mode: AgentJailMode,
    script: &str,
) -> std::process::ExitStatus {
    let command = vec!["/bin/sh".to_string(), "-c".to_string(), script.to_string()];
    let mut built = build_command(&command, mode, worktree, None).unwrap();
    built
        .current_dir(worktree)
        .env("FEANORFS_AGENT", "agent-jail-test")
        .env("FEANORFS_AGENT_DIR", worktree)
        .stdin(Stdio::null())
        .stdout(Stdio::null())
        .stderr(Stdio::null());
    let mut child = built.spawn().expect("spawn confined command");
    tokio::time::timeout(Duration::from_secs(10), child.wait())
        .await
        .expect("confined command finished")
        .expect("confined command waited")
}

#[cfg(any(target_os = "macos", target_os = "linux"))]
#[test]
fn run_options_default_to_unconfined_and_non_ephemeral() {
    let options = jail::InteractiveRunOptions::default();
    assert!(!options.ephemeral);
    assert!(!options.json);
    assert!(!options.verify);
    assert_eq!(options.jail, AgentJailMode::None);
}

#[cfg(target_os = "macos")]
#[tokio::test]
async fn worktree_mode_writes_inside_and_blocks_outside() {
    let worktree = tempfile::tempdir().unwrap();
    let outside = outside_temp_dir();
    let inside_file = worktree.path().join("artifact.txt");
    let outside_file = outside.path().join("escape.txt");
    let script = format!(
        "printf inside > '{}' && printf outside > '{}' 2>/dev/null; exit 0",
        inside_file.display(),
        outside_file.display(),
    );

    let status = run_confined(worktree.path(), AgentJailMode::Worktree, &script).await;

    assert!(status.success());
    assert!(inside_file.exists(), "the agent worktree stays writable");
    assert!(
        !outside_file.exists(),
        "OS write-boundary confinement must block writes outside the worktree"
    );
}

#[cfg(target_os = "macos")]
#[tokio::test]
async fn worktree_mode_keeps_reads_and_devices_available() {
    let worktree = tempfile::tempdir().unwrap();
    std::fs::write(worktree.path().join("seed.txt"), b"seed").unwrap();
    let script = "cat seed.txt > /dev/null && printf ok > /dev/null; exit 0";

    let status = run_confined(worktree.path(), AgentJailMode::Worktree, script).await;

    assert!(status.success(), "reads and device writes keep working");
}

#[cfg(target_os = "macos")]
#[tokio::test]
async fn readonly_mode_blocks_writes_inside_and_outside() {
    let worktree = tempfile::tempdir().unwrap();
    let outside = outside_temp_dir();
    let inside_file = worktree.path().join("artifact.txt");
    let outside_file = outside.path().join("escape.txt");
    let script = format!(
        "printf inside > '{}' 2>/dev/null; printf outside > '{}' 2>/dev/null; exit 0",
        inside_file.display(),
        outside_file.display(),
    );

    let status = run_confined(worktree.path(), AgentJailMode::ReadOnly, &script).await;

    assert!(status.success());
    assert!(
        !inside_file.exists(),
        "--readonly denies writes inside the agent worktree"
    );
    assert!(
        !outside_file.exists(),
        "--readonly denies writes outside the agent worktree"
    );
}

#[cfg(target_os = "macos")]
#[tokio::test]
async fn readonly_mode_keeps_reads_and_devices_available() {
    let worktree = tempfile::tempdir().unwrap();
    std::fs::write(worktree.path().join("seed.txt"), b"seed").unwrap();
    let script = "cat seed.txt > /dev/null && printf ok > /dev/null; exit 0";

    let status = run_confined(worktree.path(), AgentJailMode::ReadOnly, script).await;

    assert!(status.success(), "read-only means no writes, not no access");
}

#[cfg(target_os = "macos")]
#[tokio::test]
async fn readonly_mode_still_writes_to_the_original_stdout() {
    // The child inherits stdout, and an already-open descriptor is not a new
    // `file-write*` operation; echoed output must survive confinement.
    let worktree = tempfile::tempdir().unwrap();
    let command = vec![
        "/bin/sh".to_string(),
        "-c".to_string(),
        "printf visible; exit 0".to_string(),
    ];
    let mut built =
        build_command(&command, AgentJailMode::ReadOnly, worktree.path(), None).unwrap();
    built
        .current_dir(worktree.path())
        .stdin(Stdio::null())
        .stdout(Stdio::piped())
        .stderr(Stdio::null());
    let output = built.output().await.expect("run confined command");

    assert!(output.status.success());
    assert_eq!(output.stdout, b"visible");
}

#[cfg(target_os = "linux")]
#[tokio::test]
async fn linux_worktree_mode_writes_inside_and_blocks_outside() {
    let worktree = tempfile::tempdir().unwrap();
    let outside = tempfile::Builder::new()
        .prefix("feanorfs-agent-jail-outside-")
        .tempdir_in("/var/tmp")
        .unwrap();
    let inside_file = worktree.path().join("artifact.txt");
    let outside_file = outside.path().join("escape.txt");
    let script = format!(
        "printf inside > '{}' && printf outside > '{}' 2>/dev/null; exit 0",
        inside_file.display(),
        outside_file.display(),
    );

    let status = run_confined(worktree.path(), AgentJailMode::Worktree, &script).await;

    assert!(status.success());
    assert!(inside_file.exists());
    assert!(!outside_file.exists());
}

#[cfg(target_os = "linux")]
#[tokio::test]
async fn linux_readonly_mode_blocks_worktree_writes() {
    let worktree = tempfile::tempdir().unwrap();
    let inside_file = worktree.path().join("artifact.txt");
    let script = format!(
        "printf inside > '{}' 2>/dev/null; exit 0",
        inside_file.display()
    );

    let status = run_confined(worktree.path(), AgentJailMode::ReadOnly, &script).await;

    assert!(status.success());
    assert!(!inside_file.exists());
}

#[cfg(target_os = "macos")]
#[test]
fn cli_agent_run_enforces_jail_and_readonly_end_to_end() {
    fn run_cli(cwd: &Path, home: &Path, args: &[&str]) -> std::process::Output {
        std::process::Command::new(env!("CARGO_BIN_EXE_feanorfs"))
            .args(args)
            .current_dir(cwd)
            .env("HOME", home)
            .env("FEANORFS_HOME", home.join(".feanorfs"))
            .env("FEANORFS_CREDENTIAL_STORE", "file")
            .output()
            .expect("run feanorfs binary")
    }

    let root = tempfile::tempdir().unwrap();
    let home = root.path().join("home");
    let workspace = root.path().join("workspace");
    let outside = outside_temp_dir();
    let outside_file = outside.path().join("escape.txt");
    std::fs::create_dir_all(&home).unwrap();
    std::fs::create_dir_all(&workspace).unwrap();

    let start = run_cli(&workspace, &home, &["start", "--local", "--no-watch"]);
    assert!(
        start.status.success(),
        "start failed: {}",
        String::from_utf8_lossy(&start.stderr)
    );

    let spawn = run_cli(&workspace, &home, &["agent", "spawn", "jailer"]);
    assert!(
        spawn.status.success(),
        "agent spawn failed: {}",
        String::from_utf8_lossy(&spawn.stderr)
    );

    let jail_script = format!(
        "printf ok > inside.txt && ! (printf no > '{}' 2>/dev/null)",
        outside_file.display()
    );
    let jailed = run_cli(
        &workspace,
        &home,
        &[
            "agent",
            "run",
            "jailer",
            "--jail",
            "--",
            "/bin/sh",
            "-c",
            &jail_script,
        ],
    );
    assert!(
        jailed.status.success(),
        "agent run --jail failed: stdout={} stderr={}",
        String::from_utf8_lossy(&jailed.stdout),
        String::from_utf8_lossy(&jailed.stderr)
    );
    assert_eq!(
        std::fs::read_to_string(workspace.join("inside.txt")).unwrap(),
        "ok",
        "jailed write inside agent worktree should land cleanly into the workspace"
    );
    assert!(
        !outside_file.exists(),
        "--jail must block writes outside the agent worktree"
    );

    let readonly_script = "test -f inside.txt && ! (printf nope > blocked.txt 2>/dev/null)";
    let readonly = run_cli(
        &workspace,
        &home,
        &[
            "agent",
            "run",
            "jailer",
            "--readonly",
            "--",
            "/bin/sh",
            "-c",
            readonly_script,
        ],
    );
    assert!(
        readonly.status.success(),
        "agent run --readonly failed: stdout={} stderr={}",
        String::from_utf8_lossy(&readonly.stdout),
        String::from_utf8_lossy(&readonly.stderr)
    );
    let agent_worktree = feanorfs_agent_core::agent_dir(&workspace, "jailer").unwrap();
    assert!(
        !agent_worktree.join("blocked.txt").exists() && !workspace.join("blocked.txt").exists(),
        "--readonly must prevent writes inside the agent worktree"
    );
}
