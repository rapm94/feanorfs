use super::commands::{
    collect_migration_report_from, executable_version, executable_version_with_timeout,
    DoctorCheckStatus, DoctorResult,
};
use std::path::Path;

fn recent_entry(path: &Path, workspace_id: &str) -> feanorfs_client::RecentWorkspaceEntry {
    feanorfs_client::RecentWorkspaceEntry {
        path: path.to_string_lossy().into_owned(),
        workspace_id: workspace_id.into(),
        label: "private-label".into(),
    }
}

fn write_probe_config(workspace: &Path, json: &str) {
    let config_dir = workspace.join(".feanorfs");
    std::fs::create_dir_all(&config_dir).unwrap();
    std::fs::write(config_dir.join("config.json"), json).unwrap();
}

#[test]
fn failure_check_marks_doctor_result_unhealthy() {
    let mut result = DoctorResult::new();
    result.add(
        "automatic_sync",
        DoctorCheckStatus::Failure,
        "stopped; files are unchanged",
        Some("Run `feanorfs start`."),
    );

    assert!(!result.ok);
    assert_eq!(result.checks.len(), 1);
    assert_eq!(result.checks[0].status, DoctorCheckStatus::Failure);
}

#[test]
fn doctor_json_uses_stable_machine_readable_statuses() {
    let mut result = DoctorResult::new();
    result.add(
        "e2ee",
        DoctorCheckStatus::Ok,
        "end-to-end encryption is enabled",
        None,
    );
    result.add(
        "workspace_format",
        DoctorCheckStatus::Warning,
        "legacy format",
        Some("Run `feanorfs migrate`."),
    );

    let json = serde_json::to_value(&result).unwrap();
    assert_eq!(json["ok"], true);
    assert_eq!(json["checks"][0]["status"], "ok");
    assert_eq!(json["checks"][1]["status"], "warning");
    assert_eq!(json["checks"][1]["action"], "Run `feanorfs migrate`.");
}

#[test]
fn migration_report_deduplicates_workspaces_and_defaults_legacy_configs_to_v1() {
    let directory = tempfile::tempdir().unwrap();
    let current = directory.path().join("current");
    let v2 = directory.path().join("v2");
    let missing = directory.path().join("missing");
    write_probe_config(
        &current,
        r#"{"workspace_id":"secret-id","credential_ref":"secret-ref"}"#,
    );
    write_probe_config(&v2, r#"{"format_version":2,"server_password":"secret"}"#);
    let recent = feanorfs_client::RecentWorkspacesResult {
        active: Some(current.to_string_lossy().into_owned()),
        workspaces: vec![
            recent_entry(&current, "secret-id"),
            recent_entry(&current, "duplicate-secret-id"),
            recent_entry(&v2, "v2-secret-id"),
            recent_entry(&missing, "missing-secret-id"),
        ],
    };

    let report = collect_migration_report_from(&current, Some(&recent), true);

    assert_eq!(report.workspaces_checked, 3);
    assert_eq!(report.format_v1, 1);
    assert_eq!(report.format_v2, 1);
    assert_eq!(report.format_v3, 0);
    assert_eq!(report.unreadable_or_missing, 1);
    assert!(!report.legacy_xor_retirement_ready);
}

#[test]
fn migration_report_json_contains_aggregate_evidence_only() {
    let directory = tempfile::tempdir().unwrap();
    let current = directory.path().join("private-workspace-name");
    write_probe_config(
        &current,
        r#"{
                "format_version": 3,
                "workspace_id": "private-workspace-id",
                "server_url": "https://private-host.example",
                "credential_ref": "fsc1-private-reference",
                "encryption_password": "private-encryption-key",
                "server_password": "private-server-token"
            }"#,
    );
    let recent = feanorfs_client::RecentWorkspacesResult {
        active: None,
        workspaces: vec![recent_entry(&current, "private-workspace-id")],
    };

    let report = collect_migration_report_from(&current, Some(&recent), true);
    let value = serde_json::to_value(&report).unwrap();
    let json = serde_json::to_string(&value).unwrap();

    assert!(report.legacy_xor_retirement_ready);
    let mut keys: Vec<_> = value.as_object().unwrap().keys().cloned().collect();
    // Workspace feature unification (`psychoscript`) enables `serde_json/preserve_order`,
    // so compare the exact allowed key set independent of map iteration order.
    keys.sort();
    assert_eq!(
        keys,
        [
            "format_v1",
            "format_v2",
            "format_v3",
            "legacy_xor_retirement_ready",
            "recent_registry_readable",
            "report_version",
            "unreadable_or_missing",
            "unsupported_format",
            "workspaces_checked",
        ]
    );
    assert_eq!(value["report_version"], 1);
    for private_value in [
        "private-workspace-name",
        "private-workspace-id",
        "private-host.example",
        "fsc1-private-reference",
        "private-encryption-key",
        "private-server-token",
    ] {
        assert!(!json.contains(private_value));
    }
}

#[test]
fn unreadable_recent_registry_never_claims_retirement_readiness() {
    let directory = tempfile::tempdir().unwrap();
    let current = directory.path().join("current");
    write_probe_config(&current, r#"{"format_version":3}"#);

    let report = collect_migration_report_from(&current, None, false);

    assert_eq!(report.format_v3, 1);
    assert!(!report.recent_registry_readable);
    assert!(!report.legacy_xor_retirement_ready);
}

#[tokio::test]
async fn executable_version_returns_none_when_program_is_unavailable() {
    let directory = tempfile::tempdir().unwrap();
    let missing = directory.path().join("definitely-not-an-executable");

    assert_eq!(executable_version(&missing).await, None);
}

#[cfg(unix)]
fn write_executable_script(path: &Path, source: &str) {
    // A child writes the file. A handle opened here could be copied into a
    // process another test is starting, and Linux refuses to run a file that
    // is still open for writing (ETXTBSY).
    let status = std::process::Command::new("/bin/sh")
        .args(["-c", "printf %s \"$1\" > \"$0\" && chmod 700 \"$0\""])
        .arg(path)
        .arg(source)
        .status()
        .unwrap();
    assert!(status.success());
}

#[cfg(unix)]
#[tokio::test]
async fn executable_version_parses_fast_success() {
    let directory = tempfile::tempdir().unwrap();
    let program = directory.path().join("version-program");
    write_executable_script(&program, "#!/bin/sh\nprintf 'feanorfs 1.2.3\\n'\n");

    assert_eq!(
        executable_version(&program).await,
        Some(semver::Version::new(1, 2, 3))
    );
}

#[cfg(unix)]
#[tokio::test]
async fn executable_version_kills_a_probe_after_its_deadline() {
    let directory = tempfile::tempdir().unwrap();
    let program = directory.path().join("hanging-program");
    write_executable_script(&program, "#!/bin/sh\nexec sleep 60\n");
    let started = tokio::time::Instant::now();

    let version =
        executable_version_with_timeout(&program, std::time::Duration::from_millis(100)).await;

    assert_eq!(version, None);
    assert!(started.elapsed() < std::time::Duration::from_secs(2));
}
