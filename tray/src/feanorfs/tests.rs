use super::*;
#[cfg(unix)]
use feanorfs_common::tray_contract::TrayStatusResult;
use feanorfs_common::tray_contract::{SetupRecovery, SetupResult, SetupStage};
use std::ffi::OsString;
use std::path::{Path, PathBuf};
#[cfg(unix)]
use std::process::Command;
#[cfg(unix)]
use std::sync::mpsc;
#[cfg(unix)]
use std::time::{Duration, Instant};
#[cfg(unix)]
use zeroize::Zeroizing;

#[cfg(unix)]
#[test]
fn legacy_watch_spawn_owns_its_process_group() {
    let mut command = Command::new("/bin/sleep");
    command.arg("30");
    let mut child = spawn_process_group(&mut command).expect("spawn test child");
    let pid = child.id() as libc::pid_t;
    // SAFETY: getpgid only queries the process just spawned by this test.
    let group = unsafe { libc::getpgid(pid) };
    // Ensure cleanup even if the group assertion fails.
    let _ = child.kill();
    let _ = child.wait();
    assert_eq!(group, pid, "group termination must target the owned child");
}

#[cfg(unix)]
#[test]
fn capture_deadline_survives_child_exit_with_inherited_pipes() {
    let started = Instant::now();
    // Finite sleep also bounds the regression on the old implementation,
    // whose unconditional reader joins wait four seconds for EOF.
    let result = CapturedCommand::new("/bin/sh")
        .args([
            "-c",
            "sleep 4 & printf ready; printf diagnostic >&2; exit 0",
        ])
        .timeout(Duration::from_millis(150))
        .capture();
    let elapsed = started.elapsed();
    let CapturedError::Timeout { stdout, stderr } =
        result.expect_err("inherited pipes must not bypass the deadline")
    else {
        panic!("expected capture timeout");
    };
    assert_eq!(stdout.bytes, b"ready");
    assert_eq!(stderr.bytes, b"diagnostic");
    assert!(elapsed < Duration::from_secs(2), "capture took {elapsed:?}");
}

#[test]
fn resolution_review_rejects_changed_question_binding_and_terminal_jobs() {
    use feanorfs_common::resolution_contract::resolution_fixtures;
    let mut review = ResolutionReview {
        job: resolution_fixtures::job(),
        result: Some(resolution_fixtures::human_result()),
        question_generation: 1,
        assignment_state: "active".into(),
        human_answer: None,
        answer_message_id: None,
    };
    assert!(validate_resolution_review(&review, &review.job.job_id).is_ok());
    review.question_generation = 2;
    assert!(validate_resolution_review(&review, &review.job.job_id).is_err());
    review.question_generation = 1;
    review.assignment_state = "completed".into();
    assert!(validate_resolution_review(&review, &review.job.job_id).is_err());
    review.assignment_state = "deferred".into();
    review.human_answer = Some(feanorfs_common::HumanResolutionAnswer {
        schema_version: feanorfs_common::RESOLUTION_SCHEMA_VERSION,
        job_id: review.job.job_id.clone(),
        assignment_id: review.job.assignment_id.clone(),
        attempt: review.job.attempt,
        conflict_fingerprint: review.job.conflict_fingerprint.clone(),
        question_generation: 1,
        chosen_option: feanorfs_common::HumanResolutionOption::Defer,
        candidate: None,
        verification: None,
    });
    assert!(validate_resolution_review(&review, &review.job.job_id).is_ok());
    review.human_answer.as_mut().unwrap().question_generation = 2;
    assert!(validate_resolution_review(&review, &review.job.job_id).is_err());
    review.human_answer = None;
    review.assignment_state = "active".into();
    review.result.as_mut().unwrap().conflict_fingerprint = "f".repeat(64);
    assert!(validate_resolution_review(&review, &review.job.job_id).is_err());
}

#[test]
fn cli_discovery_prefers_override_then_colocated_then_packaged_binary() {
    let root = std::env::temp_dir().join(format!(
        "feanorfs-tray-cli-discovery-{}-{}",
        std::process::id(),
        std::time::SystemTime::now()
            .duration_since(std::time::UNIX_EPOCH)
            .unwrap()
            .as_nanos()
    ));
    let app = root.join("app");
    std::fs::create_dir_all(&app).unwrap();
    let current = app.join(format!("feanorfs-tray{}", std::env::consts::EXE_SUFFIX));
    let sibling = app.join(format!("feanorfs{}", std::env::consts::EXE_SUFFIX));
    let packaged = root.join("packaged-feanorfs");
    std::fs::write(&sibling, b"sibling").unwrap();
    std::fs::write(&packaged, b"packaged").unwrap();

    assert_eq!(
        select_feanorfs_bin(
            Some("/explicit/feanorfs".into()),
            Some(current.clone()),
            std::slice::from_ref(&packaged)
        )
        .as_deref(),
        Some("/explicit/feanorfs")
    );
    assert_eq!(
        select_feanorfs_bin(None, Some(current.clone()), std::slice::from_ref(&packaged)),
        Some(sibling.display().to_string())
    );
    std::fs::remove_file(&sibling).unwrap();
    assert_eq!(
        select_feanorfs_bin(None, Some(current), std::slice::from_ref(&packaged)),
        Some(packaged.display().to_string())
    );

    std::fs::remove_dir_all(root).unwrap();
}

#[test]
fn packaged_cli_candidate_matches_native_install_location() {
    let candidates = packaged_cli_candidates();
    #[cfg(target_os = "macos")]
    assert_eq!(candidates, [PathBuf::from("/usr/local/bin/feanorfs")]);
    #[cfg(target_os = "linux")]
    assert_eq!(candidates, [PathBuf::from("/usr/bin/feanorfs")]);
    #[cfg(target_os = "windows")]
    assert!(candidates.is_empty());
}

#[test]
fn truncate_error_respects_char_boundary() {
    let msg = "é".repeat(400);
    let out = truncate_error(&msg);
    assert!(out.chars().count() <= 301);
}

#[test]
fn status_failure_reassures_and_gives_recovery_before_details() {
    let message = status_failure_message(Some("connection refused"));
    assert!(message.starts_with("Sync status is unavailable."));
    assert!(message.contains("Your files were not changed."));
    assert!(message.contains("Check System Health"));
    assert!(message.ends_with("Details: connection refused"));
}

#[test]
fn overview_uses_the_additive_contract_when_available() {
    let expected = feanorfs_common::tray_contract::fixtures::tray_overview_result();

    let actual = overview_or_fallback(Some(expected.clone()), || {
        panic!("valid overview must not invoke the compatibility fallback")
    })
    .unwrap();

    assert_eq!(actual.status.workspace_id, expected.status.workspace_id);
    assert_eq!(
        actual.recent.unwrap().workspaces.len(),
        expected.recent.unwrap().workspaces.len()
    );
}

#[test]
fn overview_falls_back_to_stable_status_for_an_older_cli() {
    let mut expected = feanorfs_common::tray_contract::fixtures::tray_overview_result();
    expected.recent = None;

    let actual = overview_or_fallback(None, || Ok(expected.clone())).unwrap();

    assert_eq!(actual.status.workspace_id, expected.status.workspace_id);
    assert!(actual.recent.is_none());
}

#[test]
fn health_report_reads_only_named_statuses_from_doctor_json() {
    let report: HealthReport = serde_json::from_str(
        r#"{
                "ok": false,
                "checks": [
                    {
                        "name": "server",
                        "status": "failure",
                        "message": "detail intentionally ignored",
                        "action": "action intentionally ignored"
                    },
                    {
                        "name": "e2ee",
                        "status": "ok",
                        "message": "detail intentionally ignored"
                    }
                ]
            }"#,
    )
    .unwrap();
    assert!(!report.ok);
    assert_eq!(report.checks.len(), 2);
    assert_eq!(report.checks[0].name, "server");
    assert_eq!(report.checks[0].status, HealthStatus::Failure);
    assert_eq!(report.checks[1].status, HealthStatus::Ok);
}

#[test]
fn pairing_subprocess_arguments_contain_no_generated_secret() {
    assert_eq!(
        pair_args(),
        ["pair", "--tray", "--expires", PAIR_EXPIRES_SECONDS]
    );
}

#[test]
fn stop_subprocess_places_untrusted_path_after_separator() {
    assert_eq!(
        stop_args("--workspace-that-looks-like-a-flag"),
        ["--json", "stop", "--", "--workspace-that-looks-like-a-flag"]
    );
}

#[test]
fn health_and_repair_subprocess_arguments_are_public_and_flag_safe() {
    assert_eq!(health_args(), ["--json", "doctor"]);
    assert_eq!(
        setup_json_args(Path::new("--folder-that-looks-like-a-flag")),
        vec![
            OsString::from("--json"),
            OsString::from("start"),
            OsString::from("--"),
            OsString::from("--folder-that-looks-like-a-flag"),
        ]
    );
    assert_eq!(update_args(), ["--json", "update"]);
}

#[test]
fn tray_accepts_only_bounded_official_release_results() {
    let result = UpdateCheckResult {
        status: UpdateStatus::UpdateAvailable,
        current_version: "0.4.0".into(),
        latest_version: "0.5.0".into(),
        release_url: "https://github.com/rapm94/feanorfs/releases/tag/v0.5.0".into(),
    };
    assert!(official_release_result(&result));
    for invalid in [
        "https://github.example/rapm94/feanorfs/releases/tag/v0.5.0",
        "https://github.com.evil.example/rapm94/feanorfs/releases/tag/v0.5.0",
        "https://github.com/rapm94/feanorfs/releases/tag/v0.4.0",
        "https://github.com/rapm94/feanorfs/releases/tag/v0.5.0?download=1",
    ] {
        let mut tampered = result.clone();
        tampered.release_url = invalid.into();
        assert!(!official_release_result(&tampered));
    }
}

#[test]
fn recovery_subprocess_arguments_contain_paths_but_no_secrets() {
    assert_eq!(
        recovery_export_args(Path::new("--kit.fnrk")),
        vec![
            OsString::from("recovery"),
            OsString::from("export"),
            OsString::from("--replace"),
            OsString::from("--passphrase-stdin"),
            OsString::from("--"),
            OsString::from("--kit.fnrk"),
        ]
    );
    assert_eq!(
        recovery_import_args(Path::new("kit.fnrk"), Path::new("--restored")),
        vec![
            OsString::from("recovery"),
            OsString::from("import"),
            OsString::from("--passphrase-stdin"),
            OsString::from("--"),
            OsString::from("kit.fnrk"),
            OsString::from("--restored"),
        ]
    );
    assert_eq!(
        tray_join_args(Path::new("--joined")),
        vec![
            OsString::from("tray"),
            OsString::from("join"),
            OsString::from("--"),
            OsString::from("--joined"),
        ]
    );
}

#[test]
fn pairing_ready_event_is_strictly_validated() {
    let ready = parse_pair_ready(
        r#"{"event":"ready","code":"fnp1-2345-6789-ABCD-EFGH","expires_in_seconds":300}"#,
    )
    .unwrap();
    assert_eq!(ready.code, "fnp1-2345-6789-ABCD-EFGH");
    let relay =
        parse_pair_ready(r#"{"event":"ready","code":"fnp2-7b7d","expires_in_seconds":300}"#)
            .unwrap();
    assert_eq!(relay.code, "fnp2-7b7d");
    assert!(
        parse_pair_ready(r#"{"event":"ready","code":"fnr1-secret","expires_in_seconds":300}"#)
            .is_err()
    );
    assert!(parse_pair_ready(
        r#"{"event":"ready","code":"fnp1-2345-6789-ABCD-EFGH","expires_in_seconds":999}"#
    )
    .is_err());
}

#[cfg(unix)]
#[test]
fn canceling_pairing_stops_the_child_without_an_error() {
    use std::os::unix::fs::PermissionsExt as _;

    let root = std::env::temp_dir().join(format!(
        "feanorfs-tray-pair-test-{}-{}",
        std::process::id(),
        std::time::SystemTime::now()
            .duration_since(std::time::UNIX_EPOCH)
            .unwrap()
            .as_nanos()
    ));
    std::fs::create_dir_all(&root).unwrap();
    let script = root.join("fake-feanorfs");
    std::fs::write(
            &script,
            b"#!/bin/sh\nprintf '%s\\n' '{\"event\":\"ready\",\"code\":\"fnp1-2345-6789-ABCD-EFGH\",\"expires_in_seconds\":300}'\ntrap 'exit 0' TERM\nwhile :; do sleep 1; done\n",
        )
        .unwrap();
    std::fs::set_permissions(&script, std::fs::Permissions::from_mode(0o700)).unwrap();

    let (cancel, cancel_rx) = mpsc::channel();
    let mut saw_ready = false;
    let mut done = None;
    run_pairing_session_with_bin(
        &root,
        script.to_str().unwrap(),
        cancel_rx,
        |event| match event {
            PairSessionEvent::Ready(_) => {
                saw_ready = true;
                cancel.send(()).unwrap();
            }
            PairSessionEvent::Done {
                paired,
                canceled,
                error,
            } => done = Some((paired, canceled, error)),
        },
    );

    assert!(saw_ready);
    assert_eq!(done, Some((false, true, None)));
    std::fs::remove_dir_all(root).unwrap();
}

#[cfg(unix)]
const JOIN_PREVIEW_JSON: &str = r#"{"event":"join_preview","preview":{"local_only":{"count":0,"examples":[]},"remote_only":{"count":0,"examples":[]},"same":{"count":0,"examples":[]},"conflicts":{"count":0,"examples":[]},"large_files":{"count":0,"examples":[]},"ignore_policy_known":true,"ignore_policy_differs":false}}"#;

#[cfg(unix)]
#[test]
fn join_drains_both_pipes_and_parses_typed_tail_after_large_output() {
    let root = fake_cli_dir("join-drain");
    let script = root.join("fake-feanorfs");
    write_executable_script(
            &script,
            &format!(
                "#!/bin/sh\nIFS= read -r _code\nprintf '%s\\n' '{preview}'\nIFS= read -r confirm\n[ \"$confirm\" = CONFIRM ] || exit 1\nhead -c 100000 /dev/zero | tr '\\0' 'x'\nhead -c 100000 /dev/zero | tr '\\0' 'e' >&2\nprintf '\\n%s\\n' '{{\"stage\":\"initial_sync\",\"committed\":{{\"workspace_configured\":true,\"initial_sync_completed\":true,\"background_service_installed\":false,\"tray_registered\":false}},\"retryable\":true,\"recovery\":\"retry_start\",\"detail\":\"joined\"}}'\n",
                preview = JOIN_PREVIEW_JSON
            ),
        );

    let started = Instant::now();
    let outcome = join_workspace_interactive_with(
        &root,
        Zeroizing::new("fnp1-test-capability".to_string()),
        script.to_str().unwrap(),
        Duration::from_secs(10),
        Duration::from_secs(30),
        None,
    );
    assert!(
        started.elapsed() < Duration::from_secs(20),
        "both pipes must drain without blocking"
    );
    assert!(!outcome.canceled);
    assert_eq!(outcome.result.stage, SetupStage::InitialSync);
    assert_eq!(outcome.result.detail.as_deref(), Some("joined"));
    std::fs::remove_dir_all(root).unwrap();
}

#[cfg(unix)]
#[test]
fn join_cancellation_stops_a_child_that_never_previews() {
    let root = fake_cli_dir("join-cancel");
    let script = root.join("fake-feanorfs");
    write_executable_script(
        &script,
        "#!/bin/sh\nIFS= read -r _code\ntrap '' TERM\nwhile :; do sleep 1; done\n",
    );
    let (cancel_tx, cancel_rx) = mpsc::channel();
    cancel_tx.send(()).unwrap();

    let started = Instant::now();
    let outcome = join_workspace_interactive_with(
        &root,
        Zeroizing::new("fnp1-test-capability".to_string()),
        script.to_str().unwrap(),
        Duration::from_secs(5),
        Duration::from_secs(5),
        Some(&cancel_rx),
    );
    assert!(
        started.elapsed() < Duration::from_secs(10),
        "cancellation must stop the child instead of blocking on a pipe"
    );
    assert!(outcome.canceled);
    assert!(outcome
        .result
        .detail
        .as_deref()
        .unwrap_or_default()
        .contains("canceled"));
    std::fs::remove_dir_all(root).unwrap();
}

#[cfg(unix)]
#[test]
fn join_timeout_stops_a_child_holding_both_pipes() {
    let root = fake_cli_dir("join-timeout");
    let script = root.join("fake-feanorfs");
    write_executable_script(
            &script,
            &format!(
                "#!/bin/sh\nIFS= read -r _code\nprintf '%s\\n' '{preview}'\ntrap '' TERM\nwhile :; do sleep 1; done\n",
                preview = JOIN_PREVIEW_JSON
            ),
        );

    let started = Instant::now();
    let outcome = join_workspace_interactive_with(
        &root,
        Zeroizing::new("fnp1-test-capability".to_string()),
        script.to_str().unwrap(),
        Duration::from_secs(5),
        Duration::from_millis(400),
        None,
    );
    assert!(
        started.elapsed() < Duration::from_secs(10),
        "timeout must stop the child instead of blocking on a pipe"
    );
    assert!(!outcome.canceled);
    assert!(outcome
        .result
        .detail
        .as_deref()
        .unwrap_or_default()
        .contains("did not finish"));
    std::fs::remove_dir_all(root).unwrap();
}

// All current callers are unix-gated child-process tests; Windows keeps
// the helper compiled for future cross-platform coverage.
#[cfg_attr(windows, allow(dead_code))]
fn fake_cli_dir(name: &str) -> PathBuf {
    let root = std::env::temp_dir().join(format!(
        "feanorfs-tray-{name}-{}-{}",
        std::process::id(),
        std::time::SystemTime::now()
            .duration_since(std::time::UNIX_EPOCH)
            .unwrap()
            .as_nanos()
    ));
    std::fs::create_dir_all(&root).unwrap();
    root
}

#[cfg(unix)]
fn write_executable_script(path: &Path, body: &str) {
    use std::os::unix::fs::PermissionsExt as _;
    std::fs::write(path, body).unwrap();
    std::fs::set_permissions(path, std::fs::Permissions::from_mode(0o700)).unwrap();
}

#[cfg(unix)]
fn process_alive(pid: i32) -> bool {
    // `kill(pid, 0)` returns 0 while the process exists (same user).
    unsafe { libc::kill(pid as libc::pid_t, 0) == 0 }
}

#[cfg(unix)]
#[test]
fn oversized_child_output_is_bounded_and_decode_fails_typed() {
    let root = fake_cli_dir("overflow");
    let script = root.join("fake-feanorfs");
    write_executable_script(
        &script,
        "#!/bin/sh\nhead -c 200000 /dev/zero | tr '\\0' 'x'\n",
    );
    let output = CapturedCommand::new(script.as_os_str().to_owned())
        .stdout_limit(1024)
        .stderr_limit(1024)
        .capture()
        .unwrap();
    assert!(output.status.success());
    assert!(output.stdout.truncated);
    assert!(output.stdout.bytes.len() <= 1024);
    assert!(output.stderr.bytes.is_empty());
    let decoded: Result<TrayStatusResult, _> = output.decode_json();
    assert!(matches!(
        decoded,
        Err(CapturedError::OutputOverLimit { stream: "stdout" })
    ));
    std::fs::remove_dir_all(root).unwrap();
}

#[cfg(unix)]
#[test]
fn hung_child_times_out_and_its_process_tree_is_cleaned_up() {
    let root = fake_cli_dir("hung");
    let marker = root.join("orphan.pid");
    let script = root.join("fake-feanorfs");
    // The grandchild ignores TERM, so only the group SIGKILL can reach it.
    write_executable_script(
            &script,
            &format!(
                "#!/bin/sh\nsh -c 'echo $$ > \"{marker}\"; trap \"\" TERM; while :; do sleep 1; done' &\nwhile :; do sleep 1; done\n",
                marker = marker.display()
            ),
        );
    let (result_tx, result_rx) = mpsc::channel();
    std::thread::spawn(move || {
        let result = CapturedCommand::new(script.as_os_str().to_owned())
            .stdout_limit(1024)
            .stderr_limit(1024)
            .timeout(Duration::from_millis(1500))
            .capture();
        let _ = result_tx.send(result);
    });
    let result = result_rx
        .recv_timeout(Duration::from_secs(30))
        .expect("capture must return");
    assert!(matches!(result, Err(CapturedError::Timeout { .. })));

    // The grandchild may spawn a moment before the timeout fires; if it
    // did, it must be dead after the process-tree cleanup.
    let deadline = Instant::now() + Duration::from_secs(2);
    while !marker.is_file() && Instant::now() < deadline {
        std::thread::sleep(Duration::from_millis(20));
    }
    if marker.is_file() {
        let pid: i32 = std::fs::read_to_string(&marker)
            .expect("orphan marker")
            .trim()
            .parse()
            .expect("orphan pid");
        let deadline = Instant::now() + Duration::from_secs(2);
        while process_alive(pid) && Instant::now() < deadline {
            std::thread::sleep(Duration::from_millis(20));
        }
        assert!(!process_alive(pid), "orphaned grandchild must be reaped");
    }
    std::fs::remove_dir_all(root).unwrap();
}

#[cfg(unix)]
#[test]
fn early_exit_without_output_is_a_typed_no_output_error() {
    let root = fake_cli_dir("early");
    let script = root.join("fake-feanorfs");
    write_executable_script(&script, "#!/bin/sh\nexit 0\n");
    let output = CapturedCommand::new(script.as_os_str().to_owned())
        .stdout_limit(1024)
        .stderr_limit(1024)
        .capture()
        .unwrap();
    assert!(output.status.success());
    assert!(matches!(
        output.decode_json::<TrayStatusResult>(),
        Err(CapturedError::NoOutput)
    ));
    std::fs::remove_dir_all(root).unwrap();
}

#[cfg(unix)]
#[test]
fn malformed_json_is_a_typed_decode_error() {
    let root = fake_cli_dir("bad-json");
    let script = root.join("fake-feanorfs");
    write_executable_script(&script, "#!/bin/sh\nprintf 'this is not json'\n");
    let output = CapturedCommand::new(script.as_os_str().to_owned())
        .stdout_limit(1024)
        .stderr_limit(1024)
        .capture()
        .unwrap();
    assert!(matches!(
        output.decode_json::<TrayStatusResult>(),
        Err(CapturedError::MalformedJson(_))
    ));
    std::fs::remove_dir_all(root).unwrap();
}

#[cfg(unix)]
#[test]
fn secret_stdin_is_one_line_and_never_exposed_to_argv_env_or_errors() {
    let root = fake_cli_dir("secret");
    let argv_file = root.join("argv.txt");
    let env_file = root.join("env.txt");
    let stdin_file = root.join("stdin.txt");
    let script = root.join("fake-feanorfs");
    write_executable_script(
            &script,
            &format!(
                "#!/bin/sh\nprintf '%s\\n' \"$@\" > \"{argv_file}\"\nenv > \"{env_file}\"\ncat > \"{stdin_file}\"\n",
                argv_file = argv_file.display(),
                env_file = env_file.display(),
                stdin_file = stdin_file.display(),
            ),
        );

    let secret = Zeroizing::new("hunter2-secret".to_string());
    let command = CapturedCommand::new(script.as_os_str().to_owned())
        .args([OsString::from("--flag"), OsString::from("--value")])
        .stdout_limit(1024)
        .stderr_limit(1024)
        .secret_stdin(secret.clone());
    // Debug is a log surface: it must never expose the secret.
    let debug_render = format!("{command:?}");
    assert!(!debug_render.contains("hunter2-secret"));

    let output = command.capture().unwrap();
    assert!(output.status.success());

    let argv = std::fs::read_to_string(&argv_file).unwrap();
    let env = std::fs::read_to_string(&env_file).unwrap();
    let stdin = std::fs::read_to_string(&stdin_file).unwrap();
    assert!(!argv.contains("hunter2-secret"));
    assert!(!env.contains("hunter2-secret"));
    assert_eq!(stdin, "hunter2-secret\n");

    // Errors never echo the secret either.
    let error = CapturedCommand::new(root.join("does-not-exist").as_os_str().to_owned())
        .secret_stdin(secret)
        .capture()
        .expect_err("spawn must fail");
    assert!(!format!("{error:?}").contains("hunter2-secret"));
    std::fs::remove_dir_all(root).unwrap();
}

#[cfg(unix)]
#[test]
fn secret_stdin_rejects_line_breaks_without_spawning() {
    let root = fake_cli_dir("bad-secret");
    let script = root.join("fake-feanorfs");
    write_executable_script(&script, "#!/bin/sh\ncat\n");
    // Linux containers can answer exec of a freshly written file with
    // ETXTBSY; that is transport noise around the setup, not the
    // contract under test. Only the invalid-secret rejection must hold.
    let mut attempts = 0;
    let error = loop {
        match CapturedCommand::new(script.as_os_str().to_owned())
            .secret_stdin(Zeroizing::new("line\nbreak".to_string()))
            .capture()
        {
            Err(error @ CapturedError::InvalidSecret) => break error,
            Err(CapturedError::Spawn(message))
                if message.contains("Text file busy") && attempts < 5 =>
            {
                attempts += 1;
                std::thread::sleep(std::time::Duration::from_millis(200));
            }
            other => panic!("invalid secret must be rejected without spawning: {other:?}"),
        }
    };
    assert_eq!(error, CapturedError::InvalidSecret);
    std::fs::remove_dir_all(root).unwrap();
}

#[cfg(unix)]
#[test]
fn canceling_a_capture_stops_the_child_process_tree() {
    let root = fake_cli_dir("cancel");
    let marker = root.join("started.pid");
    let script = root.join("fake-feanorfs");
    write_executable_script(
        &script,
        &format!(
            "#!/bin/sh\necho $$ > \"{marker}\"\nwhile :; do sleep 1; done\n",
            marker = marker.display(),
        ),
    );
    let (cancel_tx, cancel_rx) = mpsc::channel();
    let (result_tx, result_rx) = mpsc::channel();
    std::thread::spawn(move || {
        let result = CapturedCommand::new(script.as_os_str().to_owned())
            .stdout_limit(1024)
            .stderr_limit(1024)
            .capture_with_cancel(Some(&cancel_rx));
        let _ = result_tx.send(result);
    });
    // Wait for the child to be running, then cancel it. Cold CI runners
    // can take seconds to schedule the script process.
    let deadline = Instant::now() + Duration::from_secs(30);
    while !marker.is_file() && Instant::now() < deadline {
        std::thread::sleep(Duration::from_millis(20));
    }
    assert!(marker.is_file(), "child must start before cancellation");
    cancel_tx.send(()).unwrap();
    let result = result_rx
        .recv_timeout(Duration::from_secs(15))
        .expect("capture must return");
    assert!(matches!(result, Err(CapturedError::Canceled)));
    std::fs::remove_dir_all(root).unwrap();
}

#[test]
fn setup_result_line_extraction_skips_human_progress_and_preview() {
    let mut stdout = BoundedBytes {
            bytes: br#"Running sync...
Initial sync completed.
{"event":"join_preview","preview":{}}
Some human wording that changed completely
{"stage":"initial_sync","committed":{"workspace_configured":true,"initial_sync_completed":true,"background_service_installed":false,"tray_registered":false},"retryable":true,"recovery":"retry_start","detail":"reworded CLI message"}
"#
            .to_vec(),
            truncated: false,
        };
    let result = last_setup_result_line(&stdout).expect("typed line must be found");
    assert_eq!(result.stage, SetupStage::InitialSync);
    assert_eq!(result.detail.as_deref(), Some("reworded CLI message"));

    // No typed line at all (crashed/very old CLI) → None, so the caller
    // falls back to a generic outcome.
    stdout.bytes = b"just human text\n".to_vec();
    assert!(last_setup_result_line(&stdout).is_none());
}

#[test]
fn setup_result_json_fixture_decodes_stable_stage_names() {
    let fixture = r#"{"stage":"service_installed","committed":{"workspace_configured":true,"initial_sync_completed":true,"background_service_installed":true,"tray_registered":false},"retryable":true,"recovery":"retry_tray","detail":"whatever the CLI says"}"#;
    let result: SetupResult = serde_json::from_str(fixture).unwrap();
    assert_eq!(result.stage, SetupStage::ServiceInstalled);
    assert_eq!(result.recovery, Some(SetupRecovery::RetryTray));
    assert!(result.committed.background_service_installed);
}
