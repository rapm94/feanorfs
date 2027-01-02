//! Real CLI/MCP coverage for the unified coordination surface: compact MCP
//! tools, `agent next`, the edit guard (plain and hook mode), and typed
//! integrator replies including supersession.

feanorfs_test_support::isolate_test_process!();

use feanorfs_agent_core::local::{save_config, Config};
use feanorfs_agent_core::{
    ensure_workspace_state, ApiClient, ClientDb, SnapshotEngine, SyncCtx, LOCAL_HUB_URL,
};
use feanorfs_common::{
    generate_password, CoordinationStatus, IntegratorAssignResult, IntegratorStatusResult,
    LifecycleStage, LogResult,
};
use serde_json::{json, Value};
use std::collections::HashMap;
use std::io::Write as _;
use std::path::{Path, PathBuf};
use std::process::{Command, Output, Stdio};

struct Fixture {
    _root: tempfile::TempDir,
    workspace: PathBuf,
    state_root: PathBuf,
}

impl Fixture {
    fn cli(&self, args: &[&str]) -> Output {
        self.cli_with_stdin(args, None)
    }

    fn cli_with_stdin(&self, args: &[&str], stdin: Option<&str>) -> Output {
        let mut child = Command::new(env!("CARGO_BIN_EXE_feanorfs"))
            .args(args)
            .current_dir(&self.workspace)
            .env("FEANORFS_HOME", &self.state_root)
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

    fn json<T: serde::de::DeserializeOwned>(&self, args: &[&str]) -> T {
        let output = self.cli(args);
        assert!(
            output.status.success(),
            "{args:?} failed: {}",
            String::from_utf8_lossy(&output.stderr)
        );
        serde_json::from_slice(&output.stdout).unwrap()
    }

    fn next(&self, agent: &str) -> CoordinationStatus {
        self.json(&["--json", "agent", "next", "--for", agent])
    }

    fn head(&self) -> String {
        let log: LogResult = self.json(&["--json", "log", "--limit", "1"]);
        log.entries[0].snapshot_id.clone()
    }

    fn mcp(&self, calls: &[Value]) -> Vec<Value> {
        let mut requests = String::new();
        for (index, call) in calls.iter().enumerate() {
            let request = json!({ "jsonrpc": "2.0", "id": index + 1, "method": call["method"], "params": call["params"] });
            requests.push_str(&request.to_string());
            requests.push('\n');
        }
        let output = self.cli_with_stdin(&["mcp"], Some(&requests));
        assert!(output.status.success());
        String::from_utf8(output.stdout)
            .unwrap()
            .lines()
            .map(|line| serde_json::from_str(line).unwrap())
            .collect()
    }
}

async fn fixture(id: &str) -> Fixture {
    let root = tempfile::tempdir().unwrap();
    let state_root = PathBuf::from(std::env::var_os("FEANORFS_HOME").expect("isolated home"));
    let workspace = root.path().join("workspace");
    std::fs::create_dir_all(workspace.join("src")).unwrap();
    let config = Config {
        server_url: LOCAL_HUB_URL.into(),
        workspace_id: id.into(),
        encryption_password: Some(generate_password().unwrap()),
        server_password: None,
        tls_ca_pem: None,
        format_version: 3,
        hub_local: true,
        relay: None,
        mesh: None,
    };
    save_config(&workspace, &config).unwrap();
    let db = ClientDb::new(ensure_workspace_state(&workspace).unwrap())
        .await
        .unwrap();
    let api = ApiClient::from_config(&workspace, &config).await.unwrap();
    let ctx = SyncCtx::from_config(&api, &db, &workspace, &config).unwrap();
    SnapshotEngine::new(&ctx)
        .publish_server_view(&HashMap::new(), "seed")
        .await
        .unwrap();
    Fixture {
        _root: root,
        workspace: workspace.canonicalize().unwrap(),
        state_root,
    }
}

fn call(name: &str, arguments: Value) -> Value {
    json!({ "method": "tools/call", "params": { "name": name, "arguments": arguments } })
}

fn result(response: &Value) -> &Value {
    assert!(response.get("error").is_none(), "MCP error: {response}");
    &response["result"]["structuredContent"]
}

#[tokio::test]
async fn compact_mcp_next_actions_and_guard_drive_one_work_lifecycle() {
    let fx = fixture("coordination-work").await;

    let responses = fx.mcp(&[
        json!({ "method": "tools/list", "params": {} }),
        call(
            "work",
            json!({ "op": "propose", "agent": "linux", "task_id": "parser", "sequence": 1, "coordinator": "human", "paths": ["src/**"] }),
        ),
    ]);
    assert_eq!(
        responses[0]["result"]["tools"].as_array().unwrap().len(),
        17
    );
    let proposal = result(&responses[1])["message_id"]
        .as_str()
        .unwrap()
        .to_string();

    let human = fx.next("human");
    assert_eq!(human.items[0].stage, LifecycleStage::Proposed);
    let decide = &human.next_actions[0];
    assert_eq!(decide.actor, "human");
    assert_eq!(decide.tool, "work");
    assert_eq!(decide.args["proposal_message_id"], proposal);

    // The prefilled action is directly callable, including the flat decision form.
    let responses = fx.mcp(&[
        call(&decide.tool, Value::Object(decide.args.clone())),
        call("status", json!({ "agent": "linux" })),
    ]);
    result(&responses[0]);
    let status = result(&responses[1]);
    assert_eq!(status["coordination"]["items"][0]["stage"], "accepted");
    assert_eq!(
        status["coordination"]["next_actions"][0]["args"]["op"],
        "settle"
    );
    assert!(status["sync"]["mirror_state"].is_string());

    // Nothing new for codex: `--wait` returns the projection at its timeout.
    let started = std::time::Instant::now();
    let waited: CoordinationStatus = fx.json(&[
        "--json",
        "agent",
        "next",
        "--for",
        "codex",
        "--wait",
        "--timeout",
        "1",
    ]);
    assert!(started.elapsed() >= std::time::Duration::from_secs(1));
    assert!(waited
        .next_actions
        .iter()
        .all(|action| action.actor != "codex"));

    let denied = fx.cli(&["agent", "guard", "src/lib.rs", "--for", "codex"]);
    assert_eq!(denied.status.code(), Some(2));
    assert!(String::from_utf8_lossy(&denied.stderr).contains("linux's accepted scope"));
    let allowed = fx.cli(&["agent", "guard", "README.md", "--for", "codex"]);
    assert!(allowed.status.success());
    let own = fx.cli(&[
        "agent",
        "guard",
        "src/lib.rs",
        "--for",
        "linux",
        "--require-scope",
    ]);
    assert!(own.status.success());

    let payload = |path: &Path| {
        json!({ "cwd": fx.workspace, "tool_name": "Write", "tool_input": { "file_path": path } })
            .to_string()
    };
    let hooked = fx.cli_with_stdin(
        &["agent", "guard", "--hook", "--for", "codex"],
        Some(&payload(Path::new("src/new.rs"))),
    );
    assert_eq!(hooked.status.code(), Some(2));
    let outside = fx.cli_with_stdin(
        &["agent", "guard", "--hook", "--for", "codex"],
        Some(&payload(Path::new("/tmp/elsewhere.rs"))),
    );
    assert!(outside.status.success());
    let unparseable = fx.cli_with_stdin(&["agent", "guard", "--hook"], Some("not json"));
    assert!(unparseable.status.success());

    // A globally installed hook runs in unrelated projects: allow, and create
    // no workspace state there.
    let elsewhere = tempfile::tempdir().unwrap();
    let unrelated = Command::new(env!("CARGO_BIN_EXE_feanorfs"))
        .args(["agent", "guard", "--hook", "--for", "codex"])
        .current_dir(elsewhere.path())
        .env("FEANORFS_HOME", &fx.state_root)
        .env_remove("FEANORFS_WORKSPACE_ROOT")
        .stdin(Stdio::piped())
        .stdout(Stdio::piped())
        .stderr(Stdio::piped())
        .spawn()
        .and_then(|mut child| {
            child.stdin.take().unwrap().write_all(
                json!({ "cwd": elsewhere.path(), "tool_input": { "file_path": "a.rs" } })
                    .to_string()
                    .as_bytes(),
            )?;
            child.wait_with_output()
        })
        .unwrap();
    assert!(unrelated.status.success());
    // Other tests share this isolated home, so check only this folder's slot.
    let slot = feanorfs_agent_core::workspace_state_id(elsewhere.path()).unwrap();
    let workspaces = fx.state_root.join("workspaces");
    assert!(
        !workspaces.join(&slot).exists() && !workspaces.join(format!(".{slot}.lease")).exists(),
        "the hook must not create workspace state"
    );
}

#[tokio::test]
async fn typed_integrator_replies_bind_the_offer_and_refuse_superseded_attempts() {
    let fx = fixture("coordination-integrator").await;
    let about = fx.head();
    let assigned: IntegratorAssignResult = fx.json(&[
        "--json",
        "agent",
        "integrator",
        "assign",
        "--about",
        &about,
        "--candidate",
        "linux",
        "--candidate",
        "mac",
        "integrate the parser batch",
    ]);
    let first = assigned.selected.clone();
    let second = assigned.fallback_order[0].clone();

    let offered = fx.next(&first);
    let accept = offered
        .next_actions
        .iter()
        .find(|action| action.actor == first)
        .expect("selected candidate is told to accept");
    assert_eq!(accept.args["kind"], "accept");
    assert_eq!(accept.args["assignment_id"], assigned.assignment_id);

    let reply = fx.cli(&["agent", "integrator", "reply", "accept", "--for", &first]);
    assert!(
        reply.status.success(),
        "{}",
        String::from_utf8_lossy(&reply.stderr)
    );
    let _: Value = fx.json(&["--json", "agent", "integrator", "resume"]);
    let status: IntegratorStatusResult = fx.json(&["--json", "agent", "integrator", "status"]);
    assert_eq!(
        status.state,
        feanorfs_common::IntegratorAssignmentState::Accepted
    );

    let revoked = fx.cli(&[
        "agent",
        "integrator",
        "revoke",
        &assigned.assignment_id,
        "--reason",
        "rotate integrator",
    ]);
    assert!(
        revoked.status.success(),
        "{}",
        String::from_utf8_lossy(&revoked.stderr)
    );

    let stale = fx.cli(&[
        "agent",
        "integrator",
        "reply",
        "result",
        "--for",
        &first,
        "--assignment",
        &assigned.assignment_id,
        "--outcome",
        "done",
        "--verification",
        "passed",
        "--summary",
        "tests",
    ]);
    assert!(!stale.status.success());
    assert!(String::from_utf8_lossy(&stale.stderr).contains("superseded"));
    let stopped = fx.next(&first);
    assert!(stopped
        .warnings
        .iter()
        .any(|warning| warning.contains("superseded")));
    let guard = fx.cli(&["agent", "guard", "README.md", "--for", &first]);
    assert_eq!(guard.status.code(), Some(2));

    for args in [
        vec![
            "agent",
            "integrator",
            "reply",
            "accept",
            "--for",
            second.as_str(),
        ],
        vec![
            "agent",
            "integrator",
            "reply",
            "result",
            "--for",
            second.as_str(),
            "--outcome",
            "integrated",
            "--verification",
            "passed",
            "--summary",
            "cargo test",
        ],
    ] {
        let output = fx.cli(&args);
        assert!(
            output.status.success(),
            "{}",
            String::from_utf8_lossy(&output.stderr)
        );
        let _: Value = fx.json(&["--json", "agent", "integrator", "resume"]);
    }
    let done: IntegratorStatusResult = fx.json(&[
        "--json",
        "agent",
        "integrator",
        "status",
        &assigned.assignment_id,
    ]);
    assert_eq!(
        done.state,
        feanorfs_common::IntegratorAssignmentState::Completed
    );
}

#[tokio::test]
async fn capability_announcements_route_requests_and_integrator_rosters() {
    let fx = fixture("coordination-capabilities").await;
    let mac: feanorfs_common::CapabilityRoster = fx.json(&[
        "--json",
        "agent",
        "capabilities",
        "--for",
        "mac",
        "--set",
        "ios-build",
        "--set",
        "xcode",
    ]);
    assert!(mac.announced.is_some());
    let _: Value = fx.json(&[
        "--json",
        "agent",
        "capabilities",
        "--for",
        "linux",
        "--set",
        "rust",
    ]);

    let sent: feanorfs_common::AgentSendResult = fx.json(&[
        "--json",
        "agent",
        "send",
        "cap:ios-build",
        "--kind",
        "request",
        "--from",
        "linux",
        "Run the iOS simulator tests",
    ]);
    assert_eq!(sent.routed_to.as_deref(), Some("mac"));
    let inbox: feanorfs_common::AgentInboxResult =
        fx.json(&["--json", "agent", "inbox", "--for", "mac"]);
    assert!(inbox
        .messages
        .iter()
        .any(|message| message.message_id == sent.message_id && message.from == "linux"));

    let missing = fx.cli(&["agent", "send", "cap:gpu", "--kind", "request", "train"]);
    assert!(!missing.status.success());
    assert!(String::from_utf8_lossy(&missing.stderr).contains("no agent advertises"));

    let assigned: IntegratorAssignResult = fx.json(&[
        "--json",
        "agent",
        "integrator",
        "assign",
        "--about",
        &fx.head(),
        "--require",
        "rust",
        "integrate the Rust batch",
    ]);
    assert_eq!(assigned.selected, "linux");
    assert!(assigned.fallback_order.is_empty());

    let _: Value = fx.json(&[
        "--json",
        "agent",
        "capabilities",
        "--for",
        "ci-mac",
        "--set",
        "ios-build",
    ]);
    let ambiguous = fx.cli(&[
        "agent",
        "send",
        "cap:ios-build",
        "--kind",
        "request",
        "test",
    ]);
    assert!(!ambiguous.status.success());
    assert!(String::from_utf8_lossy(&ambiguous.stderr).contains("2 agents advertise"));

    let next = fx.next("linux");
    let names: Vec<&str> = next
        .roster
        .iter()
        .map(|entry| entry.agent.as_str())
        .collect();
    assert_eq!(names, vec!["ci-mac", "linux", "mac"]);
}

#[tokio::test]
async fn work_proposals_default_their_author_to_feanorfs_agent() {
    let fx = fixture("coordination-author").await;
    let output = Command::new(env!("CARGO_BIN_EXE_feanorfs"))
        .args([
            "--json", "agent", "work", "propose", "--task", "parser", "--path", "src/**",
        ])
        .current_dir(&fx.workspace)
        .env("FEANORFS_HOME", &fx.state_root)
        .env("FEANORFS_AGENT", "codex")
        .env_remove("FEANORFS_WORKSPACE_ROOT")
        .output()
        .unwrap();
    assert!(
        output.status.success(),
        "{}",
        String::from_utf8_lossy(&output.stderr)
    );
    let sent: feanorfs_common::WorkSendResult = serde_json::from_slice(&output.stdout).unwrap();
    assert_eq!(sent.agent, "codex");
    assert!(fx
        .next("codex")
        .items
        .iter()
        .any(|item| item.id == "parser:codex"));
}

#[tokio::test]
async fn claim_coordinate_and_done_replace_the_manual_protocol() {
    let fx = fixture("coordination-claim").await;
    let claim = |agent: &str, path: &str, timeout: &str| {
        fx.cli(&[
            "--json",
            "agent",
            "claim",
            path,
            "--for",
            agent,
            "--timeout",
            timeout,
        ])
    };
    let outcome = |output: &Output| -> feanorfs_common::ClaimResult {
        serde_json::from_slice(&output.stdout).unwrap()
    };

    // No coordinator yet: the claim stays pending (exit 3) and explains why.
    let pending = claim("linux", "src/lib.rs", "1");
    assert_eq!(pending.status.code(), Some(3));
    assert!(outcome(&pending).reason.unwrap().contains("coordinate"));

    let pass: feanorfs_common::CoordinatePass = fx.json(&["--json", "agent", "coordinate"]);
    assert_eq!(pass.accepted.len(), 1);
    let held = claim("linux", "src/lib.rs", "5");
    assert!(held.status.success());
    assert_eq!(
        outcome(&held).outcome,
        feanorfs_common::ClaimOutcome::Covered
    );

    // Overlap waits for the holder instead of being accepted.
    let blocked = claim("mac", "src/lib.rs", "1");
    assert_eq!(blocked.status.code(), Some(3));
    assert!(outcome(&blocked).reason.unwrap().contains("linux"));
    let pass: feanorfs_common::CoordinatePass = fx.json(&["--json", "agent", "coordinate"]);
    assert!(pass.accepted.is_empty() && pass.waiting.len() == 1);

    let done: feanorfs_common::DoneResult = fx.json(&[
        "--json",
        "agent",
        "done",
        "--for",
        "linux",
        "--summary",
        "lib edited",
        "--verification",
        "passed",
    ]);
    assert_eq!(done.completed.len(), 1);
    let pass: feanorfs_common::CoordinatePass = fx.json(&["--json", "agent", "coordinate"]);
    assert_eq!(pass.accepted.len(), 1);
    assert!(claim("mac", "src/lib.rs", "5").status.success());

    // Hooks: a claiming guard plus the Stop hook, with a coordinator running.
    let mut coordinator = Command::new(env!("CARGO_BIN_EXE_feanorfs"))
        .args(["agent", "coordinate", "--watch"])
        .current_dir(&fx.workspace)
        .env("FEANORFS_HOME", &fx.state_root)
        .stdout(Stdio::null())
        .stderr(Stdio::null())
        .spawn()
        .unwrap();
    let payload =
        json!({ "cwd": fx.workspace, "tool_input": { "file_path": "docs/notes.md" } }).to_string();
    let hooked = fx.cli_with_stdin(
        &[
            "agent",
            "guard",
            "--hook",
            "--claim",
            "--claim-timeout",
            "60",
            "--for",
            "ci",
        ],
        Some(&payload),
    );
    assert!(
        hooked.status.success(),
        "{}",
        String::from_utf8_lossy(&hooked.stderr)
    );
    let finished = fx.cli_with_stdin(&["agent", "done", "--hook", "--for", "ci"], Some("{}"));
    assert!(
        finished.status.success(),
        "{}",
        String::from_utf8_lossy(&finished.stderr)
    );
    coordinator.kill().unwrap();
    let _ = coordinator.wait();
    let ci = fx.next("ci");
    assert!(ci
        .items
        .iter()
        .filter(|item| item.id.ends_with(":ci"))
        .all(|item| item.stage == LifecycleStage::Done));
}

#[tokio::test]
async fn claims_in_opposite_order_tell_one_agent_to_finish_first() {
    let fx = fixture("coordination-deadlock").await;
    let claim = |agent: &str, path: &str, timeout: &str| {
        let output = fx.cli(&[
            "--json",
            "agent",
            "claim",
            path,
            "--for",
            agent,
            "--timeout",
            timeout,
        ]);
        let result: feanorfs_common::ClaimResult = serde_json::from_slice(&output.stdout).unwrap();
        (output.status.code(), result)
    };
    let coordinate =
        || -> feanorfs_common::CoordinatePass { fx.json(&["--json", "agent", "coordinate"]) };
    assert_eq!(claim("linux", "a.txt", "0").0, Some(3));
    assert_eq!(claim("mac", "b.txt", "0").0, Some(3));
    assert_eq!(coordinate().accepted.len(), 2);

    // Waiting for a holder that waits for nobody is ordinary.
    assert_eq!(claim("linux", "b.txt", "0").0, Some(3));

    // This claim closes the cycle: told at once, long before its timeout.
    let started = std::time::Instant::now();
    let (code, told) = claim("mac", "a.txt", "300");
    assert!(started.elapsed() < std::time::Duration::from_secs(120));
    assert_eq!(code, Some(4));
    assert_eq!(told.outcome, feanorfs_common::ClaimOutcome::Deadlocked);
    let reason = told.reason.unwrap();
    assert!(reason.contains("linux"), "{reason}");
    assert!(reason.contains("agent done --for mac"), "{reason}");

    // Nothing was released for it, and the other side keeps waiting.
    let held = claim("mac", "b.txt", "0").1.outcome;
    assert_eq!(held, feanorfs_common::ClaimOutcome::Covered);
    assert_eq!(claim("linux", "b.txt", "0").0, Some(3));

    // Doing what the message says unblocks both, in turn.
    for (done, next, path) in [("mac", "linux", "b.txt"), ("linux", "mac", "a.txt")] {
        let _: feanorfs_common::DoneResult = fx.json(&["--json", "agent", "done", "--for", done]);
        assert_eq!(coordinate().accepted.len(), 1);
        assert_eq!(claim(next, path, "0").0, Some(0), "{next} got {path}");
    }
}

#[tokio::test]
async fn agent_run_finishes_claimed_work_when_its_command_exits_cleanly() {
    let fx = fixture("coordination-run-finish").await;
    let spawned = fx.cli(&["agent", "spawn", "runner"]);
    assert!(
        spawned.status.success(),
        "{}",
        String::from_utf8_lossy(&spawned.stderr)
    );
    let claimed = fx.cli(&[
        "agent",
        "claim",
        "src/run.txt",
        "--for",
        "runner",
        "--timeout",
        "1",
    ]);
    assert_eq!(claimed.status.code(), Some(3));
    let pass: feanorfs_common::CoordinatePass = fx.json(&["--json", "agent", "coordinate"]);
    assert_eq!(pass.accepted.len(), 1);
    let agent_dir = feanorfs_agent_core::agent_dir(&fx.workspace, "runner").unwrap();
    std::fs::create_dir_all(agent_dir.join("src")).unwrap();
    std::fs::write(agent_dir.join("src/run.txt"), b"edited").unwrap();

    // No `agent done`: a clean, settled exit finishes the claim.
    let run = fx.cli(&[
        "agent",
        "run",
        "runner",
        "--",
        env!("CARGO_BIN_EXE_feanorfs"),
        "--version",
    ]);
    let stderr = String::from_utf8_lossy(&run.stderr);
    assert!(run.status.success(), "{stderr}");
    assert!(stderr.contains("Completed 1 claimed task(s)"), "{stderr}");
    assert!(fx
        .next("runner")
        .items
        .iter()
        .filter(|item| item.id.ends_with(":runner"))
        .all(|item| item.stage == LifecycleStage::Done));
}

#[tokio::test]
async fn first_run_and_resume_report_one_machine_readable_outcome() {
    let fx = fixture("run-report").await;
    let args = [
        "--json",
        "agent",
        "run",
        "fresh",
        "--",
        env!("CARGO_BIN_EXE_feanorfs"),
        "--version",
    ];
    let result: Value = fx.json(&args);
    assert_eq!(result["outcome"], "completed");
    assert_eq!(result["completed_claims"], 0);
    assert_eq!(result["child_exit"], 0);
    assert!(result["settled_snapshot"].is_string());
    let dir = feanorfs_agent_core::agent_dir(&fx.workspace, "fresh").unwrap();
    std::fs::write(dir.join("resume.txt"), b"keep me").unwrap();
    let refused = fx.cli(&[
        "agent",
        "run",
        "fresh",
        "--verify",
        "--",
        env!("CARGO_BIN_EXE_feanorfs"),
        "--version",
    ]);
    assert!(!refused.status.success());
    let status: Value = fx.json(&["--json", "status"]);
    assert_eq!(status["agent_activity"]["agents"][0]["state"], "stopped");
    let result: Value = fx.json(&args);
    assert_eq!(result["outcome"], "completed");
    assert_eq!(
        std::fs::read(fx.workspace.join("resume.txt")).unwrap(),
        b"keep me"
    );
    let status: Value = fx.json(&["--json", "agent", "status", "fresh"]);
    assert_eq!(status["live"]["outcome"], "completed");
    let status: Value = fx.json(&["--json", "status"]);
    assert_eq!(status["agent_activity"]["agents"][0]["state"], "completed");
    let mcp = fx.mcp(&[call("agent", json!({"op":"status","name":"fresh"}))]);
    assert_eq!(
        mcp[0]["result"]["structuredContent"]["live"]["outcome"], "completed",
        "{mcp:?}"
    );
}

#[tokio::test]
async fn covered_claim_stays_pending_when_the_controller_died_before_refresh() {
    let fx = fixture("stale-covered-claim").await;
    let args = [
        "--json",
        "agent",
        "claim",
        "lib.rs",
        "--for",
        "stale",
        "--timeout",
        "0",
    ];
    assert_eq!(fx.cli(&args).status.code(), Some(3));
    let _: Value = fx.json(&["--json", "agent", "coordinate"]);
    assert_eq!(fx.cli(&args).status.code(), Some(0));
    assert!(fx.cli(&["agent", "spawn", "stale"]).status.success());
    let status = feanorfs_agent_core::build_status(
        "stale",
        true,
        feanorfs_common::ContinuousPhase::RefreshingRemote,
        None,
        None,
        None,
        false,
        0,
        None,
        None,
        None,
    );
    feanorfs_agent_core::write_continuous_status(&fx.workspace, "stale", &status).unwrap();
    let result = fx.cli(&args);
    assert_eq!(result.status.code(), Some(3));
    let report: Value = serde_json::from_slice(&result.stdout).unwrap();
    assert_eq!(report["outcome"], "pending");
}

#[tokio::test]
async fn partial_agent_state_is_never_reinitialized_by_run() {
    let fx = fixture("run-partial").await;
    let root = feanorfs_agent_core::paths::agent_root(&fx.workspace, "partial").unwrap();
    std::fs::create_dir_all(&root).unwrap();
    std::fs::write(root.join("preserve"), b"keep").unwrap();
    let result = fx.cli(&[
        "agent",
        "run",
        "partial",
        "--",
        env!("CARGO_BIN_EXE_feanorfs"),
        "--version",
    ]);
    assert!(!result.status.success());
    assert!(!root.join("worktree").exists());
    assert_eq!(std::fs::read(root.join("preserve")).unwrap(), b"keep");
}

#[tokio::test]
async fn pending_scope_does_not_count_as_ephemeral_completion() {
    let fx = fixture("run-pending-proposal").await;
    assert_eq!(
        fx.cli(&[
            "agent",
            "claim",
            "lib.rs",
            "--for",
            "waiting",
            "--timeout",
            "0"
        ])
        .status
        .code(),
        Some(3)
    );
    let run = fx.cli(&[
        "--json",
        "agent",
        "run",
        "waiting",
        "--ephemeral",
        "--",
        env!("CARGO_BIN_EXE_feanorfs"),
        "--version",
    ]);
    let report: Value = serde_json::from_slice(&run.stdout).unwrap();
    assert_eq!(report["child_exit"], 0);
    assert_eq!(report["outcome"], "pending");
    assert_eq!(run.status.code(), Some(3));
    assert!(feanorfs_agent_core::agent_dir(&fx.workspace, "waiting")
        .unwrap()
        .is_dir());
}

#[tokio::test]
async fn failed_child_retains_ephemeral_tree_and_exit_code() {
    let fx = fixture("run-failed").await;
    let result = fx.cli(&[
        "--json",
        "agent",
        "run",
        "failed",
        "--ephemeral",
        "--",
        env!("CARGO_BIN_EXE_feanorfs"),
        "--invalid-option",
    ]);
    let report: Value = serde_json::from_slice(&result.stdout).unwrap();
    assert_eq!(report["outcome"], "failed");
    assert_eq!(result.status.code(), Some(2));
    assert_eq!(report["child_exit"], 2);
    assert!(feanorfs_agent_core::agent_dir(&fx.workspace, "failed")
        .unwrap()
        .is_dir());
}

#[tokio::test]
async fn pinned_check_closes_claim_with_exact_evidence_and_rejects_stale_results() {
    let fx = fixture("run-verified").await;
    assert_eq!(
        fx.cli(&["agent", "claim", "src/**", "--for", "ci", "--timeout", "0"])
            .status
            .code(),
        Some(3)
    );
    let before = fx.head();
    let pass: feanorfs_common::CoordinatePass = fx.json(&["--json", "agent", "coordinate"]);
    assert_eq!(pass.accepted.len(), 1);
    let result: Value = fx.json(&[
        "--json",
        "agent",
        "run",
        "ci",
        "--verify",
        "--",
        env!("CARGO_BIN_EXE_feanorfs"),
        "--version",
    ]);
    assert_eq!(result["outcome"], "verified", "{result:?}");
    assert_eq!(result["completed_claims"], 1);
    let work: Value = fx.json(&["--json", "agent", "work", "status"]);
    let proposal = &work["tasks"][0]["proposals"][0];
    assert_eq!(proposal["inspected_snapshot"], result["inspected_snapshot"]);
    assert_eq!(result["inspected_snapshot"], result["settled_snapshot"]);
    assert_eq!(proposal["verification"]["status"], "passed");
    std::fs::write(fx.workspace.join("changed"), b"new").unwrap();
    assert!(fx.cli(&["sync", "--no-watch"]).status.success());
    assert_eq!(
        fx.cli(&[
            "agent",
            "claim",
            "changed",
            "--for",
            "new",
            "--timeout",
            "0"
        ])
        .status
        .code(),
        Some(3)
    );
    let _: Value = fx.json(&["--json", "agent", "coordinate"]);
    assert!(!fx
        .cli(&[
            "agent",
            "done",
            "--for",
            "new",
            "--verification",
            "passed",
            "--inspected",
            &before
        ])
        .status
        .success());
    let response = fx.mcp(&[call("work", json!({"op":"done","agent":"new","verification_status":"passed","inspected_snapshot":before}))]);
    assert!(
        response[0]["error"].is_object() || response[0]["result"]["isError"] == true,
        "{response:?}"
    );
    assert_eq!(
        fx.cli(&[
            "agent",
            "claim",
            "changed",
            "--for",
            "other",
            "--timeout",
            "0"
        ])
        .status
        .code(),
        Some(3)
    );
    let pass: feanorfs_common::CoordinatePass = fx.json(&["--json", "agent", "coordinate"]);
    assert_eq!(pass.waiting.len(), 1);
}

#[tokio::test]
async fn local_watcher_coordinates_only_after_explicit_consent() {
    let fx = fixture("watch-consent").await;
    assert!(!feanorfs_agent_core::claim::auto_coordinate_enabled(&fx.workspace).unwrap());
    std::fs::write(fx.workspace.join("auto-coordinate"), b"human").unwrap();
    assert!(!feanorfs_agent_core::claim::auto_coordinate_enabled(&fx.workspace).unwrap());
    let setting: Value = fx.json(&["--json", "agent", "coordinate", "--enable"]);
    assert_eq!(setting["auto_coordinate"], true);
    assert_eq!(
        fx.cli(&["agent", "claim", "a", "--for", "worker", "--timeout", "0"])
            .status
            .code(),
        Some(3)
    );
    let mut watch = Command::new(env!("CARGO_BIN_EXE_feanorfs"))
        .arg("sync")
        .current_dir(&fx.workspace)
        .env("FEANORFS_HOME", &fx.state_root)
        .stdout(Stdio::null())
        .stderr(Stdio::null())
        .spawn()
        .unwrap();
    let claimed = fx.cli(&["agent", "claim", "a", "--for", "worker", "--timeout", "10"]);
    let _ = watch.kill();
    let _ = watch.wait();
    assert!(
        claimed.status.success(),
        "{}",
        String::from_utf8_lossy(&claimed.stderr)
    );
    let setting: Value = fx.json(&["--json", "agent", "coordinate", "--disable"]);
    assert_eq!(setting["auto_coordinate"], false);
    assert!(!feanorfs_agent_core::claim::auto_coordinate_enabled(&fx.workspace).unwrap());
}
