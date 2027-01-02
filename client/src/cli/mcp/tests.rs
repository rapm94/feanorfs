use super::dispatch::{compact_sync_status, mcp_tool_result, route_compact};
use super::schemas::{
    compact_tool_list, AgentInboxParams, AgentSendParams, IntegratorResumeParams, PeerCatParams,
    PeerDiffParams, PeerFindParams, PeerGrepParams, PeerLsParams, ROUTES,
};
use super::{dispatch, parse_params, response_error_code, EmptyParams, ToolsCallParams};
use feanorfs_client::{agent_identity, MirrorState, StatusResult};
use feanorfs_common::FileState;
use serde_json::json;
use std::collections::HashMap;
use std::path::Path;

#[test]
fn sync_status_is_compact_but_keeps_actionable_paths() {
    let local_files = HashMap::from([(
        "src/main.rs".to_string(),
        FileState {
            path: "src/main.rs".to_string(),
            hash: "a".repeat(64),
            size: 42,
            mtime: 7,
            deleted: false,
            mode: 0,
        },
    )]);
    let status = StatusResult {
        agent_activity: Default::default(),
        reported_at_ms: Some(42),
        continuous: Some(feanorfs_common::ContinuousHealth {
            agents_live: 2,
            agents_attention: 1,
            agents_offline: 0,
        }),
        resolution: None,
        mirror_state: MirrorState::OutOfSync,
        upload_required: vec!["src/main.rs".to_string()],
        download_required: vec![FileState {
            path: "README.md".to_string(),
            hash: "b".repeat(64),
            size: 12,
            mtime: 8,
            deleted: false,
            mode: 0,
        }],
        delete_local: Vec::new(),
        local_files,
        pending_conflicts: Vec::new(),
        offline_backlog: 0,
        server_rollback_warning: None,
        skipped_symlinks: vec!["linked-cache".to_string()],
        git_baseline_mismatch: None,
    };

    let value = compact_sync_status(status);
    assert_eq!(value["mirror_state"], "out_of_sync");
    assert_eq!(value["reported_at_ms"], 42);
    assert_eq!(value["continuous"]["agents_attention"], 1);
    assert_eq!(value["next_actions"], json!(["feanorfs agent status"]));
    assert!(value["resolution"].is_null());
    assert!(feanorfs_common::tray_contract::activity_commands(None, None).is_empty());
    assert_eq!(value["local_file_count"], 1);
    assert_eq!(value["upload_required"], json!(["src/main.rs"]));
    assert_eq!(value["download_required"], json!(["README.md"]));
    assert_eq!(value["skipped_symlink_count"], 1);
    assert!(value.get("local_files").is_none());
}

#[tokio::test]
async fn tools_list_always_exposes_the_seventeen_compact_tools() {
    let list = compact_tool_list();
    let names: Vec<&str> = list["tools"]
        .as_array()
        .unwrap()
        .iter()
        .map(|tool| tool["name"].as_str().unwrap())
        .collect();
    assert_eq!(
        names,
        vec![
            "status",
            "send",
            "inbox",
            "agent",
            "work",
            "conflicts",
            "resolve",
            "integrator",
            "history",
            "peer_status",
            "peer_ls",
            "peer_find",
            "peer_grep",
            "peer_cat",
            "peer_diff",
            "flow",
            "disk"
        ]
    );
    assert_eq!(list["tools"].as_array().unwrap().len(), 17);

    // `tools/list` converges exclusively on the compact surface.
    let dispatched = dispatch(Path::new("."), "tools/list", &json!({}), false)
        .await
        .unwrap();
    assert_eq!(dispatched, list);

    // Every compact route maps to its typed legacy handler, and the
    // `op` enum advertised by each tool matches the route table.
    for (tool, op, handler) in ROUTES {
        let (routed, _) = route_compact(tool, &json!({ "op": op })).unwrap();
        assert_eq!(&routed, handler, "{tool}:{op}");
    }
    for entry in list["tools"].as_array().unwrap() {
        let name = entry["name"].as_str().unwrap();
        let Some(op) = entry["inputSchema"]["properties"]
            .as_object()
            .and_then(|properties| properties.get("op"))
        else {
            continue;
        };
        let advertised: Vec<&str> = op["enum"]
            .as_array()
            .unwrap()
            .iter()
            .map(|value| value.as_str().unwrap())
            .collect();
        let expected: Vec<&str> = ROUTES
            .iter()
            .filter(|(tool, _, _)| *tool == name)
            .map(|(_, op, _)| *op)
            .collect();
        assert_eq!(advertised, expected, "{name} op enum");
    }
}

#[test]
fn compact_routing_strips_op_and_rejects_unknown_ops() {
    let (handler, args) =
        route_compact("resolve", &json!({ "op": "apply", "job_id": "abc" })).unwrap();
    assert_eq!(handler, "resolution_apply");
    assert_eq!(args, json!({ "job_id": "abc" }));
    let (handler, _) = route_compact("send", &json!({ "to": "*" })).unwrap();
    assert_eq!(handler, "agent_send");
    let (handler, _) = route_compact("agent_land", &json!({ "name": "a" })).unwrap();
    assert_eq!(handler, "agent_land");
    let missing = route_compact("work", &json!({})).unwrap_err();
    assert_eq!(response_error_code(&missing), -32602);
    assert!(missing.to_string().contains("propose"));
    let unknown = route_compact("history", &json!({ "op": "rewrite" })).unwrap_err();
    assert!(unknown.to_string().contains("unknown op `rewrite`"));
}

#[test]
fn flat_decision_form_parses_through_both_tool_names() {
    let id = "a".repeat(64);
    for (tool, extra) in [
        ("work", json!({ "op": "decide" })),
        ("work_decide", json!({})),
    ] {
        let mut call = json!({ "proposal_message_id": id, "kind": "narrow", "paths": ["src/a.rs"], "reason": "smaller" });
        call.as_object_mut()
            .unwrap()
            .extend(extra.as_object().unwrap().clone());
        let (handler, args) = route_compact(tool, &call).unwrap();
        let input: feanorfs_common::WorkDecideInput = parse_params(&handler, &args).unwrap();
        assert_eq!(input.kind.type_name(), "narrow");
    }
    let nested = json!({ "proposal_message_id": id, "kind": { "kind": "accept" } });
    let (handler, args) = route_compact("work_decide", &nested).unwrap();
    assert!(parse_params::<feanorfs_common::WorkDecideInput>(&handler, &args).is_ok());
}

#[test]
fn tool_list_declares_bounded_agent_message_schemas() {
    let list = compact_tool_list();
    let tools = list["tools"].as_array().unwrap();
    let send = tools
        .iter()
        .find(|tool| tool["name"] == "send")
        .expect("send tool must be declared");
    let send_schema = &send["inputSchema"];
    assert_eq!(send_schema["additionalProperties"], false);
    assert_eq!(
        send_schema["properties"]["kind"]["enum"],
        json!(["request", "status", "result", "blocked"])
    );
    assert_eq!(send_schema["required"], json!(["to", "kind", "body"]));
    assert_eq!(send_schema["properties"]["body"]["maxLength"], 8192);

    let inbox = tools
        .iter()
        .find(|tool| tool["name"] == "inbox")
        .expect("inbox tool must be declared");
    let inbox_schema = &inbox["inputSchema"];
    assert_eq!(inbox_schema["additionalProperties"], false);
    assert_eq!(inbox_schema["properties"]["limit"]["maximum"], 1000);
    assert!(inbox_schema["properties"]["for"].is_object());
    assert!(inbox_schema["properties"]["after"].is_object());
    assert!(
        inbox_schema.get("required").is_none(),
        "inbox has no required parameters"
    );

    // The legacy names stay callable even though they are not listed.
    let (handler, _) = route_compact("agent_send", &json!({ "to": "*" })).unwrap();
    assert_eq!(handler, "agent_send");
}

#[test]
fn explicit_agent_identity_uses_human_for_blank_values() {
    assert_eq!(agent_identity(Some("mac-test")), "mac-test");
    assert_eq!(agent_identity(Some("")), "human");
}

#[test]
fn resolution_tools_are_bounded_and_submit_never_applies() {
    use super::schemas::{
        ResolutionAnswerParams, ResolutionApplyParams, ResolutionJobIdParams,
        ResolutionPrepareParams, ResolutionProtocolStatusParams, ResolutionPutParams,
        ResolutionRevokeParams, ResolutionStatusParams,
    };
    let list = compact_tool_list();
    let tools = list["tools"].as_array().unwrap();

    let resolve = tools
        .iter()
        .find(|tool| tool["name"] == "resolve")
        .expect("resolve tool must be declared");
    let resolve_schema = &resolve["inputSchema"];
    assert_eq!(resolve_schema["additionalProperties"], false);
    assert_eq!(
        resolve_schema["properties"]["prevention"]["properties"]["type"]["enum"],
        json!(["exhausted", "violated"])
    );
    assert_eq!(resolve_schema["required"], json!(["op"]));
    let ops: Vec<&str> = resolve_schema["properties"]["op"]["enum"]
        .as_array()
        .unwrap()
        .iter()
        .map(|value| value.as_str().unwrap())
        .collect();
    for op in [
        "prepare",
        "materialize",
        "put",
        "submit",
        "apply",
        "answer",
        "publish_answer",
        "protocol_status",
        "status",
        "defer",
        "assign",
        "reply",
        "revoke",
    ] {
        assert!(ops.contains(&op), "resolve op {op} must be declared");
    }
    let description = resolve["description"].as_str().unwrap();
    assert!(
        description.contains("Submit never applies"),
        "resolve description must state that submission never applies"
    );
    assert!(
        description.contains("materialize{job_id}"),
        "resolve description must keep the usual order"
    );
    assert_eq!(
        resolve_schema["properties"]["option"]["enum"],
        json!(["defer", "keep_unresolved", "submit_candidate"])
    );

    // Strict params reject unknown fields and require the typed
    // prevention payload.
    let bad = match parse_params::<ResolutionPrepareParams>(
        "resolution_prepare",
        &json!({ "path": "src/main.rs", "prevention": { "type": "exhausted" } }),
    ) {
        Ok(_) => panic!("missing prevention detail was accepted"),
        Err(error) => error,
    };
    assert_eq!(response_error_code(&bad), -32602);

    let unknown = match parse_params::<ResolutionStatusParams>(
        "resolution_status",
        &json!({ "job_id": "abc", "unexpected": true }),
    ) {
        Ok(_) => panic!("unknown field was accepted"),
        Err(error) => error,
    };
    assert_eq!(response_error_code(&unknown), -32602);

    let defaults: ResolutionStatusParams = parse_params("resolution_status", &json!({})).unwrap();
    assert!(defaults.job_id.is_none());

    assert!(
        parse_params::<ResolutionApplyParams>("resolution_apply", &json!({ "job_id": 7 }),)
            .is_err()
    );

    // The new strict params reject unknown fields, missing required
    // fields, and wrong types.
    assert!(parse_params::<ResolutionJobIdParams>(
        "resolution_materialize",
        &json!({ "job_id": "abc", "unexpected": true }),
    )
    .is_err());
    assert!(parse_params::<ResolutionPutParams>("resolution_put", &json!({})).is_err());
    let missing_candidate = parse_params::<ResolutionAnswerParams>(
        "resolution_answer",
        &json!({ "job_id": "abc", "option": "submit_candidate" }),
    )
    .unwrap();
    assert!(missing_candidate.candidate_base64.is_none());
    assert!(parse_params::<ResolutionAnswerParams>(
        "resolution_answer",
        &json!({ "job_id": "abc", "option": "sideways" }),
    )
    .is_err());
    let defaults: ResolutionProtocolStatusParams =
        parse_params("resolution_protocol_status", &json!({})).unwrap();
    assert!(!defaults.rebuild);
    let revoke: ResolutionRevokeParams =
        parse_params("resolution_revoke", &json!({ "job_id": "abc" })).unwrap();
    assert!(!revoke.superseded);
}

#[test]
fn strict_params_reject_unknown_and_wrong_optional_fields() {
    let unknown = match parse_params::<AgentSendParams>(
        "agent_send",
        &json!({
            "to": "worker",
            "kind": "request",
            "body": "work",
            "unexpected": true
        }),
    ) {
        Ok(_) => panic!("unknown field was accepted"),
        Err(error) => error,
    };
    assert_eq!(response_error_code(&unknown), -32602);
    assert!(unknown.to_string().contains("unknown field `unexpected`"));

    let wrong_type =
        match parse_params::<AgentInboxParams>("agent_inbox", &json!({ "limit": "50" })) {
            Ok(_) => panic!("wrong optional-field type was accepted"),
            Err(error) => error,
        };
    assert_eq!(response_error_code(&wrong_type), -32602);
    assert!(wrong_type.to_string().contains("invalid type"));
}

#[test]
fn tools_call_accepts_protocol_meta_but_rejects_other_unknown_fields() {
    let params: ToolsCallParams = parse_params(
        "tools/call",
        &json!({
            "name": "agent_inbox",
            "arguments": { "for": "mac-opencode" },
            "_meta": { "progressToken": "request-1" }
        }),
    )
    .unwrap();
    assert_eq!(params.name, "agent_inbox");
    assert_eq!(params.arguments["for"], "mac-opencode");
    assert_eq!(params._meta.as_ref().unwrap()["progressToken"], "request-1");

    let error = match parse_params::<ToolsCallParams>(
        "tools/call",
        &json!({
            "name": "agent_inbox",
            "arguments": {},
            "unexpected": true
        }),
    ) {
        Ok(_) => panic!("unknown envelope field was accepted"),
        Err(error) => error,
    };
    assert_eq!(response_error_code(&error), -32602);
    assert!(error.to_string().contains("unknown field `unexpected`"));
}

#[test]
fn tools_call_result_uses_mcp_content_envelope() {
    let result = mcp_tool_result(json!({ "cursor_reset": false, "messages": [] })).unwrap();
    assert_eq!(result["content"][0]["type"], "text");
    assert_eq!(
        result["content"][0]["text"],
        r#"{"cursor_reset":false,"messages":[]}"#
    );
    assert_eq!(
        result["structuredContent"],
        json!({ "cursor_reset": false, "messages": [] })
    );
}

#[test]
fn absent_optional_params_keep_documented_defaults() {
    let inbox: AgentInboxParams = parse_params("agent_inbox", &json!({})).unwrap();
    assert!(inbox.recipient.is_none());
    assert!(inbox.after.is_none());
    assert!(inbox.limit.is_none());

    let proposal: feanorfs_common::WorkProposeInput = parse_params(
        "work_propose",
        &json!({
            "task_id": "minimal-proposal",
            "sequence": 1,
            "paths": ["src/main.rs"]
        }),
    )
    .unwrap();
    assert!(proposal.concerns.is_empty());
    assert!(proposal.dependencies.is_empty());
    assert!(proposal.capabilities.is_empty());

    let resume: IntegratorResumeParams = parse_params("integrator_resume", &json!({})).unwrap();
    assert!(resume.ack_timeout_ms.is_none());
    assert!(!resume.fallback_on_blocked);
}

#[test]
fn peer_flow_and_disk_tools_are_declared_with_strict_params() {
    let list = compact_tool_list();
    let tools = list["tools"].as_array().unwrap();
    for (name, required) in [
        ("peer_status", &[][..]),
        ("peer_ls", &["alias"][..]),
        ("peer_find", &["alias", "glob"][..]),
        ("peer_grep", &["alias", "pattern"][..]),
        ("peer_cat", &["alias", "path"][..]),
        ("peer_diff", &["alias"][..]),
        ("flow", &[][..]),
        ("disk", &[][..]),
    ] {
        let entry = tools
            .iter()
            .find(|tool| tool["name"] == name)
            .unwrap_or_else(|| panic!("{name} tool must be declared"));
        assert_eq!(entry["inputSchema"]["additionalProperties"], false);
        if required.is_empty() {
            assert!(
                entry["inputSchema"].get("required").is_none(),
                "{name} has no required parameters"
            );
        } else {
            assert_eq!(entry["inputSchema"]["required"], json!(required));
        }
    }

    let ls: PeerLsParams = parse_params("peer_ls", &json!({ "alias": "orders" })).unwrap();
    assert!(ls.prefix.is_none() && ls.at.is_none());
    assert!(parse_params::<PeerLsParams>(
        "peer_ls",
        &json!({ "alias": "orders", "unexpected": true })
    )
    .is_err());

    let find: PeerFindParams =
        parse_params("peer_find", &json!({ "alias": "orders", "glob": "*.rs" })).unwrap();
    assert!(find.limit.is_none() && find.at.is_none());
    let grep: PeerGrepParams = parse_params(
        "peer_grep",
        &json!({ "alias": "orders", "pattern": "TODO" }),
    )
    .unwrap();
    assert!(grep.path.is_none() && grep.limit.is_none());

    let cat: PeerCatParams = parse_params(
        "peer_cat",
        &json!({ "alias": "orders", "path": "src/main.rs" }),
    )
    .unwrap();
    assert!(!cat.allow_secrets);

    let diff: PeerDiffParams =
        parse_params("peer_diff", &json!({ "alias": "orders", "wip": true })).unwrap();
    assert!(diff.wip && diff.path.is_none() && diff.since.is_none());

    let send: AgentSendParams = parse_params(
        "agent_send",
        &json!({
            "to": "worker",
            "kind": "request",
            "body": "work",
            "about_workspace": "fsw1-peer"
        }),
    )
    .unwrap();
    assert_eq!(send.about_workspace.as_deref(), Some("fsw1-peer"));

    let _: EmptyParams = parse_params("peer_status", &json!({})).unwrap();
}

/// The default `feanorfs mcp` surface stays exactly the 17 compact tools and
/// the code-mode meta-tools cannot be reached without the flag.
#[tokio::test]
async fn code_mode_tools_stay_hidden_and_unreachable_without_the_flag() {
    let list = dispatch(Path::new("."), "tools/list", &json!({}), false)
        .await
        .unwrap();
    let tools = list["tools"].as_array().unwrap();
    assert_eq!(tools.len(), 17);
    for name in ["run_script", "describe_tools"] {
        assert!(
            tools.iter().all(|tool| tool["name"] != name),
            "`{name}` must not be listed by the default server"
        );
        let error = dispatch(
            Path::new("."),
            "tools/call",
            &json!({ "name": name, "arguments": {} }),
            false,
        )
        .await
        .expect_err("code-mode tools must be unknown without --code-mode");
        assert_eq!(response_error_code(&error), -32602, "{name}");
        assert!(error.to_string().contains("unknown tool"), "{name}");
    }
}

#[cfg(feature = "code-mode")]
mod code_mode_tests {
    use crate::cli::mcp::code_mode::{run_script, MAX_CODE_MODE_TOOL_CALLS, MAX_SCRIPT_BYTES};
    use crate::cli::mcp::schemas::compact_tool_list;
    use crate::cli::mcp::{dispatch, response_error_code};
    use serde_json::json;
    use std::path::{Path, PathBuf};

    #[tokio::test]
    async fn code_mode_lists_only_the_meta_tools_and_describes_the_compact_surface() {
        let list = dispatch(Path::new("."), "tools/list", &json!({}), true)
            .await
            .unwrap();
        let names: Vec<&str> = list["tools"]
            .as_array()
            .unwrap()
            .iter()
            .map(|tool| tool["name"].as_str().unwrap())
            .collect();
        assert_eq!(names, vec!["run_script", "describe_tools"]);
        assert_eq!(
            list["tools"][0]["inputSchema"]["required"],
            json!(["script"])
        );
        assert_eq!(
            list["tools"][0]["inputSchema"]["properties"]["script"]["maxLength"],
            32768
        );

        let described = dispatch(
            Path::new("."),
            "tools/call",
            &json!({ "name": "describe_tools", "arguments": {} }),
            true,
        )
        .await
        .unwrap();
        assert_eq!(described["structuredContent"], compact_tool_list());
        assert_eq!(described["isError"], serde_json::Value::Null);

        // `run_script` keeps its strict `deny_unknown_fields` contract.
        let error = dispatch(
            Path::new("."),
            "tools/call",
            &json!({ "name": "run_script", "arguments": { "script": "return 1", "extra": true } }),
            true,
        )
        .await
        .unwrap_err();
        assert_eq!(response_error_code(&error), -32602);
        assert!(error.to_string().contains("unknown field `extra`"));
    }

    /// Saves a minimal local-hub workspace so `call(...)` can execute real
    /// compact tools through the ordinary dispatch path.
    async fn configured_workspace() -> (tempfile::TempDir, PathBuf) {
        let root = tempfile::tempdir().unwrap();
        let workspace = root.path().join("workspace");
        std::fs::create_dir_all(&workspace).unwrap();
        let config = feanorfs_client::Config {
            server_url: feanorfs_client::LOCAL_HUB_URL.into(),
            workspace_id: "code-mode-test".into(),
            encryption_password: Some(feanorfs_common::generate_password().unwrap()),
            server_password: None,
            tls_ca_pem: None,
            format_version: 3,
            hub_local: true,
            relay: None,
            mesh: None,
        };
        feanorfs_client::save_config(&workspace, &config).unwrap();
        (root, workspace)
    }

    #[tokio::test]
    async fn run_script_executes_multi_call_javascript_over_real_tools() {
        let (_root, workspace) = configured_workspace().await;
        let script = r#"
const disk = await call("disk", {});
const flow = await call("flow", {});
return {
  disk_total: disk.total_bytes,
  disk_keys: Object.keys(disk).length,
  nodes: flow.nodes.length,
  combined: disk.total_bytes >= 0 && flow.nodes.length === 0,
};
"#;
        let output = run_script(&workspace, &json!({ "script": script }))
            .await
            .unwrap();
        assert_eq!(output["ok"], true, "{output}");
        assert_eq!(output["tool_calls"], 2);
        let result = &output["result"];
        assert_eq!(result["combined"], true, "{output}");
        assert_eq!(result["disk_keys"], 5, "{output}");
        assert_eq!(result["nodes"], 0, "{output}");
        assert!(result["disk_total"].is_u64());
    }

    #[tokio::test]
    async fn run_script_refuses_recursive_run_script_calls() {
        let script = r#"
try {
  await call("run_script", { script: "return 1" });
  return "allowed";
} catch (error) {
  return "blocked: " + error.message;
}
"#;
        let output = run_script(Path::new("."), &json!({ "script": script }))
            .await
            .unwrap();
        assert_eq!(output["ok"], true, "{output}");
        let text = output["result"].as_str().unwrap();
        assert!(text.starts_with("blocked:"), "{output}");
        assert!(text.contains("run_script"), "{output}");
        // The recursion guard fires before the call budget is spent.
        assert_eq!(output["tool_calls"], 0);

        let uncaught = run_script(
            Path::new("."),
            &json!({ "script": "return await call(\"run_script\", {});" }),
        )
        .await
        .unwrap();
        assert_eq!(uncaught["ok"], false, "{uncaught}");
        assert!(uncaught["error"]
            .as_str()
            .unwrap()
            .contains("run_script cannot be called"));
    }

    #[tokio::test]
    async fn run_script_enforces_the_tool_call_budget() {
        let script = r#"
let calls = 0;
let message = "";
try {
  while (true) {
    await call("describe_tools", {});
    calls += 1;
  }
} catch (error) {
  message = error.message;
}
return { calls, message };
"#;
        let output = run_script(Path::new("."), &json!({ "script": script }))
            .await
            .unwrap();
        assert_eq!(output["ok"], true, "{output}");
        assert_eq!(output["tool_calls"], MAX_CODE_MODE_TOOL_CALLS as u64);
        assert_eq!(output["result"]["calls"], MAX_CODE_MODE_TOOL_CALLS as u64);
        assert!(output["result"]["message"]
            .as_str()
            .unwrap()
            .contains("tool call limit"));
    }

    #[tokio::test]
    async fn run_script_rejects_oversized_source_before_execution() {
        let mut script = String::from("return 1;");
        script.push_str(&" ".repeat(MAX_SCRIPT_BYTES));
        let error = run_script(Path::new("."), &json!({ "script": script }))
            .await
            .unwrap_err();
        assert_eq!(response_error_code(&error), -32602);
        assert!(error.to_string().contains("limit"));
        assert!(error.to_string().contains(&MAX_SCRIPT_BYTES.to_string()));

        // Exactly at the bound is accepted.
        let mut at_bound = String::from("return 1;");
        at_bound.push_str(&" ".repeat(MAX_SCRIPT_BYTES - at_bound.len()));
        let output = run_script(Path::new("."), &json!({ "script": at_bound }))
            .await
            .unwrap();
        assert_eq!(output["ok"], true, "{output}");
    }

    #[tokio::test]
    async fn run_script_reports_errors_and_exposes_no_runtime_globals() {
        let syntax = run_script(Path::new("."), &json!({ "script": "function (" }))
            .await
            .unwrap();
        assert_eq!(syntax["ok"], false, "{syntax}");
        assert!(syntax["error"].is_string());
        assert!(syntax["diagnostic"]["kind"].is_string());

        let runtime_error = run_script(Path::new("."), &json!({ "script": "return missingName;" }))
            .await
            .unwrap();
        assert_eq!(runtime_error["ok"], false, "{runtime_error}");
        assert!(runtime_error["diagnostic"]["line"].is_number());
        assert!(runtime_error["diagnostic"]["column"].is_number());

        let script = r#"
return {
  require: typeof require,
  fetch: typeof fetch,
  process: typeof process,
  fs: typeof fs,
  fsPromises: typeof fsPromises,
  childProcess: typeof child_process,
  net: typeof net,
  http: typeof http,
  call: typeof call,
};
"#;
        let globals = run_script(Path::new("."), &json!({ "script": script }))
            .await
            .unwrap();
        assert_eq!(globals["ok"], true, "{globals}");
        let result = globals["result"].as_object().unwrap();
        for name in [
            "require",
            "fetch",
            "process",
            "fs",
            "fsPromises",
            "childProcess",
            "net",
            "http",
        ] {
            assert_eq!(result[name], "undefined", "{name} must not exist");
        }
        assert_eq!(result["call"], "function");
        assert_eq!(globals["tool_calls"], 0);
    }
}

#[tokio::test]
async fn mcp_connect_rejects_code_mode_override() {
    let error = super::run_mcp_with_options(
        Path::new("."),
        super::McpOptions {
            code_mode: true,
            socket: None,
            connect: Some(std::path::PathBuf::from("/tmp/feanorfs-mcp.sock")),
        },
    )
    .await
    .unwrap_err();
    assert!(
        error
            .to_string()
            .contains("configured on the `--socket` server"),
        "{error}"
    );
}

#[cfg(unix)]
async fn socket_round_trip(socket_path: &Path, request: serde_json::Value) -> serde_json::Value {
    use tokio::io::{AsyncBufReadExt as _, AsyncWriteExt as _, BufReader};
    let stream = tokio::net::UnixStream::connect(socket_path).await.unwrap();
    let (read_half, mut write_half) = stream.into_split();
    write_half
        .write_all(format!("{request}\n").as_bytes())
        .await
        .unwrap();
    write_half.flush().await.unwrap();
    let mut reader = BufReader::new(read_half);
    let mut line = String::new();
    reader.read_line(&mut line).await.unwrap();
    serde_json::from_str(&line).unwrap()
}

#[cfg(unix)]
async fn spawn_socket_server(
    socket_path: &Path,
    code_mode: bool,
) -> (
    tokio::sync::oneshot::Sender<()>,
    tokio::task::JoinHandle<anyhow::Result<()>>,
) {
    let listener = super::socket::bind_socket_listener(socket_path).unwrap();
    let (shutdown_tx, shutdown_rx) = tokio::sync::oneshot::channel();
    let server = tokio::spawn(super::socket::serve_listener(
        listener,
        socket_path.parent().unwrap().to_path_buf(),
        code_mode,
        async move {
            let _ = shutdown_rx.await;
        },
    ));
    (shutdown_tx, server)
}

#[cfg(unix)]
#[tokio::test]
async fn mcp_socket_serves_compact_and_code_mode_requests() {
    use std::os::unix::fs::PermissionsExt as _;

    let dir = tempfile::tempdir().unwrap();
    let compact_path = dir.path().join("mcp.sock");
    let listener = super::socket::bind_socket_listener(&compact_path).unwrap();
    let mode = std::fs::metadata(&compact_path)
        .unwrap()
        .permissions()
        .mode()
        & 0o777;
    assert_eq!(mode, 0o600, "socket must be private to its owner");

    let (shutdown_tx, shutdown_rx) = tokio::sync::oneshot::channel();
    let server = tokio::spawn(super::socket::serve_listener(
        listener,
        dir.path().to_path_buf(),
        false,
        async move {
            let _ = shutdown_rx.await;
        },
    ));
    let initialize = socket_round_trip(
        &compact_path,
        json!({ "jsonrpc": "2.0", "id": 1, "method": "initialize", "params": {} }),
    )
    .await;
    assert_eq!(initialize["result"]["serverInfo"]["name"], "feanorfs");
    let list = socket_round_trip(
        &compact_path,
        json!({ "jsonrpc": "2.0", "id": 2, "method": "tools/list", "params": {} }),
    )
    .await;
    assert_eq!(list["result"]["tools"].as_array().unwrap().len(), 17);
    shutdown_tx.send(()).unwrap();
    server.await.unwrap().unwrap();
    assert!(
        !compact_path.exists(),
        "socket file must be removed on shutdown"
    );

    let code_path = dir.path().join("code.sock");
    let (shutdown_tx, server) = spawn_socket_server(&code_path, true).await;
    let list = socket_round_trip(
        &code_path,
        json!({ "jsonrpc": "2.0", "id": 3, "method": "tools/list", "params": {} }),
    )
    .await;
    let names: Vec<&str> = list["result"]["tools"]
        .as_array()
        .unwrap()
        .iter()
        .map(|tool| tool["name"].as_str().unwrap())
        .collect();
    assert_eq!(names, vec!["run_script", "describe_tools"]);
    shutdown_tx.send(()).unwrap();
    server.await.unwrap().unwrap();
}

#[cfg(unix)]
#[tokio::test]
async fn mcp_socket_refuses_non_socket_path() {
    let dir = tempfile::tempdir().unwrap();
    let file_path = dir.path().join("mcp.sock");
    std::fs::write(&file_path, b"keep me").unwrap();
    let error = tokio::time::timeout(
        std::time::Duration::from_secs(5),
        super::socket::serve_mcp_socket(dir.path(), &file_path, false),
    )
    .await
    .expect("a non-socket path must fail before accepting connections")
    .unwrap_err();
    assert!(
        error
            .to_string()
            .contains("refusing to replace non-socket path"),
        "{error}"
    );
    assert_eq!(std::fs::read(&file_path).unwrap(), b"keep me");

    let target = dir.path().join("target.txt");
    std::fs::write(&target, b"target").unwrap();
    let link = dir.path().join("link.sock");
    std::os::unix::fs::symlink(&target, &link).unwrap();
    let error = tokio::time::timeout(
        std::time::Duration::from_secs(5),
        super::socket::serve_mcp_socket(dir.path(), &link, false),
    )
    .await
    .expect("a symlink must fail before accepting connections")
    .unwrap_err();
    assert!(
        error
            .to_string()
            .contains("refusing to replace non-socket path"),
        "{error}"
    );
    assert!(link.is_symlink());
    assert_eq!(std::fs::read(&target).unwrap(), b"target");
}

#[cfg(unix)]
#[tokio::test]
async fn mcp_socket_rejects_oversized_line_bounded() {
    use tokio::io::{AsyncBufReadExt as _, AsyncWriteExt as _, BufReader};

    let dir = tempfile::tempdir().unwrap();
    let socket_path = dir.path().join("mcp.sock");
    let (shutdown_tx, server) = spawn_socket_server(&socket_path, false).await;

    for with_newline in [false, true] {
        let stream = tokio::net::UnixStream::connect(&socket_path).await.unwrap();
        let (read_half, mut write_half) = stream.into_split();
        let mut payload = vec![b'x'; super::MAX_MCP_LINE_BYTES + 1024];
        if with_newline {
            payload.push(b'\n');
        }
        // The server may close the connection while we are still writing.
        let _ = write_half.write_all(&payload).await;
        let _ = write_half.flush().await;
        let mut reader = BufReader::new(read_half);
        let mut line = String::new();
        tokio::time::timeout(
            std::time::Duration::from_secs(10),
            reader.read_line(&mut line),
        )
        .await
        .expect("oversized frames must be rejected promptly")
        .unwrap();
        let response: serde_json::Value = serde_json::from_str(&line).unwrap();
        assert_eq!(response["error"]["code"], -32000);
        assert!(response["error"]["message"]
            .as_str()
            .unwrap()
            .contains("exceeds"));
        assert!(
            line.len() < 4096,
            "rejection must stay bounded, got {} bytes",
            line.len()
        );
    }

    // The listener survives an oversized frame and keeps serving.
    let ok = socket_round_trip(
        &socket_path,
        json!({ "jsonrpc": "2.0", "id": 9, "method": "initialize", "params": {} }),
    )
    .await;
    assert_eq!(ok["result"]["serverInfo"]["name"], "feanorfs");

    shutdown_tx.send(()).unwrap();
    server.await.unwrap().unwrap();
}

#[cfg(unix)]
#[tokio::test]
async fn mcp_connect_bridge_forwards_jsonrpc_and_exits_cleanly_on_eof() {
    use tokio::io::{AsyncBufReadExt as _, AsyncWriteExt as _, BufReader};

    let dir = tempfile::tempdir().unwrap();
    let socket_path = dir.path().join("mcp.sock");
    let (shutdown_tx, server) = spawn_socket_server(&socket_path, false).await;

    let (mut client_input, bridge_input) = tokio::io::duplex(64 * 1024);
    let (bridge_output, client_output) = tokio::io::duplex(64 * 1024);
    let stream = tokio::net::UnixStream::connect(&socket_path).await.unwrap();
    let bridge = tokio::spawn(super::socket::bridge_streams(
        bridge_input,
        bridge_output,
        stream,
    ));
    let mut responses = BufReader::new(client_output);
    for (id, method) in [(1, "initialize"), (2, "tools/list")] {
        let request = json!({ "jsonrpc": "2.0", "id": id, "method": method, "params": {} });
        client_input
            .write_all(format!("{request}\n").as_bytes())
            .await
            .unwrap();
        client_input.flush().await.unwrap();
        let mut line = String::new();
        tokio::time::timeout(
            std::time::Duration::from_secs(5),
            responses.read_line(&mut line),
        )
        .await
        .unwrap()
        .unwrap();
        let response: serde_json::Value = serde_json::from_str(&line).unwrap();
        assert_eq!(response["id"], id);
        if id == 1 {
            assert_eq!(response["result"]["serverInfo"]["name"], "feanorfs");
        } else {
            assert_eq!(response["result"]["tools"].as_array().unwrap().len(), 17);
        }
    }

    // Closing stdin must half-close the socket so the server flushes and the
    // bridge exits instead of hanging on the response side.
    drop(client_input);
    tokio::time::timeout(std::time::Duration::from_secs(5), bridge)
        .await
        .expect("bridge must exit after stdin EOF")
        .unwrap()
        .unwrap();

    shutdown_tx.send(()).unwrap();
    server.await.unwrap().unwrap();
}
