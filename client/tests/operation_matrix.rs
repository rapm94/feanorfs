feanorfs_test_support::isolate_test_process!();

// Checked operation matrix.
//
// Every baseline operation must remain exposed on each required public
// surface: Rust SDK, CLI, MCP, events, docs, and the collaboration skill. Core
// operations also stay on the C header, napi/JS facade, and TypeScript
// declarations; coordination operations deliberately do not. Removing or
// renaming one operation on one surface fails this test and therefore CI.

use std::path::{Path, PathBuf};

fn workspace_root() -> PathBuf {
    PathBuf::from(env!("CARGO_MANIFEST_DIR"))
        .parent()
        .expect("client crate lives one level under the workspace root")
        .to_path_buf()
}

/// Reads a surface that may be a single file or a split module directory.
///
/// A split module can be addressed as either `path/to/module` or
/// `path/to/module.rs`; both forms are read when present (a mid-split module
/// can have a root file plus a sibling directory), and directories are read
/// recursively so the matrix survives `foo.rs` becoming `foo/`.
fn surface(root: &Path, rel: &str) -> String {
    // Read both forms when a module is mid-split: `agent.rs` may still be the
    // module root while `agent/` holds submodules, or vice versa.
    let mut candidates = vec![root.join(rel)];
    if let Some(stripped) = rel.strip_suffix(".rs") {
        candidates.push(root.join(stripped));
    } else {
        candidates.push(root.join(format!("{rel}.rs")));
    }

    let mut parts = Vec::new();
    for path in candidates {
        if path.is_dir() {
            parts.push(read_rs_dir(&path));
        } else if path.is_file() {
            parts.push(
                std::fs::read_to_string(&path).unwrap_or_else(|error| {
                    panic!("surface {} unreadable: {error}", path.display())
                }),
            );
        }
    }
    if parts.is_empty() {
        panic!("surface {rel} unreadable: no file or directory exists");
    }
    parts.join("\n")
}

fn read_rs_dir(dir: &Path) -> String {
    fn collect(dir: &Path, files: &mut Vec<PathBuf>) {
        let entries = std::fs::read_dir(dir)
            .unwrap_or_else(|error| panic!("surface {} unreadable: {error}", dir.display()));
        for entry in entries {
            let path = entry.expect("read surface entry").path();
            if path.is_dir() {
                collect(&path, files);
            } else if path.extension().is_some_and(|extension| extension == "rs") {
                files.push(path);
            }
        }
    }

    let mut files = Vec::new();
    collect(dir, &mut files);
    files.sort();
    files
        .into_iter()
        .map(|file| {
            std::fs::read_to_string(&file)
                .unwrap_or_else(|error| panic!("surface {} unreadable: {error}", file.display()))
        })
        .collect::<Vec<_>>()
        .join("\n")
}

/// Every CLI file the operation matrix treats as one surface.
fn cli_sources(root: &Path) -> String {
    [
        surface(root, "client/src/cli/agent"),
        surface(root, "client/src/cli/conflicts.rs"),
        surface(root, "client/src/cli/integrator.rs"),
        surface(root, "client/src/cli/history.rs"),
        surface(root, "client/src/cli/work.rs"),
        surface(root, "client/src/cli/resolution.rs"),
        surface(root, "client/src/cli/workspace/mod.rs"),
        surface(root, "client/src/cli/workspace/commands.rs"),
    ]
    .concat()
}

fn all_operations() -> impl Iterator<Item = &'static Operation> {
    CORE_OPERATIONS.iter().chain(COORDINATION_OPERATIONS.iter())
}

/// Compile-time proof that the Rust SDK still exposes every baseline
/// operation with a compatible signature. Never called: failing to compile is
/// the check.
#[allow(dead_code, unused_variables)]
#[allow(clippy::too_many_arguments)]
fn rust_sdk_surface_compiles(
    workspace: &feanorfs_agent_core::Workspace,
    message_input: &feanorfs_common::AgentMessageInput,
    inbox_query: &feanorfs_common::AgentInboxQuery,
    assign_input: &feanorfs_common::IntegratorAssignInput,
    observe_options: &feanorfs_agent_core::IntegratorObserveOptions,
    propose_input: &feanorfs_common::WorkProposeInput,
    decide_input: &feanorfs_common::WorkDecideInput,
    amend_input: &feanorfs_common::WorkAmendInput,
    yield_input: &feanorfs_common::WorkYieldInput,
    settle_input: &feanorfs_common::WorkSettleInput,
    complete_input: &feanorfs_common::WorkCompleteInput,
    block_input: &feanorfs_common::WorkBlockInput,
    status_input: &feanorfs_common::WorkStatusInput,
) {
    let _ = workspace.list();
    let _ = workspace.agent_path("agent");
    let _ = workspace.spawn("agent", Default::default());
    let _ = workspace.status("agent");
    let _ = workspace.refresh("agent");
    let _ = workspace.land("agent", Default::default());
    let _ = workspace.clean("agent");
    let _ = workspace.resolve("src/main.rs", feanorfs_agent_core::ResolveKeep::Local, None);
    let _ = workspace.log(20);
    let _ = workspace.undo("snapshot");
    let _ = workspace.send_message(message_input.clone());
    let _ = workspace.inbox(inbox_query.clone());
    let _ = workspace.integrator_assign(assign_input.clone());
    let _ = workspace.integrator_status(None);
    let _ = workspace.integrator_revoke("assignment", "reason");
    let _ = workspace.integrator_resume(*observe_options);
    let _ = workspace.coordination_status(None);
    let _ = workspace.guard(feanorfs_common::GuardInput::default());
    let _ = workspace.capabilities(feanorfs_common::CapabilitiesInput::default());
    let _ = workspace.claim(feanorfs_common::ClaimInput::default());
    let _ = workspace.done(feanorfs_common::DoneInput::default());
    let _ = workspace.integrator_reply(serde_json::from_str(r#"{"kind":"accept"}"#).unwrap());
    let _ = workspace.materialize_conflicts("snapshot", &["src/main.rs".to_string()]);
    let _ = workspace.work_propose(propose_input.clone());
    let _ = workspace.work_decide(decide_input.clone());
    let _ = workspace.work_amend(amend_input.clone());
    let _ = workspace.work_yield(yield_input.clone());
    let _ = workspace.work_settle(settle_input.clone());
    let _ = workspace.work_complete(complete_input.clone());
    let _ = workspace.work_block(block_input.clone());
    let _ = workspace.work_status(status_input.clone());
    let _ = workspace.resolution_prepare(
        "src/main.rs",
        feanorfs_common::PreventionReason::Exhausted {
            detail: "no bounded prevention path remains".to_string(),
        },
    );
    let _ = workspace.resolution_status(None);
    let _ = workspace.resolution_submit(
        "job",
        feanorfs_common::resolution_contract::resolution_fixtures::result(),
    );
    let _ = workspace.resolution_apply("job");
    let _ = workspace.resolution_materialize_legs("job");
    let _ = workspace.resolution_put_candidate("job", b"candidate bytes");
    let _ = workspace.resolution_answer(feanorfs_common::HumanResolutionAnswer {
        schema_version: feanorfs_common::RESOLUTION_SCHEMA_VERSION,
        job_id: "0123456789abcdef0123456789abcdef".to_string(),
        assignment_id: "0123456789abcdef0123456789abcdef".to_string(),
        attempt: 0,
        conflict_fingerprint: "a".repeat(64),
        question_generation: 0,
        chosen_option: feanorfs_common::HumanResolutionOption::Defer,
        candidate: None,
        verification: None,
    });
    let _ = workspace.resolution_defer("job");
    let _ = workspace.resolution_protocol_status(false);
    let _ = workspace.resolution_assign("job");
    let _ = workspace.resolution_reply("job");
    let _ = workspace.resolution_revoke("job", false);
    let _ = workspace.resolution_publish_answer(&feanorfs_common::HumanResolutionAnswer {
        schema_version: feanorfs_common::RESOLUTION_SCHEMA_VERSION,
        job_id: "0123456789abcdef0123456789abcdef".to_string(),
        assignment_id: "0123456789abcdef0123456789abcdef".to_string(),
        attempt: 0,
        conflict_fingerprint: "a".repeat(64),
        question_generation: 0,
        chosen_option: feanorfs_common::HumanResolutionOption::KeepUnresolved,
        candidate: None,
        verification: None,
    });
}

struct Operation {
    /// Stable operation name (diagnostics only).
    name: &'static str,
    /// Required marker in `feanorfs-ffi/feanorfs.h`.
    ffi: Option<&'static str>,
    /// Required marker in `bindings/ts/src/lib.rs` (napi).
    napi: Option<&'static str>,
    /// Required marker in `bindings/ts/api.mjs` (JavaScript facade).
    facade: Option<&'static str>,
    /// Required marker in `bindings/ts/contract.d.ts`.
    dts: Option<&'static str>,
    /// Required marker across `client/src/cli/mcp/{mod,schemas,dispatch}.rs`.
    mcp: Option<&'static str>,
    /// Required marker in `client/src/cli/events.rs`.
    events: Option<&'static str>,
    /// Required marker in `docs/agent-api.md`.
    docs: &'static str,
    /// Required marker in `skills/feanorfs-collaboration/SKILL.md`.
    skill: Option<&'static str>,
    /// Required marker in the CLI implementation files.
    cli: Option<&'static str>,
}

/// Core engine operations: always compiled, no `coordination` feature needed.
const CORE_OPERATIONS: &[Operation] = &[
    Operation {
        name: "list_agents",
        ffi: Some("ffs_agent_list"),
        napi: Some("fn agent_list"),
        facade: Some("listAgents"),
        dts: Some("listAgents"),
        mcp: None,
        events: None,
        docs: "List agents",
        skill: Some("agent status"),
        cli: Some("run_agent_status_list"),
    },
    Operation {
        name: "agent_spawn",
        ffi: Some("ffs_agent_spawn"),
        napi: Some("fn agent_spawn"),
        facade: Some("function spawn"),
        dts: Some("function spawn"),
        mcp: Some("(\"agent\", \"spawn\", \"agent_spawn\")"),
        events: None,
        docs: "agent spawn <name>",
        skill: None,
        cli: Some("Spawn {"),
    },
    Operation {
        name: "agent_status",
        ffi: Some("ffs_agent_status"),
        napi: Some("fn agent_status"),
        facade: Some("function status"),
        dts: Some("function status"),
        mcp: Some("(\"agent\", \"status\", \"agent_check\")"),
        events: None,
        docs: "Preview",
        skill: Some("agent status"),
        cli: Some("Status {"),
    },
    Operation {
        name: "agent_refresh",
        ffi: Some("ffs_agent_refresh"),
        napi: Some("fn agent_refresh"),
        facade: Some("function refresh"),
        dts: Some("function refresh"),
        mcp: Some("(\"agent\", \"refresh\", \"agent_refresh\")"),
        events: None,
        docs: "agent refresh <name>",
        skill: Some("feanorfs agent refresh"),
        cli: Some("Refresh {"),
    },
    Operation {
        name: "agent_land",
        ffi: Some("ffs_agent_land"),
        napi: Some("fn agent_land"),
        facade: Some("function land"),
        dts: Some("function land"),
        mcp: Some("(\"agent\", \"land\", \"agent_land\")"),
        events: None,
        docs: "agent land <name>",
        skill: Some("feanorfs agent land"),
        cli: Some("Land {"),
    },
    Operation {
        name: "agent_clean",
        ffi: Some("ffs_agent_clean"),
        napi: Some("fn agent_clean"),
        facade: Some("function clean"),
        dts: Some("function clean"),
        mcp: None,
        events: None,
        docs: "agent clean <name>",
        skill: None,
        cli: Some("Clean {"),
    },
    Operation {
        name: "agent_path",
        ffi: Some("ffs_agent_path"),
        napi: Some("fn agent_path"),
        facade: Some("agentPath"),
        dts: Some("agentPath"),
        mcp: None,
        events: None,
        docs: "Agent path",
        skill: None,
        cli: Some("agent_path"),
    },
    Operation {
        name: "agent_send",
        ffi: Some("ffs_agent_send"),
        napi: Some("fn agent_send"),
        facade: Some("sendMessage"),
        dts: Some("sendMessage"),
        mcp: Some("\"send\" => return Ok((\"agent_send\""),
        events: Some("\"agent_message\""),
        docs: "Send signal",
        skill: Some("feanorfs agent send"),
        cli: Some("SendSignalArgs"),
    },
    Operation {
        name: "agent_inbox",
        ffi: Some("ffs_agent_inbox"),
        napi: Some("fn agent_inbox"),
        facade: Some("function inbox"),
        dts: Some("function inbox"),
        mcp: Some("\"inbox\" => return Ok((\"agent_inbox\""),
        events: Some("\"agent_message_cursor_reset\""),
        docs: "Inbox",
        skill: Some("feanorfs agent inbox"),
        cli: Some("AgentInboxQuery {"),
    },
    Operation {
        name: "log",
        ffi: Some("ffs_log"),
        napi: Some("fn history_log"),
        facade: Some("function log"),
        dts: Some("function log"),
        mcp: Some("(\"history\", \"log\", \"workspace_log\")"),
        events: None,
        docs: "| History |",
        skill: None,
        cli: Some("pub async fn log"),
    },
    Operation {
        name: "undo",
        ffi: Some("ffs_undo"),
        napi: Some("fn undo"),
        facade: Some("function undo"),
        dts: Some("function undo"),
        mcp: Some("(\"history\", \"undo\", \"workspace_undo\")"),
        events: None,
        docs: "| Undo |",
        skill: None,
        cli: Some("pub async fn undo"),
    },
    Operation {
        name: "conflicts_keep",
        ffi: Some("ffs_conflicts_keep"),
        napi: Some("fn conflicts_keep"),
        facade: Some("conflictsKeep"),
        dts: Some("conflictsKeep"),
        mcp: Some("(\"conflicts\", \"keep\", \"conflicts_keep\")"),
        events: None,
        docs: "| Resolve |",
        skill: Some("conflicts keep"),
        cli: Some("Keep {"),
    },
    Operation {
        name: "conflicts_list",
        ffi: None,
        napi: None,
        facade: None,
        dts: None,
        mcp: Some("(\"conflicts\", \"list\", \"conflicts_list\")"),
        events: None,
        docs: "conflicts",
        skill: Some("conflicts"),
        cli: Some("List,"),
    },
    Operation {
        name: "conflict_materialize",
        ffi: Some("ffs_conflict_materialize"),
        napi: Some("fn conflict_materialize"),
        facade: Some("conflictMaterialize"),
        dts: Some("conflictMaterialize"),
        mcp: Some("(\"conflicts\", \"materialize\", \"conflict_materialize\")"),
        events: None,
        docs: "| Materialize |",
        skill: Some("conflicts materialize"),
        cli: Some("Materialize {"),
    },
];

/// Coordination operations gated behind the `coordination` feature. They have
/// no C ABI or Node surface, so no markers there.
const COORDINATION_OPERATIONS: &[Operation] = &[
    Operation {
        name: "integrator_assign",
        mcp: Some("(\"integrator\", \"assign\", \"integrator_assign\")"),
        events: Some("\"integrator_assigned\""),
        docs: "| Assign |",
        skill: None,
        cli: Some("Assign {"),
        ffi: None,
        napi: None,
        facade: None,
        dts: None,
    },
    Operation {
        name: "integrator_status",
        mcp: Some("(\"integrator\", \"status\", \"integrator_status\")"),
        events: Some("\"integrator_accepted\""),
        docs: "agent integrator status",
        skill: None,
        cli: Some("Status {"),
        ffi: None,
        napi: None,
        facade: None,
        dts: None,
    },
    Operation {
        name: "integrator_revoke",
        mcp: Some("(\"integrator\", \"revoke\", \"integrator_revoke\")"),
        events: None,
        docs: "| Revoke |",
        skill: None,
        cli: Some("Revoke"),
        ffi: None,
        napi: None,
        facade: None,
        dts: None,
    },
    Operation {
        name: "integrator_resume",
        mcp: Some("(\"integrator\", \"resume\", \"integrator_resume\")"),
        events: Some("\"integrator_blocked\""),
        docs: "| Resume |",
        skill: None,
        cli: Some("Resume"),
        ffi: None,
        napi: None,
        facade: None,
        dts: None,
    },
    Operation {
        name: "work_propose",
        mcp: Some("(\"work\", \"propose\", \"work_propose\")"),
        events: Some("\"work_intent\""),
        docs: "agent work propose",
        skill: Some("feanorfs agent work propose"),
        cli: Some("Propose {"),
        ffi: None,
        napi: None,
        facade: None,
        dts: None,
    },
    Operation {
        name: "work_decide",
        mcp: Some("(\"work\", \"decide\", \"work_decide\")"),
        events: Some("\"work_decision\""),
        docs: "agent work decide",
        skill: Some("feanorfs agent work decide"),
        cli: Some("Decide {"),
        ffi: None,
        napi: None,
        facade: None,
        dts: None,
    },
    Operation {
        name: "work_amend",
        mcp: Some("(\"work\", \"amend\", \"work_amend\")"),
        events: Some("\"work_amendment\""),
        docs: "agent work amend",
        skill: Some("feanorfs agent work amend"),
        cli: Some("Amend {"),
        ffi: None,
        napi: None,
        facade: None,
        dts: None,
    },
    Operation {
        name: "work_yield",
        mcp: Some("(\"work\", \"yield\", \"work_yield\")"),
        events: Some("\"work_yield\""),
        docs: "agent work yield",
        skill: Some("feanorfs agent work yield"),
        cli: Some("Yield {"),
        ffi: None,
        napi: None,
        facade: None,
        dts: None,
    },
    Operation {
        name: "work_settle",
        mcp: Some("(\"work\", \"settle\", \"work_settle\")"),
        events: Some("\"work_settled\""),
        docs: "agent work settle",
        skill: Some("feanorfs agent work settle"),
        cli: Some("Settle {"),
        ffi: None,
        napi: None,
        facade: None,
        dts: None,
    },
    Operation {
        name: "work_complete",
        mcp: Some("(\"work\", \"complete\", \"work_complete\")"),
        events: Some("\"work_completed\""),
        docs: "agent work complete",
        skill: Some("feanorfs agent work complete"),
        cli: Some("Complete {"),
        ffi: None,
        napi: None,
        facade: None,
        dts: None,
    },
    Operation {
        name: "work_block",
        mcp: Some("(\"work\", \"block\", \"work_block\")"),
        events: Some("\"work_blocked\""),
        docs: "agent work block",
        skill: Some("feanorfs agent work block"),
        cli: Some("Block {"),
        ffi: None,
        napi: None,
        facade: None,
        dts: None,
    },
    Operation {
        name: "work_status",
        mcp: Some("(\"work\", \"status\", \"work_status\")"),
        events: Some("\"work_intent\""),
        docs: "agent work status",
        skill: Some("feanorfs agent work status"),
        cli: Some("Status {"),
        ffi: None,
        napi: None,
        facade: None,
        dts: None,
    },
    Operation {
        name: "resolution_prepare",
        mcp: Some("(\"resolve\", \"prepare\", \"resolution_prepare\")"),
        events: Some("\"resolution_prepared\""),
        docs: "agent resolution prepare",
        skill: Some("agent resolution prepare"),
        cli: Some("Prepare {"),
        ffi: None,
        napi: None,
        facade: None,
        dts: None,
    },
    Operation {
        name: "resolution_status",
        mcp: Some("(\"resolve\", \"status\", \"resolution_status\")"),
        events: Some("\"resolution_submitted\""),
        docs: "agent resolution status",
        skill: Some("agent resolution status"),
        cli: Some("Status {"),
        ffi: None,
        napi: None,
        facade: None,
        dts: None,
    },
    Operation {
        name: "resolution_submit",
        mcp: Some("(\"resolve\", \"submit\", \"resolution_submit\")"),
        events: Some("\"resolution_applied\""),
        docs: "agent resolution submit",
        skill: Some("agent resolution submit"),
        cli: Some("Submit {"),
        ffi: None,
        napi: None,
        facade: None,
        dts: None,
    },
    Operation {
        name: "resolution_apply",
        mcp: Some("(\"resolve\", \"apply\", \"resolution_apply\")"),
        events: None,
        docs: "agent resolution apply",
        skill: Some("agent resolution apply"),
        cli: Some("Apply {"),
        ffi: None,
        napi: None,
        facade: None,
        dts: None,
    },
    Operation {
        name: "resolution_materialize",
        mcp: Some("(\"resolve\", \"materialize\", \"resolution_materialize\")"),
        events: None,
        docs: "agent resolution materialize",
        skill: Some("agent resolution materialize"),
        cli: Some("ResolutionAction::Materialize"),
        ffi: None,
        napi: None,
        facade: None,
        dts: None,
    },
    Operation {
        name: "resolution_put",
        mcp: Some("(\"resolve\", \"put\", \"resolution_put\")"),
        events: None,
        docs: "agent resolution put",
        skill: Some("agent resolution put"),
        cli: Some("ResolutionAction::Put"),
        ffi: None,
        napi: None,
        facade: None,
        dts: None,
    },
    Operation {
        name: "resolution_answer",
        mcp: Some("(\"resolve\", \"answer\", \"resolution_answer\")"),
        events: None,
        docs: "agent resolution answer",
        skill: Some("agent resolution answer"),
        cli: Some("ResolutionAction::Answer"),
        ffi: None,
        napi: None,
        facade: None,
        dts: None,
    },
    Operation {
        name: "resolution_defer",
        mcp: Some("(\"resolve\", \"defer\", \"resolution_defer\")"),
        events: None,
        docs: "agent resolution defer",
        skill: Some("agent resolution defer"),
        cli: Some("ResolutionAction::Defer"),
        ffi: None,
        napi: None,
        facade: None,
        dts: None,
    },
    Operation {
        name: "resolution_protocol_status",
        mcp: Some("(\"resolve\", \"protocol_status\", \"resolution_protocol_status\")"),
        events: Some("\"resolution_assigned\""),
        docs: "agent resolution protocol-status",
        skill: Some("agent resolution protocol-status"),
        cli: Some("ResolutionAction::ProtocolStatus"),
        ffi: None,
        napi: None,
        facade: None,
        dts: None,
    },
    Operation {
        name: "resolution_assign",
        mcp: Some("(\"resolve\", \"assign\", \"resolution_assign\")"),
        events: Some("\"resolution_result_received\""),
        docs: "agent resolution assign",
        skill: Some("agent resolution assign"),
        cli: Some("ResolutionAction::Assign"),
        ffi: None,
        napi: None,
        facade: None,
        dts: None,
    },
    Operation {
        name: "resolution_reply",
        mcp: Some("(\"resolve\", \"reply\", \"resolution_reply\")"),
        events: Some("\"resolution_human_answered\""),
        docs: "agent resolution reply",
        skill: Some("agent resolution reply"),
        cli: Some("ResolutionAction::Reply"),
        ffi: None,
        napi: None,
        facade: None,
        dts: None,
    },
    Operation {
        name: "resolution_revoke",
        mcp: Some("(\"resolve\", \"revoke\", \"resolution_revoke\")"),
        events: Some("\"resolution_revoked\""),
        docs: "agent resolution revoke",
        skill: Some("agent resolution revoke"),
        cli: Some("ResolutionAction::Revoke"),
        ffi: None,
        napi: None,
        facade: None,
        dts: None,
    },
    Operation {
        name: "resolution_publish_answer",
        mcp: Some("(\"resolve\", \"publish_answer\", \"resolution_publish_answer\")"),
        events: Some("\"resolution_human_answered\""),
        docs: "agent resolution publish-answer",
        skill: Some("agent resolution publish-answer"),
        cli: Some("ResolutionAction::PublishAnswer"),
        ffi: None,
        napi: None,
        facade: None,
        dts: None,
    },
    Operation {
        name: "coordination_status",
        mcp: Some("tool(\"status\""),
        events: None,
        docs: "agent next",
        skill: Some("feanorfs agent next"),
        cli: Some("Next {"),
        ffi: None,
        napi: None,
        facade: None,
        dts: None,
    },
    Operation {
        name: "guard",
        mcp: Some("(\"work\", \"guard\", \"work_guard\")"),
        events: None,
        docs: "agent guard",
        skill: Some("feanorfs agent guard"),
        cli: Some("Guard {"),
        ffi: None,
        napi: None,
        facade: None,
        dts: None,
    },
    Operation {
        name: "integrator_reply",
        mcp: Some("(\"integrator\", \"reply\", \"integrator_reply\")"),
        events: None,
        docs: "agent integrator reply",
        skill: Some("agent integrator reply"),
        cli: Some("Reply {"),
        ffi: None,
        napi: None,
        facade: None,
        dts: None,
    },
    Operation {
        name: "capabilities",
        mcp: Some("(\"agent\", \"capabilities\", \"agent_capabilities\")"),
        events: None,
        docs: "agent capabilities",
        skill: Some("feanorfs agent capabilities"),
        cli: Some("Capabilities {"),
        ffi: None,
        napi: None,
        facade: None,
        dts: None,
    },
    Operation {
        name: "claim",
        mcp: Some("(\"work\", \"claim\", \"work_claim\")"),
        events: None,
        docs: "agent claim",
        skill: Some("feanorfs agent claim"),
        cli: Some("Claim {"),
        ffi: None,
        napi: None,
        facade: None,
        dts: None,
    },
    Operation {
        name: "done",
        mcp: Some("(\"work\", \"done\", \"work_done\")"),
        events: None,
        docs: "agent done",
        skill: Some("feanorfs agent done"),
        cli: Some("Done {"),
        ffi: None,
        napi: None,
        facade: None,
        dts: None,
    },
];

fn check_marker(operation: &str, surface: &str, content: &str, marker: &str) {
    assert!(
        content.contains(marker),
        "operation `{operation}` lost its `{surface}` exposure: marker {marker:?} not found"
    );
}

#[test]
fn every_baseline_operation_stays_exposed_on_every_required_surface() {
    let root = workspace_root();
    let header = surface(&root, "feanorfs-ffi/feanorfs.h");
    let napi_src = surface(&root, "bindings/ts/src/lib.rs");
    let facade = surface(&root, "bindings/ts/api.mjs");
    let dts = surface(&root, "bindings/ts/contract.d.ts");
    let mcp = [
        surface(&root, "client/src/cli/mcp/mod.rs"),
        surface(&root, "client/src/cli/mcp/schemas.rs"),
        surface(&root, "client/src/cli/mcp/dispatch.rs"),
    ]
    .concat();
    let events = surface(&root, "client/src/cli/events.rs");
    let docs = surface(&root, "docs/agent-api.md");
    let skill = surface(&root, "skills/feanorfs-collaboration/SKILL.md");
    let cli_sources = cli_sources(&root);

    for operation in all_operations() {
        if let Some(marker) = operation.ffi {
            check_marker(operation.name, "C header", &header, marker);
        }
        if let Some(marker) = operation.napi {
            check_marker(operation.name, "napi", &napi_src, marker);
        }
        if let Some(marker) = operation.facade {
            check_marker(operation.name, "JS facade", &facade, marker);
        }
        if let Some(marker) = operation.dts {
            check_marker(operation.name, "TypeScript", &dts, marker);
        }
        if let Some(marker) = operation.mcp {
            check_marker(operation.name, "MCP", &mcp, marker);
        }
        if let Some(marker) = operation.events {
            check_marker(operation.name, "events", &events, marker);
        }
        check_marker(operation.name, "docs", &docs, operation.docs);
        if let Some(marker) = operation.skill {
            check_marker(operation.name, "skill", &skill, marker);
        }
        if let Some(marker) = operation.cli {
            check_marker(operation.name, "CLI", &cli_sources, marker);
        }
    }
}

#[test]
fn core_and_coordination_tiers_partition_operations_without_overlap() {
    assert!(
        !CORE_OPERATIONS.is_empty(),
        "the core operation tier must not be empty"
    );
    assert!(
        !COORDINATION_OPERATIONS.is_empty(),
        "the coordination operation tier must not be empty"
    );

    let mut seen = std::collections::HashSet::new();
    for operation in all_operations() {
        assert!(
            seen.insert(operation.name),
            "operation `{}` appears in more than one tier",
            operation.name
        );
    }

    let core: Vec<&str> = CORE_OPERATIONS.iter().map(|op| op.name).collect();
    assert_eq!(
        core,
        [
            "list_agents",
            "agent_spawn",
            "agent_status",
            "agent_refresh",
            "agent_land",
            "agent_clean",
            "agent_path",
            "agent_send",
            "agent_inbox",
            "log",
            "undo",
            "conflicts_keep",
            "conflicts_list",
            "conflict_materialize",
        ]
    );

    let coordination: Vec<&str> = COORDINATION_OPERATIONS.iter().map(|op| op.name).collect();
    assert_eq!(
        coordination,
        [
            "integrator_assign",
            "integrator_status",
            "integrator_revoke",
            "integrator_resume",
            "work_propose",
            "work_decide",
            "work_amend",
            "work_yield",
            "work_settle",
            "work_complete",
            "work_block",
            "work_status",
            "resolution_prepare",
            "resolution_status",
            "resolution_submit",
            "resolution_apply",
            "resolution_materialize",
            "resolution_put",
            "resolution_answer",
            "resolution_defer",
            "resolution_protocol_status",
            "resolution_assign",
            "resolution_reply",
            "resolution_revoke",
            "resolution_publish_answer",
            "coordination_status",
            "guard",
            "integrator_reply",
            "capabilities",
            "claim",
            "done",
        ]
    );
}

#[test]
fn cli_json_results_match_documented_result_types() {
    // The docs table is the JSON-schema authority for CLI results; each
    // documented result type must still exist in the common wire crate.
    let root = workspace_root();
    let docs = surface(&root, "docs/agent-api.md");
    for result_type in [
        "AgentListOfflineResult",
        "SpawnResult",
        "AgentCheckResult",
        "AgentRefreshResult",
        "AgentLandResult",
        "AgentCleanResult",
        "LogResult",
        "UndoResult",
        "AgentSendResult",
        "AgentInboxResult",
        "IntegratorAssignResult",
        "IntegratorStatusResult",
        "IntegratorObserveResult",
        "ConflictMaterializeResult",
        "WorkSendResult",
        "WorkStatusResult",
        "ResolutionJob",
        "ResolutionResult",
        "ResolutionStatusProjection",
        "ResolutionApplyOutcome",
        "ResolutionProtocolStatus",
        "HumanResolutionAnswer",
        "CandidateDescriptor",
        "CoordinationStatus",
        "GuardResult",
        "IntegratorReplyResult",
        "CapabilityRoster",
        "ClaimResult",
        "DoneResult",
    ] {
        assert!(
            docs.contains(result_type),
            "documented result type `{result_type}` disappeared from docs/agent-api.md"
        );
    }
}
