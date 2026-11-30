use anyhow::Context;
use feanorfs_client::{
    check_agent, land_agent, load_config, refresh_agent, spawn_agent, AgentInboxQuery,
    AgentMessageInput, AgentMessageKind, ResolveKeep, StatusResult, SyncCtx,
};
use serde::de::DeserializeOwned;
use serde::Deserialize;
use serde_json::{json, Value};
use std::io::{self, BufRead, Write};
use std::path::{Path, PathBuf};

const PROTOCOL_VERSION: &str = "2024-11-05";

#[derive(Debug)]
struct InvalidParams(String);

impl std::fmt::Display for InvalidParams {
    fn fmt(&self, formatter: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        write!(formatter, "invalid params: {}", self.0)
    }
}

impl std::error::Error for InvalidParams {}

fn parse_params<T: DeserializeOwned>(tool: &str, params: &Value) -> anyhow::Result<T> {
    serde_json::from_value(params.clone())
        .map_err(|error| anyhow::Error::new(InvalidParams(format!("{tool}: {error}"))))
}

fn response_error_code(error: &anyhow::Error) -> i32 {
    if error.downcast_ref::<InvalidParams>().is_some() {
        -32602
    } else {
        -32000
    }
}

#[derive(Deserialize)]
#[serde(deny_unknown_fields)]
struct ToolsCallParams {
    name: String,
    #[serde(default = "empty_object")]
    arguments: Value,
    /// Optional MCP request metadata supplied by clients such as OpenCode.
    /// FeanorFS does not interpret it, but it is part of the protocol
    /// envelope rather than a tool argument.
    #[serde(default, rename = "_meta")]
    _meta: Option<serde_json::Map<String, Value>>,
}

fn empty_object() -> Value {
    json!({})
}

#[derive(Deserialize)]
#[serde(deny_unknown_fields)]
struct EmptyParams {}

#[derive(Deserialize)]
#[serde(deny_unknown_fields)]
struct StatusParams {
    #[serde(default)]
    agent: Option<String>,
    /// Block up to this many seconds until your own next actions change.
    #[serde(default)]
    wait_seconds: Option<u64>,
}

#[derive(Deserialize)]
#[serde(deny_unknown_fields)]
struct NameParams {
    name: String,
}

#[derive(Deserialize)]
#[serde(deny_unknown_fields)]
struct AgentSpawnParams {
    name: String,
    #[serde(default)]
    no_sync: bool,
    #[serde(default)]
    replace: bool,
}

#[derive(Deserialize)]
#[serde(deny_unknown_fields)]
struct AgentLandParams {
    name: String,
    #[serde(default)]
    clean: bool,
    #[serde(default)]
    propose: bool,
}

#[derive(Deserialize)]
#[serde(deny_unknown_fields)]
struct ConflictsKeepParams {
    path: String,
    keep: String,
    #[serde(default)]
    file: Option<String>,
}

#[derive(Deserialize)]
#[serde(deny_unknown_fields)]
struct WorkspaceLogParams {
    #[serde(default)]
    limit: Option<u64>,
}

#[derive(Deserialize)]
#[serde(deny_unknown_fields)]
struct WorkspaceUndoParams {
    snapshot_id: String,
}

#[derive(Deserialize)]
#[serde(deny_unknown_fields)]
struct AgentSendParams {
    #[serde(default)]
    from: Option<String>,
    to: String,
    kind: String,
    body: String,
    #[serde(default)]
    about_snapshot: Option<String>,
    /// Foreign peer workspace the referenced snapshot belongs to.
    #[serde(default)]
    about_workspace: Option<String>,
    #[serde(default)]
    reply_to: Option<String>,
}

#[derive(Deserialize)]
#[serde(deny_unknown_fields)]
struct AgentInboxParams {
    #[serde(default, rename = "for")]
    recipient: Option<String>,
    #[serde(default)]
    after: Option<String>,
    #[serde(default)]
    limit: Option<u64>,
}

#[derive(Deserialize)]
#[serde(deny_unknown_fields)]
struct PeerLsParams {
    alias: String,
    #[serde(default)]
    prefix: Option<String>,
    #[serde(default)]
    at: Option<String>,
}

#[derive(Deserialize)]
#[serde(deny_unknown_fields)]
struct PeerFindParams {
    alias: String,
    glob: String,
    #[serde(default)]
    at: Option<String>,
    #[serde(default)]
    limit: Option<u64>,
}

#[derive(Deserialize)]
#[serde(deny_unknown_fields)]
struct PeerGrepParams {
    alias: String,
    pattern: String,
    #[serde(default)]
    path: Option<String>,
    #[serde(default)]
    at: Option<String>,
    #[serde(default)]
    limit: Option<u64>,
}

#[derive(Deserialize)]
#[serde(deny_unknown_fields)]
struct PeerCatParams {
    alias: String,
    path: String,
    #[serde(default)]
    at: Option<String>,
    #[serde(default)]
    allow_secrets: bool,
}

#[derive(Deserialize)]
#[serde(deny_unknown_fields)]
struct PeerDiffParams {
    alias: String,
    #[serde(default)]
    path: Option<String>,
    #[serde(default)]
    since: Option<String>,
    #[serde(default)]
    wip: bool,
}

#[derive(Deserialize)]
#[serde(deny_unknown_fields)]
struct IntegratorStatusParams {
    #[serde(default)]
    assignment_id: Option<String>,
}

#[derive(Deserialize)]
#[serde(deny_unknown_fields)]
struct IntegratorRevokeParams {
    assignment_id: String,
    reason: String,
}

#[derive(Deserialize)]
#[serde(deny_unknown_fields)]
struct IntegratorResumeParams {
    #[serde(default)]
    ack_timeout_ms: Option<u64>,
    #[serde(default)]
    fallback_on_blocked: bool,
}

#[derive(Deserialize)]
#[serde(deny_unknown_fields)]
struct ConflictMaterializeParams {
    #[serde(default)]
    about_snapshot: Option<String>,
    #[serde(default)]
    paths: Vec<String>,
}

#[derive(Deserialize)]
#[serde(deny_unknown_fields)]
struct WorkStatusParams {}

#[derive(Deserialize)]
#[serde(deny_unknown_fields)]
struct ResolutionPrepareParams {
    path: String,
    prevention: feanorfs_common::PreventionReason,
}

#[derive(Deserialize)]
#[serde(deny_unknown_fields)]
struct ResolutionStatusParams {
    #[serde(default)]
    job_id: Option<String>,
}

#[derive(Deserialize)]
#[serde(deny_unknown_fields)]
struct ResolutionSubmitParams {
    job_id: String,
    result: feanorfs_common::ResolutionResult,
}

#[derive(Deserialize)]
#[serde(deny_unknown_fields)]
struct ResolutionApplyParams {
    job_id: String,
}

#[derive(Deserialize)]
#[serde(deny_unknown_fields)]
struct ResolutionJobIdParams {
    job_id: String,
}

#[derive(Deserialize)]
#[serde(deny_unknown_fields)]
struct ResolutionPutParams {
    job_id: String,
    /// Base64-encoded candidate bytes (engine-bound: 64 MiB plaintext).
    base64: String,
}

#[derive(Deserialize)]
#[serde(deny_unknown_fields)]
struct ResolutionAnswerParams {
    job_id: String,
    option: feanorfs_common::HumanResolutionOption,
    /// Required when `option` is `submit_candidate`.
    #[serde(default)]
    candidate_base64: Option<String>,
}

#[derive(Deserialize)]
#[serde(deny_unknown_fields)]
struct ResolutionProtocolStatusParams {
    #[serde(default)]
    rebuild: bool,
}

#[derive(Deserialize)]
#[serde(deny_unknown_fields)]
struct ResolutionRevokeParams {
    job_id: String,
    #[serde(default)]
    superseded: bool,
}

const WORK_DECISION_KIND_SCHEMA: &str = r#"{
    "type": "object",
    "properties": {
        "kind": {
            "type": "string",
            "enum": ["accept", "reject", "narrow", "order", "accept_overlap"]
        },
        "reason": { "type": "string", "maxLength": 512 },
        "paths": { "type": "array", "items": { "type": "string" } },
        "concerns": { "type": "array", "items": { "type": "string" } },
        "after": { "type": "string", "description": "Proposal message id this proposal is sequenced after" },
        "overlap": {
            "type": "array",
            "items": {
                "type": "object",
                "properties": {
                    "kind": { "type": "string", "enum": ["exact_path", "directory_containment", "glob_match", "same_concern"] },
                    "path_a": { "type": "string" },
                    "path_b": { "type": "string" },
                    "concern": { "type": "string" }
                },
                "required": ["kind"]
            }
        }
    },
    "required": ["kind"]
}"#;

fn work_schema(extra: serde_json::Value) -> Value {
    let mut schema: serde_json::Value = serde_json::from_str(WORK_DECISION_KIND_SCHEMA)
        .expect("work decision kind schema is static JSON");
    let object = schema.as_object_mut().expect("schema is an object");
    if let serde_json::Value::Object(extra) = extra {
        for (key, value) in extra {
            match key.as_str() {
                "properties" => {
                    let target = object
                        .entry("properties")
                        .or_insert_with(|| json!({}))
                        .as_object_mut()
                        .expect("properties is an object");
                    for (name, subschema) in value.as_object().expect("properties is an object") {
                        target.insert(name.clone(), subschema.clone());
                    }
                }
                "required" => {
                    let target = object
                        .entry("required")
                        .or_insert_with(|| json!([]))
                        .as_array_mut()
                        .expect("required is an array");
                    for name in value.as_array().expect("required is an array") {
                        if !target.contains(name) {
                            target.push(name.clone());
                        }
                    }
                }
                other => {
                    object.insert(other.to_string(), value);
                }
            }
        }
    }
    schema
}

pub async fn run_mcp(current_dir: &Path) -> anyhow::Result<()> {
    let stdin = io::stdin();
    let mut stdout = io::stdout();
    for line in stdin.lock().lines() {
        let line = line?;
        if line.trim().is_empty() {
            continue;
        }
        let req: Value = match serde_json::from_str(&line) {
            Ok(v) => v,
            Err(e) => {
                write_response(
                    &mut stdout,
                    Value::Null,
                    Err(anyhow::anyhow!("invalid JSON: {e}")),
                )?;
                continue;
            }
        };
        let id = req.get("id").cloned().unwrap_or(Value::Null);
        let method = req.get("method").and_then(|m| m.as_str()).unwrap_or("");
        let params = req.get("params").cloned().unwrap_or(json!({}));

        let result = dispatch(current_dir, method, &params).await;
        write_response(&mut stdout, id, result)?;
    }
    Ok(())
}

fn write_response(
    stdout: &mut io::Stdout,
    id: Value,
    result: anyhow::Result<Value>,
) -> anyhow::Result<()> {
    let resp = match result {
        Ok(v) => json!({ "jsonrpc": "2.0", "id": id, "result": v }),
        Err(e) => json!({
            "jsonrpc": "2.0",
            "id": id,
            "error": { "code": response_error_code(&e), "message": e.to_string() }
        }),
    };
    writeln!(stdout, "{}", serde_json::to_string(&resp)?)?;
    stdout.flush()?;
    Ok(())
}

fn legacy_tool_list() -> Value {
    json!({
        "tools": [
            tool("agent_spawn", "Spawn an agent workspace", json!({
                "type": "object",
                "properties": {
                    "name": { "type": "string" },
                    "no_sync": { "type": "boolean" },
                    "replace": { "type": "boolean" }
                },
                "required": ["name"]
            })),
            tool("agent_check", "Preview agent changes", json!({
                "type": "object",
                "properties": { "name": { "type": "string" } },
                "required": ["name"]
            })),
            tool("agent_refresh", "Refresh agent from server", json!({
                "type": "object",
                "properties": { "name": { "type": "string" } },
                "required": ["name"]
            })),
            tool("agent_land", "Land agent work", json!({
                "type": "object",
                "properties": {
                    "name": { "type": "string" },
                    "clean": { "type": "boolean" },
                    "propose": { "type": "boolean" }
                },
                "required": ["name"]
            })),
            tool("conflicts_list", "List pending conflicts", json!({ "type": "object", "properties": {} })),
            tool("conflicts_keep", "Resolve a conflict", json!({
                "type": "object",
                "properties": {
                    "path": { "type": "string" },
                    "keep": { "type": "string", "enum": ["local", "cloud", "both", "file"] },
                    "file": { "type": "string" }
                },
                "required": ["path", "keep"]
            })),
            tool("sync_status", "Concise workspace sync status", json!({ "type": "object", "properties": {} })),
            tool("workspace_log", "List workspace snapshot history", json!({
                "type": "object",
                "properties": { "limit": { "type": "integer", "minimum": 0, "maximum": 1000 } }
            })),
            tool("workspace_undo", "Restore a reachable snapshot", json!({
                "type": "object",
                "properties": { "snapshot_id": { "type": "string", "minLength": 8 } },
                "required": ["snapshot_id"]
            })),
            tool("agent_send", "Send an encrypted agent signal tied to a snapshot. All workspace participants can read messages; identity is advisory; requests and results should carry exact snapshot context. Never send credentials, recovery material, or .env values.", json!({
                "type": "object",
                "properties": {
                    "from": { "type": "string", "description": "Explicit sender for controlled automation; defaults to FEANORFS_AGENT or human" },
                    "to": { "type": "string", "description": "Recipient agent name, or * to broadcast" },
                    "kind": { "type": "string", "enum": ["request", "status", "result", "blocked"] },
                    "body": { "type": "string", "minLength": 1, "maxLength": 8192 },
                    "about_snapshot": { "type": "string", "description": "Snapshot this signal concerns; defaults to the current workspace head" },
                    "about_workspace": { "type": "string", "description": "Peer workspace the referenced snapshot belongs to" },
                    "reply_to": { "type": "string", "description": "Signal snapshot being answered" }
                },
                "required": ["to", "kind", "body"]
            })),
            tool("agent_inbox", "Read encrypted agent signals addressed to you or broadcast to *. All workspace participants can read messages; identity is advisory. Pass back the previous `after` cursor to read only new signals; a reset cursor means older signals may have been missed.", json!({
                "type": "object",
                "properties": {
                    "for": { "type": "string", "description": "Recipient identity; defaults to FEANORFS_AGENT or human" },
                    "after": { "type": "string", "description": "Previous inbox cursor (workspace head)" },
                    "limit": { "type": "integer", "minimum": 0, "maximum": 1000 }
                }
            })),
            tool("integrator_assign", "Randomly rank eligible candidates and offer one the integrator assignment for a batch. Identity and assignment are advisory, not access control; one dispatcher per active batch owns the roster; FeanorFS never merges file content. Requires an explicit candidate roster from the authorized dispatcher.", json!({
                "type": "object",
                "properties": {
                    "about_snapshot": { "type": "string", "description": "Full reachable format-v3 snapshot the batch concerns" },
                    "candidates": {
                        "type": "array",
                        "items": {
                            "type": "object",
                            "properties": {
                                "name": { "type": "string" },
                                "capabilities": { "type": "array", "items": { "type": "string" } },
                                "enabled": { "type": "boolean" },
                                "available": { "type": "boolean" }
                            },
                            "required": ["name"]
                        },
                        "minItems": 1,
                        "maxItems": 64
                    },
                    "required_capabilities": { "type": "array", "items": { "type": "string" } },
                    "conflict_authors": { "type": "array", "items": { "type": "string" } },
                    "excluded": { "type": "array", "items": { "type": "string" } },
                    "task_summary": { "type": "string", "minLength": 1, "maxLength": 1024 },
                    "ack_timeout_ms": { "type": "integer", "minimum": 0 }
                },
                "required": ["about_snapshot", "candidates", "task_summary"]
            })),
            tool("integrator_status", "Read the active integrator assignment (or one by id). Identity and assignment are advisory; this is not a security claim.", json!({
                "type": "object",
                "properties": {
                    "assignment_id": { "type": "string", "description": "Defaults to the active assignment" }
                }
            })),
            tool("integrator_revoke", "Explicitly revoke the active integrator assignment with a bounded reason. Replaces an accepted/active integrator with the next recorded candidate when one remains; revoking an offered attempt cancels the assignment.", json!({
                "type": "object",
                "properties": {
                    "assignment_id": { "type": "string" },
                    "reason": { "type": "string", "minLength": 1, "maxLength": 512 }
                },
                "required": ["assignment_id", "reason"]
            })),
            tool("integrator_resume", "Resume dispatcher observation after a restart: reads ffint1 replies since the persisted cursor and applies lifecycle transitions. Never re-sends a recorded request; cursor reset or lost state stops automatic mutation.", json!({
                "type": "object",
                "properties": {
                    "ack_timeout_ms": { "type": "integer", "description": "Pre-acceptance acknowledgement timeout" },
                    "fallback_on_blocked": { "type": "boolean", "description": "Allow fallback to the next ranked candidate after a candidate blocker" }
                }
            })),
            tool("conflict_materialize", "Materialize the encrypted conflict triple for a snapshot on this machine. Read-only: writes .original/.local/.cloud artifacts under private global FeanorFS state and registers local pending rows without changing the shared head. Refuses stale or already-resolved conflicts.", json!({
                "type": "object",
                "properties": {
                    "about_snapshot": { "type": "string", "description": "Defaults to the current workspace head" },
                    "paths": { "type": "array", "items": { "type": "string" }, "description": "Optional path subset" }
                }
            })),
            tool("work_propose", "Propose bounded work scope for one task as an encrypted ffwork1 intent. The proposal is NOT accepted until an observed coordinator decision; never claim a proposed scope is accepted. Paths must be canonical workspace-relative paths or `dir/**` containment globs, sorted and unique.", json!({
                "type": "object",
                "properties": {
                    "task_id": { "type": "string", "minLength": 1, "maxLength": 128 },
                    "agent": { "type": "string", "description": "Proposal author; defaults to FEANORFS_AGENT or human" },
                    "sequence": { "type": "integer", "minimum": 1 },
                    "causal_base": { "type": "string", "description": "Immutable message id this proposal builds on" },
                    "coordinator": { "type": "string", "description": "Named coordinator identity whose decisions are authorized" },
                    "paths": { "type": "array", "items": { "type": "string" }, "minItems": 1, "maxItems": 64 },
                    "concerns": { "type": "array", "items": { "type": "string" } },
                    "dependencies": { "type": "array", "items": { "type": "string" } },
                    "capabilities": { "type": "array", "items": { "type": "string" } },
                    "about_snapshot": { "type": "string" },
                    "to": { "type": "string" }
                },
                "required": ["task_id", "sequence", "paths"]
            })),
            tool("work_decide", "Send one coordinator decision (accept, reject, narrow, order, accept-overlap) for an exact proposal message id. Only the proposal's named coordinator (or the operating context) is authorized; the hub never decides. Applies only once the reducer observes it.", work_schema(json!({
                "properties": {
                    "proposal_message_id": { "type": "string", "minLength": 64, "maxLength": 64 },
                    "about_snapshot": { "type": "string" },
                    "to": { "type": "string" },
                    "from": { "type": "string" }
                },
                "required": ["proposal_message_id", "kind"]
            }))),
            tool("work_amend", "Amend the accepted scope of one intent with replacement paths/concerns/dependencies. Author-side only; applies once observed.", json!({
                "type": "object",
                "properties": {
                    "task_id": { "type": "string" },
                    "intent_message_id": { "type": "string", "minLength": 64, "maxLength": 64 },
                    "sequence": { "type": "integer", "minimum": 1 },
                    "paths": { "type": "array", "items": { "type": "string" } },
                    "concerns": { "type": "array", "items": { "type": "string" } },
                    "dependencies": { "type": "array", "items": { "type": "string" } },
                    "reason": { "type": "string", "maxLength": 512 },
                    "about_snapshot": { "type": "string" },
                    "to": { "type": "string" },
                    "from": { "type": "string" }
                },
                "required": ["task_id", "intent_message_id", "sequence"]
            })),
            tool("work_yield", "Explicitly relinquish accepted overlap while preserving local work. Author-side only; applies once observed.", json!({
                "type": "object",
                "properties": {
                    "task_id": { "type": "string" },
                    "intent_message_id": { "type": "string", "minLength": 64, "maxLength": 64 },
                    "sequence": { "type": "integer", "minimum": 1 },
                    "reason": { "type": "string", "maxLength": 512 },
                    "about_snapshot": { "type": "string" },
                    "to": { "type": "string" },
                    "from": { "type": "string" }
                },
                "required": ["task_id", "intent_message_id", "sequence"]
            })),
            tool("work_settle", "Mark accepted changes reconciled with verification evidence for one intent. Author-side only; applies once observed.", json!({
                "type": "object",
                "properties": {
                    "task_id": { "type": "string" },
                    "intent_message_id": { "type": "string", "minLength": 64, "maxLength": 64 },
                    "sequence": { "type": "integer", "minimum": 1 },
                    "inspected_snapshot": { "type": "string", "minLength": 64, "maxLength": 64 },
                    "verification": {
                        "type": "object",
                        "properties": {
                            "status": { "type": "string", "enum": ["passed", "failed", "skipped"] },
                            "summary": { "type": "string", "maxLength": 512 }
                        },
                        "required": ["status", "summary"]
                    },
                    "about_snapshot": { "type": "string" },
                    "to": { "type": "string" },
                    "from": { "type": "string" }
                },
                "required": ["task_id", "intent_message_id", "sequence", "inspected_snapshot", "verification"]
            })),
            tool("work_complete", "Terminal success for a settled task. Author-side only; applies once observed.", json!({
                "type": "object",
                "properties": {
                    "task_id": { "type": "string" },
                    "intent_message_id": { "type": "string", "minLength": 64, "maxLength": 64 },
                    "sequence": { "type": "integer", "minimum": 1 },
                    "outcome": { "type": "string", "maxLength": 512 },
                    "about_snapshot": { "type": "string" },
                    "to": { "type": "string" },
                    "from": { "type": "string" }
                },
                "required": ["task_id", "intent_message_id", "sequence", "outcome"]
            })),
            tool("work_block", "Terminal automation blocker for an accepted intent. Author-side only; applies once observed.", json!({
                "type": "object",
                "properties": {
                    "task_id": { "type": "string" },
                    "intent_message_id": { "type": "string", "minLength": 64, "maxLength": 64 },
                    "sequence": { "type": "integer", "minimum": 1 },
                    "reason": { "type": "string", "minLength": 1, "maxLength": 512 },
                    "about_snapshot": { "type": "string" },
                    "to": { "type": "string" },
                    "from": { "type": "string" }
                },
                "required": ["task_id", "intent_message_id", "sequence", "reason"]
            })),
            tool("work_status", "Observe signals through the deterministic ffwork1 reducer and report the bounded projection: tasks, proposal states, accepted scope, decisions, evidence, and projection completeness. A projection_incomplete result means acceptance is not fully provable. Coordinator authority is derived from authenticated protocol state only; no caller-supplied coordinator is accepted.", json!({
                "type": "object",
                "properties": {}
            })),
            tool("resolution_prepare", "Prepare one automatic resolution job for the exact current conflict at a canonical workspace-relative path. Requires a real current conflict and a typed prevention-exhausted/violated reason. Read-only: writes a job under the protected orchestrator boundary without changing the worktree, conflict registry, artifacts, or head. Legacy unfingerprinted conflicts are refused.", json!({
                "type": "object",
                "properties": {
                    "path": { "type": "string", "description": "Canonical workspace-relative conflict path" },
                    "prevention": {
                        "type": "object",
                        "properties": {
                            "type": { "type": "string", "enum": ["exhausted", "violated"] },
                            "detail": { "type": "string", "minLength": 1, "maxLength": 1024 }
                        },
                        "required": ["type", "detail"],
                        "additionalProperties": false
                    }
                },
                "required": ["path", "prevention"]
            })),
            tool("resolution_status", "Read the bounded resolution status projection (ids/state/counts only; never paths or bodies). Read-only and constant-cost; unknown job ids yield an empty projection.", json!({
                "type": "object",
                "properties": {
                    "job_id": { "type": "string", "description": "Restrict the projection to one job" }
                }
            })),
            tool("resolution_submit", "Submit one resolution result for an exact job. Submission NEVER applies: it validates result schema/bounds, assignment/attempt/owner/fingerprint, and the immutable candidate, then records the result without mutating the worktree, conflict registry, artifacts, or head. Apply is a separate explicit operation.", json!({
                "type": "object",
                "properties": {
                    "job_id": { "type": "string" },
                    "result": {
                        "type": "object",
                        "description": "Full ResolutionResult document (closed outcome set; candidate_ready requires a candidate descriptor and passed verification; requires_human carries exactly one bounded question and a typed human reason)"
                    }
                },
                "required": ["job_id", "result"]
            })),
            tool("resolution_apply", "Apply a submitted resolution result with guarded publication: revalidates every identity field and the candidate descriptor immediately before a single CAS; a lost CAS restarts complete validation. The current conflict survives unchanged for any typed stale outcome.", json!({
                "type": "object",
                "properties": {
                    "job_id": { "type": "string" }
                },
                "required": ["job_id"]
            })),
            tool("resolution_materialize", "Materialize the authenticated base/ours/theirs legs of one resolution job into the engine-owned job directory (create-new, no-follow, fsync'd) so a designated machine can reconstruct the conflict context by ID and fingerprint. Read-only: never changes the worktree, conflict registry, artifacts, or head.", json!({
                "type": "object",
                "properties": {
                    "job_id": { "type": "string" }
                },
                "required": ["job_id"]
            })),
            tool("resolution_put", "Write the immutable engine-owned candidate file for one job from bounded base64 bytes (create-new, no-follow, fsync'd) and return its plaintext descriptor. Allowed while the job is active and carries no candidate-bearing result.", json!({
                "type": "object",
                "properties": {
                    "job_id": { "type": "string" },
                    "base64": { "type": "string", "description": "Base64-encoded candidate bytes (engine-bound: 64 MiB plaintext)" }
                },
                "required": ["job_id", "base64"]
            })),
            tool("resolution_answer", "Record one typed human answer bound to the exact current escalation. Every identity field (job/assignment/attempt/fingerprint/question generation) is bound to the live projection — the caller never supplies them, so stale answers are impossible by construction. Never publishes; use resolution_publish_answer for the ffres1 profile.", json!({
                "type": "object",
                "properties": {
                    "job_id": { "type": "string" },
                    "option": { "type": "string", "enum": ["defer", "keep_unresolved", "submit_candidate"] },
                    "candidate_base64": { "type": "string", "description": "Required for submit_candidate; base64 candidate bytes (engine-bound: 64 MiB plaintext)" }
                },
                "required": ["job_id", "option"]
            })),
            tool("resolution_defer", "Record the terminal Deferred state for one assignment without any publication; the conflict is preserved for later manual action.", json!({
                "type": "object",
                "properties": {
                    "job_id": { "type": "string" }
                },
                "required": ["job_id"]
            })),
            tool("resolution_protocol_status", "Observe the encrypted signal stream through the deterministic ffres1 reducer and report the bounded metadata-only projection (ids/state/counts only; never paths or bodies). `rebuild` resets the cursor and re-observes the bounded window.", json!({
                "type": "object",
                "properties": {
                    "rebuild": { "type": "boolean" }
                }
            })),
            tool("resolution_assign", "Publish the ffres1 assignment profile (with the complete immutable job) for one locally prepared job.", json!({
                "type": "object",
                "properties": {
                    "job_id": { "type": "string" }
                },
                "required": ["job_id"]
            })),
            tool("resolution_reply", "Publish the ffres1 result profile for one locally submitted job.", json!({
                "type": "object",
                "properties": {
                    "job_id": { "type": "string" }
                },
                "required": ["job_id"]
            })),
            tool("resolution_revoke", "Publish the ffres1 revoke/supersede profile for one local job.", json!({
                "type": "object",
                "properties": {
                    "job_id": { "type": "string" },
                    "superseded": { "type": "boolean", "description": "Mark the assignment superseded rather than revoked" }
                },
                "required": ["job_id"]
            })),
            tool("resolution_publish_answer", "Publish one typed human answer as an ffres1 profile. The answer is built exactly like resolution_answer (bound to the live projection), then validated and sent for remote observation; the local store is never mutated by publication.", json!({
                "type": "object",
                "properties": {
                    "job_id": { "type": "string" },
                    "option": { "type": "string", "enum": ["defer", "keep_unresolved", "submit_candidate"] },
                    "candidate_base64": { "type": "string", "description": "Required for submit_candidate; base64 candidate bytes (engine-bound: 64 MiB plaintext)" }
                },
                "required": ["job_id", "option"]
            })),
        ]
    })
}

/// Environment switch that restores the original per-operation tool list for
/// clients whose permissions or prompts name the legacy tools. Legacy names
/// remain callable either way.
const LEGACY_TOOLS_ENV: &str = "FEANORFS_MCP_LEGACY_TOOLS";

fn tool_list() -> Value {
    if std::env::var(LEGACY_TOOLS_ENV).is_ok_and(|value| value == "1") {
        legacy_tool_list()
    } else {
        compact_tool_list()
    }
}

/// Compact routes: (tool, op, typed handler). Every operation keeps its
/// strict per-operation parameter contract after `op` is removed.
const ROUTES: &[(&str, &str, &str)] = &[
    ("agent", "spawn", "agent_spawn"),
    ("agent", "status", "agent_check"),
    ("agent", "refresh", "agent_refresh"),
    ("agent", "land", "agent_land"),
    ("agent", "capabilities", "agent_capabilities"),
    ("work", "propose", "work_propose"),
    ("work", "decide", "work_decide"),
    ("work", "amend", "work_amend"),
    ("work", "yield", "work_yield"),
    ("work", "settle", "work_settle"),
    ("work", "complete", "work_complete"),
    ("work", "block", "work_block"),
    ("work", "status", "work_status"),
    ("work", "guard", "work_guard"),
    ("work", "claim", "work_claim"),
    ("work", "done", "work_done"),
    ("conflicts", "list", "conflicts_list"),
    ("conflicts", "keep", "conflicts_keep"),
    ("conflicts", "materialize", "conflict_materialize"),
    ("resolve", "prepare", "resolution_prepare"),
    ("resolve", "status", "resolution_status"),
    ("resolve", "materialize", "resolution_materialize"),
    ("resolve", "put", "resolution_put"),
    ("resolve", "submit", "resolution_submit"),
    ("resolve", "apply", "resolution_apply"),
    ("resolve", "answer", "resolution_answer"),
    ("resolve", "defer", "resolution_defer"),
    ("resolve", "assign", "resolution_assign"),
    ("resolve", "reply", "resolution_reply"),
    ("resolve", "revoke", "resolution_revoke"),
    ("resolve", "publish_answer", "resolution_publish_answer"),
    ("resolve", "protocol_status", "resolution_protocol_status"),
    ("integrator", "assign", "integrator_assign"),
    ("integrator", "status", "integrator_status"),
    ("integrator", "revoke", "integrator_revoke"),
    ("integrator", "resume", "integrator_resume"),
    ("integrator", "reply", "integrator_reply"),
    ("history", "log", "workspace_log"),
    ("history", "undo", "workspace_undo"),
];

/// Maps a compact tool call onto its typed handler and strips `op`.
/// Legacy tool names pass through unchanged.
fn route_compact(tool: &str, params: &Value) -> anyhow::Result<(String, Value)> {
    match tool {
        "send" => return Ok(("agent_send".to_string(), params.clone())),
        "inbox" => return Ok(("agent_inbox".to_string(), params.clone())),
        "work_decide" => {
            let mut args = params.as_object().cloned().unwrap_or_default();
            nest_decision_kind(&mut args);
            return Ok((tool.to_string(), Value::Object(args)));
        }
        _ => {}
    }
    if !ROUTES.iter().any(|(name, _, _)| *name == tool) {
        return Ok((tool.to_string(), params.clone()));
    }
    let mut args = params.as_object().cloned().unwrap_or_default();
    let ops: Vec<&str> = ROUTES
        .iter()
        .filter(|(name, _, _)| *name == tool)
        .map(|(_, op, _)| *op)
        .collect();
    let op = args
        .remove("op")
        .and_then(|value| value.as_str().map(str::to_string))
        .ok_or_else(|| {
            anyhow::Error::new(InvalidParams(format!(
                "{tool}: `op` is required (one of: {})",
                ops.join(", ")
            )))
        })?;
    let handler = ROUTES
        .iter()
        .find(|(name, candidate, _)| *name == tool && *candidate == op)
        .map(|(_, _, handler)| *handler)
        .ok_or_else(|| {
            anyhow::Error::new(InvalidParams(format!(
                "{tool}: unknown op `{op}` (one of: {})",
                ops.join(", ")
            )))
        })?;
    if handler == "work_decide" {
        nest_decision_kind(&mut args);
    }
    Ok((handler.to_string(), Value::Object(args)))
}

/// Accepts the flat decision form the schema advertises
/// (`"kind": "accept", "reason": …`) by nesting it into the internally
/// tagged `WorkDecisionKind` object the reducer contract requires.
fn nest_decision_kind(args: &mut serde_json::Map<String, Value>) {
    let Some(Value::String(kind)) = args.get("kind").cloned() else {
        return;
    };
    let mut nested = serde_json::Map::new();
    nested.insert("kind".into(), Value::String(kind.clone()));
    for field in ["reason", "paths", "concerns", "after", "overlap"] {
        if let Some(value) = args.remove(field) {
            nested.insert(field.into(), value);
        }
    }
    if kind == "narrow" && !nested.contains_key("concerns") {
        nested.insert("concerns".into(), json!([]));
    }
    args.insert("kind".into(), Value::Object(nested));
}

fn op_tool(name: &str, description: &str, properties: Value, required: &[&str]) -> Value {
    let ops: Vec<&str> = ROUTES
        .iter()
        .filter(|(tool, _, _)| *tool == name)
        .map(|(_, op, _)| *op)
        .collect();
    let mut properties = properties;
    properties
        .as_object_mut()
        .expect("properties is an object")
        .insert("op".into(), json!({ "type": "string", "enum": ops }));
    let mut required_list = vec!["op"];
    required_list.extend_from_slice(required);
    tool(
        name,
        description,
        json!({ "type": "object", "properties": properties, "required": required_list }),
    )
}

fn compact_tool_list() -> Value {
    let id64 = json!({ "type": "string", "minLength": 64, "maxLength": 64 });
    let strings = json!({ "type": "array", "items": { "type": "string" } });
    json!({
        "tools": [
            tool("status", "Start here. Sync state plus the unified coordination lifecycle (work intent → conflict → resolver → done) and `next_actions`: each is a ready `tool` + `args` call (replace <placeholders>) with the actor who owes it. Read-only.", json!({
                "type": "object",
                "properties": {
                    "agent": { "type": "string", "description": "Identity to plan for; defaults to FEANORFS_AGENT or human" },
                    "wait_seconds": { "type": "integer", "minimum": 0, "maximum": 600, "description": "Block until your own next actions change (a decision arrives, your edits land) instead of polling" }
                }
            })),
            tool("send", "Send an encrypted signal tied to a snapshot. Everyone in the workspace can read it; identity is advisory. Never send credentials or .env values.", json!({
                "type": "object",
                "properties": {
                    "from": { "type": "string" },
                    "to": { "type": "string", "description": "Agent name, * to broadcast, or cap:<capability> for the one agent advertising it" },
                    "kind": { "type": "string", "enum": ["request", "status", "result", "blocked"] },
                    "body": { "type": "string", "minLength": 1, "maxLength": 8192 },
                    "about_snapshot": { "type": "string" },
                    "about_workspace": { "type": "string", "description": "Peer workspace the referenced snapshot belongs to" },
                    "reply_to": { "type": "string" }
                },
                "required": ["to", "kind", "body"]
            })),
            tool("inbox", "Read signals addressed to you or *. Pass the previous `cursor` as `after`; `cursor_reset` means older signals may be missed.", json!({
                "type": "object",
                "properties": {
                    "for": { "type": "string" },
                    "after": { "type": "string" },
                    "limit": { "type": "integer", "minimum": 1, "maximum": 1000 }
                }
            })),
            op_tool("agent", "Isolated agent worktrees. spawn{name}; status{name} previews changes; refresh{name} pulls untouched paths; land{name} publishes clean changes and registers conflicts; capabilities{agent?,announce?} lists who can do what or announces your machine's capabilities (route requests with send to=\"cap:<capability>\").", json!({
                "name": { "type": "string" },
                "agent": { "type": "string" },
                "announce": { "type": "array", "items": { "type": "string" }, "description": "capabilities: complete set to announce" },
                "no_sync": { "type": "boolean" },
                "replace": { "type": "boolean" },
                "clean": { "type": "boolean" },
                "propose": { "type": "boolean" }
            }), &[]),
            op_tool("work", "Scope before you edit (advisory, never access control). Simplest: claim{paths} before editing (waits for the decision), done{summary?,verification_status?} when finished (waits for your edits to land, settles, completes). Fine-grained: propose{task_id,sequence,paths}; decide{proposal_message_id,kind=accept|reject|narrow|order|accept_overlap,reason?,paths?}; amend/yield/settle/complete/block{task_id,intent_message_id,sequence,…}; status; guard{paths} says whether paths are safe to write.", json!({
                "task_id": { "type": "string", "maxLength": 128 },
                "agent": { "type": "string" },
                "from": { "type": "string" },
                "to": { "type": "string" },
                "sequence": { "type": "integer", "minimum": 1 },
                "causal_base": { "type": "string" },
                "coordinator": { "type": "string" },
                "paths": strings,
                "concerns": strings,
                "dependencies": strings,
                "capabilities": strings,
                "about_snapshot": { "type": "string" },
                "proposal_message_id": id64,
                "intent_message_id": id64,
                "kind": { "type": "string", "enum": ["accept", "reject", "narrow", "order", "accept_overlap"] },
                "reason": { "type": "string", "maxLength": 512 },
                "after": { "type": "string" },
                "overlap": { "type": "array", "items": { "type": "object" } },
                "inspected_snapshot": id64,
                "verification": {
                    "type": "object",
                    "properties": {
                        "status": { "type": "string", "enum": ["passed", "failed", "skipped"] },
                        "summary": { "type": "string", "maxLength": 512 }
                    },
                    "required": ["status", "summary"]
                },
                "outcome": { "type": "string", "maxLength": 512 },
                "require_scope": { "type": "boolean", "description": "guard: also deny paths outside your accepted scope" },
                "wait_seconds": { "type": "integer", "minimum": 0, "maximum": 600, "description": "claim/done: how long to wait" },
                "summary": { "type": "string", "maxLength": 512, "description": "done: one-line outcome" },
                "verification_status": { "type": "string", "enum": ["passed", "failed", "skipped"], "description": "done: verification you actually ran" }
            }), &[]),
            op_tool("conflicts", "Pending file conflicts. list; keep{path,keep=local|cloud|both|file,file?} records your choice (edit first for file); materialize{about_snapshot?,paths?} writes read-only legs. Never merges content.", json!({
                "path": { "type": "string" },
                "keep": { "type": "string", "enum": ["local", "cloud", "both", "file"] },
                "file": { "type": "string" },
                "about_snapshot": { "type": "string" },
                "paths": strings
            }), &[]),
            op_tool("resolve", "Exact automatic conflict resolution, last resort after scoping. Usual order: prepare{path,prevention} → materialize{job_id} → put{job_id,base64} → submit{job_id,result} → apply{job_id}. Humans: answer/publish_answer{job_id,option}. Cross-machine: assign/reply/revoke{job_id}, protocol_status. Submit never applies.", json!({
                "path": { "type": "string" },
                "prevention": {
                    "type": "object",
                    "properties": {
                        "type": { "type": "string", "enum": ["exhausted", "violated"] },
                        "detail": { "type": "string", "minLength": 1, "maxLength": 1024 }
                    },
                    "required": ["type", "detail"],
                    "additionalProperties": false
                },
                "job_id": { "type": "string" },
                "base64": { "type": "string" },
                "result": { "type": "object", "description": "Full ResolutionResult document" },
                "option": { "type": "string", "enum": ["defer", "keep_unresolved", "submit_candidate"] },
                "candidate_base64": { "type": "string" },
                "superseded": { "type": "boolean" },
                "rebuild": { "type": "boolean" }
            }), &[]),
            op_tool("integrator", "One temporary integrator per batch. Dispatcher: assign{about_snapshot,candidates,task_summary,required_capabilities?}, status, revoke{assignment_id,reason}, resume. Candidate: reply{kind=accept|result|blocked,…}; the engine binds every protocol id and refuses superseded attempts.", json!({
                "about_snapshot": { "type": "string" },
                "candidates": {
                    "type": "array",
                    "items": {
                        "type": "object",
                        "properties": {
                            "name": { "type": "string" },
                            "capabilities": strings,
                            "enabled": { "type": "boolean" },
                            "available": { "type": "boolean" }
                        },
                        "required": ["name"]
                    },
                    "maxItems": 64
                },
                "required_capabilities": strings,
                "conflict_authors": strings,
                "excluded": strings,
                "task_summary": { "type": "string", "maxLength": 1024 },
                "ack_timeout_ms": { "type": "integer", "minimum": 0 },
                "assignment_id": { "type": "string" },
                "reason": { "type": "string", "maxLength": 512 },
                "fallback_on_blocked": { "type": "boolean" },
                "agent": { "type": "string" },
                "kind": { "type": "string", "enum": ["accept", "result", "blocked"] },
                "state": { "type": "string", "enum": ["completed", "blocked", "requires_human", "cancelled"] },
                "outcome": { "type": "string" },
                "verification": {
                    "type": "object",
                    "properties": {
                        "status": { "type": "string", "enum": ["passed", "failed", "unknown"] },
                        "summary": { "type": "string" }
                    },
                    "required": ["status", "summary"]
                },
                "inspected_snapshot": { "type": "string" },
                "landed_paths": { "type": "integer", "minimum": 0 },
                "resolved_conflicts": { "type": "integer", "minimum": 0 },
                "remaining_conflicts": { "type": "integer", "minimum": 0 },
                "risks": strings,
                "decision_required": { "type": "string" }
            }), &[]),
            op_tool("history", "Workspace snapshot history. log{limit?}; undo{snapshot_id} restores a reachable snapshot as a new snapshot.", json!({
                "limit": { "type": "integer", "minimum": 0, "maximum": 1000 },
                "snapshot_id": { "type": "string", "minLength": 8 }
            }), &[]),
            tool("peer_status", "Linked peer workspaces and recent peer events. Local-only: never contacts a peer. Credential-looking paths are redacted from peer views by default; this is a client-side default, not a key boundary.", json!({
                "type": "object",
                "properties": {}
            })),
            tool("peer_ls", "List one directory in a linked peer workspace without a checkout. Redacts credential-looking paths.", json!({
                "type": "object",
                "properties": {
                    "alias": { "type": "string" },
                    "prefix": { "type": "string" },
                    "at": { "type": "string", "description": "Snapshot id; defaults to the peer head" }
                },
                "required": ["alias"]
            })),
            tool("peer_find", "Glob-search paths in a linked peer workspace without a checkout. `*`/`?` stay in one component; `**` spans directories. Redacts credential-looking paths.", json!({
                "type": "object",
                "properties": {
                    "alias": { "type": "string" },
                    "glob": { "type": "string" },
                    "at": { "type": "string" },
                    "limit": { "type": "integer", "minimum": 1, "maximum": 1000 }
                },
                "required": ["alias", "glob"]
            })),
            tool("peer_grep", "Search file contents in a linked peer workspace without a checkout. Literal substring, bounded by matches/files/bytes. Redacts credential-looking paths.", json!({
                "type": "object",
                "properties": {
                    "alias": { "type": "string" },
                    "pattern": { "type": "string", "minLength": 1 },
                    "path": { "type": "string", "description": "Only paths under this prefix" },
                    "at": { "type": "string" },
                    "limit": { "type": "integer", "minimum": 1, "maximum": 1000 }
                },
                "required": ["alias", "pattern"]
            })),
            tool("peer_cat", "Read one file from a linked peer workspace without a checkout. Credential-looking paths need allow_secrets.", json!({
                "type": "object",
                "properties": {
                    "alias": { "type": "string" },
                    "path": { "type": "string" },
                    "at": { "type": "string" },
                    "allow_secrets": { "type": "boolean", "description": "Override the default redaction for credential-looking paths" }
                },
                "required": ["alias", "path"]
            })),
            tool("peer_diff", "Changed paths or a unified patch for a linked peer. Defaults to the peer head against its first parent; since selects a baseline; wip diffs uncommitted work since the peer's Git baseline anchor.", json!({
                "type": "object",
                "properties": {
                    "alias": { "type": "string" },
                    "path": { "type": "string", "description": "File path for a unified patch; omitted lists changed paths" },
                    "since": { "type": "string" },
                    "wip": { "type": "boolean" }
                },
                "required": ["alias"]
            })),
            tool("flow", "Render the fleet flow graph (nodes and directed edges) from the local manifest and peer registry. Read-only and deterministic.", json!({
                "type": "object",
                "properties": {}
            })),
            tool("disk", "Report local storage held by the working tree, agent worktrees, object cache, and private hub blobs. Read-only.", json!({
                "type": "object",
                "properties": {}
            })),
        ]
    })
}

fn tool(name: &str, description: &str, mut schema: Value) -> Value {
    if let Some(object) = schema.as_object_mut() {
        object.insert("additionalProperties".into(), Value::Bool(false));
    }
    json!({
        "name": name,
        "description": description,
        "inputSchema": schema
    })
}

fn agent_identity(explicit: Option<&str>) -> String {
    explicit
        .map(str::to_string)
        .or_else(|| std::env::var("FEANORFS_AGENT").ok())
        .filter(|value| !value.trim().is_empty())
        .unwrap_or_else(|| "human".to_string())
}

async fn dispatch(current_dir: &Path, method: &str, params: &Value) -> anyhow::Result<Value> {
    match method {
        "initialize" => Ok(json!({
            "protocolVersion": PROTOCOL_VERSION,
            "capabilities": { "tools": {} },
            "serverInfo": { "name": "feanorfs", "version": env!("CARGO_PKG_VERSION") }
        })),
        "tools/list" => Ok(tool_list()),
        "tools/call" => {
            let params: ToolsCallParams = parse_params("tools/call", params)?;
            let result = call_tool(current_dir, &params.name, &params.arguments).await?;
            Ok(mcp_tool_result(result)?)
        }
        // Legacy direct RPC (MCP-1 compat)
        other => call_tool(current_dir, other, params).await,
    }
}

fn mcp_tool_result(result: Value) -> anyhow::Result<Value> {
    let text = serde_json::to_string(&result)?;
    Ok(json!({
        "content": [{ "type": "text", "text": text }],
        "structuredContent": result
    }))
}

async fn call_tool(current_dir: &Path, tool: &str, params: &Value) -> anyhow::Result<Value> {
    let (tool, routed) = route_compact(tool, params)?;
    let (tool, params) = (tool.as_str(), &routed);
    let control_root = super::agent::control_workspace_root(current_dir)?;
    let config = load_config(&control_root)?;
    let db = crate::open_client_db(&control_root).await?;
    let api = crate::open_api_client(&control_root, &config).await?;
    let ctx = SyncCtx::from_config(&api, &db, &control_root, &config)?;
    let pw = config.encryption_password.as_deref();

    match tool {
        "status" => {
            let params: StatusParams = parse_params(tool, params)?;
            let agent = agent_identity(params.agent.as_deref());
            let sync = match feanorfs_client::do_status(
                &api,
                &db,
                &control_root,
                &config.workspace_id,
                pw,
            )
            .await
            {
                Ok(status) => compact_sync_status(status),
                Err(error) => json!({ "error": format!("{error:#}") }),
            };
            let coordination = match params.wait_seconds.filter(|seconds| *seconds > 0) {
                Some(seconds) => {
                    feanorfs_client::coordination_status_wait(
                        &ctx,
                        &agent,
                        std::time::Duration::from_secs(seconds),
                    )
                    .await?
                }
                None => feanorfs_client::coordination_status(&ctx, &agent).await?,
            };
            Ok(json!({ "sync": sync, "coordination": coordination }))
        }
        "work_claim" => {
            let input: feanorfs_common::ClaimInput = parse_params(tool, params)?;
            let agent = agent_identity(input.agent.as_deref());
            let result = feanorfs_client::claim_scope(
                &ctx,
                &agent,
                &input.paths,
                input.coordinator.as_deref(),
                feanorfs_client::bounded_wait(input.wait_seconds),
            )
            .await?;
            Ok(serde_json::to_value(result)?)
        }
        "work_done" => {
            let input: feanorfs_common::DoneInput = parse_params(tool, params)?;
            let agent = agent_identity(input.agent.as_deref());
            let result = feanorfs_client::finish_work(
                &ctx,
                &agent,
                input.summary.as_deref(),
                input.verification_status,
                feanorfs_client::bounded_wait(input.wait_seconds),
            )
            .await?;
            Ok(serde_json::to_value(result)?)
        }
        "work_guard" => {
            let input: feanorfs_common::GuardInput = parse_params(tool, params)?;
            let agent = agent_identity(input.agent.as_deref());
            let result =
                feanorfs_client::guard_paths(&ctx, &agent, &input.paths, input.require_scope)
                    .await?;
            Ok(serde_json::to_value(result)?)
        }
        "agent_capabilities" => {
            let input: feanorfs_common::CapabilitiesInput = parse_params(tool, params)?;
            let agent = agent_identity(input.agent.as_deref());
            let roster = feanorfs_client::capabilities(&ctx, &agent, input.announce).await?;
            Ok(serde_json::to_value(roster)?)
        }
        "integrator_reply" => {
            let input: feanorfs_common::IntegratorReplyInput = parse_params(tool, params)?;
            let agent = agent_identity(input.agent.as_deref());
            let result = feanorfs_client::integrator_reply(&ctx, &agent, input).await?;
            Ok(serde_json::to_value(result)?)
        }
        "agent_spawn" => {
            let params: AgentSpawnParams = parse_params(tool, params)?;
            let count = spawn_agent(
                &control_root,
                &db,
                &api,
                &config.workspace_id,
                &params.name,
                pw,
                params.no_sync,
                params.replace,
            )
            .await?;
            Ok(json!({ "files_copied": count }))
        }
        "agent_check" => {
            let params: NameParams = parse_params(tool, params)?;
            let r = check_agent(
                &control_root,
                &db,
                &api,
                &config.workspace_id,
                &params.name,
                pw,
            )
            .await?;
            Ok(serde_json::to_value(r)?)
        }
        "agent_refresh" => {
            let params: NameParams = parse_params(tool, params)?;
            let r = refresh_agent(
                &control_root,
                &db,
                &api,
                &config.workspace_id,
                &params.name,
                pw,
            )
            .await?;
            Ok(serde_json::to_value(r)?)
        }
        "agent_land" => {
            let params: AgentLandParams = parse_params(tool, params)?;
            let r = land_agent(
                &control_root,
                &db,
                &api,
                &config.workspace_id,
                &params.name,
                pw,
                params.clean,
                params.propose,
            )
            .await?;
            Ok(serde_json::to_value(r)?)
        }
        "conflicts_list" => {
            let _: EmptyParams = parse_params(tool, params)?;
            let records = db.list_conflict_records().await?;
            Ok(serde_json::to_value(records)?)
        }
        "conflicts_keep" => {
            let params: ConflictsKeepParams = parse_params(tool, params)?;
            let keep = match params.keep.as_str() {
                "local" => ResolveKeep::Local,
                "cloud" => ResolveKeep::Cloud,
                "both" => ResolveKeep::Both,
                "file" => ResolveKeep::File,
                other => anyhow::bail!("unknown keep value: {other}"),
            };
            let file_source = params.file.as_deref().map(|source| {
                let source = PathBuf::from(source);
                if source.is_absolute() {
                    source
                } else {
                    control_root.join(source)
                }
            });
            if matches!(keep, ResolveKeep::File) && file_source.is_none() {
                anyhow::bail!("conflicts_keep with keep=file requires a `file` param");
            }
            feanorfs_client::conflicts::resolve_conflict(
                &ctx,
                &params.path,
                keep,
                file_source.as_deref(),
            )
            .await?;
            Ok(json!({ "resolved": params.path }))
        }
        "sync_status" => {
            let _: EmptyParams = parse_params(tool, params)?;
            let r = feanorfs_client::do_status(&api, &db, &control_root, &config.workspace_id, pw)
                .await?;
            Ok(compact_sync_status(r))
        }
        "workspace_log" => {
            let params: WorkspaceLogParams = parse_params(tool, params)?;
            let limit = params
                .limit
                .map(|value| usize::try_from(value).unwrap_or(usize::MAX))
                .unwrap_or(20);
            let result = feanorfs_agent_core::history::log(&ctx, limit).await?;
            Ok(serde_json::to_value(result)?)
        }
        "workspace_undo" => {
            let params: WorkspaceUndoParams = parse_params(tool, params)?;
            let result = feanorfs_agent_core::history::undo(&ctx, &params.snapshot_id).await?;
            Ok(serde_json::to_value(result)?)
        }
        "agent_send" => {
            let params: AgentSendParams = parse_params(tool, params)?;
            let kind = match params.kind.as_str() {
                "request" => AgentMessageKind::Request,
                "status" => AgentMessageKind::Status,
                "result" => AgentMessageKind::Result,
                "blocked" => AgentMessageKind::Blocked,
                _ => anyhow::bail!("kind must be request, status, result, or blocked"),
            };
            let result = feanorfs_agent_core::send_message(
                &ctx,
                AgentMessageInput {
                    to: params.to,
                    kind,
                    body: params.body,
                    about_snapshot: params.about_snapshot,
                    about_workspace: params.about_workspace,
                    reply_to: params.reply_to,
                    from: Some(agent_identity(params.from.as_deref())),
                },
            )
            .await?;
            Ok(serde_json::to_value(result)?)
        }
        "agent_inbox" => {
            let params: AgentInboxParams = parse_params(tool, params)?;
            let recipient = agent_identity(params.recipient.as_deref());
            let limit = params
                .limit
                .map(|value| usize::try_from(value).unwrap_or(50))
                .unwrap_or(50);
            let result = feanorfs_agent_core::inbox(
                &ctx,
                AgentInboxQuery {
                    recipient,
                    after: params.after,
                    limit,
                },
            )
            .await?;
            Ok(serde_json::to_value(result)?)
        }
        "integrator_assign" => {
            let input: feanorfs_client::IntegratorAssignInput = parse_params(tool, params)?;
            let result = feanorfs_client::integrator_assign(&ctx, input).await?;
            Ok(serde_json::to_value(result)?)
        }
        "integrator_status" => {
            let params: IntegratorStatusParams = parse_params(tool, params)?;
            let result =
                feanorfs_client::integrator_status(&ctx, params.assignment_id.as_deref()).await?;
            Ok(serde_json::to_value(result)?)
        }
        "integrator_revoke" => {
            let params: IntegratorRevokeParams = parse_params(tool, params)?;
            let result =
                feanorfs_client::integrator_revoke(&ctx, &params.assignment_id, &params.reason)
                    .await?;
            Ok(serde_json::to_value(result)?)
        }
        "integrator_resume" => {
            let params: IntegratorResumeParams = parse_params(tool, params)?;
            let result = feanorfs_client::integrator_resume(
                &ctx,
                feanorfs_client::IntegratorObserveOptions {
                    ack_timeout_ms: params.ack_timeout_ms,
                    fallback_on_blocked: params.fallback_on_blocked,
                },
            )
            .await?;
            Ok(serde_json::to_value(result)?)
        }
        "conflict_materialize" => {
            let params: ConflictMaterializeParams = parse_params(tool, params)?;
            let about = match params.about_snapshot {
                Some(snapshot) => snapshot,
                None => ctx
                    .api
                    .get_head(ctx.workspace_id())
                    .await?
                    .context("workspace has no snapshot to materialize conflicts from")?,
            };
            let result =
                feanorfs_client::materialize_conflicts(&ctx, &about, &params.paths).await?;
            Ok(serde_json::to_value(result)?)
        }
        "work_propose" => {
            let input: feanorfs_common::WorkProposeInput = parse_params(tool, params)?;
            let result = feanorfs_agent_core::work::work_propose(&ctx, input).await?;
            Ok(serde_json::to_value(result)?)
        }
        "work_decide" => {
            let input: feanorfs_common::WorkDecideInput = parse_params(tool, params)?;
            let result = feanorfs_agent_core::work::work_decide(&ctx, input).await?;
            Ok(serde_json::to_value(result)?)
        }
        "work_amend" => {
            let input: feanorfs_common::WorkAmendInput = parse_params(tool, params)?;
            let result = feanorfs_agent_core::work::work_amend(&ctx, input).await?;
            Ok(serde_json::to_value(result)?)
        }
        "work_yield" => {
            let input: feanorfs_common::WorkYieldInput = parse_params(tool, params)?;
            let result = feanorfs_agent_core::work::work_yield(&ctx, input).await?;
            Ok(serde_json::to_value(result)?)
        }
        "work_settle" => {
            let input: feanorfs_common::WorkSettleInput = parse_params(tool, params)?;
            let result = feanorfs_agent_core::work::work_settle(&ctx, input).await?;
            Ok(serde_json::to_value(result)?)
        }
        "work_complete" => {
            let input: feanorfs_common::WorkCompleteInput = parse_params(tool, params)?;
            let result = feanorfs_agent_core::work::work_complete(&ctx, input).await?;
            Ok(serde_json::to_value(result)?)
        }
        "work_block" => {
            let input: feanorfs_common::WorkBlockInput = parse_params(tool, params)?;
            let result = feanorfs_agent_core::work::work_block(&ctx, input).await?;
            Ok(serde_json::to_value(result)?)
        }
        "work_status" => {
            let _params: WorkStatusParams = parse_params(tool, params)?;
            let result = feanorfs_agent_core::work::work_status(
                &ctx,
                feanorfs_common::WorkStatusInput::default(),
            )
            .await?;
            Ok(serde_json::to_value(result)?)
        }
        "resolution_prepare" => {
            let params: ResolutionPrepareParams = parse_params(tool, params)?;
            let job =
                feanorfs_agent_core::prepare_resolution_job(&ctx, &params.path, params.prevention)
                    .await?;
            Ok(serde_json::to_value(job)?)
        }
        "resolution_status" => {
            let params: ResolutionStatusParams = parse_params(tool, params)?;
            let projection =
                feanorfs_agent_core::resolution_status(&ctx, params.job_id.as_deref()).await?;
            Ok(serde_json::to_value(projection)?)
        }
        "resolution_submit" => {
            let params: ResolutionSubmitParams = parse_params(tool, params)?;
            let result =
                feanorfs_agent_core::submit_resolution_result(&ctx, &params.job_id, params.result)
                    .await?;
            Ok(serde_json::to_value(result)?)
        }
        "resolution_apply" => {
            let params: ResolutionApplyParams = parse_params(tool, params)?;
            let outcome = feanorfs_agent_core::apply_resolution_job(&ctx, &params.job_id).await?;
            Ok(serde_json::to_value(outcome)?)
        }
        "resolution_materialize" => {
            let params: ResolutionJobIdParams = parse_params(tool, params)?;
            let legs =
                feanorfs_agent_core::materialize_resolution_legs(&ctx, &params.job_id).await?;
            let mapped: Vec<serde_json::Value> = legs
                .into_iter()
                .map(|(role, path)| {
                    serde_json::to_value(&path)
                        .map(|path| serde_json::json!({ "role": role.as_str(), "path": path }))
                })
                .collect::<serde_json::Result<_>>()?;
            Ok(serde_json::Value::Array(mapped))
        }
        "resolution_put" => {
            let params: ResolutionPutParams = parse_params(tool, params)?;
            let bytes = decode_candidate_base64(&params.base64)?;
            let descriptor =
                feanorfs_agent_core::put_resolution_candidate(&ctx, &params.job_id, &bytes).await?;
            Ok(serde_json::to_value(descriptor)?)
        }
        "resolution_answer" => {
            let params: ResolutionAnswerParams = parse_params(tool, params)?;
            let answer = build_mcp_human_answer(
                &ctx,
                &params.job_id,
                params.option,
                params.candidate_base64.as_deref(),
            )
            .await?;
            let recorded = feanorfs_agent_core::answer_resolution(&ctx, answer).await?;
            Ok(serde_json::to_value(recorded)?)
        }
        "resolution_defer" => {
            let params: ResolutionJobIdParams = parse_params(tool, params)?;
            feanorfs_agent_core::defer_resolution(&ctx, &params.job_id).await?;
            Ok(serde_json::Value::Null)
        }
        "resolution_protocol_status" => {
            let params: ResolutionProtocolStatusParams = parse_params(tool, params)?;
            let status =
                feanorfs_agent_core::resolution_protocol_status(&ctx, params.rebuild).await?;
            Ok(serde_json::to_value(status)?)
        }
        "resolution_assign" => {
            let params: ResolutionJobIdParams = parse_params(tool, params)?;
            let message_id =
                feanorfs_agent_core::send_resolution_assignment(&ctx, &params.job_id).await?;
            Ok(json!({ "message_id": message_id }))
        }
        "resolution_reply" => {
            let params: ResolutionJobIdParams = parse_params(tool, params)?;
            let message_id =
                feanorfs_agent_core::send_resolution_result(&ctx, &params.job_id).await?;
            Ok(json!({ "message_id": message_id }))
        }
        "resolution_revoke" => {
            let params: ResolutionRevokeParams = parse_params(tool, params)?;
            let message_id = feanorfs_agent_core::send_resolution_revoke(
                &ctx,
                &params.job_id,
                params.superseded,
            )
            .await?;
            Ok(json!({ "message_id": message_id }))
        }
        "resolution_publish_answer" => {
            let params: ResolutionAnswerParams = parse_params(tool, params)?;
            let mut answer = build_mcp_human_answer(
                &ctx,
                &params.job_id,
                params.option,
                params.candidate_base64.as_deref(),
            )
            .await?;
            if matches!(
                answer.chosen_option,
                feanorfs_common::HumanResolutionOption::SubmitCandidate
            ) {
                // The `ffres1` profile requires verification evidence; the
                // answering machine cannot fabricate engine evidence, so the
                // published answer carries an explicit Unknown status (the
                // candidate descriptor itself was engine-validated by the
                // `put` step above).
                answer.verification = Some(feanorfs_common::VerificationSummary {
                    status: feanorfs_common::VerificationStatus::Unknown,
                    summary: "human submit_candidate answer; engine inline verification \
                              not executed on this machine"
                        .to_string(),
                    ..Default::default()
                });
            }
            feanorfs_common::validate_human_resolution_answer(&answer)?;
            let message_id = feanorfs_agent_core::send_human_answer(&ctx, &answer).await?;
            Ok(json!({ "message_id": message_id }))
        }
        "peer_status" => {
            let _: EmptyParams = parse_params(tool, params)?;
            Ok(serde_json::to_value(super::peer::status_view().await?)?)
        }
        "peer_ls" => {
            let params: PeerLsParams = parse_params(tool, params)?;
            let view = super::peer::dir_view(
                &control_root,
                &params.alias,
                params.prefix.as_deref(),
                params.at.as_deref(),
            )
            .await?;
            Ok(serde_json::to_value(view)?)
        }
        "peer_find" => {
            let params: PeerFindParams = parse_params(tool, params)?;
            let limit = params
                .limit
                .map(|value| usize::try_from(value).unwrap_or(usize::MAX))
                .unwrap_or(200);
            let view = super::peer::find_view(
                &control_root,
                &params.alias,
                &params.glob,
                params.at.as_deref(),
                limit,
            )
            .await?;
            Ok(serde_json::to_value(view)?)
        }
        "peer_grep" => {
            let params: PeerGrepParams = parse_params(tool, params)?;
            let limit = params
                .limit
                .map(|value| usize::try_from(value).unwrap_or(usize::MAX))
                .unwrap_or(100)
                .max(1);
            let view = super::peer::grep_view(
                &control_root,
                &params.alias,
                &params.pattern,
                params.path.as_deref(),
                params.at.as_deref(),
                limit,
            )
            .await?;
            Ok(serde_json::to_value(view)?)
        }
        "peer_cat" => {
            let params: PeerCatParams = parse_params(tool, params)?;
            let view = super::peer::cat_view(
                &control_root,
                &params.alias,
                &params.path,
                params.at.as_deref(),
                params.allow_secrets,
            )
            .await?;
            Ok(serde_json::to_value(view)?)
        }
        "peer_diff" => {
            let params: PeerDiffParams = parse_params(tool, params)?;
            let view = super::peer::diff_view(
                &control_root,
                &params.alias,
                params.path.as_deref(),
                params.since.as_deref(),
                params.wip,
            )
            .await?;
            Ok(serde_json::to_value(view)?)
        }
        "flow" => {
            let _: EmptyParams = parse_params(tool, params)?;
            Ok(serde_json::to_value(super::peer::flow_view_data().await?)?)
        }
        "disk" => {
            let _: EmptyParams = parse_params(tool, params)?;
            let usage = feanorfs_agent_core::disk::measure_disk_usage(&control_root)?;
            Ok(serde_json::to_value(usage)?)
        }
        other => anyhow::bail!("unknown method: {other}"),
    }
}

/// Decodes bounded base64 candidate bytes; anything over the engine's
/// 64 MiB plaintext bound fails closed before the engine call.
fn decode_candidate_base64(encoded: &str) -> anyhow::Result<Vec<u8>> {
    use base64::Engine as _;
    let bytes = base64::engine::general_purpose::STANDARD
        .decode(encoded)
        .map_err(|error| anyhow::anyhow!("invalid candidate base64: {error}"))?;
    anyhow::ensure!(
        bytes.len() as u64 <= feanorfs_common::RESOLUTION_MAX_CANDIDATE_BYTES,
        "candidate base64 exceeds the 64 MiB bound"
    );
    Ok(bytes)
}

/// Builds one human answer bound to the exact current escalation: every
/// identity field (job, assignment, attempt, fingerprint, question
/// generation) is read from the bounded `resolution_status` projection so a
/// stale answer is impossible by construction. A `submit_candidate` answer
/// first records the engine-owned candidate via `put_resolution_candidate`;
/// verification evidence is left `None` and the engine's answer path runs
/// the inline verification.
async fn build_mcp_human_answer(
    ctx: &SyncCtx<'_>,
    job_id: &str,
    option: feanorfs_common::HumanResolutionOption,
    candidate_base64: Option<&str>,
) -> anyhow::Result<feanorfs_common::HumanResolutionAnswer> {
    let projection = feanorfs_agent_core::resolution_status(ctx, Some(job_id)).await?;
    let job = projection
        .jobs
        .iter()
        .find(|job| job.job_id == job_id)
        .with_context(|| format!("unknown resolution job {job_id}; answer refused"))?;
    let candidate = match candidate_base64 {
        Some(encoded) => {
            let bytes = decode_candidate_base64(encoded)?;
            Some(feanorfs_agent_core::put_resolution_candidate(ctx, job_id, &bytes).await?)
        }
        None => None,
    };
    Ok(feanorfs_common::HumanResolutionAnswer {
        schema_version: feanorfs_common::RESOLUTION_SCHEMA_VERSION,
        job_id: job.job_id.clone(),
        assignment_id: job.assignment_id.clone(),
        attempt: job.attempt,
        conflict_fingerprint: job.conflict_fingerprint.clone(),
        question_generation: job.question_generation,
        chosen_option: option,
        candidate,
        verification: None,
    })
}

fn compact_sync_status(status: StatusResult) -> Value {
    json!({
        "mirror_state": status.mirror_state,
        "reported_at_ms": status.reported_at_ms,
        "continuous": status.continuous,
        "resolution": status.resolution,
        "next_actions": feanorfs_common::tray_contract::activity_commands(status.continuous, status.resolution),
        "local_file_count": status.local_files.len(),
        "upload_required": status.upload_required,
        "download_required": status
            .download_required
            .into_iter()
            .map(|file| file.path)
            .collect::<Vec<_>>(),
        "delete_local": status.delete_local,
        "pending_conflicts": status.pending_conflicts,
        "offline_backlog": status.offline_backlog,
        "server_rollback_warning": status.server_rollback_warning,
        "skipped_symlink_count": status.skipped_symlinks.len(),
        "git_baseline_mismatch": status.git_baseline_mismatch,
    })
}

#[cfg(test)]
mod tests {
    use super::{
        agent_identity, compact_sync_status, compact_tool_list, legacy_tool_list, mcp_tool_result,
        parse_params, response_error_code, route_compact, AgentInboxParams, AgentSendParams,
        EmptyParams, IntegratorResumeParams, PeerCatParams, PeerDiffParams, PeerFindParams,
        PeerGrepParams, PeerLsParams, ToolsCallParams, ROUTES,
    };
    use feanorfs_client::{MirrorState, StatusResult};
    use feanorfs_common::FileState;
    use serde_json::json;
    use std::collections::HashMap;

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

    #[test]
    fn compact_list_exposes_every_tool_and_routes_every_operation() {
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
        let legacy = legacy_tool_list();
        let legacy_names: Vec<&str> = legacy["tools"]
            .as_array()
            .unwrap()
            .iter()
            .map(|tool| tool["name"].as_str().unwrap())
            .collect();
        for name in &legacy_names {
            let reachable = ROUTES.iter().any(|(_, _, handler)| handler == name)
                || matches!(*name, "agent_send" | "agent_inbox" | "sync_status");
            assert!(reachable, "legacy tool {name} has no compact route");
        }
        for (_, _, handler) in ROUTES {
            assert!(
                legacy_names.contains(handler)
                    || matches!(
                        *handler,
                        "work_guard"
                            | "work_claim"
                            | "work_done"
                            | "integrator_reply"
                            | "agent_capabilities"
                    ),
                "route {handler} has no handler"
            );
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
        let list = legacy_tool_list();
        let tools = list["tools"].as_array().unwrap();
        let send = tools
            .iter()
            .find(|tool| tool["name"] == "agent_send")
            .expect("agent_send tool must be declared");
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
            .find(|tool| tool["name"] == "agent_inbox")
            .expect("agent_inbox tool must be declared");
        let inbox_schema = &inbox["inputSchema"];
        assert_eq!(inbox_schema["additionalProperties"], false);
        assert_eq!(inbox_schema["properties"]["limit"]["maximum"], 1000);
        assert!(inbox_schema["properties"]["for"].is_object());
        assert!(inbox_schema["properties"]["after"].is_object());
        assert!(
            inbox_schema.get("required").is_none(),
            "agent_inbox has no required parameters"
        );
    }

    #[test]
    fn explicit_agent_identity_uses_human_for_blank_values() {
        assert_eq!(agent_identity(Some("mac-test")), "mac-test");
        assert_eq!(agent_identity(Some("")), "human");
    }

    #[test]
    fn resolution_tools_are_bounded_and_submit_never_applies() {
        use super::{
            ResolutionAnswerParams, ResolutionApplyParams, ResolutionJobIdParams,
            ResolutionPrepareParams, ResolutionProtocolStatusParams, ResolutionPutParams,
            ResolutionRevokeParams, ResolutionStatusParams,
        };
        let list = super::legacy_tool_list();
        let tools = list["tools"].as_array().unwrap();

        let prepare = tools
            .iter()
            .find(|tool| tool["name"] == "resolution_prepare")
            .expect("resolution_prepare tool must be declared");
        let prepare_schema = &prepare["inputSchema"];
        assert_eq!(prepare_schema["additionalProperties"], false);
        assert_eq!(
            prepare_schema["properties"]["prevention"]["properties"]["type"]["enum"],
            json!(["exhausted", "violated"])
        );
        assert_eq!(prepare_schema["required"], json!(["path", "prevention"]));
        assert!(
            prepare["description"]
                .as_str()
                .unwrap()
                .contains("without changing the worktree"),
            "prepare description must state read-only semantics"
        );

        let submit = tools
            .iter()
            .find(|tool| tool["name"] == "resolution_submit")
            .expect("resolution_submit tool must be declared");
        let submit_schema = &submit["inputSchema"];
        assert_eq!(submit_schema["additionalProperties"], false);
        assert_eq!(submit_schema["required"], json!(["job_id", "result"]));
        assert!(
            submit["description"]
                .as_str()
                .unwrap()
                .contains("NEVER applies"),
            "submit description must state that submission never applies"
        );

        let apply = tools
            .iter()
            .find(|tool| tool["name"] == "resolution_apply")
            .expect("resolution_apply tool must be declared");
        assert!(apply["description"]
            .as_str()
            .unwrap()
            .contains("guarded publication"));

        let status = tools
            .iter()
            .find(|tool| tool["name"] == "resolution_status")
            .expect("resolution_status tool must be declared");
        assert!(status["description"]
            .as_str()
            .unwrap()
            .contains("ids/state/counts only"));

        // The new protocol/answer tools are declared with strict bounded
        // schemas.
        for name in [
            "resolution_materialize",
            "resolution_put",
            "resolution_answer",
            "resolution_defer",
            "resolution_protocol_status",
            "resolution_assign",
            "resolution_reply",
            "resolution_revoke",
            "resolution_publish_answer",
        ] {
            let entry = tools
                .iter()
                .find(|tool| tool["name"] == name)
                .unwrap_or_else(|| panic!("{name} tool must be declared"));
            assert_eq!(entry["inputSchema"]["additionalProperties"], false);
        }
        let answer = tools
            .iter()
            .find(|tool| tool["name"] == "resolution_answer")
            .unwrap();
        assert_eq!(
            answer["inputSchema"]["properties"]["option"]["enum"],
            json!(["defer", "keep_unresolved", "submit_candidate"])
        );
        assert_eq!(
            answer["inputSchema"]["required"],
            json!(["job_id", "option"])
        );
        let put = tools
            .iter()
            .find(|tool| tool["name"] == "resolution_put")
            .unwrap();
        assert_eq!(put["inputSchema"]["required"], json!(["job_id", "base64"]));
        let revoke = tools
            .iter()
            .find(|tool| tool["name"] == "resolution_revoke")
            .unwrap();
        assert_eq!(revoke["inputSchema"]["required"], json!(["job_id"]));
        let protocol_status = tools
            .iter()
            .find(|tool| tool["name"] == "resolution_protocol_status")
            .unwrap();
        assert!(
            protocol_status["inputSchema"].get("required").is_none(),
            "resolution_protocol_status has no required parameters"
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

        let defaults: ResolutionStatusParams =
            parse_params("resolution_status", &json!({})).unwrap();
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
}
