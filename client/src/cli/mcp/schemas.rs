use serde::Deserialize;
use serde_json::{json, Value};

#[derive(Deserialize)]
#[serde(deny_unknown_fields)]
pub(super) struct StatusParams {
    #[serde(default)]
    pub(super) agent: Option<String>,
    /// Block up to this many seconds until your own next actions change.
    #[serde(default)]
    pub(super) wait_seconds: Option<u64>,
}

#[derive(Deserialize)]
#[serde(deny_unknown_fields)]
pub(super) struct NameParams {
    pub(super) name: String,
}

#[derive(Deserialize)]
#[serde(deny_unknown_fields)]
pub(super) struct AgentSpawnParams {
    pub(super) name: String,
    #[serde(default)]
    pub(super) no_sync: bool,
    #[serde(default)]
    pub(super) replace: bool,
}

#[derive(Deserialize)]
#[serde(deny_unknown_fields)]
pub(super) struct AgentLandParams {
    pub(super) name: String,
    #[serde(default)]
    pub(super) clean: bool,
    #[serde(default)]
    pub(super) propose: bool,
}

#[derive(Deserialize)]
#[serde(deny_unknown_fields)]
pub(super) struct ConflictsKeepParams {
    pub(super) path: String,
    pub(super) keep: String,
    #[serde(default)]
    pub(super) file: Option<String>,
}

#[derive(Deserialize)]
#[serde(deny_unknown_fields)]
pub(super) struct WorkspaceLogParams {
    #[serde(default)]
    pub(super) limit: Option<u64>,
}

#[derive(Deserialize)]
#[serde(deny_unknown_fields)]
pub(super) struct WorkspaceUndoParams {
    pub(super) snapshot_id: String,
}

#[derive(Deserialize)]
#[serde(deny_unknown_fields)]
pub(super) struct AgentSendParams {
    #[serde(default)]
    pub(super) from: Option<String>,
    pub(super) to: String,
    pub(super) kind: String,
    pub(super) body: String,
    #[serde(default)]
    pub(super) about_snapshot: Option<String>,
    /// Foreign peer workspace the referenced snapshot belongs to.
    #[serde(default)]
    pub(super) about_workspace: Option<String>,
    #[serde(default)]
    pub(super) reply_to: Option<String>,
}

#[derive(Deserialize)]
#[serde(deny_unknown_fields)]
pub(super) struct AgentInboxParams {
    #[serde(default, rename = "for")]
    pub(super) recipient: Option<String>,
    #[serde(default)]
    pub(super) after: Option<String>,
    #[serde(default)]
    pub(super) limit: Option<u64>,
}

#[derive(Deserialize)]
#[serde(deny_unknown_fields)]
pub(super) struct PeerLsParams {
    pub(super) alias: String,
    #[serde(default)]
    pub(super) prefix: Option<String>,
    #[serde(default)]
    pub(super) at: Option<String>,
}

#[derive(Deserialize)]
#[serde(deny_unknown_fields)]
pub(super) struct PeerFindParams {
    pub(super) alias: String,
    pub(super) glob: String,
    #[serde(default)]
    pub(super) at: Option<String>,
    #[serde(default)]
    pub(super) limit: Option<u64>,
}

#[derive(Deserialize)]
#[serde(deny_unknown_fields)]
pub(super) struct PeerGrepParams {
    pub(super) alias: String,
    pub(super) pattern: String,
    #[serde(default)]
    pub(super) path: Option<String>,
    #[serde(default)]
    pub(super) at: Option<String>,
    #[serde(default)]
    pub(super) limit: Option<u64>,
}

#[derive(Deserialize)]
#[serde(deny_unknown_fields)]
pub(super) struct PeerCatParams {
    pub(super) alias: String,
    pub(super) path: String,
    #[serde(default)]
    pub(super) at: Option<String>,
    #[serde(default)]
    pub(super) allow_secrets: bool,
}

#[derive(Deserialize)]
#[serde(deny_unknown_fields)]
pub(super) struct PeerDiffParams {
    pub(super) alias: String,
    #[serde(default)]
    pub(super) path: Option<String>,
    #[serde(default)]
    pub(super) since: Option<String>,
    #[serde(default)]
    pub(super) wip: bool,
}

#[derive(Deserialize)]
#[serde(deny_unknown_fields)]
pub(super) struct IntegratorStatusParams {
    #[serde(default)]
    pub(super) assignment_id: Option<String>,
}

#[derive(Deserialize)]
#[serde(deny_unknown_fields)]
pub(super) struct IntegratorRevokeParams {
    pub(super) assignment_id: String,
    pub(super) reason: String,
}

#[derive(Deserialize)]
#[serde(deny_unknown_fields)]
pub(super) struct IntegratorResumeParams {
    #[serde(default)]
    pub(super) ack_timeout_ms: Option<u64>,
    #[serde(default)]
    pub(super) fallback_on_blocked: bool,
}

#[derive(Deserialize)]
#[serde(deny_unknown_fields)]
pub(super) struct ConflictMaterializeParams {
    #[serde(default)]
    pub(super) about_snapshot: Option<String>,
    #[serde(default)]
    pub(super) paths: Vec<String>,
}

#[derive(Deserialize)]
#[serde(deny_unknown_fields)]
pub(super) struct WorkStatusParams {}

#[derive(Deserialize)]
#[serde(deny_unknown_fields)]
pub(super) struct ResolutionPrepareParams {
    pub(super) path: String,
    pub(super) prevention: feanorfs_common::PreventionReason,
}

#[derive(Deserialize)]
#[serde(deny_unknown_fields)]
pub(super) struct ResolutionStatusParams {
    #[serde(default)]
    pub(super) job_id: Option<String>,
}

#[derive(Deserialize)]
#[serde(deny_unknown_fields)]
pub(super) struct ResolutionSubmitParams {
    pub(super) job_id: String,
    pub(super) result: feanorfs_common::ResolutionResult,
}

#[derive(Deserialize)]
#[serde(deny_unknown_fields)]
pub(super) struct ResolutionApplyParams {
    pub(super) job_id: String,
}

#[derive(Deserialize)]
#[serde(deny_unknown_fields)]
pub(super) struct ResolutionJobIdParams {
    pub(super) job_id: String,
}

#[derive(Deserialize)]
#[serde(deny_unknown_fields)]
pub(super) struct ResolutionPutParams {
    pub(super) job_id: String,
    /// Base64-encoded candidate bytes (engine-bound: 64 MiB plaintext).
    pub(super) base64: String,
}

#[derive(Deserialize)]
#[serde(deny_unknown_fields)]
pub(super) struct ResolutionAnswerParams {
    pub(super) job_id: String,
    pub(super) option: feanorfs_common::HumanResolutionOption,
    /// Required when `option` is `submit_candidate`.
    #[serde(default)]
    pub(super) candidate_base64: Option<String>,
}

#[derive(Deserialize)]
#[serde(deny_unknown_fields)]
pub(super) struct ResolutionProtocolStatusParams {
    #[serde(default)]
    pub(super) rebuild: bool,
}

#[derive(Deserialize)]
#[serde(deny_unknown_fields)]
pub(super) struct ResolutionRevokeParams {
    pub(super) job_id: String,
    #[serde(default)]
    pub(super) superseded: bool,
}

/// Compact routes: (tool, op, typed handler). Every operation keeps its
/// strict per-operation parameter contract after `op` is removed.
pub(super) const ROUTES: &[(&str, &str, &str)] = &[
    ("agent", "spawn", "agent_spawn"),
    ("agent", "status", "agent_check"),
    ("agent", "refresh", "agent_refresh"),
    ("agent", "land", "agent_land"),
    ("agent", "review", "agent_review"),
    ("agent", "queue", "agent_queue"),
    ("agent", "workers", "agent_workers"),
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
pub(super) fn compact_tool_list() -> Value {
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
            op_tool("agent", "Isolated agent worktrees. spawn{name}; status{name} previews changes; refresh{name} pulls untouched paths; land{name} publishes clean changes and registers conflicts; workers{agent?,request?,wait_seconds?} lists live workers and their tasks or follows one request. review{request} returns draft metadata only. Inspect the diff and decide locally. queue{} lists shared tasks. queue{task,description?,paths?,target?,require?,harness?,coding_agent?,model?,wait_seconds?} submits once to an eligible worker. queue{cancel} withdraws your waiting request. Send to live:<capability> for a fresh idle match. capabilities{agent?,announce?} lists who can do what or announces your machine's capabilities (route requests with send to=\"cap:<capability>\").", json!({
                "name": { "type": "string" },
                "agent": { "type": "string" },
                "task": { "type": "string" },
                "description": { "type": "string", "maxLength": 2048 },
                "paths": { "type": "array", "items": { "type": "string" }, "maxItems": 32, "uniqueItems": true },
                "target": { "type": "string" },
                "require": { "type": "string" },
                "harness": { "type":"string", "description":"Exact task profile harness from workers" },
                "coding_agent": { "type":"string", "description":"Agent within the harness, distinct from sender and target" },
                "model": { "type":"string", "description":"Exact approved model ID" },
                "cancel": { "type": "string", "pattern": "^[a-f0-9]{64}$" },
                "request": { "type": "string", "pattern": "^[a-f0-9]{64}$" },
                "wait_seconds": { "type": "integer", "minimum": 0, "maximum": 600 },
                "announce": { "type": "array", "items": { "type": "string" }, "description": "capabilities: complete set to announce" },
                "no_sync": { "type": "boolean" },
                "replace": { "type": "boolean" },
                "clean": { "type": "boolean" },
                "propose": { "type": "boolean" }
            }), &[]),
            op_tool("work", "Scope before you edit (advisory, never access control). Simplest: claim{paths} before editing (waits for the decision), done{summary?,verification_status?,inspected_snapshot?} when finished (waits for your edits to land, settles, completes). Fine-grained: propose{task_id,sequence,paths}; decide{proposal_message_id,kind=accept|reject|narrow|order|accept_overlap,reason?,paths?}; amend/yield/settle/complete/block{task_id,intent_message_id,sequence,…}; status; guard{paths} says whether paths are safe to write.", json!({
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

/// The compact `--code-mode` surface: one script runner plus a discovery
/// helper that returns [`compact_tool_list`] on demand.
pub(super) fn code_mode_tool_list() -> Value {
    json!({
        "tools": [
            tool(
                "run_script",
                "Run one bounded JavaScript program that calls FeanorFS tools through `call(tool, args)`; \
                 `tool` is any of the 17 compact tools (`describe_tools` lists them) and `args` is its JSON \
                 argument object. Use `return` for the result value. The interpreter is a zero-filesystem, \
                 zero-network JavaScript sandbox: no files, network, process, or environment globals, and no \
                 nested `run_script`. Limits per call: 32 KiB script, 32 tool calls, 15 s, 256 KiB output.",
                json!({
                    "type": "object",
                    "properties": {
                        "script": {
                            "type": "string",
                            "minLength": 1,
                            // Matches MAX_SCRIPT_BYTES in code_mode.rs.
                            "maxLength": 32768,
                            "description": "JavaScript source; top-level `await call(...)` and `return` are supported"
                        }
                    },
                    "required": ["script"]
                }),
            ),
            tool(
                "describe_tools",
                "List the 17 compact FeanorFS tools with their full JSON schemas. Read-only.",
                json!({ "type": "object", "properties": {} }),
            ),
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
