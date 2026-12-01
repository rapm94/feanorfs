use anyhow::Context;
use feanorfs_client::{
    check_agent, land_agent, load_config, refresh_agent, spawn_agent, AgentInboxQuery,
    AgentMessageInput, AgentMessageKind, ResolveKeep, StatusResult, SyncCtx,
};
use serde_json::{json, Value};
use std::path::{Path, PathBuf};

use super::schemas::{
    AgentInboxParams, AgentLandParams, AgentSendParams, AgentSpawnParams,
    ConflictMaterializeParams, ConflictsKeepParams, IntegratorResumeParams, IntegratorRevokeParams,
    IntegratorStatusParams, NameParams, PeerCatParams, PeerDiffParams, PeerFindParams,
    PeerGrepParams, PeerLsParams, ResolutionAnswerParams, ResolutionApplyParams,
    ResolutionJobIdParams, ResolutionPrepareParams, ResolutionProtocolStatusParams,
    ResolutionPutParams, ResolutionRevokeParams, ResolutionStatusParams, ResolutionSubmitParams,
    StatusParams, WorkStatusParams, WorkspaceLogParams, WorkspaceUndoParams, ROUTES,
};
use super::{parse_params, EmptyParams, InvalidParams};

/// Maps a compact tool call onto its typed handler and strips `op`.
/// Legacy tool names pass through unchanged.
pub(super) fn route_compact(tool: &str, params: &Value) -> anyhow::Result<(String, Value)> {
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
pub(super) fn agent_identity(explicit: Option<&str>) -> String {
    explicit
        .map(str::to_string)
        .or_else(|| std::env::var("FEANORFS_AGENT").ok())
        .filter(|value| !value.trim().is_empty())
        .unwrap_or_else(|| "human".to_string())
}
pub(super) fn mcp_tool_result(result: Value) -> anyhow::Result<Value> {
    let text = serde_json::to_string(&result)?;
    Ok(json!({
        "content": [{ "type": "text", "text": text }],
        "structuredContent": result
    }))
}
pub(super) async fn call_tool(
    current_dir: &Path,
    tool: &str,
    params: &Value,
) -> anyhow::Result<Value> {
    let (tool, routed) = route_compact(tool, params)?;
    let (tool, params) = (tool.as_str(), &routed);
    let control_root = super::super::agent::control_workspace_root(current_dir)?;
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
            Ok(serde_json::to_value(
                super::super::peer::status_view().await?,
            )?)
        }
        "peer_ls" => {
            let params: PeerLsParams = parse_params(tool, params)?;
            let view = super::super::peer::dir_view(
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
            let view = super::super::peer::find_view(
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
            let view = super::super::peer::grep_view(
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
            let view = super::super::peer::cat_view(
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
            let view = super::super::peer::diff_view(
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
            Ok(serde_json::to_value(
                super::super::peer::flow_view_data().await?,
            )?)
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
pub(super) fn compact_sync_status(status: StatusResult) -> Value {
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
