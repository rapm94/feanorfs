//! Operator-only reconciliation of one interrupted runner invocation.
use super::inbox::read_runner_inbox;
use anyhow::{bail, ensure, Context, Result};
use feanorfs_agent_core::{
    agent::VerificationCandidate,
    messages::{send_message_if_head, signals_since, HeadConditionalSendResult},
    probe_agent_state, RunnerExecutionMode, RunnerStore,
};
use feanorfs_common::{AgentMessageInput, AgentMessageKind as Kind, AGENT_INBOX_MAX_LIMIT};
use std::path::Path;

pub(crate) async fn recover(
    root: &Path,
    store: &RunnerStore,
    id: &str,
    block: bool,
    resume: bool,
) -> Result<&'static str> {
    let status = store.status()?;
    ensure!(
        status.active_message_id.as_deref() == Some(id),
        "expected the active request id from runner status"
    );
    // A live runner keeps the exclusive lease. A dead foreground owner may
    // have had no supervisor to checkpoint its exit.
    let mode = if status.enabled {
        RunnerExecutionMode::Supervised
    } else {
        RunnerExecutionMode::Foreground
    };
    let session = store.execution_session(root, mode)?;
    let cursor = session.interrupted_cursor(id)?;
    crate::cli::supervisor::cleanup_residual_runner_group(root)?;
    let config = feanorfs_client::load_config(root)?;
    let db = feanorfs_client::open_client_db(root).await?;
    let api = feanorfs_client::open_api_client(root, &config).await?;
    let ctx = feanorfs_client::SyncCtx::from_config(&api, &db, root, &config)?;
    let batch = read_runner_inbox(root, &config, &db, &api, store).await?;
    ensure!(!batch.inbox.cursor_reset, "incomplete request history");
    let request = batch
        .inbox
        .messages
        .iter()
        .find(|m| m.message_id == id && m.to == status.agent && m.kind == Kind::Request)
        .context("interrupted request unavailable")?;
    let mut sent = false;
    loop {
        let delta = signals_since(&ctx, Some(&cursor), AGENT_INBOX_MAX_LIMIT).await?;
        ensure!(
            !delta.cursor_reset && !delta.cursor.is_empty(),
            "incomplete reply history"
        );
        let mut terminals = delta.messages.iter().filter(|m| {
            m.reply_to.as_deref() == Some(id)
                && m.from == status.agent
                && m.to == request.from
                && m.about_workspace.is_none()
                && matches!(m.kind, Kind::Result | Kind::Blocked)
        });
        if let Some(reply) = terminals.next() {
            ensure!(
                terminals.next().is_none(),
                "multiple terminal replies require inspection"
            );
            if reply.kind == Kind::Result {
                let probe = probe_agent_state(root, &db, &api, &status.agent).await?;
                ensure!(
                    probe.base_is_current
                        && probe.local_changes == 0
                        && probe.conflicts == 0
                        && probe.current_head.as_deref() == Some(&delta.cursor)
                        && (!status.verify || reply.about_snapshot == request.about_snapshot)
                        && VerificationCandidate::same_tree(
                            &ctx,
                            &reply.about_snapshot,
                            &delta.cursor
                        )
                        .await?,
                    "result no longer matches the clean settled tree, inspect manually"
                );
            }
            session
                .observe_terminals_at_snapshot(
                    request,
                    std::slice::from_ref(reply),
                    Some(&reply.about_snapshot),
                )?
                .context("terminal did not match interrupted request")?;
            return Ok("Recorded the terminal reply without relaunching the worker.");
        }
        ensure!(
            !sent,
            "could not confirm blocked delivery, run recover again"
        );
        if resume {
            ensure!(
                store.config()?.checkpointed,
                "this runner has no checkpoint adapter, inspect the worktree and use --block"
            );
            ensure!(
                api.get_head(ctx.workspace_id()).await?.as_deref() == Some(&delta.cursor),
                "head changed, run recover again"
            );
            session.authorize_resume(id)?;
            return Ok(if status.enabled {
                "Checkpoint continuation authorized. The supervisor will restart the worker."
            } else {
                "Checkpoint continuation authorized. Run feanorfs agent runner start to continue."
            });
        }
        if !block {
            bail!(
                "no terminal found for {id}. Inspect the worktree, then repeat with --block{}",
                if store.config()?.checkpointed {
                    " or --resume for a saved checkpoint"
                } else {
                    ""
                }
            );
        }
        let input = AgentMessageInput {
            from: Some(status.agent.clone()),
            to: request.from.clone(),
            kind: Kind::Blocked,
            body: "Operator closed interrupted work. Inspect partial changes before retrying."
                .into(),
            about_snapshot: Some(request.about_snapshot.clone()),
            about_workspace: None,
            reply_to: Some(id.into()),
        };
        ensure!(
            matches!(
                send_message_if_head(&ctx, &delta.cursor, input).await?,
                HeadConditionalSendResult::Sent(_)
            ),
            "head changed, run recover again"
        );
        sent = true;
    }
}
