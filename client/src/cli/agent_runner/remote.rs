//! Terminal head/message send and delivery-unknown handling.

use super::super::agent_live::{LiveFinalOutcome, RunnerControllerHandle};
use super::cycle::{should_stop, wait_interruptible, CycleOutcome, CONTROL_POLL, RUNNER_BACKOFF};
use super::process::ProcessOutcome;
use feanorfs_agent_core::agent::VerificationCandidate;
use feanorfs_agent_core::messages::HeadConditionalSendResult;
use feanorfs_agent_core::{RunnerExecutionMode, RunnerExecutionSession, RunnerLaunch, RunnerStore};
use feanorfs_common::{
    AgentInboxQuery, AgentMessage, AgentMessageInput, AgentMessageKind, AGENT_INBOX_MAX_LIMIT,
};
use std::future::Future;
use std::path::Path;
use std::time::Duration;

const TERMINAL_READ_ATTEMPTS: u32 = 5;
pub(super) const FALLBACK_CAS_ATTEMPTS: usize = 4;
const CANCELLATION_COMPLETION_GRACE: Duration = Duration::from_secs(2);

pub(super) enum TerminalReadOutcome {
    Batch(feanorfs_common::AgentInboxResult),
    NeedsAttention,
}

pub(super) enum RemoteOutcome<T> {
    Completed(T),
    Interrupted,
}

#[allow(clippy::too_many_arguments)]
pub(super) async fn complete_request(
    workspace_root: &Path,
    workspace_config: &feanorfs_client::Config,
    db: &feanorfs_client::ClientDb,
    api: &feanorfs_client::ApiClient,
    store: &RunnerStore,
    session: &RunnerExecutionSession<'_>,
    agent: &str,
    launch: &RunnerLaunch,
    request: &AgentMessage,
    outcome: ProcessOutcome,
    mode: RunnerExecutionMode,
    shutdown: &tokio::sync::watch::Receiver<bool>,
    controller: &RunnerControllerHandle,
) -> anyhow::Result<CycleOutcome> {
    let cancellation_deadline = match cancellation_completion_deadline(
        store,
        outcome,
        mode,
        shutdown,
        CANCELLATION_COMPLETION_GRACE,
    ) {
        Ok(deadline) => deadline,
        Err(_) => return delivery_unknown(session, launch),
    };
    // Reconcile the final file generation before the terminal reply so a
    // result can name the exact settled snapshot that was produced. The
    // flush never replays the model request itself.
    let live = match controller.flush_final().await {
        Ok(outcome) => outcome,
        Err(error) => {
            tracing::warn!(
                ?error,
                "final continuous flush failed before terminal reply"
            );
            LiveFinalOutcome {
                settled: false,
                offline: true,
                attention: None,
                settled_snapshot: None,
                deferred_count: 0,
                child_exit: None,
            }
        }
    };
    let ctx = match feanorfs_client::SyncCtx::from_config(api, db, workspace_root, workspace_config)
    {
        Ok(ctx) => ctx,
        Err(_) => return delivery_unknown(session, launch),
    };
    let expected_result_snapshot = if live.settled && !live.offline && live.attention.is_none() {
        live.settled_snapshot.clone()
    } else {
        None
    };
    let expected_result_snapshot = if outcome == ProcessOutcome::CheckPassed {
        match expected_result_snapshot.as_deref() {
            Some(id)
                if VerificationCandidate::same_tree(&ctx, &request.about_snapshot, id)
                    .await
                    .unwrap_or(false) =>
            {
                Some(request.about_snapshot.clone())
            }
            _ => None,
        }
    } else {
        expected_result_snapshot
    };
    complete_request_with_remote(
        Some(&ctx),
        store,
        session,
        agent,
        launch,
        request,
        outcome,
        mode,
        shutdown,
        cancellation_deadline,
        expected_result_snapshot,
        || {
            feanorfs_agent_core::inbox(
                &ctx,
                AgentInboxQuery {
                    recipient: request.from.clone(),
                    after: Some(launch.reply_cursor.clone()),
                    limit: AGENT_INBOX_MAX_LIMIT,
                },
            )
        },
        |expected_head, input| {
            let ctx = &ctx;
            async move {
                feanorfs_agent_core::messages::send_message_if_head(ctx, &expected_head, input)
                    .await
            }
        },
    )
    .await
}

pub(super) fn cancellation_completion_deadline(
    store: &RunnerStore,
    outcome: ProcessOutcome,
    mode: RunnerExecutionMode,
    shutdown: &tokio::sync::watch::Receiver<bool>,
    grace: Duration,
) -> anyhow::Result<Option<tokio::time::Instant>> {
    if outcome != ProcessOutcome::Cancellation || !should_stop(store, mode, shutdown)? {
        return Ok(None);
    }
    Ok(Some(tokio::time::Instant::now() + grace))
}

#[allow(clippy::too_many_arguments)]
pub(super) async fn complete_request_with_remote<Read, ReadFuture, Send, SendFuture>(
    ctx: Option<&feanorfs_client::SyncCtx<'_>>,
    store: &RunnerStore,
    session: &RunnerExecutionSession<'_>,
    agent: &str,
    launch: &RunnerLaunch,
    request: &AgentMessage,
    outcome: ProcessOutcome,
    mode: RunnerExecutionMode,
    shutdown: &tokio::sync::watch::Receiver<bool>,
    cancellation_deadline: Option<tokio::time::Instant>,
    expected_result_snapshot: Option<String>,
    mut read: Read,
    mut send: Send,
) -> anyhow::Result<CycleOutcome>
where
    Read: FnMut() -> ReadFuture,
    ReadFuture: Future<Output = anyhow::Result<feanorfs_common::AgentInboxResult>>,
    Send: FnMut(String, AgentMessageInput) -> SendFuture,
    SendFuture: Future<Output = anyhow::Result<HeadConditionalSendResult>>,
{
    let fixed_command = store.status()?.verify;
    let candidate = ctx.filter(|_| {
        fixed_command
            && outcome == ProcessOutcome::CheckPassed
            && expected_result_snapshot.is_some()
    });
    let settled = async |batch: &feanorfs_common::AgentInboxResult| {
        if batch.cursor_reset {
            return Some(delivery_unknown(session, launch));
        }
        let mut terminals = batch.messages.iter().filter(|message| {
            message.from == agent
                && message.to == request.from
                && message.reply_to.as_deref() == Some(request.message_id.as_str())
                && matches!(
                    message.kind,
                    AgentMessageKind::Result | AgentMessageKind::Blocked
                )
        });
        let reply = terminals.next()?;
        // A fixed checker cannot publish its own result. Ambiguous replies
        // must never trigger another publication or select an arbitrary winner.
        if fixed_command || reply.about_workspace.is_some() || terminals.next().is_some() {
            return Some(delivery_unknown(session, launch));
        }
        let mut expected = expected_result_snapshot.as_deref();
        if let (AgentMessageKind::Result, Some(id), Some(ctx)) = (reply.kind, expected, ctx) {
            if reply.about_snapshot != id {
                // A concurrent status or probe changes the snapshot ID without
                // changing its files. Authenticate both trees before accepting it.
                let comparison = VerificationCandidate::same_tree(ctx, &reply.about_snapshot, id);
                match await_remote(store, mode, shutdown, cancellation_deadline, comparison).await {
                    RemoteOutcome::Completed(Ok(true)) => expected = Some(&reply.about_snapshot),
                    RemoteOutcome::Completed(Ok(false)) => {}
                    _ => return Some(delivery_unknown(session, launch)),
                }
            }
        }
        match session.observe_terminals_at_snapshot(request, std::slice::from_ref(reply), expected)
        {
            Ok(Some(_)) => Some(Ok(CycleOutcome::Completed)),
            Ok(None) => None,
            Err(_) => Some(delivery_unknown(session, launch)),
        }
    };
    let terminal_read = read_terminal_batch(
        store,
        session,
        launch,
        mode,
        shutdown,
        cancellation_deadline,
        &mut read,
    )
    .await?;
    let TerminalReadOutcome::Batch(terminal_read) = terminal_read else {
        return Ok(CycleOutcome::NeedsAttention);
    };
    if let Some(outcome) = settled(&terminal_read).await {
        return outcome;
    }

    let body = outcome.blocked_body().to_string();
    // Ordinary agent commands still require their own terminal. Only a
    // successfully checked, unchanged candidate may promote this to result.
    let about = expected_result_snapshot
        .clone()
        .unwrap_or_else(|| request.about_snapshot.clone());
    let fallback = AgentMessageInput {
        to: request.from.clone(),
        kind: AgentMessageKind::Blocked,
        body: body.clone(),
        about_snapshot: Some(about),
        reply_to: Some(request.message_id.clone()),
        from: Some(agent.to_string()),
        about_workspace: None,
    };
    let mut expected_head = terminal_read.cursor;
    for attempt in 1..=FALLBACK_CAS_ATTEMPTS {
        if expected_head.is_empty() {
            return delivery_unknown(session, launch);
        }
        let mut reply = fallback.clone();
        if let Some(ctx) = candidate {
            // Validate every retry against its own CAS parent. A newer tree
            // never inherits the green result, including after a lost race.
            if VerificationCandidate::same_tree(ctx, &request.about_snapshot, &expected_head)
                .await
                .unwrap_or(false)
            {
                reply.kind = AgentMessageKind::Result;
                reply.body = "verified: fixed command passed on selected inputs from the requested snapshot (credential paths excluded)".into();
            }
        }
        let publication = send(expected_head.clone(), reply.clone());
        match await_remote(store, mode, shutdown, cancellation_deadline, publication).await {
            RemoteOutcome::Completed(Ok(HeadConditionalSendResult::Sent(sent))) => {
                let published = AgentMessage {
                    message_id: sent.message_id,
                    from: agent.to_string(),
                    to: request.from.clone(),
                    kind: reply.kind,
                    body: reply.body,
                    about_snapshot: sent.about_snapshot,
                    reply_to: Some(request.message_id.clone()),
                    created_at_ms: feanorfs_common::now_unix_ms(),
                    about_workspace: None,
                };
                return match session.observe_terminals_at_snapshot(
                    request,
                    &[published],
                    expected_result_snapshot.as_deref(),
                ) {
                    Ok(Some(_)) => Ok(CycleOutcome::Completed),
                    Ok(None) | Err(_) => delivery_unknown(session, launch),
                };
            }
            RemoteOutcome::Completed(Ok(HeadConditionalSendResult::Conflict(_))) => {}
            RemoteOutcome::Completed(Err(_)) | RemoteOutcome::Interrupted => {
                return delivery_unknown(session, launch);
            }
        }

        let reread = read_terminal_batch(
            store,
            session,
            launch,
            mode,
            shutdown,
            cancellation_deadline,
            &mut read,
        )
        .await?;
        let TerminalReadOutcome::Batch(reread) = reread else {
            return Ok(CycleOutcome::NeedsAttention);
        };
        if let Some(outcome) = settled(&reread).await {
            return outcome;
        }
        if attempt == FALLBACK_CAS_ATTEMPTS
            || reread.cursor.is_empty()
            || reread.cursor == expected_head
        {
            return delivery_unknown(session, launch);
        }
        expected_head = reread.cursor;
    }
    unreachable!("fallback CAS attempts are non-zero")
}

#[allow(clippy::too_many_arguments)]
pub(super) async fn read_terminal_batch<Read, ReadFuture>(
    store: &RunnerStore,
    session: &RunnerExecutionSession<'_>,
    launch: &RunnerLaunch,
    mode: RunnerExecutionMode,
    shutdown: &tokio::sync::watch::Receiver<bool>,
    cancellation_deadline: Option<tokio::time::Instant>,
    mut read: Read,
) -> anyhow::Result<TerminalReadOutcome>
where
    Read: FnMut() -> ReadFuture,
    ReadFuture: Future<Output = anyhow::Result<feanorfs_common::AgentInboxResult>>,
{
    for attempt in 1..=TERMINAL_READ_ATTEMPTS {
        match await_remote(store, mode, shutdown, cancellation_deadline, read()).await {
            RemoteOutcome::Interrupted => {
                delivery_unknown(session, launch)?;
                return Ok(TerminalReadOutcome::NeedsAttention);
            }
            RemoteOutcome::Completed(Ok(result)) => {
                if session.record_inbox_recovery().is_err() {
                    delivery_unknown(session, launch)?;
                    return Ok(TerminalReadOutcome::NeedsAttention);
                }
                return Ok(TerminalReadOutcome::Batch(result));
            }
            RemoteOutcome::Completed(Err(_)) if cancellation_deadline.is_some() => {
                if session.record_inbox_failure().is_err() {
                    delivery_unknown(session, launch)?;
                    return Ok(TerminalReadOutcome::NeedsAttention);
                }
                delivery_unknown(session, launch)?;
                return Ok(TerminalReadOutcome::NeedsAttention);
            }
            RemoteOutcome::Completed(Err(_)) if attempt < TERMINAL_READ_ATTEMPTS => {
                let status = match session.record_inbox_failure() {
                    Ok(status) => status,
                    Err(_) => {
                        delivery_unknown(session, launch)?;
                        return Ok(TerminalReadOutcome::NeedsAttention);
                    }
                };
                if wait_interruptible(
                    store,
                    mode,
                    shutdown,
                    RUNNER_BACKOFF
                        .delay(status.inbox_failure_count)
                        .min(Duration::from_secs(8)),
                )
                .await
                .unwrap_or(true)
                {
                    delivery_unknown(session, launch)?;
                    return Ok(TerminalReadOutcome::NeedsAttention);
                }
            }
            RemoteOutcome::Completed(Err(_)) => {
                if session.record_inbox_failure().is_err() {
                    delivery_unknown(session, launch)?;
                    return Ok(TerminalReadOutcome::NeedsAttention);
                }
                delivery_unknown(session, launch)?;
                return Ok(TerminalReadOutcome::NeedsAttention);
            }
        }
    }
    unreachable!("terminal read attempts are non-zero")
}

pub(super) async fn await_remote<T>(
    store: &RunnerStore,
    mode: RunnerExecutionMode,
    shutdown: &tokio::sync::watch::Receiver<bool>,
    cancellation_deadline: Option<tokio::time::Instant>,
    remote: impl Future<Output = T>,
) -> RemoteOutcome<T> {
    let mut remote = Box::pin(remote);
    loop {
        if let Some(deadline) = cancellation_deadline {
            if tokio::time::Instant::now() >= deadline {
                return RemoteOutcome::Interrupted;
            }
            tokio::select! {
                biased;
                _ = tokio::time::sleep_until(deadline) => return RemoteOutcome::Interrupted,
                result = &mut remote => return RemoteOutcome::Completed(result),
            }
        }
        if should_stop(store, mode, shutdown).unwrap_or(true) {
            return RemoteOutcome::Interrupted;
        }
        tokio::select! {
            result = &mut remote => return RemoteOutcome::Completed(result),
            _ = tokio::time::sleep(CONTROL_POLL) => {}
        }
    }
}

fn delivery_unknown(
    session: &RunnerExecutionSession<'_>,
    launch: &RunnerLaunch,
) -> anyhow::Result<CycleOutcome> {
    session.record_delivery_unknown(&launch.message_id, &launch.session_id)?;
    tracing::error!("agent runner stopped because terminal delivery could not be established");
    Ok(CycleOutcome::NeedsAttention)
}
