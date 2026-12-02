use super::reducer::{
    apply_batch, now_ms, publish_profile, resolve_sender, status_result, WorkStateFile, WorkStore,
    WORK_OBSERVE_LIMIT,
};
use crate::messages::signals_since;
use crate::SyncCtx;
use anyhow::Result;
use feanorfs_common::{
    AgentMessageKind, WorkAmendInput, WorkBlockInput, WorkCompleteInput, WorkDecideInput,
    WorkProfile, WorkProposeInput, WorkSendResult, WorkSettleInput, WorkStatusInput,
    WorkStatusResult, WorkYieldInput,
};

/// Proposes one work intent. Sends an ordinary `ffmsg1` `request` signal
/// carrying the `ffwork1` intent profile; the local projection only changes
/// when the reducer observes the signal.
///
/// # Errors
/// Returns an error for invalid input, unbounded profiles, or failed signal
/// publication.
pub async fn work_propose(ctx: &SyncCtx<'_>, input: WorkProposeInput) -> Result<WorkSendResult> {
    let sender = resolve_sender(input.agent.as_deref());
    let profile = WorkProfile::WorkIntent(feanorfs_common::WorkIntentProfile {
        task_id: input.task_id.clone(),
        agent: sender.clone(),
        sequence: input.sequence,
        causal_base: input.causal_base,
        coordinator: input.coordinator.clone(),
        paths: input.paths,
        concerns: input.concerns,
        dependencies: input.dependencies,
        capabilities: input.capabilities,
    });
    let to = input
        .to
        .or_else(|| input.coordinator.clone())
        .unwrap_or_else(|| "*".to_string());
    publish_profile(
        ctx,
        &profile,
        AgentMessageKind::Request,
        Some(&to),
        input.about_snapshot,
        Some(&sender),
    )
    .await
}

/// Sends one coordinator decision for an exact proposal.
///
/// # Errors
/// Returns an error for invalid input or failed signal publication.
pub async fn work_decide(ctx: &SyncCtx<'_>, input: WorkDecideInput) -> Result<WorkSendResult> {
    let sender = resolve_sender(input.from.as_deref());
    let profile = WorkProfile::WorkDecision(feanorfs_common::WorkDecisionProfile {
        proposal_message_id: input.proposal_message_id,
        kind: input.kind,
    });
    publish_profile(
        ctx,
        &profile,
        AgentMessageKind::Status,
        input.to.as_deref(),
        input.about_snapshot,
        Some(&sender),
    )
    .await
}

/// Sends one scope amendment against an accepted intent.
///
/// # Errors
/// Returns an error for invalid input or failed signal publication.
pub async fn work_amend(ctx: &SyncCtx<'_>, input: WorkAmendInput) -> Result<WorkSendResult> {
    let sender = resolve_sender(input.from.as_deref());
    let profile = WorkProfile::WorkAmendment(feanorfs_common::WorkAmendmentProfile {
        task_id: input.task_id,
        intent_message_id: input.intent_message_id,
        sequence: input.sequence,
        paths: input.paths,
        concerns: input.concerns,
        dependencies: input.dependencies,
        // The sender-side input carries no approval reference: expansion
        // amendments are authorized by the runner building the profile
        // directly with the applied decision id. The reducer enforces the
        // approval gate regardless.
        approval_decision_id: None,
        reason: input.reason,
    });
    publish_profile(
        ctx,
        &profile,
        AgentMessageKind::Request,
        input.to.as_deref(),
        input.about_snapshot,
        Some(&sender),
    )
    .await
}

/// Sends one explicit yield relinquishing accepted overlap.
///
/// # Errors
/// Returns an error for invalid input or failed signal publication.
pub async fn work_yield(ctx: &SyncCtx<'_>, input: WorkYieldInput) -> Result<WorkSendResult> {
    let sender = resolve_sender(input.from.as_deref());
    let profile = WorkProfile::WorkYield(feanorfs_common::WorkYieldProfile {
        task_id: input.task_id,
        intent_message_id: input.intent_message_id,
        sequence: input.sequence,
        reason: input.reason,
    });
    publish_profile(
        ctx,
        &profile,
        AgentMessageKind::Status,
        input.to.as_deref(),
        input.about_snapshot,
        Some(&sender),
    )
    .await
}

/// Sends one settled profile with verification evidence.
///
/// # Errors
/// Returns an error for invalid input or failed signal publication.
pub async fn work_settle(ctx: &SyncCtx<'_>, input: WorkSettleInput) -> Result<WorkSendResult> {
    let sender = resolve_sender(input.from.as_deref());
    let profile = WorkProfile::WorkSettled(feanorfs_common::WorkSettledProfile {
        task_id: input.task_id,
        intent_message_id: input.intent_message_id,
        sequence: input.sequence,
        inspected_snapshot: input.inspected_snapshot,
        verification: input.verification,
    });
    publish_profile(
        ctx,
        &profile,
        AgentMessageKind::Status,
        input.to.as_deref(),
        input.about_snapshot,
        Some(&sender),
    )
    .await
}

/// Sends one terminal completion.
///
/// # Errors
/// Returns an error for invalid input or failed signal publication.
pub async fn work_complete(ctx: &SyncCtx<'_>, input: WorkCompleteInput) -> Result<WorkSendResult> {
    let sender = resolve_sender(input.from.as_deref());
    let profile = WorkProfile::WorkCompleted(feanorfs_common::WorkCompletedProfile {
        task_id: input.task_id,
        intent_message_id: input.intent_message_id,
        sequence: input.sequence,
        outcome: input.outcome,
    });
    publish_profile(
        ctx,
        &profile,
        AgentMessageKind::Result,
        input.to.as_deref(),
        input.about_snapshot,
        Some(&sender),
    )
    .await
}

/// Sends one terminal blocker.
///
/// # Errors
/// Returns an error for invalid input or failed signal publication.
pub async fn work_block(ctx: &SyncCtx<'_>, input: WorkBlockInput) -> Result<WorkSendResult> {
    let sender = resolve_sender(input.from.as_deref());
    let profile = WorkProfile::WorkBlocked(feanorfs_common::WorkBlockedProfile {
        task_id: input.task_id,
        intent_message_id: input.intent_message_id,
        sequence: input.sequence,
        reason: input.reason,
    });
    publish_profile(
        ctx,
        &profile,
        AgentMessageKind::Blocked,
        input.to.as_deref(),
        input.about_snapshot,
        Some(&sender),
    )
    .await
}

/// Observes new signals since the persisted cursor through the reducer and
/// reports the bounded projection. A deliberate `rebuild` resets the
/// projection to a fresh state (cursor None), re-observes the bounded window
/// from the beginning, and clears `incomplete` when the scan covered the
/// closure without bound exhaustion — the only production path that clears
/// it. Store-driven cursor resets during normal status stay sticky-
/// incomplete (no acceptance inference).
///
/// # Errors
/// Returns an error for corrupt state or unreadable history.
pub async fn work_status(ctx: &SyncCtx<'_>, input: WorkStatusInput) -> Result<WorkStatusResult> {
    let store = WorkStore::open(ctx.base)?;
    let mut state = store.load()?;
    let rebuild_requested = input.rebuild;
    if rebuild_requested {
        // Fresh projection from an empty cursor: the full bounded window is
        // re-observed from the beginning.
        state = WorkStateFile::fresh();
    }
    let signals = signals_since(ctx, state.cursor.as_deref(), WORK_OBSERVE_LIMIT).await?;
    let rebuild = rebuild_requested || signals.cursor_reset;
    let messages_processed = apply_batch(&mut state, &signals.messages, rebuild);
    state.cursor = Some(signals.cursor);
    // A deliberate rebuild that covered the closure without bound exhaustion
    // leaves `incomplete` false (apply_batch re-marks it on drops/evictions;
    // a truncated window re-marks it via cursor_reset). Normal status keeps
    // the sticky-incomplete flag across store-driven resets.
    state.incomplete = state.incomplete || signals.cursor_reset;
    state.updated_at_ms = now_ms();
    store.update(|persisted| {
        if !rebuild_requested {
            state.incomplete |= persisted.incomplete;
        }
        *persisted = state.clone();
        Ok(())
    })?;
    Ok(status_result(
        &state,
        messages_processed,
        signals.cursor_reset,
    ))
}
