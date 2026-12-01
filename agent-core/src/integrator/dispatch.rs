use super::*;
/// Assigns one batch to a randomly ranked integrator (INT-3..INT-7). An
/// empty candidate list uses the capability roster.
///
/// Persists the draw before the offer is considered active, then publishes
/// the `ffint1` assignment request and records its message id. Fails closed
/// when another dispatcher holds the orchestration lock or when a previous
/// assignment is still active.
///
/// # Errors
/// Returns an error for invalid rosters, no eligible candidate, unreachable
/// snapshots, lock contention, or failed signal publication.
pub async fn integrator_assign(
    ctx: &SyncCtx<'_>,
    mut input: IntegratorAssignInput,
) -> Result<IntegratorAssignResult> {
    if input.candidates.is_empty() {
        // No explicit roster: offer to every agent that advertised
        // capabilities (announcements or work intents); `required_capabilities`
        // then routes the batch to capable machines only.
        input.candidates = crate::coordination::capability_roster(ctx)
            .await?
            .agents
            .into_iter()
            .map(|entry| feanorfs_common::IntegratorCandidate {
                name: entry.agent,
                capabilities: entry.capabilities,
                enabled: true,
                available: true,
            })
            .collect();
    }
    let eligibility = filter_eligible(&input)?;
    if let Some(reason) = &eligibility.no_candidate_reason {
        bail!("cannot assign an integrator: {reason}");
    }
    if ctx.format_version() < 3 {
        return Err(crate::agent::continuous::unsupported_schema_failure(
            "integrator assignment requires format v3; run `feanorfs migrate` first",
        ));
    }
    ensure_reachable_snapshot(ctx, &input.about_snapshot).await?;

    // Serialize dispatchers before any selection work so a contended loser
    // fails fast instead of burning CSPRNG draws and ranking on a doomed
    // assignment.
    let _lock = DispatcherLock::acquire(ctx.base)?;
    let store = IntegratorStore::open(ctx.base)?;
    let selection_pool = if eligibility.neutral_integrator {
        &eligibility.neutral
    } else {
        &eligibility.eligible
    };
    let normalized_requirements = normalize_capabilities(&input.required_capabilities)?;
    let assignment_id = generate_assignment_id()?;
    let selection_nonce = generate_selection_nonce()?;
    let fingerprint = roster_fingerprint(selection_pool)?;
    let ranked = rank_candidates(
        ctx.workspace_id(),
        &input.about_snapshot,
        &assignment_id,
        &selection_nonce,
        &fingerprint,
        selection_pool,
    )?;

    let created = store.update(|state| {
        ensure!(
            state.active.is_none(),
            "an integrator assignment is already active ({}); revoke or complete it first",
            state
                .active
                .as_ref()
                .map(|a| a.assignment_id.as_str())
                .unwrap_or("unknown")
        );
        let now = now_ms();
        let assignment = PersistedIntegratorAssignment {
            assignment_id: assignment_id.clone(),
            selection_nonce: selection_nonce.clone(),
            about_snapshot: input.about_snapshot.clone(),
            roster_fingerprint: fingerprint.clone(),
            ranked: ranked.clone(),
            neutral_integrator: eligibility.neutral_integrator,
            eligible: selection_pool.clone(),
            task_summary: input.task_summary.clone(),
            required_capabilities: normalized_requirements.clone(),
            ack_timeout_ms: input.ack_timeout_ms,
            conflict_authors: input.conflict_authors.clone(),
            excluded: input.excluded.clone(),
            state: IntegratorAssignmentState::Created,
            attempts: Vec::new(),
            created_at_ms: now,
            updated_at_ms: now,
            inbox_cursor: None,
            digest: None,
        };
        state.active = Some(assignment);
        Ok(())
    })?;
    let mut assignment = created
        .active
        .context("active assignment disappeared after creation")?;

    // Offer attempt 0: persist the offer intent, publish the request, then
    // record the message id so crash recovery never re-offers blindly.
    offer_next(ctx, &store, &mut assignment, None).await?;
    store.update(|state| {
        if let Some(active) = &mut state.active {
            *active = assignment.clone();
        }
        Ok(())
    })?;

    let current = assignment
        .attempts
        .last()
        .context("assignment has no attempt after offer")?;
    Ok(IntegratorAssignResult {
        assignment_id,
        about_snapshot: assignment.about_snapshot.clone(),
        selected: current.selected.clone(),
        fallback_order: assignment.ranked[1..].to_vec(),
        neutral_integrator: assignment.neutral_integrator,
        roster_fingerprint: fingerprint,
        attempt: current.attempt,
        request_message_id: current
            .request_message_id
            .clone()
            .context("offer did not record a request message id")?,
        state: IntegratorAssignmentState::Offered,
        task_summary: assignment.task_summary.clone(),
    })
}

/// Offers the next ranked candidate for `assignment` (attempt = attempts.len
/// if < ranked.len), publishing the request and recording its message id.
/// Persists the offered attempt *before* publishing so a crash never leaves
/// the offer unrecorded; a subsequent resume completes the send.
async fn offer_next(
    ctx: &SyncCtx<'_>,
    store: &IntegratorStore,
    assignment: &mut PersistedIntegratorAssignment,
    supersede_reason: Option<&str>,
) -> Result<()> {
    let index = assignment.attempts.len();
    ensure!(
        index < assignment.ranked.len(),
        "no ranked candidate remains to offer"
    );
    ensure!(
        index < INTEGRATOR_MAX_ATTEMPTS as usize,
        "assignment exceeded the maximum attempt count"
    );
    if let Some(reason) = supersede_reason {
        if let Some(previous) = assignment.attempts.last_mut() {
            if previous.state.is_open() {
                previous.state = IntegratorAttemptState::Superseded;
                previous.reason = Some(reason.to_string());
            }
        }
    }
    let selected = assignment.ranked[index].clone();
    let attempt_number = u32::try_from(index).context("attempt count overflow")?;
    let now = now_ms();
    assignment.attempts.push(IntegratorAttempt {
        attempt: attempt_number,
        selected: selected.clone(),
        state: IntegratorAttemptState::Offered,
        offered_at_ms: now,
        request_message_id: None,
        acceptance_message_id: None,
        terminal_message_id: None,
        reason: None,
    });
    assignment.state = IntegratorAssignmentState::Offered;
    assignment.updated_at_ms = now;
    store.update(|state| {
        if let Some(active) = &mut state.active {
            *active = assignment.clone();
        }
        Ok(())
    })?;

    let dispatcher = dispatcher_name(None)?;
    let message_id = send_assignment_request(
        ctx,
        &dispatcher,
        assignment,
        attempt_number,
        &selected,
        assignment.neutral_integrator,
    )
    .await?;
    if let Some(attempt) = assignment.attempts.last_mut() {
        attempt.request_message_id = Some(message_id.clone());
    }
    // The immutable request snapshot is the exact causal boundary. Reading a
    // later head here can skip a fast reply published immediately after it.
    assignment.inbox_cursor = Some(message_id);
    store.update(|state| {
        if let Some(active) = &mut state.active {
            *active = assignment.clone();
        }
        Ok(())
    })?;
    Ok(())
}

/// Reads the current assignment status (active by default, or by id from
/// active + bounded terminal history).
///
/// # Errors
/// Returns an error when the assignment id is unknown.
pub async fn integrator_status(
    ctx: &SyncCtx<'_>,
    assignment_id: Option<&str>,
) -> Result<IntegratorStatusResult> {
    let store = IntegratorStore::open(ctx.base)?;
    let state = store.load()?;
    let assignment = match assignment_id {
        Some(id) => {
            ensure!(
                is_valid_hex_id(id, 32),
                "assignment_id must be exactly 32 lowercase hex chars"
            );
            state
                .active
                .as_ref()
                .filter(|a| a.assignment_id == id)
                .or_else(|| state.history.iter().find(|a| a.assignment_id == id))
                .context("assignment not found")?
        }
        None => state
            .active
            .as_ref()
            .context("no active integrator assignment")?,
    };
    Ok(status_result(assignment))
}

/// Reads the active dispatcher assignment on this machine, if any.
///
/// # Errors
/// Returns an error for corrupt or unsupported dispatcher state.
pub async fn active_integrator_status(ctx: &SyncCtx<'_>) -> Result<Option<IntegratorStatusResult>> {
    let state = IntegratorStore::open(ctx.base)?.load()?;
    Ok(state.active.as_ref().map(status_result))
}

/// Explicitly revokes the active assignment (INT-5). An accepted integrator
/// is replaced by the next recorded candidate when one remains; revoking an
/// offered attempt cancels the assignment. The reason is recorded durably for
/// the audit trail.
///
/// # Errors
/// Returns an error for unknown ids or terminal assignments.
pub async fn integrator_revoke(
    ctx: &SyncCtx<'_>,
    assignment_id: &str,
    reason: &str,
) -> Result<IntegratorStatusResult> {
    ensure!(
        is_valid_hex_id(assignment_id, 32),
        "assignment_id must be exactly 32 lowercase hex chars"
    );
    let reason = reason.trim();
    ensure!(
        !reason.is_empty() && reason.len() <= feanorfs_common::INTEGRATOR_DIGEST_FIELD_BYTES,
        "revocation reason must be non-empty and bounded"
    );
    let _lock = DispatcherLock::acquire(ctx.base)?;
    let store = IntegratorStore::open(ctx.base)?;
    let state = store.load()?;
    let mut assignment = state
        .active
        .as_ref()
        .filter(|a| a.assignment_id == assignment_id)
        .cloned()
        .context("no active assignment with that id")?;
    ensure!(
        matches!(
            assignment.state,
            IntegratorAssignmentState::Created
                | IntegratorAssignmentState::Offered
                | IntegratorAssignmentState::Accepted
                | IntegratorAssignmentState::RequiresHuman
        ),
        "assignment is already terminal ({:?})",
        assignment.state
    );
    let revoked_open = assignment.state == IntegratorAssignmentState::Accepted;
    if let Some(attempt) = assignment.attempts.last_mut() {
        attempt.state = IntegratorAttemptState::Revoked;
        attempt.reason = Some(reason.to_string());
    }
    assignment.updated_at_ms = now_ms();
    if revoked_open && assignment.attempts.len() < assignment.ranked.len() {
        // Explicit dispatcher revocation replaces the integrator.
        offer_next(ctx, &store, &mut assignment, Some(reason)).await?;
    } else {
        assignment.state = IntegratorAssignmentState::Cancelled;
        if let Some(attempt) = assignment.attempts.last_mut() {
            attempt.reason = Some(reason.to_string());
        }
        let mut state = store.load()?;
        archive(&mut state, &assignment);
        state.active = None;
        store.update(|current| {
            *current = state;
            Ok(())
        })?;
    }
    Ok(status_result(&assignment))
}

/// Moves a terminal assignment into bounded history and clears the active slot.
pub(super) fn archive(state: &mut IntegratorStateFile, assignment: &PersistedIntegratorAssignment) {
    state.history.push(assignment.clone());
    state.history.sort_by(|left, right| {
        right
            .updated_at_ms
            .cmp(&left.updated_at_ms)
            .then_with(|| right.assignment_id.cmp(&left.assignment_id))
    });
    state.history.truncate(INTEGRATOR_MAX_HISTORY);
    state.active = None;
}

enum PendingOfferRecovery {
    Published(String),
    Absent,
    Uncertain(String),
}

pub(super) fn is_assignment_request(
    assignment: &PersistedIntegratorAssignment,
    attempt: &IntegratorAttempt,
    dispatcher: &str,
    message: &feanorfs_common::AgentMessage,
) -> bool {
    if message.from != dispatcher
        || message.to != attempt.selected
        || message.kind != AgentMessageKind::Request
        || message.about_snapshot != assignment.about_snapshot
        || message.reply_to.is_some()
    {
        return false;
    }
    matches!(
        parse_integrator_profile(&message.body),
        Some(IntegratorProfile::Assignment {
            assignment_id,
            attempt: profile_attempt,
            selected,
            about_snapshot,
            roster_fingerprint,
            neutral_integrator,
            task,
        }) if assignment_id == assignment.assignment_id
            && profile_attempt == attempt.attempt
            && selected == attempt.selected
            && about_snapshot == assignment.about_snapshot
            && roster_fingerprint == assignment.roster_fingerprint
            && neutral_integrator == assignment.neutral_integrator
            && task == assignment.task_summary
    )
}

async fn recover_pending_offer(
    ctx: &SyncCtx<'_>,
    assignment: &PersistedIntegratorAssignment,
    attempt: &IntegratorAttempt,
    dispatcher: &str,
) -> Result<PendingOfferRecovery> {
    let read = signals_since(
        ctx,
        assignment.inbox_cursor.as_deref(),
        INTEGRATOR_OBSERVE_LIMIT,
    )
    .await?;
    if read.cursor_reset {
        return Ok(PendingOfferRecovery::Uncertain(
            "offer recovery scan was bounded or lost its cursor; refusing to republish blindly"
                .to_string(),
        ));
    }
    let matches = read
        .messages
        .iter()
        .filter(|message| is_assignment_request(assignment, attempt, dispatcher, message))
        .map(|message| message.message_id.clone())
        .collect::<Vec<_>>();
    match matches.as_slice() {
        [] => Ok(PendingOfferRecovery::Absent),
        [message_id] => Ok(PendingOfferRecovery::Published(message_id.clone())),
        _ => Ok(PendingOfferRecovery::Uncertain(
            "multiple matching assignment requests exist; human review is required".to_string(),
        )),
    }
}

/// One dispatcher observation pass (INT-5, INT-6): reads new ffint1 replies
/// since the persisted cursor, applies state transitions, and (with the
/// configured options) falls back on pre-acceptance timeout or a
/// candidate-specific blocker. Crash recovery uses the same path and never
/// re-sends a recorded request.
///
/// # Errors
/// Returns an error for corrupt state; a cursor reset or an unrecoverable
/// assignment fails closed into `RequiresHuman` instead of guessing.
pub async fn integrator_observe(
    ctx: &SyncCtx<'_>,
    options: IntegratorObserveOptions,
) -> Result<IntegratorObserveResult> {
    let _lock = DispatcherLock::acquire(ctx.base)?;
    let store = IntegratorStore::open(ctx.base)?;
    let dispatcher = dispatcher_name(None)?;
    let mut state = store.load()?;
    let mut assignment = match state.active.take() {
        Some(assignment) => assignment,
        None => {
            return Ok(IntegratorObserveResult {
                assignment_id: None,
                state: None,
                messages_processed: 0,
                cursor: None,
                cursor_reset: false,
                action: "none".to_string(),
            });
        }
    };

    let mut messages_processed = 0usize;
    let mut action = "none".to_string();
    let mut next_cursor: Option<String> = assignment.inbox_cursor.clone();

    // Recover an offer whose request was persisted but not yet published.
    let needs_send = assignment.attempts.last().is_some_and(|attempt| {
        attempt.state == IntegratorAttemptState::Offered && attempt.request_message_id.is_none()
    });
    if needs_send {
        let attempt = assignment.attempts.last().cloned().context("no attempt")?;
        let recovered = recover_pending_offer(ctx, &assignment, &attempt, &dispatcher).await?;
        let (message_id, recovered_existing) = match recovered {
            PendingOfferRecovery::Published(message_id) => (message_id, true),
            PendingOfferRecovery::Absent => (
                send_assignment_request(
                    ctx,
                    &dispatcher,
                    &assignment,
                    attempt.attempt,
                    &attempt.selected,
                    assignment.neutral_integrator,
                )
                .await?,
                false,
            ),
            PendingOfferRecovery::Uncertain(reason) => {
                assignment.state = IntegratorAssignmentState::RequiresHuman;
                assignment.updated_at_ms = now_ms();
                if let Some(current) = assignment.attempts.last_mut() {
                    current.reason = Some(reason);
                }
                let terminal = assignment.clone();
                store.update(|current| {
                    archive(current, &terminal);
                    Ok(())
                })?;
                return Ok(IntegratorObserveResult {
                    assignment_id: Some(terminal.assignment_id),
                    state: Some(IntegratorAssignmentState::RequiresHuman),
                    messages_processed: 0,
                    cursor: next_cursor,
                    cursor_reset: true,
                    action: "requires_human".to_string(),
                });
            }
        };
        if let Some(current) = assignment.attempts.last_mut() {
            current.request_message_id = Some(message_id.clone());
        }
        assignment.inbox_cursor = Some(message_id);
        next_cursor = assignment.inbox_cursor.clone();
        action = if recovered_existing {
            "recovered_offer"
        } else {
            "offered"
        }
        .to_string();
        store.update(|current| {
            if let Some(active) = &mut current.active {
                *active = assignment.clone();
            }
            Ok(())
        })?;
    }

    // Read new replies addressed to the dispatcher since the persisted cursor.
    let read = inbox(
        ctx,
        AgentInboxQuery {
            recipient: dispatcher.clone(),
            after: next_cursor.clone(),
            limit: INTEGRATOR_OBSERVE_LIMIT,
        },
    )
    .await?;
    if read.cursor_reset {
        // Fail closed: coordination history may be incomplete.
        assignment.state = IntegratorAssignmentState::RequiresHuman;
        assignment.updated_at_ms = now_ms();
        if let Some(attempt) = assignment.attempts.last_mut() {
            attempt.reason = Some(
                "inbox cursor reset: older coordination signals may have been missed; \
                 stop automatic mutation and recover dispatcher state"
                    .to_string(),
            );
        }
        store.update(|current| {
            if let Some(active) = &mut current.active {
                *active = assignment.clone();
            }
            Ok(())
        })?;
        return Ok(IntegratorObserveResult {
            assignment_id: Some(assignment.assignment_id.clone()),
            state: Some(IntegratorAssignmentState::RequiresHuman),
            messages_processed,
            cursor: next_cursor,
            cursor_reset: true,
            action: "requires_human".to_string(),
        });
    }

    let mut replies = read
        .messages
        .iter()
        .filter_map(|message| {
            parse_integrator_profile(&message.body).map(|profile| (message, profile))
        })
        .collect::<Vec<_>>();
    // Inbox delivery is newest-first. Apply acceptance checkpoints before
    // terminal replies from the same read so a fast Accepted -> Result pair
    // cannot be consumed in reverse and lost behind the advanced cursor.
    replies.sort_by(
        |(left_message, left_profile), (right_message, right_profile)| {
            profile_apply_order(left_profile)
                .cmp(&profile_apply_order(right_profile))
                .then_with(|| left_message.created_at_ms.cmp(&right_message.created_at_ms))
                .then_with(|| left_message.message_id.cmp(&right_message.message_id))
        },
    );
    for (message, profile) in replies {
        if !profile_message_matches(&assignment, &profile, message, &dispatcher) {
            continue;
        }
        if let IntegratorProfile::Result { digest, .. } = &profile {
            if ensure_reachable_snapshot(ctx, &digest.inspected_snapshot)
                .await
                .is_err()
            {
                continue;
            }
        }
        if apply_profile(&mut assignment, &profile, message, &dispatcher, now_ms())? {
            messages_processed += 1;
            action = assignment_action(assignment.state).to_string();
            store.update(|current| {
                if let Some(active) = &mut current.active {
                    *active = assignment.clone();
                }
                Ok(())
            })?;
        }
    }
    if !read.cursor.is_empty() {
        assignment.inbox_cursor = Some(read.cursor.clone());
        next_cursor = Some(read.cursor);
    }

    // Pre-acceptance timeout: advance to the next recorded candidate.
    if assignment.state == IntegratorAssignmentState::Offered {
        if let Some(timeout) = options.ack_timeout_ms.or(assignment.ack_timeout_ms) {
            let offered_at = assignment
                .attempts
                .last()
                .map(|attempt| attempt.offered_at_ms)
                .unwrap_or(0);
            let elapsed = now_ms().saturating_sub(offered_at).max(0) as u64;
            if elapsed >= timeout {
                if let Some(attempt) = assignment.attempts.last_mut() {
                    attempt.state = IntegratorAttemptState::TimedOut;
                }
                if assignment.attempts.len() < assignment.ranked.len() {
                    offer_next(
                        ctx,
                        &store,
                        &mut assignment,
                        Some("acknowledgement timed out"),
                    )
                    .await?;
                    action = "offered_next".to_string();
                } else {
                    assignment.state = IntegratorAssignmentState::Cancelled;
                    if let Some(attempt) = assignment.attempts.last_mut() {
                        attempt.reason =
                            Some("no candidate acknowledged within the timeout".to_string());
                    }
                    action = "cancelled".to_string();
                }
                store.update(|current| {
                    if let Some(active) = &mut current.active {
                        *active = assignment.clone();
                    }
                    Ok(())
                })?;
            }
        }
    }

    // Candidate-specific blocker with explicit dispatcher policy: fall back.
    if assignment.state == IntegratorAssignmentState::Blocked && options.fallback_on_blocked {
        if assignment.attempts.len() < assignment.ranked.len() {
            let reason = assignment
                .attempts
                .last()
                .and_then(|attempt| attempt.reason.clone())
                .unwrap_or_else(|| "candidate reported a blocker".to_string());
            offer_next(ctx, &store, &mut assignment, Some(&reason)).await?;
            action = "offered_next".to_string();
        } else {
            assignment.state = IntegratorAssignmentState::Blocked;
            if let Some(attempt) = assignment.attempts.last_mut() {
                attempt.reason = Some("no candidate could complete the assignment".to_string());
            }
            action = "blocked".to_string();
        }
        store.update(|current| {
            if let Some(active) = &mut current.active {
                *active = assignment.clone();
            }
            Ok(())
        })?;
    }

    // Terminal assignments move to bounded history.
    if matches!(
        assignment.state,
        IntegratorAssignmentState::Completed
            | IntegratorAssignmentState::Blocked
            | IntegratorAssignmentState::RequiresHuman
            | IntegratorAssignmentState::Cancelled
    ) {
        let terminal = assignment.clone();
        store.update(|current| {
            archive(current, &terminal);
            Ok(())
        })?;
        return Ok(IntegratorObserveResult {
            assignment_id: Some(terminal.assignment_id),
            state: Some(terminal.state),
            messages_processed,
            cursor: next_cursor,
            cursor_reset: false,
            action: match terminal.state {
                IntegratorAssignmentState::Completed => "completed".to_string(),
                IntegratorAssignmentState::Blocked => "blocked".to_string(),
                IntegratorAssignmentState::RequiresHuman => "requires_human".to_string(),
                _ => "cancelled".to_string(),
            },
        });
    }

    store.update(|current| {
        if let Some(active) = &mut current.active {
            *active = assignment.clone();
        }
        Ok(())
    })?;
    Ok(IntegratorObserveResult {
        assignment_id: Some(assignment.assignment_id),
        state: Some(assignment.state),
        messages_processed,
        cursor: next_cursor,
        cursor_reset: false,
        action,
    })
}

fn profile_apply_order(profile: &IntegratorProfile) -> u8 {
    match profile {
        IntegratorProfile::Accepted { .. } => 0,
        IntegratorProfile::Result { .. } | IntegratorProfile::Blocked { .. } => 1,
        IntegratorProfile::Assignment { .. } => 2,
    }
}

fn assignment_action(state: IntegratorAssignmentState) -> &'static str {
    match state {
        IntegratorAssignmentState::Accepted => "accepted",
        IntegratorAssignmentState::Completed => "completed",
        IntegratorAssignmentState::Blocked => "blocked",
        IntegratorAssignmentState::RequiresHuman => "requires_human",
        IntegratorAssignmentState::Cancelled => "cancelled",
        IntegratorAssignmentState::Revoked => "revoked",
        IntegratorAssignmentState::Created => "created",
        IntegratorAssignmentState::Offered => "offered",
    }
}

pub(super) fn profile_message_matches(
    assignment: &PersistedIntegratorAssignment,
    profile: &IntegratorProfile,
    message: &feanorfs_common::AgentMessage,
    dispatcher: &str,
) -> bool {
    let (assignment_id, attempt_number, about_snapshot, expected_kind) = match profile {
        IntegratorProfile::Assignment { .. } => return false,
        IntegratorProfile::Accepted {
            assignment_id,
            attempt,
            about_snapshot,
        } => (
            assignment_id,
            *attempt,
            about_snapshot,
            AgentMessageKind::Status,
        ),
        IntegratorProfile::Result {
            assignment_id,
            attempt,
            about_snapshot,
            ..
        } => (
            assignment_id,
            *attempt,
            about_snapshot,
            AgentMessageKind::Result,
        ),
        IntegratorProfile::Blocked {
            assignment_id,
            attempt,
            about_snapshot,
            ..
        } => (
            assignment_id,
            *attempt,
            about_snapshot,
            AgentMessageKind::Blocked,
        ),
    };
    let Some(attempt) = assignment
        .attempts
        .iter()
        .find(|candidate| candidate.attempt == attempt_number)
    else {
        return false;
    };
    if assignment_id != &assignment.assignment_id
        || about_snapshot != &assignment.about_snapshot
        || message.about_snapshot != assignment.about_snapshot
        || message.from != attempt.selected
        || message.to != dispatcher
        || message.kind != expected_kind
        || message.reply_to.as_deref() != attempt.request_message_id.as_deref()
    {
        return false;
    }
    match profile {
        IntegratorProfile::Result { digest, .. } => {
            digest.assignment_id == assignment.assignment_id
                && digest.about_snapshot == assignment.about_snapshot
                && digest.integrator == attempt.selected
        }
        IntegratorProfile::Accepted { .. } | IntegratorProfile::Blocked { .. } => true,
        IntegratorProfile::Assignment { .. } => false,
    }
}

/// Applies one `ffint1` reply to the assignment state machine. Returns true
/// when the assignment changed. Stale, duplicate, and superseded replies are
/// harmless no-ops; terminal replies must reference the original request.
pub(super) fn apply_profile(
    assignment: &mut PersistedIntegratorAssignment,
    profile: &IntegratorProfile,
    message: &feanorfs_common::AgentMessage,
    dispatcher: &str,
    now: i64,
) -> Result<bool> {
    if !profile_message_matches(assignment, profile, message, dispatcher) {
        return Ok(false);
    }
    let (profile_id, profile_attempt) = match profile {
        IntegratorProfile::Assignment { .. } => return Ok(false),
        IntegratorProfile::Accepted {
            assignment_id,
            attempt,
            ..
        }
        | IntegratorProfile::Result {
            assignment_id,
            attempt,
            ..
        }
        | IntegratorProfile::Blocked {
            assignment_id,
            attempt,
            ..
        } => (assignment_id, *attempt),
    };
    if profile_id != &assignment.assignment_id {
        return Ok(false);
    }
    let last_index = u32::try_from(assignment.attempts.len())
        .unwrap_or(u32::MAX)
        .saturating_sub(1);
    if profile_attempt != last_index || assignment.state == IntegratorAssignmentState::Revoked {
        return Ok(false);
    }
    let Some(attempt) = assignment
        .attempts
        .iter_mut()
        .find(|attempt| attempt.attempt == profile_attempt)
    else {
        return Ok(false);
    };
    if !attempt.state.is_open() {
        return Ok(false);
    }
    match profile {
        IntegratorProfile::Accepted { .. } => {
            if assignment.state != IntegratorAssignmentState::Offered {
                return Ok(false);
            }
            attempt.state = IntegratorAttemptState::Accepted;
            attempt.acceptance_message_id = Some(message.message_id.clone());
            assignment.state = IntegratorAssignmentState::Accepted;
        }
        IntegratorProfile::Result { digest, .. } => {
            if assignment.state != IntegratorAssignmentState::Accepted {
                return Ok(false);
            }
            // A terminal reply to an accepted request must reference it.
            if message.reply_to.as_deref() != attempt.request_message_id.as_deref() {
                return Ok(false);
            }
            if digest.assignment_id != assignment.assignment_id {
                return Ok(false);
            }
            attempt.state = match digest.state {
                IntegratorOutcomeState::Completed => IntegratorAttemptState::Completed,
                IntegratorOutcomeState::Blocked => IntegratorAttemptState::Blocked,
                IntegratorOutcomeState::RequiresHuman | IntegratorOutcomeState::Cancelled => {
                    IntegratorAttemptState::Blocked
                }
            };
            attempt.terminal_message_id = Some(message.message_id.clone());
            attempt.reason = Some(digest.outcome.clone());
            assignment.digest = Some(IntegratorDigest::clone(digest));
            assignment.state = match digest.state {
                IntegratorOutcomeState::Completed => IntegratorAssignmentState::Completed,
                IntegratorOutcomeState::Blocked => IntegratorAssignmentState::Blocked,
                IntegratorOutcomeState::RequiresHuman => IntegratorAssignmentState::RequiresHuman,
                IntegratorOutcomeState::Cancelled => IntegratorAssignmentState::Cancelled,
            };
        }
        IntegratorProfile::Blocked { reason, .. } => {
            if !matches!(
                assignment.state,
                IntegratorAssignmentState::Offered | IntegratorAssignmentState::Accepted
            ) {
                return Ok(false);
            }
            attempt.state = IntegratorAttemptState::Blocked;
            attempt.reason = Some(reason.clone());
            attempt.terminal_message_id = Some(message.message_id.clone());
            assignment.state = IntegratorAssignmentState::Blocked;
        }
        IntegratorProfile::Assignment { .. } => unreachable!(),
    }
    assignment.updated_at_ms = now;
    Ok(true)
}

/// Resumes observation after a dispatcher restart (INT-6): loads durable
/// state and performs one observation pass. Never re-sends a recorded
/// request; a lost or corrupt state file fails closed instead of authorizing
/// a new integrator automatically.
///
/// # Errors
/// Returns an error for missing/corrupt dispatcher state.
pub async fn integrator_resume(
    ctx: &SyncCtx<'_>,
    options: IntegratorObserveOptions,
) -> Result<IntegratorObserveResult> {
    let store = IntegratorStore::open(ctx.base)?;
    if store.load()?.active.is_none() {
        return Ok(IntegratorObserveResult {
            assignment_id: None,
            state: None,
            messages_processed: 0,
            cursor: None,
            cursor_reset: false,
            action: "none".to_string(),
        });
    }
    integrator_observe(ctx, options).await
}
