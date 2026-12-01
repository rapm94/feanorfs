use super::verify::*;
use super::*;
/// Outcome of one guarded apply pass.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(tag = "outcome", rename_all = "snake_case")]
pub enum ResolutionApplyOutcome {
    /// Published; the returned id is the new workspace head.
    Published { head: String },
    /// Typed stale/invalid outcome; the current conflict survives unchanged.
    Stale {
        kind: ResolutionStaleKind,
        diagnostics: Vec<String>,
    },
}

/// Prepares one automatic resolution job for the exact current conflict at
/// `path`.
///
/// Requires a real current conflict in the workspace head and a typed
/// prevention-exhausted/violated reason; refuses anything else. Runs under
/// the existing sync ownership.
///
/// # Errors
/// Returns an error for no current conflict, missing prevention reason,
/// designation refusal, or invalid state.
pub async fn prepare_resolution_job(
    ctx: &SyncCtx<'_>,
    path: &str,
    prevention: PreventionReason,
) -> Result<ResolutionJob> {
    recover_uncertain_publications(ctx).await?;
    let _lock = SyncLock::acquire(ctx.base)?;
    prepare_resolution_job_guarded(ctx, path, prevention).await
}

/// Guarded preparation for callers that already hold sync/runner ownership.
pub(crate) async fn prepare_resolution_job_guarded(
    ctx: &SyncCtx<'_>,
    path: &str,
    prevention: PreventionReason,
) -> Result<ResolutionJob> {
    ensure!(
        ctx.format_version() >= 3,
        "{}",
        crate::agent::continuous::unsupported_schema_failure(
            "automatic resolution requires format v3; run `feanorfs migrate` first"
        )
    );
    ensure!(
        !prevention.detail().trim().is_empty(),
        "automatic job preparation requires a typed prevention-exhausted/violated reason"
    );
    let Some(head) = ctx.api.get_head(ctx.workspace_id()).await? else {
        bail!("workspace head disappeared during automatic job preparation");
    };
    let engine = SnapshotEngine::new(ctx);
    let snapshot = engine.load_snapshot(&head).await?;
    let state = engine.objects.get_tree_state(&snapshot.root).await?;
    let conflict = state
        .conflicts
        .iter()
        .find(|candidate| candidate.path == path)
        .with_context(|| {
            format!(
                "no current conflict at '{path}' in the workspace head; \
                 automatic job preparation refused"
            )
        })?;
    ensure!(
        ctx.db.is_conflict_fingerprinted(path).await?,
        "conflict at '{path}' is a legacy unfingerprinted record (no valid identity \
         sidecar beside its artifacts); it can be resolved manually but can never \
         enter automatic prepare/apply"
    );

    let designation = designate_conflict_owner(ctx, path)
        .await
        .map_err(|refusal| match refusal.kind {
            DesignationRefusalKind::ProjectionIncomplete => {
                crate::agent::continuous::unsupported_schema_failure(refusal.detail)
            }
            DesignationRefusalKind::NoRoster
            | DesignationRefusalKind::NoCapableRoster
            | DesignationRefusalKind::ActiveAssignmentExists => anyhow::Error::new(refusal),
        })?;
    let task_id = designation
        .task_id
        .clone()
        .context("owner designation must bind a canonical task before job preparation")?;

    let binding = IdentityBinding {
        task_id: Some(&task_id),
        intent_message_ids: &designation.intent_message_ids,
        assignment_id: Some(&designation.assignment_id),
        attempt: Some(designation.attempt),
        designated_owner: Some(&designation.owner),
        verification_policy: Some(RESOLUTION_VERIFICATION_POLICY_ID),
    };
    let identity = conflict_identity_from_edit(
        ctx.workspace_id(),
        &head,
        &head,
        &snapshot.root,
        conflict,
        feanorfs_common::ConflictKind::EditEdit,
        &binding,
    );
    let fingerprint = compute_conflict_identity_fingerprint(&identity);
    validate_conflict_identity(&identity)?;

    // Causal references: the accepted intent ids bound by the designation
    // plus every applied-ancestry message id touching the path (source ids,
    // causal bases, superseded decisions of accepted path-covering
    // proposals). Sorted, unique, bounded — never empty while accepted
    // coverage exists.
    let ancestry_ids = path_ancestry_message_ids(ctx, path)?;
    let accepted_intents = if designation.intent_message_ids.is_empty() {
        // Fallback designations bind no intents; derive the accepted
        // path-covering intents so the job stays fully provable.
        ancestry_ids.clone()
    } else {
        designation.intent_message_ids.clone()
    };
    let designation_evidence = OwnerDesignationEvidence {
        method: match designation.method {
            crate::integrator::OwnerDesignationMethod::CausalEligible => {
                OwnerDesignationMethod::CausalEligible
            }
            crate::integrator::OwnerDesignationMethod::IntegratorFallback => {
                OwnerDesignationMethod::IntegratorFallback
            }
        },
        nonce: designation.evidence.nonce.clone(),
        roster_fingerprint: designation.evidence.roster_fingerprint.clone(),
        eligible: designation.evidence.eligible.clone(),
        ranked: designation.evidence.ranked.clone(),
        reasoning: designation.evidence.reasoning.clone(),
        attempt: designation.attempt,
    };
    validate_designation_evidence(&designation_evidence)?;

    let job_id = feanorfs_common::generate_assignment_id()?;
    let candidate_destination = candidate_path_for(&job_id, designation.attempt);
    let artifacts = artifact_descriptors(ctx, path, &conflict_dir_for(ctx, path).await?);
    let last_resort_reason = prevention.detail().to_string();
    let job = ResolutionJob {
        schema_version: RESOLUTION_SCHEMA_VERSION,
        job_id,
        task_id,
        assignment_id: designation.assignment_id.clone(),
        attempt: designation.attempt,
        workspace_id: ctx.workspace_id().to_string(),
        owner: designation.owner.clone(),
        conflict: identity.clone(),
        conflict_fingerprint: fingerprint.clone(),
        current_snapshot: head.clone(),
        about_snapshot: head.clone(),
        tree_root: snapshot.root.clone(),
        accepted_intents,
        causal_refs: ancestry_ids,
        artifacts,
        candidate_destination: feanorfs_common::CandidateDestination {
            path: candidate_destination,
            create_new: true,
        },
        allowed_output_paths: vec![path.to_string()],
        verification: feanorfs_common::VerificationPolicyRef {
            policy_id: RESOLUTION_VERIFICATION_POLICY_ID.to_string(),
            command_config_ref: feanorfs_common::RESOLUTION_VERIFICATION_CONFIG_REF.to_string(),
            timeout_ms: feanorfs_common::RESOLUTION_DEFAULT_VERIFICATION_TIMEOUT_MS,
            freshness_required: true,
        },
        prevention,
        last_resort_reason,
        designation: designation_evidence,
    };
    validate_resolution_job(&job)?;

    // The immutable job.json must be durable BEFORE the store record so the
    // projection can never show a job without its durable immutable file.
    let dir = job_dir(ctx.base, &job.job_id)?;
    tokio::fs::create_dir_all(&dir).await?;
    let payload = serde_json::to_vec(&job).context("serialize resolution job")?;
    crate::fs_util::atomic_write_durable(&dir, RESOLUTION_JOB_FILE, &payload).await?;

    let record = PersistedResolutionJob {
        schema_version: RESOLUTION_STORE_SCHEMA_VERSION,
        job: job.clone(),
        assignment_state: ResolutionAssignmentState::Active,
        created_at_ms: now_ms(),
        verified_at_ms: None,
        result: None,
        question_generation: 0,
        human_answer: None,
        answer_message_id: None,
    };
    let store = ResolutionStore::open(ctx.base)?;
    store.update(|state| {
        ensure!(
            !state
                .jobs
                .iter()
                .any(|existing| existing.job.job_id == job.job_id),
            "resolution job {} already exists",
            job.job_id
        );
        // One active job per fingerprint: another NON-TERMINAL job for the
        // same conflict fingerprint (Active with or without a submitted
        // result, including requires_human escalations, or an in-flight
        // PublicationUncertain apply) refuses a second preparation.
        if state.jobs.iter().any(|existing| {
            existing.job.conflict_fingerprint == job.conflict_fingerprint
                && !existing.assignment_state.is_terminal()
        }) {
            return Err(anyhow::Error::new(
                ResolutionOpError::DuplicateFingerprintJob(job.conflict_fingerprint.clone()),
            ));
        }
        let non_terminal = state
            .jobs
            .iter()
            .filter(|existing| !existing.evictable())
            .count();
        if non_terminal >= RESOLUTION_MAX_JOBS {
            return Err(anyhow::Error::new(
                ResolutionOpError::ActiveJobLimitExceeded,
            ));
        }
        state.jobs.push(record);
        Ok(())
    })?;
    Ok(job)
}

/// Sorted unique message ids of the accepted ancestry touching `path`: every
/// accepted proposal whose scope covers the path contributes its intent
/// message id, its source message id, its causal base, and its superseded
/// decision ids. Bounded by [`feanorfs_common::RESOLUTION_MAX_CAUSAL_REFS`].
fn path_ancestry_message_ids(ctx: &SyncCtx<'_>, path: &str) -> Result<Vec<String>> {
    let state = WorkStore::open(ctx.base)?.load()?;
    let mut ids: Vec<String> = Vec::new();
    for task in &state.tasks {
        for proposal in &task.proposals {
            if proposal.state != WorkTaskState::Accepted {
                continue;
            }
            if !feanorfs_common::work_contract::scope_covers_path(&proposal.scope, path) {
                continue;
            }
            ids.push(proposal.intent_message_id.clone());
            if let Some(base) = &proposal.causal_base {
                ids.push(base.clone());
            }
            if proposal.source_message_id != proposal.intent_message_id {
                ids.push(proposal.source_message_id.clone());
            }
            ids.extend(proposal.superseded_decisions.iter().cloned());
        }
    }
    ids.sort();
    ids.dedup();
    ensure!(
        ids.len() <= feanorfs_common::RESOLUTION_MAX_CAUSAL_REFS,
        "causal reference set for '{path}' exceeds the {} bound",
        feanorfs_common::RESOLUTION_MAX_CAUSAL_REFS
    );
    Ok(ids)
}

async fn conflict_dir_for(ctx: &SyncCtx<'_>, path: &str) -> Result<PathBuf> {
    Ok(ctx
        .db
        .get_conflict_record(path)
        .await?
        .map(|record| PathBuf::from(record.conflict_dir))
        .unwrap_or_default())
}

fn artifact_descriptors(
    ctx: &SyncCtx<'_>,
    path: &str,
    conflict_dir: &Path,
) -> Vec<feanorfs_common::ArtifactDescriptor> {
    let state_root = ctx.state_dir().ok();
    let role_path = |suffix: &str| {
        let absolute = conflict_dir.join(format!("{path}{suffix}"));
        match &state_root {
            Some(root) => absolute
                .strip_prefix(root)
                // Descriptors are validated against portable forward-slash
                // rules; Windows separators must not leak into the contract.
                .map(|relative| feanorfs_common::normalize_path(&relative.to_string_lossy()))
                .unwrap_or_default(),
            None => String::new(),
        }
    };
    vec![
        feanorfs_common::ArtifactDescriptor {
            role: feanorfs_common::ArtifactRoleName::Original,
            path: role_path(".original"),
        },
        feanorfs_common::ArtifactDescriptor {
            role: feanorfs_common::ArtifactRoleName::Local,
            path: role_path(".local"),
        },
        feanorfs_common::ArtifactDescriptor {
            role: feanorfs_common::ArtifactRoleName::Cloud,
            path: role_path(".cloud"),
        },
    ]
}

/// Submits one closed resolution result for `job_id`.
///
/// Validates result schema/bounds, assignment/attempt/owner/fingerprint, and
/// the candidate descriptor against the immutable candidate file
/// (descriptor-open, symlink-reject). For `candidate_ready` the engine then
/// EXECUTES the fixed inline verification policy itself (bytes match, output
/// path allowed, size bound, descriptor consistency) and replaces the
/// result's verification summary with the recorded evidence; a candidate
/// that fails is rejected with a typed error. For `requires_human` the
/// engine assigns the monotonic per-fingerprint question generation.
/// Submission never modifies the worktree, conflict registry, artifacts, or
/// head — only the private resolution store records the result.
///
/// # Errors
/// Returns an error for replay, unknown jobs, revoked assignments, or
/// candidate mismatches.
pub async fn submit_resolution_result(
    ctx: &SyncCtx<'_>,
    job_id: &str,
    result: ResolutionResult,
) -> Result<ResolutionResult> {
    recover_uncertain_publications(ctx).await?;
    let _lock = SyncLock::acquire(ctx.base)?;
    let mut result = result;
    normalize_result_evidence(&mut result);
    validate_resolution_result(&result)?;
    ensure!(
        result.job_id == job_id,
        "result job id {} does not match the submission target {job_id}",
        result.job_id
    );
    let store = ResolutionStore::open(ctx.base)?;
    let job = store.load_job(job_id)?;
    ensure!(
        job.assignment_state == ResolutionAssignmentState::Active,
        "resolution assignment {job_id} is not active; submission rejected"
    );
    ensure!(
        job.result.is_none(),
        "resolution job {job_id} already has a submitted result; replay rejected"
    );
    ensure!(
        result.assignment_id == job.job.assignment_id
            && result.attempt == job.job.attempt
            && result.owner == job.job.owner
            && result.conflict_fingerprint == job.job.conflict_fingerprint,
        "result does not match the job's assignment/attempt/owner/fingerprint"
    );
    match result.outcome {
        ResolutionOutcome::CandidateReady => {
            let candidate = result
                .candidate
                .as_ref()
                .context("candidate_ready result requires a candidate descriptor")?;
            ensure!(
                candidate.path == job.job.candidate_destination.path,
                "candidate path {} must equal the job's engine-owned destination {}",
                candidate.path,
                job.job.candidate_destination.path
            );
            // The engine executes the fixed inline policy itself: read the
            // immutable file (descriptor-open, symlink-reject) and record
            // real evidence. A failing candidate is rejected typed.
            let (_bytes, summary) = verify_candidate_for_submit(ctx, &job, candidate).await?;
            result.verification = summary;
        }
        ResolutionOutcome::RequiresHuman => {
            // Store gains question state: the engine assigns the monotonic
            // per-fingerprint generation and records it with the result.
            let generation =
                next_question_generation(&store.load()?, &job.job.conflict_fingerprint);
            result.question_generation = generation;
        }
        ResolutionOutcome::NoChangeRequired
        | ResolutionOutcome::Blocked
        | ResolutionOutcome::Failed
        | ResolutionOutcome::Stale => {
            result.verification = inline_verify_no_candidate(&job.job, &result);
        }
    }

    let mut record = job;
    record.verified_at_ms = Some(now_ms());
    record.result = Some(result.clone());
    if result.outcome == ResolutionOutcome::RequiresHuman {
        record.question_generation = result.question_generation;
    }
    let store = ResolutionStore::open(ctx.base)?;
    store.update(|state| {
        let existing = ResolutionStore::find_mut(state, job_id)?;
        assert_state_transition(existing.assignment_state, ResolutionAssignmentState::Active)?;
        *existing = record;
        Ok(())
    })?;
    Ok(result)
}

/// Revokes (or marks superseded) one resolution assignment. The conflict,
/// its artifacts, and any candidate stay untouched; apply afterwards returns
/// a typed stale outcome.
///
/// # Errors
/// Returns an error for unknown jobs or terminal assignments.
pub async fn revoke_resolution_assignment(
    ctx: &SyncCtx<'_>,
    job_id: &str,
    superseded: bool,
) -> Result<()> {
    recover_uncertain_publications(ctx).await?;
    let _lock = SyncLock::acquire(ctx.base)?;
    let store = ResolutionStore::open(ctx.base)?;
    store.update(|state| {
        let record = ResolutionStore::find_mut(state, job_id)?;
        let next = if superseded {
            ResolutionAssignmentState::Superseded
        } else {
            ResolutionAssignmentState::Revoked
        };
        assert_state_transition(record.assignment_state, next)?;
        record.assignment_state = next;
        Ok(())
    })?;
    Ok(())
}

/// Next monotonic question generation for one conflict fingerprint: the
/// maximum generation already recorded for the fingerprint plus one. The
/// counter only resets when every record for the fingerprint is evicted by
/// trim (bounded store).
fn next_question_generation(state: &ResolutionStateFile, fingerprint: &str) -> u32 {
    state
        .jobs
        .iter()
        .filter(|record| record.job.conflict_fingerprint == fingerprint)
        .map(|record| record.question_generation)
        .max()
        .unwrap_or(0)
        .saturating_add(1)
}
/// Applies one submitted resolution result with guarded publication.
///
/// Each attempt revalidates the assignment state, verification freshness,
/// the conflict registry record, every identity field, and the candidate
/// descriptor immediately before a single CAS; a lost CAS discards the plan
/// and restarts ALL validation. Before the CAS a durable `publication-pending`
/// journal is written and the record moves to `PublicationUncertain`, so a
/// crash mid-publication converges on the next store load (bookkeeping is
/// idempotent). Cleanup happens only after confirmed success.
///
/// # Errors
/// Returns a typed stale/invalid outcome via [`ResolutionApplyOutcome::Stale`]
/// when any identity/candidate field changed, and an error for unknown jobs
/// or missing results.
pub async fn apply_resolution_job(
    ctx: &SyncCtx<'_>,
    job_id: &str,
) -> Result<ResolutionApplyOutcome> {
    recover_uncertain_publications(ctx).await?;
    let _lock = SyncLock::acquire(ctx.base)?;
    let mut last_error: Option<anyhow::Error> = None;
    for _ in 0..RESOLUTION_MAX_APPLY_REVALIDATIONS {
        let store = ResolutionStore::open(ctx.base)?;
        let job = store.load_job(job_id)?;
        let result = job
            .result
            .as_ref()
            .context("resolution job has no submitted result; apply before submit is refused")?;
        ensure!(
            matches!(
                result.outcome,
                ResolutionOutcome::CandidateReady | ResolutionOutcome::NoChangeRequired
            ),
            "apply requires a candidate_ready or no_change_required result; got {:?}",
            result.outcome
        );
        match publish_once(ctx, job_id).await {
            Ok(head) => {
                complete_publication(ctx, job_id).await?;
                return Ok(ResolutionApplyOutcome::Published { head });
            }
            Err(error) => {
                if let Some(stale) = error.downcast_ref::<StalePublication>() {
                    return Ok(ResolutionApplyOutcome::Stale {
                        kind: stale.kind,
                        diagnostics: vec![stale.detail.clone()],
                    });
                }
                if error.downcast_ref::<crate::snapshot::LostCas>().is_some() {
                    // Discard the plan and restart ALL validation.
                    last_error = Some(error);
                    continue;
                }
                return Err(error);
            }
        }
    }
    Err(last_error.unwrap_or_else(|| {
        crate::agent::continuous::retryable_volatility_failure(
            "workspace head changed too many times during guarded publication",
        )
    }))
}

/// One guarded CAS attempt for `job_id`.
///
/// Re-loads the record so EVERY attempt re-checks the assignment state
/// (must still be active for this attempt), verification freshness, and the
/// conflict registry record (still pending with a matching fingerprinted
/// sidecar) before building the publication. Then: plan → durable journal →
/// record `PublicationUncertain` (durable) → single CAS. On any in-process
/// failure nothing was published: the journal is deleted and the record is
/// reverted to `Active` so the retry loop (or a later apply) starts clean.
/// A crash after the journal/state but before the CAS is recovered on the
/// next store load (fails closed to `Stale` when the CAS did not win).
async fn publish_once(ctx: &SyncCtx<'_>, job_id: &str) -> Result<String> {
    let store = ResolutionStore::open(ctx.base)?;
    let job = store.load_job(job_id)?;
    let result = job
        .result
        .as_ref()
        .context("resolution job has no submitted result; apply before submit is refused")?;

    // Per-attempt assignment state re-check.
    if job.assignment_state != ResolutionAssignmentState::Active {
        return Err(anyhow::Error::new(StalePublication {
            kind: ResolutionStaleKind::AssignmentRevoked,
            detail: format!(
                "resolution assignment {job_id} is {:?}; apply refused",
                job.assignment_state
            ),
        }));
    }

    // Per-attempt verification freshness re-check (not once before the loop).
    if job.job.verification.freshness_required {
        let verified_at = job
            .verified_at_ms
            .context("fresh verification evidence is required but was never recorded")?;
        let elapsed = now_ms().saturating_sub(verified_at);
        if u64::try_from(elapsed).unwrap_or(u64::MAX) > job.job.verification.timeout_ms {
            return Err(anyhow::Error::new(StalePublication {
                kind: ResolutionStaleKind::VerificationExpired,
                detail: format!(
                    "verification evidence expired after {} ms (bound {})",
                    elapsed, job.job.verification.timeout_ms
                ),
            }));
        }
    }

    // Per-attempt registry re-verification: the record must still be pending
    // AND still fingerprinted — its fingerprint-keyed identity sidecar must
    // still exist beside the artifacts and still match the record (a
    // downgraded or mismatched sidecar means the automatic path is gone).
    let conflict_path = job.job.conflict.path.clone();
    if ctx.db.get_conflict_record(&conflict_path).await?.is_none() {
        return Err(anyhow::Error::new(StalePublication {
            kind: ResolutionStaleKind::ConflictMissing,
            detail: format!(
                "conflict registry record for '{}' is no longer pending",
                conflict_path
            ),
        }));
    }
    if !ctx.db.is_conflict_fingerprinted(&conflict_path).await? {
        return Err(anyhow::Error::new(StalePublication {
            kind: ResolutionStaleKind::IdentityMismatch,
            detail: format!(
                "fingerprinted identity sidecar beside '{conflict_path}' no longer matches \
                 the registry record"
            ),
        }));
    }

    let head = ctx.api.get_head(ctx.workspace_id()).await?;
    let Some(head) = head else {
        return Err(anyhow::Error::new(StalePublication {
            kind: ResolutionStaleKind::HeadChanged,
            detail: "workspace head disappeared during guarded publication".to_string(),
        }));
    };
    let engine = SnapshotEngine::new(ctx);
    engine
        .validate_resolution_head(&job.job.conflict, &head)
        .await?;
    let snapshot = engine.load_snapshot(&head).await?;
    let state = engine.objects.get_tree_state(&snapshot.root).await?;
    let Some(conflict) = state
        .conflicts
        .iter()
        .find(|candidate| candidate.path == conflict_path)
    else {
        return Err(anyhow::Error::new(StalePublication {
            kind: ResolutionStaleKind::ConflictMissing,
            detail: format!("conflict at '{conflict_path}' no longer exists in the current head"),
        }));
    };
    let binding = IdentityBinding {
        task_id: job.job.conflict.task_id.as_deref(),
        intent_message_ids: &job.job.conflict.intent_message_ids,
        assignment_id: job.job.conflict.assignment_id.as_deref(),
        attempt: job.job.conflict.attempt,
        designated_owner: job.job.conflict.designated_owner.as_deref(),
        verification_policy: job.job.conflict.verification_policy.as_deref(),
    };
    let recomputed = conflict_identity_from_edit(
        ctx.workspace_id(),
        &job.job.conflict.current_snapshot,
        &job.job.conflict.about_snapshot,
        &snapshot.root,
        conflict,
        feanorfs_common::ConflictKind::EditEdit,
        &binding,
    );
    if recomputed != job.job.conflict {
        return Err(anyhow::Error::new(StalePublication {
            kind: ResolutionStaleKind::IdentityMismatch,
            detail: format!("recomputed identity for '{conflict_path}' no longer matches the job"),
        }));
    }
    if compute_conflict_identity_fingerprint(&recomputed) != job.job.conflict_fingerprint {
        return Err(anyhow::Error::new(StalePublication {
            kind: ResolutionStaleKind::IdentityMismatch,
            detail: format!(
                "recomputed fingerprint for '{conflict_path}' no longer matches the job"
            ),
        }));
    }

    let plan = ResolutionPublication {
        identity: job.job.conflict.clone(),
        fingerprint: job.job.conflict_fingerprint.clone(),
        candidate: result.candidate.clone(),
        candidate_file: (result.outcome == ResolutionOutcome::CandidateReady)
            .then(|| job.job.candidate_destination.path.clone()),
        manual_state: None,
        additional: Vec::new(),
        expected_head: head,
        author: job.job.owner.clone(),
    };
    let planned = engine.plan_resolution_publication(plan).await?;

    // Durable journal + uncertain state BEFORE the single CAS.
    let dir = job_dir(ctx.base, job_id)?;
    let journal = PublicationPendingJournal {
        job_id: job_id.to_string(),
        expected_head: planned.expected_head.clone(),
        planned_head: planned.candidate_id.clone(),
        result: result.clone(),
    };
    write_publication_journal(&dir, &journal).await?;
    store.update(|state| {
        let record = ResolutionStore::find_mut(state, job_id)?;
        assert_state_transition(
            record.assignment_state,
            ResolutionAssignmentState::PublicationUncertain,
        )?;
        record.assignment_state = ResolutionAssignmentState::PublicationUncertain;
        Ok(())
    })?;

    #[cfg(test)]
    {
        use crate::snapshot::{consume_publish_crash, TestPublishCrashPoint};
        if consume_publish_crash(TestPublishCrashPoint::BeforeCas) {
            return Err(anyhow::anyhow!(
                "simulated crash before the guarded CAS (state: publication_uncertain)"
            ));
        }
    }

    match engine.commit_resolution_publication(&planned).await {
        Ok(head) => Ok(head),
        Err(error) => {
            // In-process failure: the CAS did not win (or never ran), so
            // nothing was published. Drop the journal and revert to Active
            // so a retry (or a later apply) starts from a clean pre-CAS
            // state. A crash before this revert is recovered on load.
            let _ = tokio::fs::remove_file(dir.join(PUBLICATION_PENDING_JOURNAL_FILE)).await;
            if let Err(revert_error) = store.update(|state| {
                let record = ResolutionStore::find_mut(state, job_id)?;
                assert_state_transition(
                    record.assignment_state,
                    ResolutionAssignmentState::Active,
                )?;
                record.assignment_state = ResolutionAssignmentState::Active;
                Ok(())
            }) {
                tracing::warn!(
                    "failed to revert publication-uncertain state for {job_id}: {revert_error}"
                );
            }
            Err(error)
        }
    }
}

/// Durable bounded `publication-pending` journal written before the CAS.
#[derive(Debug, Clone, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
struct PublicationPendingJournal {
    job_id: String,
    /// Head the publication was planned against (pre-CAS).
    expected_head: String,
    /// Planned new head: the snapshot id the CAS was about to produce. On
    /// recovery, `head == planned_head` proves the CAS won.
    planned_head: String,
    result: ResolutionResult,
}

async fn write_publication_journal(dir: &Path, journal: &PublicationPendingJournal) -> Result<()> {
    let payload = serde_json::to_vec(journal).context("serialize publication-pending journal")?;
    ensure!(
        payload.len() <= RESOLUTION_MAX_JOURNAL_BYTES,
        "publication-pending journal exceeds its {} byte bound",
        RESOLUTION_MAX_JOURNAL_BYTES
    );
    crate::fs_util::atomic_write_durable(dir, PUBLICATION_PENDING_JOURNAL_FILE, &payload).await
}

async fn read_publication_journal(dir: &Path) -> Result<Option<PublicationPendingJournal>> {
    let path = dir.join(PUBLICATION_PENDING_JOURNAL_FILE);
    let bytes = match tokio::fs::read(&path).await {
        Ok(bytes) => bytes,
        Err(error) if error.kind() == ErrorKind::NotFound => return Ok(None),
        Err(error) => {
            return Err(error)
                .with_context(|| format!("read publication-pending journal {}", path.display()));
        }
    };
    ensure!(
        bytes.len() <= RESOLUTION_MAX_JOURNAL_BYTES,
        "publication-pending journal exceeds its {} byte bound",
        RESOLUTION_MAX_JOURNAL_BYTES
    );
    let journal: PublicationPendingJournal =
        serde_json::from_slice(&bytes).context("parse publication-pending journal")?;
    Ok(Some(journal))
}

/// Post-CAS bookkeeping + terminal completion. Idempotent: the history
/// record is appended only when no identical record exists, the registry
/// resolve is a removal, artifact cleanup tolerates absence, and the
/// Completed transition is validated. Runs on the apply success path and on
/// crash recovery, so a publication is completed EXACTLY once.
async fn complete_publication(ctx: &SyncCtx<'_>, job_id: &str) -> Result<()> {
    let store = ResolutionStore::open(ctx.base)?;
    let job = store.load_job(job_id)?;
    if job.assignment_state != ResolutionAssignmentState::PublicationUncertain {
        ensure!(
            job.assignment_state == ResolutionAssignmentState::Completed,
            "resolution job {job_id} cannot complete from {:?}",
            job.assignment_state
        );
        return Ok(());
    }
    let result = job
        .result
        .as_ref()
        .context("resolution job has no submitted result to complete")?;

    #[cfg(test)]
    {
        use crate::snapshot::{consume_publish_crash, TestPublishCrashPoint};
        if consume_publish_crash(TestPublishCrashPoint::AfterCas) {
            return Err(anyhow::anyhow!(
                "simulated crash after the CAS, before bookkeeping"
            ));
        }
    }

    let path = job.job.conflict.path.clone();
    let candidate_hash = result
        .candidate
        .as_ref()
        .filter(|_| result.outcome == ResolutionOutcome::CandidateReady)
        .map(|candidate| candidate.hash.as_str());
    let captured_registry = ctx.db.get_conflict_record(&path).await?;

    record_conflict_resolution_once(ctx, &job, candidate_hash).await?;

    #[cfg(test)]
    {
        use crate::snapshot::{consume_publish_crash, TestPublishCrashPoint};
        if consume_publish_crash(TestPublishCrashPoint::AfterHistory) {
            return Err(anyhow::anyhow!(
                "simulated crash after the history record, before the registry resolve"
            ));
        }
    }

    ctx.db.resolve_conflict_path(&path).await?;

    #[cfg(test)]
    {
        use crate::snapshot::{consume_publish_crash, TestPublishCrashPoint};
        if consume_publish_crash(TestPublishCrashPoint::AfterRegistry) {
            return Err(anyhow::anyhow!(
                "simulated crash after the registry resolve, before Completed"
            ));
        }
    }

    cleanup_conflict_artifacts(ctx, &job, captured_registry.as_ref()).await;
    store.update(|state| {
        let record = ResolutionStore::find_mut(state, job_id)?;
        assert_state_transition(
            record.assignment_state,
            ResolutionAssignmentState::Completed,
        )?;
        record.assignment_state = ResolutionAssignmentState::Completed;
        Ok(())
    })?;

    #[cfg(test)]
    {
        use crate::snapshot::{consume_publish_crash, TestPublishCrashPoint};
        if consume_publish_crash(TestPublishCrashPoint::AfterCompleted) {
            return Err(anyhow::anyhow!(
                "simulated crash after Completed, before artifact/journal cleanup"
            ));
        }
    }

    remove_job_dir(ctx, &job).await;
    Ok(())
}

/// Appends the typed history record exactly once: skips when an identical
/// record (path, candidate method, resolver, source hash) already exists,
/// which is what makes recovery idempotent.
async fn record_conflict_resolution_once(
    ctx: &SyncCtx<'_>,
    job: &PersistedResolutionJob,
    candidate_hash: Option<&str>,
) -> Result<()> {
    let path = job.job.conflict.path.clone();
    let resolver = job.job.owner.clone();
    let already = ctx
        .db
        .list_conflict_resolutions()
        .await?
        .iter()
        .any(|record| {
            record.path == path
                && record.method == "candidate"
                && record.resolver == resolver
                && record.source_file_hash.as_deref() == candidate_hash
        });
    if !already {
        ctx.db
            .record_conflict_resolution(
                &path,
                ResolutionMethod::Candidate,
                candidate_hash,
                &resolver,
            )
            .await?;
    }
    Ok(())
}

/// Best-effort removal of the materialized conflict artifacts once the
/// registry record is gone. Failures never undo a confirmed publication.
async fn cleanup_conflict_artifacts(
    ctx: &SyncCtx<'_>,
    job: &PersistedResolutionJob,
    captured: Option<&feanorfs_common::ConflictRecord>,
) {
    let path = job.job.conflict.path.clone();
    let Some(record) = captured else {
        return;
    };
    let conflict_dir = PathBuf::from(&record.conflict_dir);
    for artifact in [
        conflict_dir.join(format!("{path}.original")),
        conflict_dir.join(format!("{path}.local")),
        conflict_dir.join(format!("{path}.cloud")),
    ] {
        if artifact.is_file() {
            if let Err(error) = tokio::fs::remove_file(&artifact).await {
                tracing::warn!(
                    "failed to clean conflict artifact {}: {error}",
                    artifact.display()
                );
            }
        }
    }
    if let Ok(count) = ctx.db.count_pending_in_dir(&record.conflict_dir).await {
        if count == 0 && conflict_dir.is_dir() {
            if let Err(error) = tokio::fs::remove_dir_all(&conflict_dir).await {
                tracing::warn!(
                    "failed to clean conflict directory {}: {error}",
                    conflict_dir.display()
                );
            }
        }
    }
}

/// Removes the immutable job directory (job.json, candidate, journal) after
/// the record is durably Completed. Failures are logged; a surviving
/// directory is swept by the next recovery.
async fn remove_job_dir(ctx: &SyncCtx<'_>, job: &PersistedResolutionJob) {
    let dir = job_dir(ctx.base, &job.job.job_id);
    if let Ok(dir) = dir {
        if dir.is_dir() {
            if let Err(error) = tokio::fs::remove_dir_all(&dir).await {
                tracing::warn!(
                    "failed to clean resolution job directory {}: {error}",
                    dir.display()
                );
            }
        }
    }
}

/// Converges every `PublicationUncertain` record left by a crash and sweeps
/// orphaned journals/job directories. Call at the start of every engine
/// operation (the store-load hook): a job whose journal proves the CAS won
/// (current head == planned head) completes its bookkeeping and converges to
/// `Completed`; anything else fails closed to the terminal `Stale` state and
/// the conflict survives for manual action. Idempotent and bounded; returns
/// the number of uncertain records fully recovered.
pub async fn recover_uncertain_publications(ctx: &SyncCtx<'_>) -> Result<usize> {
    let store = ResolutionStore::open(ctx.base)?;
    let state = store.load()?;
    let uncertain: Vec<String> = state
        .jobs
        .iter()
        .filter(|record| record.assignment_state == ResolutionAssignmentState::PublicationUncertain)
        .map(|record| record.job.job_id.clone())
        .collect();
    let sweep: Vec<String> = state
        .jobs
        .iter()
        .filter(|record| record.assignment_state != ResolutionAssignmentState::PublicationUncertain)
        .map(|record| record.job.job_id.clone())
        .collect();
    if uncertain.is_empty() && sweep.is_empty() {
        return Ok(0);
    }
    let _lock = SyncLock::acquire(ctx.base)?;
    let mut recovered = 0;
    for job_id in uncertain {
        if recover_one_uncertain(ctx, &job_id).await? {
            recovered += 1;
        }
    }
    // Sweep: a journal surviving beside a terminal/working record is either
    // a crash between Completed and cleanup (remove the job dir) or a stale
    // pre-CAS journal (remove just the journal).
    for job_id in sweep {
        let dir = job_dir(ctx.base, &job_id)?;
        if !dir.join(PUBLICATION_PENDING_JOURNAL_FILE).is_file() {
            continue;
        }
        let job = store.load_job(&job_id)?;
        if job.assignment_state == ResolutionAssignmentState::Completed {
            remove_job_dir(ctx, &job).await;
        } else {
            let _ = tokio::fs::remove_file(dir.join(PUBLICATION_PENDING_JOURNAL_FILE)).await;
        }
    }
    Ok(recovered)
}

/// Recovers one `PublicationUncertain` record (called under the sync lock).
async fn recover_one_uncertain(ctx: &SyncCtx<'_>, job_id: &str) -> Result<bool> {
    let store = ResolutionStore::open(ctx.base)?;
    let job = store.load_job(job_id)?;
    if job.assignment_state != ResolutionAssignmentState::PublicationUncertain {
        return Ok(false);
    }
    let dir = job_dir(ctx.base, job_id)?;
    let head = ctx.api.get_head(ctx.workspace_id()).await?;
    // Unreadable/corrupt journal: the CAS proof is gone — fail closed.
    let journal = read_publication_journal(&dir).await.ok().flatten();
    let Some(head) = head else {
        // Head disappeared: the CAS outcome cannot be confirmed — fail closed.
        fail_closed_recovery(ctx, job_id).await?;
        return Ok(true);
    };
    let Some(journal) = journal else {
        fail_closed_recovery(ctx, job_id).await?;
        return Ok(true);
    };
    // A journal must bind the exact same job; anything else is corruption.
    if journal.job_id != job_id || journal.result.job_id != job_id {
        fail_closed_recovery(ctx, job_id).await?;
        return Ok(true);
    }
    if head == journal.planned_head {
        // The CAS won (the planned new head is the current head): re-run the
        // idempotent bookkeeping and converge to Completed.
        complete_publication(ctx, job_id).await?;
        Ok(true)
    } else {
        // The CAS did not win (crash before it, or it lost): nothing was
        // published — fail closed so the conflict survives for manual action.
        fail_closed_recovery(ctx, job_id).await?;
        Ok(true)
    }
}

/// Terminal fail-closed recovery for a `PublicationUncertain` record whose
/// CAS cannot be confirmed: mark `Stale`, drop the journal, preserve the
/// conflict.
async fn fail_closed_recovery(ctx: &SyncCtx<'_>, job_id: &str) -> Result<()> {
    let store = ResolutionStore::open(ctx.base)?;
    store.update(|state| {
        let record = ResolutionStore::find_mut(state, job_id)?;
        if record.assignment_state == ResolutionAssignmentState::PublicationUncertain {
            assert_state_transition(record.assignment_state, ResolutionAssignmentState::Stale)?;
            record.assignment_state = ResolutionAssignmentState::Stale;
        }
        Ok(())
    })?;
    let dir = job_dir(ctx.base, job_id)?;
    let _ = tokio::fs::remove_file(dir.join(PUBLICATION_PENDING_JOURNAL_FILE)).await;
    Ok(())
}

/// Writes the immutable engine-owned candidate file for one job from a
/// bounded byte stream (create-new, no-follow, fsync'd) and returns its
/// plaintext descriptor (path/hash/size/mode).
///
/// Allowed exactly while the job is `Active` and has either no submitted
/// result or a `requires_human` escalation (a submitted-without-candidate
/// state): the engine-owned candidate destination is created once and never
/// replaced. Rejects unknown/inactive jobs, an already-existing candidate,
/// a job with a candidate-bearing result, and oversized streams — all typed.
pub async fn put_resolution_candidate(
    ctx: &SyncCtx<'_>,
    job_id: &str,
    bytes: &[u8],
) -> Result<CandidateDescriptor> {
    recover_uncertain_publications(ctx).await?;
    let _lock = SyncLock::acquire(ctx.base)?;
    let store = ResolutionStore::open(ctx.base)?;
    let job = store.load_job(job_id)?;
    if job.assignment_state != ResolutionAssignmentState::Active {
        return Err(anyhow::Error::new(ResolutionOpError::JobNotActive {
            job_id: job_id.to_string(),
            state: job.assignment_state,
        }));
    }
    match &job.result {
        None => {}
        Some(result) if result.outcome == ResolutionOutcome::RequiresHuman => {}
        Some(_) => {
            return Err(anyhow::Error::new(
                ResolutionOpError::NotSubmittedWithoutCandidate(job_id.to_string()),
            ));
        }
    }
    if bytes.len() as u64 > feanorfs_common::RESOLUTION_MAX_CANDIDATE_BYTES {
        return Err(anyhow::Error::new(ResolutionOpError::CandidateTooLarge {
            job_id: job_id.to_string(),
            size: bytes.len() as u64,
        }));
    }

    let state_root = ctx.state_dir()?;
    let relative = job.job.candidate_destination.path.clone();
    let absolute = state_root.join(&relative);
    if let Some(parent) = absolute.parent() {
        tokio::fs::create_dir_all(parent).await?;
    }
    let file = open_create_new_no_follow(&absolute).map_err(|error| {
        if error.kind() == ErrorKind::AlreadyExists {
            anyhow::Error::new(ResolutionOpError::CandidateAlreadyExists(relative.clone()))
        } else {
            error.into()
        }
    })?;

    let metadata = {
        use tokio::io::AsyncWriteExt as _;
        let mut file = tokio::fs::File::from_std(file);
        // Bounded streaming write: never trust a caller length beyond the
        // engine bound (the up-front check already rejected oversized
        // streams; the loop re-enforces it per chunk).
        let mut remaining = feanorfs_common::RESOLUTION_MAX_CANDIDATE_BYTES;
        for chunk in bytes.chunks(64 * 1024) {
            ensure!(
                remaining >= chunk.len() as u64,
                "candidate stream exceeds the {} byte bound",
                feanorfs_common::RESOLUTION_MAX_CANDIDATE_BYTES
            );
            file.write_all(chunk).await?;
            remaining -= chunk.len() as u64;
        }
        file.sync_all().await?;
        let metadata = file.metadata().await?;
        let mode = crate::snapshot::portable_file_mode(&metadata);
        (metadata, mode)
    };
    if let Some(parent) = absolute.parent() {
        sync_candidate_parent_dir(parent).await?;
    }
    let (_, mode) = metadata;
    let hash = feanorfs_common::hash_bytes(bytes);
    Ok(CandidateDescriptor {
        path: relative,
        hash,
        size: bytes.len() as u64,
        mode,
        deleted: false,
    })
}

/// Materializes the authenticated base/ours/theirs legs of one job into the
/// engine-owned job directory, so the designated agent on another machine can
/// reconstruct the context it did not observe live without depending on
/// shared local filesystem paths.
///
/// Each present leg is downloaded by its encrypted blob hash, re-hashed
/// before decrypt, decrypted with the path-bound workspace key, verified
/// against the descriptor's plaintext size, and written create-new, no-follow
/// with fsync. Deleted or absent legs produce no file.
///
/// # Errors
/// Returns an error for unknown/non-active jobs, unsafe destinations, or any
/// download/integrity failure.
pub async fn materialize_resolution_legs(
    ctx: &SyncCtx<'_>,
    job_id: &str,
) -> Result<Vec<(feanorfs_common::ArtifactRoleName, PathBuf)>> {
    recover_uncertain_publications(ctx).await?;
    let _lock = SyncLock::acquire(ctx.base)?;
    let store = ResolutionStore::open(ctx.base)?;
    let job = store.load_job(job_id)?;
    if job.assignment_state != ResolutionAssignmentState::Active {
        return Err(anyhow::Error::new(ResolutionOpError::JobNotActive {
            job_id: job_id.to_string(),
            state: job.assignment_state,
        }));
    }
    let conflict = &job.job.conflict;
    let legs = [
        (feanorfs_common::ArtifactRoleName::Original, &conflict.base),
        (feanorfs_common::ArtifactRoleName::Local, &conflict.ours),
        (feanorfs_common::ArtifactRoleName::Cloud, &conflict.theirs),
    ];
    let state_root = ctx.state_dir()?;
    let job_dir = state_root
        .join("orchestrator")
        .join("resolution")
        .join("jobs")
        .join(&job.job.job_id);
    tokio::fs::create_dir_all(&job_dir).await?;
    let read_root = crate::workspace_read::WorkspaceReadRoot::open(&state_root)?;
    let mut materialized = Vec::new();
    for (role, leg) in legs {
        if leg.deleted || !leg.present {
            continue;
        }
        let destination = job_dir.join(format!("leg-{}.bin", role.as_str()));
        // The head's conflict triple records base/ours sizes as 0 (only the
        // live theirs leg carries a size); 0 means "not recorded" and skips
        // the size check while the AEAD + ciphertext hash still bind the
        // exact blob.
        let plaintext =
            crate::large_file::read_bytes(ctx, &conflict.path, &leg.hash, leg.size).await?;
        if leg.size != 0 && plaintext.len() as u64 != leg.size {
            anyhow::bail!(
                "materialized leg {:?} size mismatch: got {}, expected {}",
                role,
                plaintext.len(),
                leg.size
            );
        }
        let file = match open_create_new_no_follow(&destination) {
            Ok(file) => file,
            Err(error) if error.kind() == std::io::ErrorKind::AlreadyExists => {
                let relative = format!(
                    "orchestrator/resolution/jobs/{}/leg-{}.bin",
                    job.job.job_id,
                    role.as_str()
                );
                let (existing, _) = read_root
                    .read_regular_stable(&relative, plaintext.len() as u64)
                    .await?;
                ensure!(
                    existing == plaintext,
                    "preserved resolution leg {:?} was modified; refusing to replace it",
                    role
                );
                materialized.push((role, destination));
                continue;
            }
            Err(error) => return Err(error.into()),
        };
        {
            use tokio::io::AsyncWriteExt as _;
            let mut file = tokio::fs::File::from_std(file);
            file.write_all(&plaintext).await?;
            file.sync_all().await?;
        }
        if let Some(parent) = destination.parent() {
            sync_candidate_parent_dir(parent).await?;
        }
        materialized.push((role, destination));
    }
    Ok(materialized)
}

/// Create-new + no-follow open of the candidate destination.
#[cfg(unix)]
fn open_create_new_no_follow(path: &Path) -> std::io::Result<std::fs::File> {
    use std::os::unix::fs::OpenOptionsExt as _;

    std::fs::OpenOptions::new()
        .write(true)
        .create_new(true)
        .custom_flags(libc::O_NOFOLLOW | libc::O_CLOEXEC)
        .open(path)
}

#[cfg(windows)]
fn open_create_new_no_follow(path: &Path) -> std::io::Result<std::fs::File> {
    use std::os::windows::fs::OpenOptionsExt as _;

    std::fs::OpenOptions::new()
        .write(true)
        .create_new(true)
        .custom_flags(0x0020_0000 | 0x0200_0000) // FILE_OPEN_REPARSE_POINT | FILE_OPEN_FOR_BACKUP_INTENT
        .open(path)
}

#[cfg(not(any(unix, windows)))]
fn open_create_new_no_follow(path: &Path) -> std::io::Result<std::fs::File> {
    std::fs::OpenOptions::new()
        .write(true)
        .create_new(true)
        .open(path)
}

/// Fsync the candidate's parent directory so the create-new entry survives
/// power loss (Unix only; the file itself is always fsynced).
async fn sync_candidate_parent_dir(parent: &Path) -> Result<()> {
    #[cfg(unix)]
    {
        let display = parent.to_path_buf();
        let sync_path = display.clone();
        tokio::task::spawn_blocking(move || -> std::io::Result<()> {
            std::fs::File::open(&sync_path)?.sync_all()
        })
        .await
        .map_err(|join| anyhow::anyhow!("candidate parent sync task failed: {join}"))?
        .map_err(|error| crate::durable::durability_uncertain(&display, error))?;
    }
    #[cfg(not(unix))]
    {
        let _ = parent;
    }
    Ok(())
}

/// Records a typed human answer bound to one exact escalation. Validates the
/// answer against the stored
/// job/assignment/attempt/fingerprint and the exact question generation
/// (stale generations and duplicate answers are rejected typed).
/// `Defer`/`KeepUnresolved` record terminal states without publication;
/// `SubmitCandidate` routes through the SAME candidate validation as
/// `submit_resolution_result` (engine inline verification) and records a
/// `candidate_ready` result that a later guarded apply publishes.
pub async fn answer_resolution(
    ctx: &SyncCtx<'_>,
    answer: HumanResolutionAnswer,
) -> Result<HumanResolutionAnswer> {
    recover_uncertain_publications(ctx).await?;
    let _lock = SyncLock::acquire(ctx.base)?;
    let mut answer = answer;
    normalize_answer_evidence(&mut answer);
    validate_human_resolution_answer(&answer)?;
    let store = ResolutionStore::open(ctx.base)?;
    let job = store.load_job(&answer.job_id)?;
    if job.assignment_state != ResolutionAssignmentState::Active {
        return Err(anyhow::Error::new(ResolutionOpError::JobNotActive {
            job_id: answer.job_id.clone(),
            state: job.assignment_state,
        }));
    }
    if !(answer.assignment_id == job.job.assignment_id
        && answer.attempt == job.job.attempt
        && answer.conflict_fingerprint == job.job.conflict_fingerprint)
    {
        return Err(anyhow::Error::new(
            ResolutionOpError::AnswerBindingMismatch {
                job_id: answer.job_id.clone(),
                detail: format!(
                    "answer binds assignment '{}' attempt {} fingerprint '{}', but the job holds \
                 assignment '{}' attempt {} fingerprint '{}'",
                    answer.assignment_id,
                    answer.attempt,
                    answer.conflict_fingerprint,
                    job.job.assignment_id,
                    job.job.attempt,
                    job.job.conflict_fingerprint
                ),
            },
        ));
    }
    let stored = job
        .result
        .as_ref()
        .context("resolution job has no submitted result; there is no question to answer")?;
    if stored.outcome != ResolutionOutcome::RequiresHuman {
        return Err(anyhow::Error::new(
            ResolutionOpError::NoOutstandingQuestion(answer.job_id.clone()),
        ));
    }
    if answer.question_generation != job.question_generation {
        return Err(anyhow::Error::new(
            ResolutionOpError::StaleQuestionGeneration {
                job_id: answer.job_id.clone(),
                expected: job.question_generation,
                received: answer.question_generation,
            },
        ));
    }

    match answer.chosen_option {
        HumanResolutionOption::Defer => {
            store.update(|state| {
                let record = ResolutionStore::find_mut(state, &answer.job_id)?;
                assert_state_transition(
                    record.assignment_state,
                    ResolutionAssignmentState::Deferred,
                )?;
                record.assignment_state = ResolutionAssignmentState::Deferred;
                record.human_answer = Some(answer.clone());
                Ok(())
            })?;
        }
        HumanResolutionOption::KeepUnresolved => {
            store.update(|state| {
                let record = ResolutionStore::find_mut(state, &answer.job_id)?;
                assert_state_transition(
                    record.assignment_state,
                    ResolutionAssignmentState::KeepUnresolved,
                )?;
                record.assignment_state = ResolutionAssignmentState::KeepUnresolved;
                record.human_answer = Some(answer.clone());
                Ok(())
            })?;
        }
        HumanResolutionOption::SubmitCandidate => {
            let candidate = answer
                .candidate
                .as_ref()
                .context("submit_candidate answer must carry a candidate descriptor")?;
            ensure!(
                candidate.path == job.job.candidate_destination.path,
                "candidate path {} must equal the job's engine-owned destination {}",
                candidate.path,
                job.job.candidate_destination.path
            );
            let (_bytes, summary) = verify_candidate_for_submit(ctx, &job, candidate).await?;
            let result = ResolutionResult {
                schema_version: RESOLUTION_SCHEMA_VERSION,
                outcome: ResolutionOutcome::CandidateReady,
                job_id: job.job.job_id.clone(),
                assignment_id: job.job.assignment_id.clone(),
                attempt: job.job.attempt,
                owner: job.job.owner.clone(),
                conflict_fingerprint: job.job.conflict_fingerprint.clone(),
                candidate: Some(candidate.clone()),
                verification: summary,
                diagnostics: vec![],
                question: None,
                human_reason: None,
                question_generation: 0,
                safe_options: vec![],
            };
            validate_resolution_result(&result)?;
            let mut record = job;
            record.verified_at_ms = Some(now_ms());
            record.result = Some(result.clone());
            record.human_answer = Some(answer.clone());
            let store = ResolutionStore::open(ctx.base)?;
            store.update(|state| {
                let existing = ResolutionStore::find_mut(state, &answer.job_id)?;
                assert_state_transition(
                    existing.assignment_state,
                    ResolutionAssignmentState::Active,
                )?;
                *existing = record;
                Ok(())
            })?;
        }
    }
    Ok(answer)
}

/// Publishes the exact saved answer. A failed or uncertain send leaves it
/// retryable; duplicate signals reduce to the same answer. A receipt avoids
/// another send after confirmed publication, but does not claim peer receipt.
pub async fn publish_saved_human_answer(
    ctx: &SyncCtx<'_>,
    job_id: &str,
    question_generation: Option<u32>,
) -> Result<String> {
    let store = ResolutionStore::open(ctx.base)?;
    let record = store.load_job(job_id)?;
    let answer = record
        .human_answer
        .context("no saved human answer; record an answer first")?;
    if let Some(generation) = question_generation {
        ensure!(
            generation == answer.question_generation,
            "saved answer belongs to a different question generation"
        );
    }
    if let Some(message_id) = record.answer_message_id {
        return Ok(message_id);
    }
    let message_id = crate::resolution_protocol::send_human_answer(ctx, &answer).await?;
    store.update(|state| {
        let record = ResolutionStore::find_mut(state, job_id)?;
        ensure!(
            record.human_answer.as_ref() == Some(&answer),
            "saved human answer changed during publication"
        );
        record.answer_message_id = Some(message_id.clone());
        Ok(())
    })?;
    Ok(message_id)
}

/// Records the terminal `Deferred` state for one assignment without any
/// publication; the conflict is preserved for later manual action.
///
/// # Errors
/// Returns an error for unknown jobs or assignments that are not active.
pub async fn defer_resolution(ctx: &SyncCtx<'_>, job_id: &str) -> Result<()> {
    recover_uncertain_publications(ctx).await?;
    let _lock = SyncLock::acquire(ctx.base)?;
    let store = ResolutionStore::open(ctx.base)?;
    store.update(|state| {
        let record = ResolutionStore::find_mut(state, job_id)?;
        ensure!(
            record.assignment_state == ResolutionAssignmentState::Active,
            "resolution assignment {job_id} is not active; defer refused"
        );
        assert_state_transition(record.assignment_state, ResolutionAssignmentState::Deferred)?;
        record.assignment_state = ResolutionAssignmentState::Deferred;
        Ok(())
    })?;
    Ok(())
}

/// Pure helper: validates a candidate descriptor against concrete content
/// bytes (used by tests and adapters; the engine re-validates from the
/// immutable file).
#[must_use]
pub fn candidate_matches_bytes(candidate: &CandidateDescriptor, bytes: &[u8]) -> bool {
    if candidate.deleted {
        return bytes.is_empty();
    }
    candidate.size == bytes.len() as u64 && feanorfs_common::hash_bytes(bytes) == candidate.hash
}

/// Bounded metadata-only status projection of one resolution job
/// (ids/state/counts only; never paths, identities, or bodies).
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct ResolutionJobStatus {
    /// 128-bit engine job id (32 lowercase hex chars).
    pub job_id: String,
    /// 128-bit assignment id (32 lowercase hex chars).
    pub assignment_id: String,
    pub attempt: u32,
    pub owner: String,
    /// Exact conflict identity fingerprint this job is bound to.
    pub conflict_fingerprint: String,
    pub assignment_state: ResolutionAssignmentState,
    /// Outcome of the submitted result, if any.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub outcome: Option<ResolutionOutcome>,
    /// Monotonic per-fingerprint question generation of the escalation this
    /// job carries (0 when no question was ever recorded). Every human
    /// answer must reference the exact generation.
    pub question_generation: u32,
    pub created_at_ms: i64,
    /// Verification evidence time recorded at submit (freshness bound).
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub verified_at_ms: Option<i64>,
}

/// Bounded metadata-only projection of the whole resolution store
/// (ids/state/counts only; never paths or bodies).
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct ResolutionStatusProjection {
    pub schema_version: u32,
    pub jobs: Vec<ResolutionJobStatus>,
}

/// Reads the bounded resolution status projection. `job_id` restricts the
/// projection to one job; unknown ids yield an empty projection. First
/// converges any crash-left `PublicationUncertain` records (the store-load
/// recovery hook), then reads. Never touches the worktree, registry,
/// artifacts, or head beyond that recovery.
///
/// # Errors
/// Returns an error for corrupt or unsupported-schema store state.
pub async fn resolution_status(
    ctx: &SyncCtx<'_>,
    job_id: Option<&str>,
) -> Result<ResolutionStatusProjection> {
    recover_uncertain_publications(ctx).await?;
    let store = ResolutionStore::open(ctx.base)?;
    let state = store.load()?;
    let mut jobs: Vec<ResolutionJobStatus> = state
        .jobs
        .iter()
        .filter(|record| job_id.is_none_or(|id| record.job.job_id == id))
        .map(|record| ResolutionJobStatus {
            job_id: record.job.job_id.clone(),
            assignment_id: record.job.assignment_id.clone(),
            attempt: record.job.attempt,
            owner: record.job.owner.clone(),
            conflict_fingerprint: record.job.conflict_fingerprint.clone(),
            assignment_state: record.assignment_state,
            outcome: record.result.as_ref().map(|result| result.outcome),
            question_generation: record.question_generation,
            created_at_ms: record.created_at_ms,
            verified_at_ms: record.verified_at_ms,
        })
        .collect();
    jobs.sort_by(|left, right| {
        left.created_at_ms
            .cmp(&right.created_at_ms)
            .then_with(|| left.job_id.cmp(&right.job_id))
    });
    Ok(ResolutionStatusProjection {
        schema_version: RESOLUTION_STORE_SCHEMA_VERSION,
        jobs,
    })
}
