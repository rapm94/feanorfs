use super::*;
/// Materializes the first-class encrypted conflict triple for the integrator
/// (INT-8): read-only, project-litter-free, and head-preserving.
pub async fn materialize_conflicts(
    ctx: &SyncCtx<'_>,
    about_snapshot: &str,
    paths: &[String],
) -> Result<ConflictMaterializeResult> {
    if ctx.format_version() < 3 {
        return Err(crate::agent::continuous::unsupported_schema_failure(
            "conflict materialization requires format v3; run `feanorfs migrate` first",
        ));
    }
    let about = ensure_reachable_snapshot(ctx, about_snapshot).await?;
    feanorfs_common::validate_path_list(paths)?;
    let engine = SnapshotEngine::new(ctx);
    let snapshot = engine.load_snapshot(&about).await?;
    let state = engine.objects.get_tree_state(&snapshot.root).await?;

    let requested: HashSet<&str> = paths.iter().map(String::as_str).collect();
    let selected = state
        .conflicts
        .iter()
        .filter(|edit| {
            is_safe_rel_path(&edit.path)
                && (requested.is_empty() || requested.contains(edit.path.as_str()))
        })
        .collect::<Vec<_>>();
    ensure!(
        selected.len() <= feanorfs_common::INTEGRATOR_MAX_PATHS,
        "snapshot contains more than {} requested conflicts; supply an explicit bounded subset",
        feanorfs_common::INTEGRATOR_MAX_PATHS
    );
    ensure!(
        requested.is_empty() || selected.len() == requested.len(),
        "one or more requested conflict paths do not exist in the selected snapshot"
    );
    let mut edits: Vec<(ConcurrentEdit, ConflictKind)> = Vec::with_capacity(selected.len());
    for edit in selected {
        // Refuse stale materialization: the conflict must still exist with
        // identical legs in the current head.
        ensure_current_conflict(ctx, &about, edit).await?;
        let kind = classify_conflict_kind(
            edit.base.as_ref().unwrap_or(&legacy_missing(&edit.path)),
            edit.ours.as_ref(),
            edit.theirs.as_ref(),
            edit.theirs.is_none(),
        );
        edits.push((edit.clone(), kind));
    }

    let ts = feanorfs_common::now_unix_ms();
    let dir = crate::paths::conflicts_dir(ctx.base)?.join(format!("materialize_{ts}"));
    tokio::fs::create_dir_all(&dir).await?;

    let head = ctx.api.get_head(ctx.workspace_id()).await?;
    let mut entries = Vec::new();
    for (edit, kind) in &edits {
        let already = ctx.db.get_conflict_record(&edit.path).await?.is_some();
        if !already {
            write_materialized_triple(&dir, edit, ctx).await?;
            let dir_string = dir.to_string_lossy().to_string();
            match head.as_deref() {
                Some(head) => {
                    let identity = conflict_identity_from_edit(
                        ctx.workspace_id(),
                        head,
                        &about,
                        &snapshot.root,
                        edit,
                        *kind,
                        &IdentityBinding::default(),
                    );
                    let fingerprint =
                        feanorfs_common::compute_conflict_identity_fingerprint(&identity);
                    ctx.db
                        .upsert_conflict_fingerprinted(
                            &edit.path,
                            kind,
                            &dir_string,
                            ts,
                            &identity,
                            &fingerprint,
                        )
                        .await?;
                }
                None => {
                    ctx.db
                        .upsert_conflict(
                            &edit.path,
                            kind,
                            &dir_string,
                            ts,
                            crate::state::ConflictRecordStatus::Pending,
                        )
                        .await?;
                }
            }
        }
        entries.push(materialized_entry(&dir, edit, kind, already));
    }
    if !edits.is_empty() {
        let manifest: Vec<String> = edits.iter().map(|(edit, _)| edit.path.clone()).collect();
        tokio::fs::write(dir.join("manifest.json"), serde_json::to_string(&manifest)?).await?;
    }

    Ok(ConflictMaterializeResult {
        about_snapshot: about,
        conflict_dir: dir.to_string_lossy().into_owned(),
        entries,
    })
}

fn legacy_missing(path: &str) -> feanorfs_common::FileState {
    feanorfs_common::FileState {
        path: path.to_string(),
        hash: String::new(),
        size: 0,
        mtime: 0,
        deleted: true,
        mode: 0,
    }
}

/// Verifies the conflict still exists with identical legs in the current head
/// (a signal-only head with the same root is fine; a resolved conflict is not).
async fn ensure_current_conflict(
    ctx: &SyncCtx<'_>,
    about: &str,
    edit: &ConcurrentEdit,
) -> Result<()> {
    let head = ctx.api.get_head(ctx.workspace_id()).await?;
    let Some(head) = head else {
        return Err(crate::agent::continuous::retryable_volatility_failure(
            "workspace head disappeared during conflict materialization",
        ));
    };
    if head == about {
        return Ok(());
    }
    let engine = SnapshotEngine::new(ctx);
    let head_snapshot = engine.load_snapshot(&head).await?;
    let head_state = engine.objects.get_tree_state(&head_snapshot.root).await?;
    let current = head_state
        .conflicts
        .iter()
        .find(|candidate| candidate.path == edit.path);
    let Some(current) = current else {
        bail!(
            "conflict at '{}' was already resolved in the current head; refuse stale materialization",
            edit.path
        );
    };
    let legs_equal = |left: &Option<feanorfs_common::FileState>,
                      right: &Option<feanorfs_common::FileState>| {
        left.as_ref()
            .map(|leg| (&leg.hash, leg.size, leg.deleted, leg.mode))
            == right
                .as_ref()
                .map(|leg| (&leg.hash, leg.size, leg.deleted, leg.mode))
    };
    if !(legs_equal(&edit.base, &current.base)
        && legs_equal(&edit.ours, &current.ours)
        && legs_equal(&edit.theirs, &current.theirs))
    {
        bail!(
            "conflict at '{}' changed legs in the current head; refuse stale materialization",
            edit.path
        );
    }
    Ok(())
}

/// Writes `.original`/`.local`/`.cloud` artifacts for one conflict via the
/// sole canonical triple writer (strict policy). Absent cloud legs use the
/// existing `deleted` sentinel so `conflicts keep --cloud` can accept the
/// deletion; absent local legs use `deleted-locally`; absent base legs use
/// `missing`.
async fn write_materialized_triple(
    dir: &Path,
    edit: &ConcurrentEdit,
    ctx: &SyncCtx<'_>,
) -> Result<()> {
    write_conflict_triple_with_labels(
        dir,
        edit,
        ctx,
        None,
        "deleted-locally",
        "deleted",
        MaterializationPolicy::Strict,
    )
    .await
}

fn materialized_entry(
    dir: &Path,
    edit: &ConcurrentEdit,
    kind: &ConflictKind,
    already_materialized: bool,
) -> ConflictMaterializeEntry {
    let is_binary = |role: ArtifactRole| {
        crate::conflict_artifacts::read_binary_prefix(
            &resolve_artifact(dir, &edit.path, role),
            8 * 1024,
        )
        .is_some_and(|prefix| is_binary_content(&prefix))
    };
    ConflictMaterializeEntry {
        path: edit.path.clone(),
        kind: *kind,
        original_available: edit.base.is_some(),
        local_available: edit.ours.is_some(),
        cloud_available: edit.theirs.is_some(),
        is_binary: is_binary(ArtifactRole::Local) || is_binary(ArtifactRole::Cloud),
        already_materialized,
    }
}

/// How one conflict owner was designated.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum OwnerDesignationMethod {
    /// A causally older accepted proposal's author was eligible and selected
    /// under the transitive causal closure.
    CausalEligible,
    /// No causal order applied (concurrent/equal bases over the eligible
    /// roster); the auditable `ffint1` ranking drew.
    IntegratorFallback,
}

/// Bounded evidence of one owner designation.
///
/// Every field the wire [`feanorfs_common::resolution_contract`] evidence
/// block needs is carried here at the top level so the resolution engine can
/// map it without recomputation: the method, the fallback nonce and roster
/// fingerprint, the sorted unique eligible roster, the ranked roster, the
/// attempt, and the engine-produced reasoning. The causal path additionally
/// records the selected intent message id and sequence; the fallback path
/// keeps the full auditable draw.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct OwnerDesignationEvidence {
    /// How the owner was designated (causal ancestry vs `ffint1` fallback).
    pub method: OwnerDesignationMethod,
    /// OS-CSPRNG selection nonce consumed by the `ffint1` ranking (fallback
    /// draw only).
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub nonce: Option<String>,
    /// Blake3 of the canonical sorted eligible roster (fallback draw only).
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub roster_fingerprint: Option<String>,
    /// Sorted unique eligible agent names considered for designation.
    #[serde(default)]
    pub eligible: Vec<String>,
    /// Sorted unique ranked agent names (fallback draw only).
    #[serde(default)]
    pub ranked: Vec<String>,
    /// One attempt bound to the exact conflict fingerprint.
    pub attempt: u32,
    /// Bounded plain-language reasoning for the audit trail.
    pub reasoning: String,
    /// Full auditable draw when the `ffint1` fallback was used.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub draw: Option<IntegratorDraw>,
    /// Selected accepted proposal intent message id (causal path only).
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub selected_intent_message_id: Option<String>,
    /// Selected accepted proposal sequence (causal path only).
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub selected_sequence: Option<u64>,
}

/// One owner designation bound to an exact conflict fingerprint.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct OwnerDesignation {
    pub owner: String,
    pub method: OwnerDesignationMethod,
    /// 128-bit assignment id (32 lowercase hex chars).
    pub assignment_id: String,
    /// One attempt bound to the exact fingerprint.
    pub attempt: u32,
    pub task_id: Option<String>,
    /// Accepted intent/message ids bound to the conflict (sorted, unique).
    pub intent_message_ids: Vec<String>,
    pub evidence: OwnerDesignationEvidence,
}

/// Typed reason automatic owner designation was refused.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum DesignationRefusalKind {
    /// The work projection is incomplete; acceptance is not provable.
    ProjectionIncomplete,
    /// No accepted proposal exists at all; there is nothing to designate from.
    NoRoster,
    /// Accepted proposals exist but none is eligible: no accepted scope
    /// covers the path, the record's current capabilities are absent or
    /// invalid, the author yielded/blocked, or the path's task ownership is
    /// ambiguous.
    NoCapableRoster,
    /// A non-terminal resolution assignment already exists for the same
    /// conflict; a second automatic designation is refused.
    ActiveAssignmentExists,
}

/// Typed refusal of one owner designation.
#[derive(Debug)]
pub struct DesignationRefusal {
    pub kind: DesignationRefusalKind,
    pub detail: String,
}

impl std::fmt::Display for DesignationRefusal {
    fn fmt(&self, formatter: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        formatter.write_str(&self.detail)
    }
}

impl std::error::Error for DesignationRefusal {}

fn designation_refusal(
    kind: DesignationRefusalKind,
    detail: impl std::fmt::Display,
) -> DesignationRefusal {
    DesignationRefusal {
        kind,
        detail: detail.to_string(),
    }
}

/// One record's recorded causal references: the intent's declared causal base
/// (the original declaration, never rewritten by later transitions) plus the
/// references applied transitions recorded — an explicit relative ordering
/// and superseded decision messages.
fn recorded_causal_refs(record: &crate::work::WorkProposalRecord) -> impl Iterator<Item = &str> {
    record
        .causal_base
        .iter()
        .map(String::as_str)
        .chain(record.superseded_decisions.iter().map(String::as_str))
        .chain(
            record
                .decision
                .as_ref()
                .and_then(|decision| decision.ordered_after.as_deref()),
        )
}

/// Transitive causal closure over one work projection.
///
/// Nodes are message ids: an intent's declared causal base, the references
/// applied transitions recorded (ordering/supersede references), and the
/// last-applied transition source. A proposal is causally older than another
/// when a bounded walk (depth ≤ [`DESIGNATION_MAX_CAUSAL_DEPTH`], visited
/// set) from the newer proposal's recorded references reaches the older
/// proposal's intent or source message. The walk may pass through proposals
/// in any state and any task, exactly like the reducer's causal-base
/// satisfaction, so chains of length ≥ 3 resolve to their oldest author
/// instead of drawing.
struct CausalAncestry<'a> {
    /// Every proposal indexed by each message id it declares (its intent,
    /// its last-applied transition, and its applied decision).
    by_message: HashMap<&'a str, Vec<&'a crate::work::WorkProposalRecord>>,
}

impl<'a> CausalAncestry<'a> {
    fn new(records: impl IntoIterator<Item = &'a crate::work::WorkProposalRecord>) -> Self {
        let mut by_message: HashMap<&str, Vec<&crate::work::WorkProposalRecord>> = HashMap::new();
        for record in records {
            let mut ids: Vec<&str> = vec![
                record.intent_message_id.as_str(),
                record.source_message_id.as_str(),
            ];
            if let Some(decision) = &record.decision {
                ids.push(decision.message_id.as_str());
            }
            for id in ids {
                by_message.entry(id).or_default().push(record);
            }
        }
        Self { by_message }
    }

    /// Whether `older` is causally older than `newer` under the transitive
    /// closure: a bounded walk from the newer record's recorded references
    /// reaches the older record's intent or source message.
    fn causally_references(
        &self,
        older: &crate::work::WorkProposalRecord,
        newer: &crate::work::WorkProposalRecord,
    ) -> bool {
        let mut visited: HashSet<&str> = HashSet::new();
        let mut frontier: Vec<&str> = recorded_causal_refs(newer).collect();
        let mut depth = 0usize;
        while !frontier.is_empty() && depth < DESIGNATION_MAX_CAUSAL_DEPTH {
            depth += 1;
            let mut next: Vec<&str> = Vec::new();
            for id in frontier {
                if !visited.insert(id) {
                    continue;
                }
                if id == older.intent_message_id || id == older.source_message_id {
                    return true;
                }
                if let Some(records) = self.by_message.get(id) {
                    for record in records {
                        next.extend(recorded_causal_refs(record));
                    }
                }
            }
            frontier = next;
        }
        false
    }
}

/// Whether an accepted record's current capabilities are present and valid:
/// non-empty, strictly ascending (sorted, unique), canonical lowercase
/// identifiers. The authenticated projection preserves the applied intent's
/// exact capability vector through every transition.
fn record_capabilities_valid(record: &crate::work::WorkProposalRecord) -> bool {
    !record.capabilities.is_empty()
        && record
            .capabilities
            .windows(2)
            .all(|window| window[0] < window[1])
        && record
            .capabilities
            .iter()
            .all(|capability| feanorfs_common::is_valid_capability(capability))
}

/// Whether the author has explicitly yielded or reported a terminal blocker
/// on any proposal in the same task. An agent that relinquished accepted
/// work or hit a terminal automation blocker is not available for automatic
/// designation, even if a newer accepted generation still covers the path.
fn agent_yielded_or_blocked_in_task(
    tasks: &[crate::work::WorkTaskRecord],
    task_id: &str,
    agent: &str,
) -> bool {
    tasks.iter().any(|task| {
        task.task_id == task_id
            && task.proposals.iter().any(|proposal| {
                proposal.agent == agent
                    && matches!(
                        proposal.state,
                        feanorfs_common::WorkTaskState::Yielded
                            | feanorfs_common::WorkTaskState::Blocked
                    )
            })
    })
}

/// Refuses when a non-terminal resolution assignment already exists for the
/// same conflict. The conflict identity's path is the canonical per-conflict
/// key (the fingerprint's automatic fields — assignment id, attempt, owner —
/// differ across assignments, so the path is the stable identity key shared
/// by every designation of the same conflict). Reads the resolution store
/// read-only; an unreadable store fails closed because absence of an active
/// assignment cannot be proven. The engine's own terminal-state model
/// ([`crate::resolution::ResolutionAssignmentState::is_terminal`]) decides:
/// everything except the explicit terminal states blocks re-designation, so
/// a crashed in-flight apply (`PublicationUncertain`) and a submitted result
/// awaiting its human decision or publication are covered exactly like the
/// resolution engine's own non-terminal guard.
fn refuse_on_active_assignment(
    ctx: &SyncCtx<'_>,
    path: &str,
) -> std::result::Result<(), DesignationRefusal> {
    let state = crate::resolution::ResolutionStore::open(ctx.base)
        .and_then(|store| store.load())
        .map_err(|error| {
            designation_refusal(
                DesignationRefusalKind::ProjectionIncomplete,
                format!(
                    "resolution store unavailable; cannot verify no active assignment \
                     exists for '{path}': {error}"
                ),
            )
        })?;
    let non_terminal = state
        .jobs
        .iter()
        .any(|record| record.job.conflict.path == path && !record.assignment_state.is_terminal());
    if non_terminal {
        return Err(designation_refusal(
            DesignationRefusalKind::ActiveAssignmentExists,
            format!(
                "a non-terminal resolution assignment already exists for conflict \
                 '{path}'; a second automatic designation is refused"
            ),
        ));
    }
    Ok(())
}

/// Designates the owner for one exact conflict.
///
/// Queries the accepted intents (work reducer projection) for
/// conflict authors whose accepted scope covers the path and whose record is
/// currently capable and available: capabilities present and valid, no
/// explicit yield or terminal blocker in the task, unambiguous single-task
/// ownership, and no existing non-terminal resolution assignment for the
/// conflict. When transitive causal ancestry orders the eligible authors,
/// the older accepted state's author receives the first attempt; otherwise
/// (concurrent/equal bases) the auditable `ffint1` ranking draws over the
/// eligible roster with recorded evidence. Selection binds one fresh
/// assignment id and attempt 0 to the exact conflict at job preparation.
///
/// # Errors
/// Returns a typed [`DesignationRefusal`] when acceptance is not provable or
/// no capable roster exists.
pub async fn designate_conflict_owner(
    ctx: &SyncCtx<'_>,
    path: &str,
) -> std::result::Result<OwnerDesignation, DesignationRefusal> {
    ensure_safe_designation_path(path)
        .map_err(|error| designation_refusal(DesignationRefusalKind::NoRoster, error))?;
    let state = crate::work::WorkStore::open(ctx.base)
        .map_err(|error| {
            designation_refusal(
                DesignationRefusalKind::ProjectionIncomplete,
                format!("work reducer state unavailable: {error}"),
            )
        })?
        .load()
        .map_err(|error| {
            designation_refusal(
                DesignationRefusalKind::ProjectionIncomplete,
                format!("work reducer state unreadable: {error}"),
            )
        })?;
    if state.incomplete {
        return Err(designation_refusal(
            DesignationRefusalKind::ProjectionIncomplete,
            "work projection is incomplete (cursor reset or bound exhaustion); \
             acceptance is not provable, so no automatic owner is designated",
        ));
    }

    // Authenticated projection only: accepted proposals, task-bound.
    let mut accepted: Vec<(String, crate::work::WorkProposalRecord)> = Vec::new();
    for task in &state.tasks {
        for proposal in &task.proposals {
            if proposal.state == feanorfs_common::WorkTaskState::Accepted {
                accepted.push((task.task_id.clone(), proposal.clone()));
            }
        }
    }

    // (d) No existing non-terminal assignment for the same conflict: a second
    // automatic designation must never run concurrently with a live one.
    // Checked before any roster refusal so an actively-assigned conflict is
    // never re-designated, even when the work projection changed meanwhile.
    refuse_on_active_assignment(ctx, path)?;

    if accepted.is_empty() {
        return Err(designation_refusal(
            DesignationRefusalKind::NoRoster,
            format!(
                "no accepted proposal exists for '{}' and no accepted-author roster exists for a fallback draw",
                path
            ),
        ));
    }

    // (e) Eligible roster: accepted records whose scope covers the path and
    // whose author passes (a) capabilities and (b) explicit yield/blocker
    // availability; (c) task ownership is then judged among the eligible
    // records. Any failure while building it refuses.
    let covering: Vec<&(String, crate::work::WorkProposalRecord)> = accepted
        .iter()
        .filter(|(_, proposal)| {
            feanorfs_common::work_contract::scope_covers_path(&proposal.scope, path)
        })
        .collect();
    if covering.is_empty() {
        return Err(designation_refusal(
            DesignationRefusalKind::NoCapableRoster,
            format!(
                "no accepted proposal's scope covers '{path}'; no capable roster exists \
                 for a designation"
            ),
        ));
    }
    let mut eligible: Vec<&(String, crate::work::WorkProposalRecord)> = Vec::new();
    for entry in covering {
        // (a) Current capabilities present and valid.
        if !record_capabilities_valid(&entry.1) {
            continue;
        }
        // (b) Not explicitly yielded or blocked in the owning task.
        if agent_yielded_or_blocked_in_task(&state.tasks, &entry.0, &entry.1.agent) {
            continue;
        }
        eligible.push(entry);
    }
    if eligible.is_empty() {
        return Err(designation_refusal(
            DesignationRefusalKind::NoCapableRoster,
            format!(
                "accepted proposals cover '{path}' but none is eligible: capabilities \
                 are absent or invalid, or every author yielded or blocked; no \
                 capable roster exists"
            ),
        ));
    }
    // (c) Task ownership: the conflict's task is the single task whose
    // eligible records cover the path; two tasks with eligible records
    // claiming the same path make ownership ambiguous and fail closed.
    let mut roster_task: Option<&str> = None;
    for entry in &eligible {
        match roster_task {
            None => roster_task = Some(entry.0.as_str()),
            Some(task_id) if task_id == entry.0.as_str() => {}
            Some(_) => {
                return Err(designation_refusal(
                    DesignationRefusalKind::NoCapableRoster,
                    format!(
                        "conflict path '{path}' is covered by eligible accepted proposals \
                         from multiple tasks; automatic designation requires unambiguous \
                         single-task ownership"
                    ),
                ));
            }
        }
    }
    let roster_task = roster_task.expect("eligible is non-empty, so one task is bound");

    // Distinct eligible authors preserve deterministic (task, sequence) order.
    let mut eligible_authors: Vec<&(String, crate::work::WorkProposalRecord)> = Vec::new();
    for entry in &eligible {
        if !eligible_authors
            .iter()
            .any(|other| other.1.agent == entry.1.agent)
        {
            eligible_authors.push(entry);
        }
    }

    // Canonical sorted eligible roster, bound by the integrator roster cap.
    let mut roster: Vec<String> = eligible_authors
        .iter()
        .map(|entry| entry.1.agent.clone())
        .collect();
    roster.sort();
    roster.dedup();
    if roster.len() > feanorfs_common::INTEGRATOR_MAX_CANDIDATES {
        return Err(designation_refusal(
            DesignationRefusalKind::NoRoster,
            format!(
                "eligible roster exceeds the {INTEGRATOR_MAX_CANDIDATES} candidate bound",
                INTEGRATOR_MAX_CANDIDATES = feanorfs_common::INTEGRATOR_MAX_CANDIDATES
            ),
        ));
    }

    let assignment_id = generate_assignment_id().map_err(|error| {
        designation_refusal(
            DesignationRefusalKind::NoRoster,
            format!("assignment id unavailable: {error}"),
        )
    })?;
    let attempt: u32 = 0;

    // Transitive causal closure over the whole projection (any task, any
    // state, exactly like the reducer's causal-base satisfaction): chains of
    // length ≥ 3 resolve to their oldest author instead of drawing.
    let ancestry = CausalAncestry::new(state.tasks.iter().flat_map(|task| task.proposals.iter()));

    // Causal eligibility: exactly one eligible author is strictly older than
    // every other eligible author; it receives the first attempt.
    if let Some(oldest) = strictly_oldest_author(&eligible_authors, &ancestry) {
        let mut intent_message_ids: Vec<String> = eligible
            .iter()
            .map(|(_, proposal)| proposal.intent_message_id.clone())
            .collect();
        intent_message_ids.sort();
        intent_message_ids.dedup();
        let mut reasoning = format!(
            "causally older accepted state selected: author '{}' intent {} (sequence {}) is \
             an ancestor of every other eligible accepted proposal for '{}'",
            oldest.1.agent, oldest.1.intent_message_id, oldest.1.sequence, path
        );
        if reasoning.len() > INTEGRATOR_DIGEST_FIELD_BYTES {
            reasoning.truncate(INTEGRATOR_DIGEST_FIELD_BYTES);
        }
        return Ok(OwnerDesignation {
            owner: oldest.1.agent.clone(),
            method: OwnerDesignationMethod::CausalEligible,
            assignment_id,
            attempt,
            task_id: Some(oldest.0.clone()),
            intent_message_ids,
            evidence: OwnerDesignationEvidence {
                method: OwnerDesignationMethod::CausalEligible,
                nonce: None,
                roster_fingerprint: None,
                eligible: roster.clone(),
                ranked: Vec::new(),
                attempt,
                reasoning,
                draw: None,
                selected_intent_message_id: Some(oldest.1.intent_message_id.clone()),
                selected_sequence: Some(oldest.1.sequence),
            },
        });
    }

    // Fallback: no strictly-older eligible author under the transitive causal
    // closure (concurrent/equal bases). The auditable ffint1 ranking draws
    // over the eligible roster, and the persisted draw carries the full
    // evidence: nonce, roster fingerprint, ranked list, eligible roster.
    let roster_fingerprint_value = roster_fingerprint(&roster).map_err(|error| {
        designation_refusal(DesignationRefusalKind::NoRoster, error.to_string())
    })?;
    let selection_nonce = generate_selection_nonce().map_err(|error| {
        designation_refusal(
            DesignationRefusalKind::NoRoster,
            format!("selection nonce unavailable: {error}"),
        )
    })?;
    let about_snapshot = ctx
        .api
        .get_head(ctx.workspace_id())
        .await
        .map_err(|error| {
            designation_refusal(
                DesignationRefusalKind::NoRoster,
                format!("current head unavailable for the fallback draw: {error}"),
            )
        })?
        .ok_or_else(|| {
            designation_refusal(
                DesignationRefusalKind::NoRoster,
                "workspace head disappeared before the fallback draw",
            )
        })?;
    let ranked = rank_candidates(
        ctx.workspace_id(),
        &about_snapshot,
        &assignment_id,
        &selection_nonce,
        &roster_fingerprint_value,
        &roster,
    )
    .map_err(|error| {
        designation_refusal(
            DesignationRefusalKind::NoRoster,
            format!("fallback ranking failed: {error}"),
        )
    })?;
    let draw = IntegratorDraw {
        assignment_id: assignment_id.clone(),
        selection_nonce,
        about_snapshot,
        roster_fingerprint: roster_fingerprint_value,
        ranked: ranked.clone(),
        neutral_integrator: false,
        eligible: roster.clone(),
    };
    let owner = ranked.first().expect("ranked roster is non-empty").clone();
    let mut reasoning = format!(
        "no strictly-older eligible author under the transitive causal closure for '{}' \
         (concurrent or equal bases); auditable ffint1 fallback draw over the eligible \
         roster selected '{}'",
        path, owner
    );
    if reasoning.len() > INTEGRATOR_DIGEST_FIELD_BYTES {
        reasoning.truncate(INTEGRATOR_DIGEST_FIELD_BYTES);
    }
    Ok(OwnerDesignation {
        owner,
        method: OwnerDesignationMethod::IntegratorFallback,
        assignment_id,
        attempt,
        task_id: Some(roster_task.to_string()),
        intent_message_ids: Vec::new(),
        evidence: OwnerDesignationEvidence {
            method: OwnerDesignationMethod::IntegratorFallback,
            nonce: Some(draw.selection_nonce.clone()),
            roster_fingerprint: Some(draw.roster_fingerprint.clone()),
            eligible: roster.clone(),
            ranked: ranked.clone(),
            attempt,
            reasoning,
            draw: Some(draw),
            selected_intent_message_id: None,
            selected_sequence: None,
        },
    })
}

fn ensure_safe_designation_path(path: &str) -> Result<()> {
    ensure!(
        is_safe_rel_path(path),
        "designation path must be one canonical portable relative path"
    );
    Ok(())
}

/// Returns the unique eligible author strictly older than every other
/// eligible author under the transitive causal closure, if exactly one
/// exists; `None` for concurrent/equal bases.
fn strictly_oldest_author<'a>(
    eligible: &[&'a (String, crate::work::WorkProposalRecord)],
    ancestry: &CausalAncestry<'_>,
) -> Option<&'a (String, crate::work::WorkProposalRecord)> {
    if eligible.len() < 2 {
        return eligible.first().copied();
    }
    let mut oldest: Option<&(String, crate::work::WorkProposalRecord)> = None;
    for candidate in eligible {
        let older_than_all = eligible.iter().all(|other| {
            std::ptr::eq(*candidate, *other) || ancestry.causally_references(&candidate.1, &other.1)
        });
        if older_than_all {
            if oldest.is_some() {
                // Two incomparable older authors: concurrent bases.
                return None;
            }
            oldest = Some(*candidate);
        }
    }
    oldest
}

/// Candidate-side view of every `ffint1` offer addressed to `agent`, newest
/// first. The bool is true when the bounded signal scan was truncated, so an
/// absent supersession cannot be proven.
///
/// # Errors
/// Returns an error for invalid names or unreadable workspace history.
pub async fn integrator_offers(
    ctx: &SyncCtx<'_>,
    agent: &str,
) -> Result<(Vec<feanorfs_common::IntegratorOffer>, bool)> {
    validate_name(agent)?;
    let signals = signals_since(ctx, None, INTEGRATOR_OBSERVE_LIMIT).await?;
    Ok((
        offers_from_messages(agent, &signals.messages),
        signals.cursor_reset,
    ))
}

/// One observed assignment request.
struct OfferedAttempt {
    selected: String,
    dispatcher: String,
    request: String,
    about: String,
    task: String,
}

/// Pure projection of offers to `agent` from one signal window.
pub(crate) fn offers_from_messages(
    agent: &str,
    messages: &[feanorfs_common::AgentMessage],
) -> Vec<feanorfs_common::IntegratorOffer> {
    let mut attempts: HashMap<(String, u32), OfferedAttempt> = HashMap::new();
    // (assignment, attempt) -> (accepted, terminal) replies sent by `agent`
    let mut replies: HashMap<(String, u32), (bool, bool)> = HashMap::new();
    for message in messages {
        let Some(profile) = parse_integrator_profile(&message.body) else {
            continue;
        };
        match profile {
            IntegratorProfile::Assignment {
                assignment_id,
                attempt,
                selected,
                about_snapshot,
                task,
                ..
            } if message.to == selected => {
                attempts.insert(
                    (assignment_id, attempt),
                    OfferedAttempt {
                        selected,
                        dispatcher: message.from.clone(),
                        request: message.message_id.clone(),
                        about: about_snapshot,
                        task,
                    },
                );
            }
            IntegratorProfile::Accepted {
                assignment_id,
                attempt,
                ..
            } if message.from == agent => {
                replies.entry((assignment_id, attempt)).or_default().0 = true;
            }
            IntegratorProfile::Result {
                assignment_id,
                attempt,
                ..
            }
            | IntegratorProfile::Blocked {
                assignment_id,
                attempt,
                ..
            } if message.from == agent => {
                replies.entry((assignment_id, attempt)).or_default().1 = true;
            }
            _ => {}
        }
    }
    let mut latest: HashMap<&str, (u32, &str)> = HashMap::new();
    let mut mine: HashMap<&str, u32> = HashMap::new();
    for ((assignment_id, attempt), offered) in &attempts {
        let entry = latest
            .entry(assignment_id.as_str())
            .or_insert((*attempt, offered.selected.as_str()));
        if *attempt > entry.0 {
            *entry = (*attempt, offered.selected.as_str());
        }
        if offered.selected == agent {
            let entry = mine.entry(assignment_id.as_str()).or_insert(*attempt);
            *entry = (*entry).max(*attempt);
        }
    }
    let mut offers: Vec<_> = mine
        .into_iter()
        .filter_map(|(assignment_id, attempt)| {
            let key = (assignment_id.to_string(), attempt);
            let offered = attempts.get(&key)?;
            let (accepted, terminal) = replies.get(&key).copied().unwrap_or_default();
            let superseded_by = latest
                .get(assignment_id)
                .filter(|(newest, _)| *newest > attempt)
                .map(|(newest, selected)| (*newest, (*selected).to_string()));
            Some(feanorfs_common::IntegratorOffer {
                assignment_id: assignment_id.to_string(),
                attempt,
                dispatcher: offered.dispatcher.clone(),
                about_snapshot: offered.about.clone(),
                request_message_id: offered.request.clone(),
                task: offered.task.clone(),
                accepted,
                terminal,
                superseded_by,
            })
        })
        .collect();
    // Signal windows are newest first; keep offers in that order.
    let order: HashMap<&str, usize> = messages
        .iter()
        .enumerate()
        .map(|(index, message)| (message.message_id.as_str(), index))
        .collect();
    offers.sort_by_key(|offer| order.get(offer.request_message_id.as_str()).copied());
    offers
}

/// Sends one typed candidate reply (accept, result, or blocker). Every
/// binding field comes from the observed offer, and a superseded, already
/// terminal, or out-of-order reply fails closed before publication.
///
/// # Errors
/// Returns an error when no open offer matches, the attempt was superseded,
/// the scan was truncated, or the reply fields are invalid.
pub async fn integrator_reply(
    ctx: &SyncCtx<'_>,
    agent: &str,
    input: feanorfs_common::IntegratorReplyInput,
) -> Result<feanorfs_common::IntegratorReplyResult> {
    use feanorfs_common::IntegratorReplyKind as Kind;
    let (offers, incomplete) = integrator_offers(ctx, agent).await?;
    ensure!(
        !incomplete,
        "signal history exceeds the scan bound; supersession cannot be proven, so the reply is refused"
    );
    let offer = match input.assignment_id.as_deref() {
        Some(id) => offers.iter().find(|offer| offer.assignment_id == id),
        None => offers.iter().find(|offer| offer.is_open()),
    }
    .with_context(|| format!("no integrator offer to {agent} matches"))?;
    if let Some((attempt, selected)) = &offer.superseded_by {
        bail!(
            "integrator attempt {} was superseded by attempt {attempt} offered to {selected}; stop work on assignment {}",
            offer.attempt,
            offer.assignment_id
        );
    }
    ensure!(
        !offer.terminal,
        "attempt {} of assignment {} already has a terminal reply",
        offer.attempt,
        offer.assignment_id
    );
    let base = (
        offer.assignment_id.clone(),
        offer.attempt,
        offer.about_snapshot.clone(),
    );
    let (profile, kind) = match input.kind {
        Kind::Accept => {
            ensure!(!offer.accepted, "this attempt is already accepted");
            (
                IntegratorProfile::Accepted {
                    assignment_id: base.0,
                    attempt: base.1,
                    about_snapshot: base.2,
                },
                AgentMessageKind::Status,
            )
        }
        Kind::Blocked => {
            let reason = input
                .reason
                .filter(|reason| !reason.trim().is_empty())
                .context("a blocked reply requires a reason")?;
            (
                IntegratorProfile::Blocked {
                    assignment_id: base.0,
                    attempt: base.1,
                    about_snapshot: base.2,
                    reason,
                },
                AgentMessageKind::Blocked,
            )
        }
        Kind::Result => {
            ensure!(
                offer.accepted,
                "accept the assignment before sending a result"
            );
            let inspected = match input.inspected_snapshot {
                Some(snapshot) => snapshot,
                None => ctx
                    .api
                    .get_head(ctx.workspace_id())
                    .await?
                    .context("workspace has no head to report as inspected")?,
            };
            let digest = IntegratorDigest {
                assignment_id: base.0.clone(),
                integrator: agent.to_string(),
                about_snapshot: base.2.clone(),
                inspected_snapshot: inspected,
                state: input.state.unwrap_or(IntegratorOutcomeState::Completed),
                landed_paths: input.landed_paths,
                resolved_conflicts: input.resolved_conflicts,
                remaining_conflicts: input.remaining_conflicts,
                verification: input
                    .verification
                    .context("a result reply requires verification evidence")?,
                outcome: input
                    .outcome
                    .context("a result reply requires an outcome summary")?,
                risks: input.risks,
                decision_required: input.decision_required,
            };
            feanorfs_common::validate_integrator_digest(&digest)?;
            (
                IntegratorProfile::Result {
                    assignment_id: base.0,
                    attempt: base.1,
                    about_snapshot: base.2,
                    digest: Box::new(digest),
                },
                AgentMessageKind::Result,
            )
        }
    };
    let sent = send_message(
        ctx,
        AgentMessageInput {
            to: offer.dispatcher.clone(),
            kind,
            body: encode_integrator_profile(&profile)?,
            about_snapshot: Some(offer.about_snapshot.clone()),
            reply_to: Some(offer.request_message_id.clone()),
            from: Some(agent.to_string()),
            about_workspace: None,
        },
    )
    .await?;
    Ok(feanorfs_common::IntegratorReplyResult {
        message_id: sent.message_id,
        assignment_id: offer.assignment_id.clone(),
        attempt: offer.attempt,
        dispatcher: offer.dispatcher.clone(),
        kind: input.kind,
    })
}
