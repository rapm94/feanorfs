//! Accepted-work land guard, pinned-generation revalidation, and bounded
//! scope-change requests.

use anyhow::{ensure, Context as _, Result};
use feanorfs_agent_core::{
    AcceptedWorkDescriptor, RunnerWorkWait, RunnerWorkWaitKind, ScopeChangePublishState,
};
use feanorfs_common::{
    work_contract::{
        encode_scope_change_request, ScopeChangeOperation, ScopeChangeRequestProfile,
        WORK_MAX_SCOPE_CHANGE_OPERATIONS,
    },
    ContinuousAttention, FileState, WorkStatusInput, WorkTaskState, WORK_MAX_PATHS,
};
use std::path::PathBuf;

use super::{bounded_detail, ControllerCore, LandRefusal, Owner, PublishedScopeChange};

/// Accepted-work guard for one automatic land.
pub(super) enum LandGuard {
    /// No accepted scope (legacy/advisory or no work projection): land
    /// all-path exactly as before.
    AllPath,
    /// Enforced runner without active accepted work: nothing may publish.
    Skip,
    /// Guard automatic land with this accepted scope.
    Scoped {
        scope: feanorfs_common::WorkScope,
        task_id: String,
        intent_message_id: String,
        coordinator: Option<String>,
    },
    /// Fail-closed refusal: no land, typed attention entered (superseded
    /// generation, incomplete projection, or unknown send outcome).
    Refused { reason: String, detail: String },
}

impl LandRefusal {
    fn reason(&self) -> &'static str {
        match self {
            Self::ProjectionIncomplete => "projection_incomplete",
            Self::GenerationMissing | Self::Superseded => "superseded_intent",
            Self::UnreadableProjection(_) => "corrupt_state",
        }
    }

    fn detail(&self) -> String {
        match self {
            Self::ProjectionIncomplete => {
                "the work projection is incomplete; the pinned accepted generation cannot be \
                 proven current"
                    .to_string()
            }
            Self::GenerationMissing => {
                "the pinned accepted-work generation is missing from the work projection"
                    .to_string()
            }
            Self::Superseded => {
                "the pinned accepted-work generation was superseded or reached a terminal state; \
                 refusing the land"
                    .to_string()
            }
            Self::UnreadableProjection(detail) => detail.clone(),
        }
    }
}

/// Pure re-validation of a pinned accepted-work generation against a fresh
/// work projection. The pinned (task, agent, intent, sequence) generation
/// must still be the current accepted generation: an incomplete projection,
/// a missing task or proposal, a terminal state, or a newer accepted
/// generation for the same (task, agent) refuses the land fail-closed.
pub fn revalidate_pinned_generation(
    projection: &feanorfs_common::WorkStatusResult,
    descriptor: &AcceptedWorkDescriptor,
) -> std::result::Result<(), LandRefusal> {
    if projection.projection_incomplete {
        return Err(LandRefusal::ProjectionIncomplete);
    }
    let Some(task) = projection
        .tasks
        .iter()
        .find(|task| task.task_id == descriptor.task_id)
    else {
        return Err(LandRefusal::GenerationMissing);
    };
    let Some(proposal) = task
        .proposals
        .iter()
        .find(|proposal| proposal.intent_message_id == descriptor.intent_message_id)
    else {
        return Err(LandRefusal::GenerationMissing);
    };
    if proposal.agent != descriptor.agent || proposal.sequence != descriptor.sequence {
        return Err(LandRefusal::Superseded);
    }
    if proposal.state != WorkTaskState::Accepted {
        return Err(LandRefusal::Superseded);
    }
    let superseded = task.proposals.iter().any(|other| {
        other.agent == descriptor.agent
            && other.state == WorkTaskState::Accepted
            && (other.sequence > proposal.sequence
                || (other.sequence == proposal.sequence
                    && other.intent_message_id != proposal.intent_message_id
                    && other.intent_message_id < proposal.intent_message_id))
    });
    if superseded {
        return Err(LandRefusal::Superseded);
    }
    Ok(())
}

/// Scope an interactive agent may land under: the paths of every task it
/// holds, as `claim_covered` grants them. Within one task the newest accepted
/// generation wins, so an amendment can still narrow it. Also returns the
/// newest task and proposal, which name a scope-change request.
pub fn held_scope<'a>(
    projection: &'a feanorfs_common::WorkStatusResult,
    agent: &str,
) -> Option<(
    &'a str,
    &'a feanorfs_common::WorkProposalStatus,
    feanorfs_common::WorkScope,
)> {
    let generation = |proposal: &'a feanorfs_common::WorkProposalStatus| {
        (
            proposal.sequence,
            std::cmp::Reverse(proposal.intent_message_id.as_str()),
        )
    };
    let held: Vec<_> = projection
        .tasks
        .iter()
        .filter_map(|task| {
            task.proposals
                .iter()
                .filter(|proposal| {
                    proposal.agent == agent && proposal.state == WorkTaskState::Accepted
                })
                .max_by_key(|proposal| generation(proposal))
                .map(|proposal| (task.task_id.as_str(), proposal))
        })
        .collect();
    let &(task_id, newest) = held
        .iter()
        .max_by_key(|(_, proposal)| generation(proposal))?;
    let mut scope = newest.accepted_scope.clone();
    scope.paths = held
        .iter()
        .flat_map(|(_, proposal)| proposal.accepted_scope.paths.iter().cloned())
        .collect();
    scope.paths.sort();
    scope.paths.dedup();
    Some((task_id, newest, scope))
}

impl ControllerCore {
    /// Resolves the accepted-work guard for the next automatic land.
    ///
    /// Runner-owned controllers guard with the accepted-work descriptor
    /// bound to the active request; the pinned generation is re-resolved
    /// against a fresh work projection before every land (see
    /// [`Self::revalidate_runner_land`]) so a superseded or terminal
    /// generation, an incomplete projection, or an unknown send outcome
    /// refuses the land fail-closed. When the runner is enforced but has no
    /// active accepted work, automatic publication is skipped entirely.
    /// Interactive controllers guard with every scope the agent holds (see
    /// [`held_scope`]); without one, legacy all-path behavior is preserved.
    pub(super) async fn land_guard(&mut self) -> Option<LandGuard> {
        match &self.owner {
            Owner::Runner(ownership) => {
                let enforced = match ownership.scope_mode(&self.base, &self.agent) {
                    Ok(mode) => mode.is_enforced(),
                    Err(error) => {
                        self.enter_attention(ContinuousAttention {
                            reason: "corrupt_state".to_string(),
                            detail: bounded_detail(&error),
                        });
                        return None;
                    }
                };
                if !enforced {
                    return Some(LandGuard::AllPath);
                }
                // Fail closed on a scope-change record that is not confirmed:
                // a previous process persisted the dedup record but the send
                // outcome is unknown. Mark a publish-pending record awaiting
                // confirmation and stop before any new request or land.
                match ownership.scope_change_request_key(&self.base, &self.agent) {
                    Ok(Some(key)) if key.publish_state != ScopeChangePublishState::Confirmed => {
                        if key.publish_state == ScopeChangePublishState::PublishPending {
                            let _ = ownership
                                .mark_scope_change_awaiting_confirmation(&self.base, &self.agent);
                        }
                        return Some(LandGuard::Refused {
                            reason: "scope_change_awaiting_confirmation".to_string(),
                            detail: "a previous scope-change request was persisted but never \
                                     confirmed; refusing automatic land until it is resolved"
                                .to_string(),
                        });
                    }
                    Ok(_) | Err(_) => {}
                }
                let descriptor = match ownership.active_accepted_work(&self.base, &self.agent) {
                    Ok(Some(descriptor)) => descriptor,
                    Ok(None) => return Some(LandGuard::Skip),
                    Err(error) => {
                        self.enter_attention(ContinuousAttention {
                            reason: "corrupt_state".to_string(),
                            detail: bounded_detail(&error),
                        });
                        return None;
                    }
                };
                match self.revalidate_runner_land(&descriptor).await {
                    Ok(()) => Some(LandGuard::Scoped {
                        scope: descriptor.scope,
                        task_id: descriptor.task_id,
                        intent_message_id: descriptor.intent_message_id,
                        coordinator: descriptor.coordinator,
                    }),
                    Err(refusal) => Some(LandGuard::Refused {
                        reason: refusal.reason().to_string(),
                        detail: refusal.detail(),
                    }),
                }
            }
            Owner::Interactive(_) => match self.latest_accepted_guard().await {
                Ok(guard) => Some(guard),
                Err(error) => {
                    self.classify_operation_error(&error);
                    None
                }
            },
        }
    }

    /// Re-opens the work projection before a runner-owned automatic land and
    /// re-resolves the pinned accepted-work descriptor: the pinned
    /// (task, agent, intent, sequence) generation must still be the current
    /// accepted generation. A newer accepted generation, a terminal or
    /// missing generation, or an incomplete projection refuses the land
    /// fail-closed (no land; conflict/worktree untouched).
    async fn revalidate_runner_land(
        &mut self,
        descriptor: &AcceptedWorkDescriptor,
    ) -> std::result::Result<(), LandRefusal> {
        let ctx = self.sync_ctx();
        let projection =
            match feanorfs_agent_core::work::work_status(&ctx, WorkStatusInput::default()).await {
                Ok(projection) => projection,
                Err(error) => {
                    return Err(LandRefusal::UnreadableProjection(bounded_detail(&error)));
                }
            };
        revalidate_pinned_generation(&projection, descriptor)
    }

    /// Accepted nonterminal scope of the agent, resolved through the reducer
    /// projection (interactive guard source).
    async fn latest_accepted_guard(&mut self) -> anyhow::Result<LandGuard> {
        let ctx = self.sync_ctx();
        let projection =
            feanorfs_agent_core::work::work_status(&ctx, WorkStatusInput::default()).await?;
        if projection.projection_incomplete {
            // Fail closed: acceptance cannot be proven, so nothing may land.
            return Ok(LandGuard::Refused {
                reason: "projection_incomplete".to_string(),
                detail: "the work projection is incomplete; the latest accepted intent cannot \
                         be proven, so automatic land is refused"
                    .to_string(),
            });
        }
        let Some((task_id, proposal, scope)) = held_scope(&projection, &self.agent) else {
            return Ok(LandGuard::AllPath);
        };
        Ok(LandGuard::Scoped {
            scope,
            task_id: task_id.to_string(),
            intent_message_id: proposal.intent_message_id.clone(),
            coordinator: proposal.coordinator.clone(),
        })
    }

    /// Publishes one deduplicated bounded scope-change request for the
    /// waiting task, then records the typed scope-amendment wait.
    ///
    /// The dedup record is durably persisted BEFORE the message is sent, so
    /// a crash/restart between persist and publish never republishes an
    /// already-persisted request.
    pub(super) async fn handle_out_of_scope(
        &mut self,
        guard: &LandGuard,
        out_of_scope: &[String],
        out_of_scope_changes: &[FileState],
        out_of_scope_count: u32,
    ) {
        let LandGuard::Scoped {
            scope,
            task_id,
            intent_message_id,
            coordinator,
        } = guard
        else {
            return;
        };
        let mut paths = out_of_scope.to_vec();
        paths.truncate(WORK_MAX_PATHS);
        paths.sort();
        paths.dedup();
        // Canonical dedup fingerprint: sorted accepted-scope entries, sorted
        // concerns, and the sorted operation set (wire strings) of the
        // blocked diff. Task and intent are separate tuple components.
        let mut scope_entries = scope.paths.clone();
        scope_entries.sort();
        scope_entries.dedup();
        let mut concerns = scope.concerns.clone();
        concerns.sort();
        concerns.dedup();
        let operations = self
            .derive_scope_change_operations(out_of_scope, out_of_scope_changes)
            .await;
        let fingerprint = blake3::hash(
            format!(
                "{}\u{0}{}\u{0}{}",
                scope_entries.join("\u{0}"),
                concerns.join("\u{0}"),
                operations
                    .iter()
                    .map(|operation| operation.as_str())
                    .collect::<Vec<_>>()
                    .join("\u{0}")
            )
            .as_bytes(),
        )
        .to_hex()
        .to_string();
        // Canonical scope component (paths + concerns, no operations): the
        // admission gate releases the scope-amendment wait only when this
        // changes (an amendment), never for operation-set differences.
        let scope_fingerprint = blake3::hash(
            format!(
                "{}\u{0}{}",
                scope_entries.join("\u{0}"),
                concerns.join("\u{0}")
            )
            .as_bytes(),
        )
        .to_hex()
        .to_string();
        // The pre-publish gate compares the full tuple (task, intent,
        // fingerprint) — never the fingerprint alone.
        let already_published = match &self.owner {
            Owner::Runner(ownership) => ownership
                .scope_change_request_key(&self.base, &self.agent)
                .ok()
                .flatten()
                .is_some_and(|key| {
                    key.task_id == *task_id
                        && key.intent_message_id == *intent_message_id
                        && key.paths_fingerprint == fingerprint
                }),
            Owner::Interactive(_) => self.published_scope_change.as_ref().is_some_and(|record| {
                record.task_id == *task_id
                    && record.intent_message_id == *intent_message_id
                    && record.fingerprint == fingerprint
            }),
        };
        if already_published {
            return;
        }
        let profile = ScopeChangeRequestProfile {
            task_id: task_id.clone(),
            intent_message_id: intent_message_id.clone(),
            operations,
            paths,
            concerns: scope.concerns.clone(),
            reason: format!("{out_of_scope_count} path(s) outside the accepted scope"),
        };
        let body = match encode_scope_change_request(&profile) {
            Ok(body) => body,
            Err(error) => {
                tracing::warn!(?error, "encode scope change request");
                return;
            }
        };
        let previous = self.published_scope_change.clone();
        // Persist-before-publish: land the dedup record durably first so a
        // restart between this point and the send never republishes.
        match &self.owner {
            Owner::Runner(ownership) => {
                if let Err(error) = ownership.begin_scope_change_request(
                    &self.base,
                    &self.agent,
                    task_id,
                    intent_message_id,
                    &fingerprint,
                    &scope_fingerprint,
                ) {
                    tracing::warn!(?error, "persist scope change request");
                    return;
                }
            }
            Owner::Interactive(_) => {
                let record = PublishedScopeChange {
                    task_id: task_id.clone(),
                    intent_message_id: intent_message_id.clone(),
                    fingerprint: fingerprint.clone(),
                    message_id: None,
                };
                if let Err(error) = self.persist_scope_change_record(&record).await {
                    tracing::warn!(?error, "persist scope change request");
                    return;
                }
                self.published_scope_change = Some(record);
            }
        }
        let ctx = self.sync_ctx();
        let sent = match feanorfs_agent_core::send_message(
            &ctx,
            feanorfs_common::AgentMessageInput {
                to: coordinator
                    .clone()
                    .filter(|value| !value.is_empty())
                    .unwrap_or_else(|| "human".to_string()),
                kind: feanorfs_common::AgentMessageKind::Request,
                body,
                about_snapshot: self.observed_head.clone(),
                about_workspace: None,
                reply_to: None,
                from: Some(self.agent.clone()),
            },
        )
        .await
        {
            Ok(sent) => sent,
            Err(error) => {
                tracing::warn!(?error, "publish scope change request");
                // An unknown outcome keeps the unconfirmed record, so the
                // request can never go out twice.
                if !feanorfs_agent_core::signal_may_have_been_sent(&error) {
                    match &self.owner {
                        Owner::Runner(ownership) => {
                            let _ = ownership.abandon_scope_change_request(&self.base, &self.agent);
                        }
                        Owner::Interactive(_) => {
                            self.restore_scope_change_record(previous).await;
                        }
                    }
                }
                return;
            }
        };
        // Fill the returned message id into the persisted record, then
        // record the typed scope-amendment wait. While a child is still
        // active the store refuses the wait (expected): the admission gate
        // blocks on the confirmed record itself, never on the wait.
        match &self.owner {
            Owner::Runner(ownership) => {
                if let Err(error) = ownership.complete_scope_change_request(
                    &self.base,
                    &self.agent,
                    &sent.message_id,
                ) {
                    tracing::warn!(?error, "complete scope change request");
                }
                let wait = RunnerWorkWait {
                    kind: RunnerWorkWaitKind::ScopeAmendmentRequested,
                    message_id: intent_message_id.clone(),
                    reason: None,
                    out_of_scope_count,
                    observed_at_ms: feanorfs_common::now_unix_ms(),
                };
                if let Err(error) = ownership.record_work_wait(&self.base, &self.agent, &wait) {
                    tracing::warn!(?error, "record scope amendment wait");
                }
            }
            Owner::Interactive(_) => {
                let mut record = PublishedScopeChange {
                    task_id: task_id.clone(),
                    intent_message_id: intent_message_id.clone(),
                    fingerprint: fingerprint.clone(),
                    message_id: None,
                };
                record.message_id = Some(sent.message_id.clone());
                if let Err(error) = self.persist_scope_change_record(&record).await {
                    tracing::warn!(?error, "complete scope change request");
                }
                self.published_scope_change = Some(record);
            }
        }
    }

    /// Derives the bounded operation set (Add/Modify/Delete/ModeChange) of
    /// the out-of-scope blocked diff from the agent base snapshot and the
    /// live worktree scan. Deterministic and sorted; any read error degrades
    /// to an empty set so the request profile still encodes and deduplicates
    /// (the operations only widen the dedup key).
    async fn derive_scope_change_operations(
        &self,
        out_of_scope: &[String],
        out_of_scope_changes: &[FileState],
    ) -> Vec<ScopeChangeOperation> {
        // Derive from the same authoritative diff that produced the
        // partition. A worktree re-scan would race the runner's refresh
        // (which can resurrect deleted base paths), so it is never used.
        let base_files = match self.load_base_files().await {
            Some(files) => files,
            None => return Vec::new(),
        };
        let changes = out_of_scope_changes
            .iter()
            .filter(|change| out_of_scope.contains(&change.path))
            .collect::<Vec<_>>();
        let mut operations = std::collections::BTreeSet::new();
        for change in changes {
            let operation = match base_files.get(&change.path) {
                _ if change.deleted => ScopeChangeOperation::Delete,
                None => ScopeChangeOperation::Add,
                Some(base) if base.hash != change.hash => ScopeChangeOperation::Modify,
                Some(base) if base.mode != change.mode => ScopeChangeOperation::ModeChange,
                // Unchanged against the base (e.g. a resurrection race): the
                // diff entry contributes no operation.
                Some(_) => continue,
            };
            operations.insert(operation);
        }
        let operations = operations.into_iter().collect::<Vec<_>>();
        debug_assert!(operations.len() <= WORK_MAX_SCOPE_CHANGE_OPERATIONS);
        operations
    }

    /// Loads the agent base snapshot file set once (bounded, best-effort).
    async fn load_base_files(
        &self,
    ) -> Option<std::collections::HashMap<String, feanorfs_common::FileState>> {
        let base_id = self.probe_agent_base.clone()?;
        let ctx = self.sync_ctx();
        let snapshots = feanorfs_agent_core::SnapshotEngine::new(&ctx);
        match snapshots.load_files(&base_id).await {
            Ok(files) => Some(files),
            Err(error) => {
                tracing::warn!(?error, "derive scope-change operations: read agent base");
                None
            }
        }
    }

    /// Durable interactive scope-change dedup record file (one per agent)
    /// under the agent's continuous state directory. Persisted with the
    /// work-store atomic-durable write policy (crash-durable replacement),
    /// so a restart never republishes an already-persisted request.
    fn scope_change_record_rel(&self) -> String {
        format!("{}/state/scope-change-request.json", self.agent)
    }

    fn scope_change_record_path(&self) -> Result<PathBuf> {
        Ok(feanorfs_agent_core::agents_dir(&self.base)?.join(self.scope_change_record_rel()))
    }

    /// Loads the durable interactive dedup record, when one exists and is
    /// well-formed (bounded, validated).
    pub(super) fn load_persisted_scope_change_record(&self) -> Option<PublishedScopeChange> {
        let path = self.scope_change_record_path().ok()?;
        let bytes = std::fs::read(&path).ok()?;
        if bytes.len() > 16 * 1024 {
            return None;
        }
        let record: PublishedScopeChange = serde_json::from_slice(&bytes).ok()?;
        if record.task_id.is_empty()
            || record.intent_message_id.len() != 64
            || record.fingerprint.is_empty()
            || record.fingerprint.len() > 128
            || record
                .message_id
                .as_deref()
                .is_some_and(|message_id| message_id.len() != 64)
        {
            return None;
        }
        Some(record)
    }

    /// Takes back the record of a request that was not sent, so a later pass
    /// asks again. If the file cannot be put back, the next `agent run` finds
    /// the unconfirmed record and fails closed.
    async fn restore_scope_change_record(&mut self, previous: Option<PublishedScopeChange>) {
        let restored = match (&previous, self.scope_change_record_path()) {
            (Some(record), _) => self.persist_scope_change_record(record).await,
            (None, Ok(path)) => tokio::fs::remove_file(path).await.map_err(Into::into),
            (None, Err(error)) => Err(error),
        };
        if let Err(error) = restored {
            tracing::warn!(?error, "take back scope change request");
        }
        self.published_scope_change = previous;
    }

    /// Persists the durable interactive dedup record with the work-store
    /// atomic-durable write policy (crash-durable replacement) plus a private
    /// 0o600 mode on Unix, matching the runner-state policy.
    async fn persist_scope_change_record(&self, record: &PublishedScopeChange) -> Result<()> {
        let bytes = serde_json::to_vec(record).context("serialize scope change record")?;
        ensure!(
            bytes.len() <= 16 * 1024,
            "scope change record exceeds its size bound"
        );
        let path = self.scope_change_record_path()?;
        let base = feanorfs_agent_core::agents_dir(&self.base)?;
        feanorfs_agent_core::fs_util::atomic_write_durable(
            &base,
            &self.scope_change_record_rel(),
            &bytes,
        )
        .await?;
        #[cfg(unix)]
        {
            use std::os::unix::fs::PermissionsExt as _;
            if let Ok(metadata) = std::fs::metadata(&path) {
                let mut permissions = metadata.permissions();
                permissions.set_mode(0o600);
                let _ = std::fs::set_permissions(&path, permissions);
            }
        }
        Ok(())
    }
}
