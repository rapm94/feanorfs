//! Outbound land, inbound refresh, and bounded final reconciliation.

use feanorfs_agent_core::{
    land_agent_continuous, land_agent_runner_owned, partition_agent_scope,
    refresh_agent_continuous, refresh_agent_runner_owned, verify_agent_worktree,
};
use feanorfs_common::{ContinuousAttention, ContinuousPhase, WORK_MAX_PATHS};
use std::time::Duration;

use super::policy::LandGuard;
use super::{bounded_detail, ControllerCore, LiveFinalOutcome, Owner, LIVE_BACKOFF};

impl ControllerCore {
    /// Outbound: publish one quiet local generation through the existing land
    /// engine with `clean=false` and `propose=false`.
    pub(super) async fn do_land(&mut self) {
        self.held = None;
        if self.attention.is_some() {
            return;
        }
        if let Err(error) = verify_agent_worktree(&self.base, &self.agent) {
            self.enter_attention(ContinuousAttention {
                reason: "unsafe_path".to_string(),
                detail: bounded_detail(&error),
            });
            return;
        }
        // Filesystem notifications are only hints. Refresh writes and editor
        // temp files can produce events without changing the agent tree, so
        // establish an authoritative diff before publishing a snapshot.
        let probe = match self.probe_authoritative_state().await {
            Ok(probe) => probe,
            Err(error) => {
                self.settled_snapshot = None;
                self.classify_operation_error(&error);
                return;
            }
        };
        self.apply_probe(probe);
        if !self.pending_local {
            self.set_phase(self.pending_phase());
            return;
        }

        // Accepted-work guard: enforced scopes partition the outbound diff;
        // out-of-scope changes stay local and unlanded.
        let Some(guard) = self.land_guard().await else {
            return;
        };
        match guard {
            LandGuard::AllPath => {
                self.land(None).await;
            }
            LandGuard::Skip => {
                // Enforced runner with no active accepted work: nothing may
                // publish. Keep the local generation queued; a later admitted
                // request binds a scope that guards it.
                self.hold_local().await;
            }
            LandGuard::Refused { reason, detail } => {
                // Fail-closed: no land; the conflict/worktree stays
                // untouched and automatic mutation pauses until explicit
                // action.
                self.enter_attention(ContinuousAttention { reason, detail });
            }
            LandGuard::Scoped {
                scope,
                task_id,
                intent_message_id,
                coordinator,
            } => {
                let ctx = self.sync_ctx();
                let partition = match partition_agent_scope(&ctx, &self.agent, &scope).await {
                    Ok(partition) => partition,
                    Err(error) => {
                        self.classify_operation_error(&error);
                        return;
                    }
                };
                if !partition.out_of_scope.is_empty() {
                    let count = partition.out_of_scope.len().min(WORK_MAX_PATHS) as u32;
                    self.handle_out_of_scope(
                        &LandGuard::Scoped {
                            scope: scope.clone(),
                            task_id,
                            intent_message_id,
                            coordinator,
                        },
                        &partition.out_of_scope,
                        &partition.out_of_scope_changes,
                        count,
                    )
                    .await;
                    // Keep the local generation queued and stay visible until
                    // an accepted amendment brings the paths in scope.
                    self.hold_local().await;
                    return;
                }
                if partition.in_scope_changes == 0 {
                    self.hold_local().await;
                    return;
                }
                self.land(Some(&scope)).await;
            }
        }
    }

    /// Parks a local generation the current scope refuses. Inbound work still
    /// applies, so the agent never edits a stale copy while it waits.
    async fn hold_local(&mut self) {
        let judged = self.observed_head.clone();
        if self.pending_remote {
            self.do_refresh().await;
        } else {
            self.set_phase(self.pending_phase());
        }
        // The refresh may have acknowledged a newer head than the scope was
        // judged against; an acceptance in it would never be observed again.
        if self.pending_local && self.observed_head == judged {
            self.held = Some(tokio::time::Instant::now() + LIVE_BACKOFF.delay(self.holds));
            self.holds = self.holds.saturating_add(1);
        }
    }

    /// A file or the hub head changed: judge a held change again at once.
    pub(super) fn release_hold(&mut self) {
        self.held = None;
        self.holds = 0;
    }

    /// Gives the last local edits a bounded chance to come in scope once the
    /// agent command has exited, then leaves them in the worktree. `stop` ends
    /// the wait, never a land that is already running.
    pub(in crate::cli::agent_live) async fn await_scope(
        &mut self,
        budget: Duration,
        stop: impl std::future::Future<Output = ()>,
    ) {
        let mut stop = std::pin::pin!(stop);
        let deadline = tokio::time::Instant::now() + budget;
        // The event for the last write may still be on its way: judge the tree
        // itself at least once.
        self.mark_local_dirty();
        // Only lock contention is worth waiting out here; the final flush
        // reports an unreachable hub.
        while self.pending_local
            && self.attention.is_none()
            && (self.retry_at.is_none() || self.lock_failures > 0)
        {
            let now = tokio::time::Instant::now();
            if now >= deadline {
                return;
            }
            let judge_at = self.retry_at.unwrap_or(now).min(deadline);
            tokio::select! {
                biased;
                () = &mut stop => return,
                () = tokio::time::sleep_until(judge_at), if self.held.is_none() => {
                    self.retry_at = None;
                    self.do_land().await;
                }
                observed = self.observer.observe(deadline - now), if self.held.is_some() => {
                    match observed {
                        Ok(observed) if observed.changed => self.held = None,
                        Ok(_) => {}
                        Err(_) => return,
                    }
                }
            }
        }
    }

    /// Outbound land, guarded by the accepted scope when there is one.
    async fn land(&mut self, scope: Option<&feanorfs_common::WorkScope>) {
        self.set_phase(ContinuousPhase::ReconcilingLocal);
        let (base, db, api, agent) = (&self.base, &self.db, &self.api, &self.agent);
        let result = match &self.owner {
            Owner::Interactive(lock) => {
                land_agent_continuous(base, db, api, agent, lock, scope).await
            }
            Owner::Runner(ownership) => {
                land_agent_runner_owned(base, db, api, agent, ownership, scope).await
            }
        };
        self.settle_land_result(result).await;
    }

    async fn settle_land_result(
        &mut self,
        result: anyhow::Result<feanorfs_common::AgentLandResult>,
    ) {
        match result {
            Ok(landed) => {
                self.offline_failures = 0;
                self.lock_failures = 0;
                self.retry_at = None;
                let conflicts = landed.conflicts.len();
                if conflicts > 0 {
                    // The land engine already registered the encrypted
                    // conflicts and materialized the legs; pause automatic
                    // mutation until explicit resolution.
                    self.enter_attention(ContinuousAttention {
                        reason: "pending_conflicts".to_string(),
                        detail: format!("{conflicts} path(s) overlap and need explicit resolution"),
                    });
                    return;
                }
                self.pending_local = false;
                self.deferred_count = 0;
                if let Some(id) = landed.snapshot_id.clone() {
                    // Advance the observed head/tree to our own publication;
                    // a later observation of the same head is a no-op.
                    self.observed_head = Some(id.clone());
                    let ctx = self.sync_ctx();
                    let engine = feanorfs_agent_core::SnapshotEngine::new(&ctx);
                    match engine.load_snapshot(&id).await {
                        Ok(snapshot) => self.observed_tree = Some(snapshot.root),
                        Err(error) => tracing::warn!(?error, "read landed snapshot tree"),
                    }
                    self.observer.acknowledge(self.observed_head.clone());
                }
                // Even a successful land may have incorporated untouched
                // remote paths into the shared head. Do not call that head
                // settled until an inbound refresh and authoritative probe
                // prove the agent base carries the same tree.
                self.pending_remote = true;
                self.settled_snapshot = None;
                // Land publishes into the shared folder and advances the agent
                // base, but never writes remote paths into the agent worktree.
                // Follow with an inbound pass so untouched remote paths reach
                // the agent; it is a no-op when nothing is pending.
                self.do_refresh().await;
            }
            Err(error) => self.classify_operation_error(&error),
        }
    }

    /// A check starts before the live loop can service scheduled lock retries.
    /// Wait only for inbound work. Never publish edits or retry a launched check.
    pub(in crate::cli::agent_live) async fn refresh_before_check(&mut self) {
        for attempt in 0..=super::LOCK_RETRIES {
            if !self.pending_remote || self.pending_local || self.attention.is_some() {
                break;
            }
            self.do_refresh().await;
            let Some(retry_at) = self.retry_at else {
                break;
            };
            if self.lock_failures == 0 || attempt == super::LOCK_RETRIES {
                break;
            }
            tokio::time::sleep_until(retry_at).await;
            self.retry_at = None;
        }
    }

    /// Inbound: bring the shared worktree and the agent worktree current.
    pub(in crate::cli::agent_live) async fn do_refresh(&mut self) {
        if self.attention.is_some() {
            return;
        }
        if let Err(error) = verify_agent_worktree(&self.base, &self.agent) {
            self.enter_attention(ContinuousAttention {
                reason: "unsafe_path".to_string(),
                detail: bounded_detail(&error),
            });
            return;
        }
        // This flag is deliberately cleared only by the verified post-refresh
        // probe. A retryable sync/refresh error must leave inbound work queued.
        self.pending_remote = true;
        self.settled_snapshot = None;
        self.set_phase(ContinuousPhase::RefreshingRemote);
        // 1. Shared main worktree current through the existing sync engine.
        if let Err(error) = feanorfs_client::commands::do_sync(
            &self.api,
            &self.db,
            &self.base,
            &self.workspace_id,
            self.password.as_deref(),
            false,
        )
        .await
        {
            self.classify_operation_error(&error);
            return;
        }
        // 2. Agent worktree refresh with safe defaults; never --replace.
        let (base, db, api, agent) = (&self.base, &self.db, &self.api, &self.agent);
        // The watcher may take the sync lock between the two passes. Retry
        // just the unstarted refresh instead of resyncing the whole folder.
        let mut retries = 0;
        let result = loop {
            let result = match &self.owner {
                Owner::Interactive(lock) => {
                    refresh_agent_continuous(base, db, api, agent, lock).await
                }
                Owner::Runner(ownership) => {
                    refresh_agent_runner_owned(base, db, api, agent, ownership).await
                }
            };
            if retries == 3
                || !result
                    .as_ref()
                    .is_err_and(feanorfs_agent_core::lock::is_lock_contention)
            {
                break result;
            }
            retries += 1;
            tokio::time::sleep(super::LOCK_BACKOFF.delay(retries)).await;
        };
        match result {
            Ok(refreshed) => {
                self.offline_failures = 0;
                self.lock_failures = 0;
                self.retry_at = None;
                self.deferred_count = refreshed.deferred.len() as u32;
                match self.probe_authoritative_state().await {
                    Ok(probe) => self.apply_probe(probe),
                    Err(error) => {
                        self.classify_operation_error(&error);
                        return;
                    }
                }
                // Deferred paths are agent-local overlaps. The authoritative
                // probe normally sees them as local/remote work too, but keep
                // the explicit result as a conservative lower bound.
                self.pending_local |= !refreshed.deferred.is_empty();
                self.update_settlement();
                self.set_phase(self.pending_phase());
            }
            Err(error) => self.classify_operation_error(&error),
        }
    }

    /// True only after a successful exit probe with no outbound work.
    pub(in crate::cli::agent_live) fn needs_inbound_window(
        &self,
        deactivate: bool,
        max_passes: u32,
    ) -> bool {
        deactivate
            && max_passes > super::STOP_PASSES
            && matches!(self.owner, Owner::Interactive(_))
            && self.pending_remote
            && !self.pending_local
            && self.deferred_count == 0
            && self.attention.is_none()
            && self.offline_failures == 0
    }

    /// One bounded attempt to reconcile remaining local work, in at most
    /// `max_passes` land or refresh passes.
    ///
    /// `deactivate` marks the controller stopped (final outcome); runner
    /// flushes keep the controller live for the worker lifetime.
    pub(super) async fn flush_local(
        &mut self,
        budget: Duration,
        max_passes: u32,
        deactivate: bool,
    ) -> LiveFinalOutcome {
        if deactivate {
            self.set_phase(ContinuousPhase::Stopping);
        }

        let mut deadline = tokio::time::Instant::now() + budget;
        if self.attention.is_none() {
            let remaining = deadline.saturating_duration_since(tokio::time::Instant::now());
            match tokio::time::timeout(remaining, self.probe_authoritative_state()).await {
                Ok(Ok(probe)) => {
                    self.apply_probe(probe);
                    // Only a successful exit probe can grant one additional
                    // inbound window. Never renew it on later head changes.
                    if self.needs_inbound_window(deactivate, max_passes) {
                        deadline += budget;
                    }
                }
                Ok(Err(error)) => {
                    // A failed final probe means the current remote state is
                    // unknown. Never report the previously observed snapshot
                    // as settled merely because no local event was queued.
                    self.pending_remote = true;
                    self.settled_snapshot = None;
                    self.classify_operation_error(&error);
                }
                Err(error) => {
                    tracing::warn!(?error, "final reconciliation probe exceeded its budget");
                    self.pending_remote = true;
                    self.settled_snapshot = None;
                    self.offline_failures = self.offline_failures.saturating_add(1);
                    self.retry_at = Some(tokio::time::Instant::now());
                    self.set_phase(ContinuousPhase::Offline);
                }
            }
        }

        // Bound retries even if a concurrently advancing head keeps producing
        // new work. A successful land already performs its own inbound pass.
        // Another pass holding the sync lock is waited for, up to the budget.
        self.held = None;
        let mut passes = 0;
        while passes < max_passes {
            if self.attention.is_some() || !self.has_pending_work() || self.held.is_some() {
                break;
            }
            if let Some(retry_at) = self.retry_at {
                if self.lock_failures == 0 || retry_at >= deadline {
                    break;
                }
                tokio::time::sleep_until(retry_at).await;
                self.retry_at = None;
            } else {
                passes += 1;
            }
            let remaining = deadline.saturating_duration_since(tokio::time::Instant::now());
            if remaining.is_zero() {
                break;
            }
            let operation = async {
                if self.pending_local {
                    self.do_land().await;
                } else {
                    self.do_refresh().await;
                }
            };
            if let Err(error) = tokio::time::timeout(remaining, operation).await {
                tracing::warn!(?error, "reconciliation exceeded its budget");
                self.pending_remote = true;
                self.settled_snapshot = None;
                self.offline_failures = self.offline_failures.saturating_add(1);
                self.retry_at = Some(tokio::time::Instant::now());
                self.set_phase(ContinuousPhase::Offline);
                break;
            }
        }

        self.update_settlement();
        let outcome = LiveFinalOutcome {
            settled: self.is_settled(),
            offline: self.attention.is_none() && !self.is_settled(),
            attention: self.attention.clone(),
            settled_snapshot: self.settled_snapshot.clone(),
            deferred_count: self.deferred_count,
            child_exit: None,
        };
        if deactivate {
            self.active = false;
            self.phase = ContinuousPhase::Stopping;
            self.publish_status();
        } else {
            self.set_phase(self.pending_phase());
        }
        outcome
    }
}
