//! Status publication, probe application, settlement, and error classification.

use anyhow::Result;
use feanorfs_agent_core::{
    build_status, classify_continuous_error, probe_agent_state, ContinuousErrorClass,
};
use feanorfs_common::{ContinuousAgentStatus, ContinuousAttention, ContinuousPhase};

use super::{ControllerCore, LIVE_BACKOFF, LOCK_BACKOFF, LOCK_RETRIES};

impl ControllerCore {
    pub(in crate::cli::agent_live) fn current_status(&self) -> ContinuousAgentStatus {
        build_status(
            &self.agent,
            self.active,
            self.phase,
            self.observed_head.clone(),
            self.observed_tree.clone(),
            self.settled_snapshot.clone(),
            self.pending_local,
            self.deferred_count,
            self.attention.clone(),
            Some(self.owner_pid),
            self.owner_start_id.clone(),
        )
    }

    pub(super) fn set_phase(&mut self, phase: ContinuousPhase) {
        self.phase = phase;
        self.publish_status();
    }

    pub(super) fn has_pending_work(&self) -> bool {
        self.pending_local || self.pending_remote
    }

    pub(super) fn is_settled(&self) -> bool {
        self.attention.is_none() && !self.has_pending_work() && self.settled_snapshot.is_some()
    }

    pub(super) fn update_settlement(&mut self) {
        if self.attention.is_some() || self.has_pending_work() {
            self.settled_snapshot = None;
        } else if self.settled_snapshot.is_none() {
            // Keep an existing settled snapshot stable across signal-only
            // heads. A result publication itself advances the opaque head;
            // replacing this ID with that message-only snapshot would make a
            // correctly correlated result appear stale after it was sent.
            self.settled_snapshot = self.observed_head.clone();
        }
    }

    pub(super) fn pending_phase(&self) -> ContinuousPhase {
        if self.attention.is_some() {
            ContinuousPhase::NeedsAttention
        } else if self.retry_at.is_some() && self.has_pending_work() {
            ContinuousPhase::Offline
        } else if self.pending_local {
            ContinuousPhase::LocalDirty
        } else if self.pending_remote {
            ContinuousPhase::RefreshingRemote
        } else {
            ContinuousPhase::Idle
        }
    }

    pub(super) fn mark_local_dirty(&mut self) {
        self.pending_local = true;
        self.release_hold();
        self.settled_snapshot = None;
        if self.attention.is_none() {
            self.set_phase(self.pending_phase());
        }
    }

    pub(in crate::cli::agent_live) fn apply_probe(
        &mut self,
        probe: feanorfs_agent_core::ContinuousProbe,
    ) {
        self.offline_failures = 0;
        self.retry_at = None;
        if self.observed_tree != probe.head_tree {
            self.settled_snapshot = None;
        }
        self.observed_head = probe.current_head.clone();
        self.observed_tree = probe.head_tree;
        self.probe_agent_base = probe.agent_base;
        self.observer.acknowledge(probe.current_head);
        self.pending_local = probe.local_changes > 0 || probe.conflicts > 0;
        self.pending_remote = !probe.base_is_current;
        self.update_settlement();
    }

    pub(super) async fn probe_authoritative_state(
        &mut self,
    ) -> Result<feanorfs_agent_core::ContinuousProbe> {
        probe_agent_state(&self.base, &self.db, &self.api, &self.agent).await
    }

    pub(in crate::cli::agent_live) fn sync_ctx(&self) -> feanorfs_agent_core::SyncCtx<'_> {
        feanorfs_agent_core::SyncCtx::with_format_version(
            &self.api,
            &self.db,
            &self.base,
            &self.workspace_id,
            self.password.as_deref(),
            feanorfs_common::LegacyPolicy::Reject,
            self.format_version,
        )
    }

    pub(in crate::cli::agent_live) fn classify_operation_error(&mut self, error: &anyhow::Error) {
        match classify_continuous_error(error) {
            ContinuousErrorClass::Retryable => {
                let backoff = if feanorfs_agent_core::lock::is_lock_contention(error) {
                    self.lock_failures = self.lock_failures.saturating_add(1);
                    if self.lock_failures <= LOCK_RETRIES {
                        // The phase stays as it is: a pass is in progress.
                        let backoff = LOCK_BACKOFF.delay(self.lock_failures);
                        self.retry_at = Some(tokio::time::Instant::now() + backoff);
                        tracing::debug!(?error, agent = self.agent, "waiting for another pass");
                        return;
                    }
                    LIVE_BACKOFF.delay(self.lock_failures - LOCK_RETRIES)
                } else {
                    self.lock_failures = 0;
                    self.offline_failures = self.offline_failures.saturating_add(1);
                    LIVE_BACKOFF.delay(self.offline_failures)
                };
                self.retry_at = Some(tokio::time::Instant::now() + backoff);
                self.set_phase(ContinuousPhase::Offline);
                tracing::warn!(
                    ?error,
                    agent = self.agent,
                    retry_after_ms = backoff.as_millis(),
                    "continuous reconciliation offline; will retry"
                );
            }
            ContinuousErrorClass::Attention(attention) => {
                self.enter_attention(attention);
                tracing::error!(
                    ?error,
                    agent = self.agent,
                    "continuous reconciliation paused"
                );
            }
        }
    }

    pub(super) fn enter_attention(&mut self, attention: ContinuousAttention) {
        self.attention = Some(attention);
        self.settled_snapshot = None;
        self.phase = ContinuousPhase::NeedsAttention;
        self.publish_status();
    }

    /// Only an authenticated, conflict-free state clears a conflict pause.
    /// Other attention reasons still require their own explicit repair.
    pub(super) async fn resume_after_resolution(&mut self) {
        if self
            .attention
            .as_ref()
            .is_none_or(|attention| attention.reason != "pending_conflicts")
        {
            return;
        }
        match self.probe_authoritative_state().await {
            Ok(probe) if probe.current_head.is_some() && probe.conflicts == 0 => {
                self.attention = None;
                self.apply_probe(probe);
                // Refresh before any land: the resolved version must reach
                // the agent before queued local work can publish again.
                self.do_refresh().await;
            }
            Ok(_) => {}
            Err(error) => {
                tracing::warn!(
                    ?error,
                    "could not verify conflict resolution; retaining pause"
                );
            }
        }
    }
}
