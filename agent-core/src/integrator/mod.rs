//! Randomized integrator assignment orchestration (INT-1..INT-10).
//!
//! One authorized dispatcher builds an eligible roster, performs an auditable
//! random draw, offers the selected candidate an `ffint1` assignment through
//! the existing `ffmsg1` signal channel, and tracks a crash-safe state
//! machine. The hub never selects an integrator; identity and assignment are
//! advisory, not security guarantees; FeanorFS never merges file content.
//!
//! Dispatcher state lives in protected global workspace state under
//! `orchestrator/integrator-state.json`, guarded by an advisory dispatcher
//! lock and atomic private-file replacement. Losing state never authorizes a
//! new integrator automatically: corrupt or unsupported state fails closed.

use crate::conflict_artifacts::{
    conflict_identity_from_edit, is_binary_content, resolve_artifact,
    write_conflict_triple_with_labels, ArtifactRole, IdentityBinding, MaterializationPolicy,
};
use crate::ctx::SyncCtx;
use crate::durable::{
    atomic_overwrite, create_lock_acquire_exclusive, read_file_required, DurableJson,
};
use crate::history::traversal;
use crate::lock::DispatcherLock;
use crate::messages::{inbox, send_message, signals_since};
use crate::paths::validate_name;
use crate::snapshot::SnapshotEngine;
use anyhow::{bail, ensure, Context, Result};
use feanorfs_common::{
    classify_conflict_kind, encode_integrator_profile, filter_eligible, generate_assignment_id,
    generate_selection_nonce, is_safe_rel_path, is_valid_hash, is_valid_hex_id,
    normalize_capabilities, parse_integrator_profile, rank_candidates, roster_fingerprint,
    AgentInboxQuery, AgentMessageInput, AgentMessageKind, ConcurrentEdit, ConflictKind,
    ConflictMaterializeEntry, ConflictMaterializeResult, IntegratorAssignInput,
    IntegratorAssignResult, IntegratorAssignmentState, IntegratorAttempt, IntegratorAttemptState,
    IntegratorAttemptStatus, IntegratorDigest, IntegratorDraw, IntegratorObserveResult,
    IntegratorOutcomeState, IntegratorProfile, IntegratorStatusResult,
    INTEGRATOR_DIGEST_FIELD_BYTES, INTEGRATOR_MAX_HISTORY,
};
use serde::{Deserialize, Serialize};
use std::collections::{HashMap, HashSet};
use std::path::{Path, PathBuf};

// Schema 2 (A4): the unreachable `IntegratorAssignmentState::Active` and
// `IntegratorAttemptState::Active` variants were removed; schema-1 files map
// persisted `"active"` states to `"accepted"` (see `migrate_legacy_state`).
const INTEGRATOR_STATE_SCHEMA_VERSION: u32 = 2;
const INTEGRATOR_STATE_FILE: &str = "integrator-state.json";
const INTEGRATOR_MAX_ATTEMPTS: u32 = 64;
const INTEGRATOR_OBSERVE_LIMIT: usize = feanorfs_common::AGENT_INBOX_MAX_LIMIT;

/// Maximum causal-ancestry walk depth for one owner designation (bounded
/// BFS over intent causal-base and applied-transition references). Longer
/// chains are treated as causally unordered rather than unboundedly walked.
const DESIGNATION_MAX_CAUSAL_DEPTH: usize = 32;

/// Fully persisted assignment record (schema version 2).
#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct PersistedIntegratorAssignment {
    pub assignment_id: String,
    pub selection_nonce: String,
    pub about_snapshot: String,
    pub roster_fingerprint: String,
    pub ranked: Vec<String>,
    pub neutral_integrator: bool,
    pub eligible: Vec<String>,
    pub task_summary: String,
    pub required_capabilities: Vec<String>,
    #[serde(default)]
    pub ack_timeout_ms: Option<u64>,
    pub conflict_authors: Vec<String>,
    pub excluded: Vec<String>,
    pub state: IntegratorAssignmentState,
    pub attempts: Vec<IntegratorAttempt>,
    pub created_at_ms: i64,
    pub updated_at_ms: i64,
    pub inbox_cursor: Option<String>,
    pub digest: Option<IntegratorDigest>,
}

/// Durable dispatcher state file.
#[derive(Debug, Clone, Default, Serialize, Deserialize)]
pub struct IntegratorStateFile {
    pub schema_version: u32,
    pub active: Option<PersistedIntegratorAssignment>,
    pub history: Vec<PersistedIntegratorAssignment>,
}

/// Crash-safe dispatcher state store.
pub struct IntegratorStore {
    inner: DurableJson<IntegratorStateFile>,
    dir: PathBuf,
}

/// Migrates a schema-1 dispatcher state file to the current schema, in place.
///
/// Schema 2 (A4) removes the unreachable `Active` variants from both
/// `IntegratorAssignmentState` and `IntegratorAttemptState`; a persisted
/// `"active"` value is mapped to `"accepted"`, which is the exact
/// non-terminal state the dispatcher uses while an integrator owns the
/// assignment. The rewrite is surgical — only `state` keys with the literal
/// value `"active"` change — and runs under the same lock the store uses so a
/// concurrent open cannot interleave. Unknown or future schemas are left for
/// the store's fail-closed schema check; the file is never rewritten when the
/// schema is already current.
fn migrate_legacy_state(dir: &Path) -> Result<()> {
    let state_path = dir.join(INTEGRATOR_STATE_FILE);
    if !state_path.exists() {
        return Ok(());
    }
    let _lock = create_lock_acquire_exclusive(&dir.join(format!("{INTEGRATOR_STATE_FILE}.lock")))?;
    if !state_path.exists() {
        return Ok(());
    }
    let content = read_file_required(&state_path)?;
    let mut value: serde_json::Value =
        serde_json::from_str(&content).context("parse integrator state JSON")?;
    let schema = value
        .get("schema_version")
        .and_then(serde_json::Value::as_u64);
    if schema == Some(INTEGRATOR_STATE_SCHEMA_VERSION as u64) {
        return Ok(());
    }
    if schema != Some(1) {
        // Unknown or future schema: the store's fail-closed check handles it.
        return Ok(());
    }
    rewrite_active_states(&mut value);
    if let Some(version) = value.get_mut("schema_version") {
        *version = serde_json::json!(INTEGRATOR_STATE_SCHEMA_VERSION);
    }
    let json =
        serde_json::to_string_pretty(&value).context("serialize migrated integrator state")?;
    atomic_overwrite(&state_path, json.as_bytes()).context("commit migrated integrator state")?;
    Ok(())
}

/// Rewrites every `state` value equal to `"active"` to `"accepted"` at any
/// depth: both assignment records and per-attempt records carry a `state` key.
fn rewrite_active_states(value: &mut serde_json::Value) {
    match value {
        serde_json::Value::Object(object) => {
            for (key, child) in object.iter_mut() {
                if key == "state" && child.as_str() == Some("active") {
                    *child = serde_json::json!("accepted");
                } else {
                    rewrite_active_states(child);
                }
            }
        }
        serde_json::Value::Array(items) => {
            for item in items {
                rewrite_active_states(item);
            }
        }
        _ => {}
    }
}

impl IntegratorStore {
    /// Opens (creating when absent) the orchestrator state store for a
    /// workspace. Corrupt or unsupported-schema state fails closed; legacy
    /// schema-1 files are migrated to the current schema first.
    pub fn open(base: &Path) -> Result<Self> {
        let dir = crate::workspace_layout::ensure_workspace_state(base)?.join("orchestrator");
        migrate_legacy_state(&dir)?;
        let inner = DurableJson::open(
            &dir,
            INTEGRATOR_STATE_FILE,
            IntegratorStateFile {
                schema_version: INTEGRATOR_STATE_SCHEMA_VERSION,
                active: None,
                history: Vec::new(),
            },
        )?;
        inner.with_read(|state| {
            ensure!(
                state.schema_version == INTEGRATOR_STATE_SCHEMA_VERSION,
                "unsupported integrator dispatcher state schema {} (expected {INTEGRATOR_STATE_SCHEMA_VERSION}); \
                 do not infer assignment state from signal history alone",
                state.schema_version
            );
            Ok(())
        })?;
        Ok(Self { inner, dir })
    }

    pub fn load(&self) -> Result<IntegratorStateFile> {
        self.inner.with_read(|state| {
            ensure!(
                state.schema_version == INTEGRATOR_STATE_SCHEMA_VERSION,
                "unsupported integrator dispatcher state schema {} (expected {INTEGRATOR_STATE_SCHEMA_VERSION}); \
                 do not infer assignment state from signal history alone",
                state.schema_version
            );
            Ok(state.clone())
        })
    }

    pub fn update(
        &self,
        f: impl FnOnce(&mut IntegratorStateFile) -> Result<()>,
    ) -> Result<IntegratorStateFile> {
        self.inner.with_write(|state| {
            ensure!(
                state.schema_version == INTEGRATOR_STATE_SCHEMA_VERSION,
                "unsupported integrator dispatcher state schema {}",
                state.schema_version
            );
            f(state)?;
            state.schema_version = INTEGRATOR_STATE_SCHEMA_VERSION;
            Ok(())
        })?;
        self.load()
    }

    pub fn path(&self) -> PathBuf {
        self.inner.state_path.clone()
    }

    pub fn dir(&self) -> &Path {
        &self.dir
    }
}

/// Options for one dispatcher observation pass.
#[derive(Debug, Clone, Copy, Default)]
pub struct IntegratorObserveOptions {
    /// Pre-acceptance acknowledgement timeout; when elapsed for the current
    /// offered attempt, the next recorded candidate is offered. `None`
    /// disables automatic timeout fallback during this pass.
    pub ack_timeout_ms: Option<u64>,
    /// When true, a candidate-specific blocker may advance to the next
    /// recorded candidate. Defaults to false: after acceptance the dispatcher
    /// must explicitly revoke or stop before replacing the integrator.
    pub fallback_on_blocked: bool,
}

fn dispatcher_name(explicit: Option<&str>) -> Result<String> {
    let sender = explicit
        .map(str::trim)
        .filter(|value| !value.is_empty())
        .unwrap_or("human")
        .to_string();
    validate_name(&sender)?;
    ensure!(sender != "*", "dispatcher must not be the broadcast form");
    Ok(sender)
}

fn now_ms() -> i64 {
    feanorfs_common::now_unix_ms()
}

fn attempt_status(attempt: &IntegratorAttempt) -> IntegratorAttemptStatus {
    IntegratorAttemptStatus {
        attempt: attempt.attempt,
        selected: attempt.selected.clone(),
        state: attempt.state,
        offered_at_ms: attempt.offered_at_ms,
        request_message_id: attempt.request_message_id.clone(),
        terminal_message_id: attempt.terminal_message_id.clone(),
        reason: attempt.reason.clone(),
    }
}

fn status_result(assignment: &PersistedIntegratorAssignment) -> IntegratorStatusResult {
    IntegratorStatusResult {
        assignment_id: assignment.assignment_id.clone(),
        about_snapshot: assignment.about_snapshot.clone(),
        state: assignment.state,
        selected: assignment
            .attempts
            .last()
            .map(|attempt| attempt.selected.clone()),
        attempt: assignment.attempts.len().saturating_sub(1) as u32,
        neutral_integrator: assignment.neutral_integrator,
        roster_fingerprint: assignment.roster_fingerprint.clone(),
        fallback_order: assignment.ranked[1..].to_vec(),
        task_summary: assignment.task_summary.clone(),
        created_at_ms: assignment.created_at_ms,
        updated_at_ms: assignment.updated_at_ms,
        attempts: assignment.attempts.iter().map(attempt_status).collect(),
        digest: assignment.digest.clone(),
        inbox_cursor: assignment.inbox_cursor.clone(),
    }
}

/// Validates that `about_snapshot` is reachable from the current workspace
/// head; returns the snapshot id when valid.
async fn ensure_reachable_snapshot(ctx: &SyncCtx<'_>, about_snapshot: &str) -> Result<String> {
    ensure!(
        is_valid_hash(about_snapshot),
        "about_snapshot must be a full 64-hex snapshot id"
    );
    let head = ctx
        .api
        .get_head(ctx.workspace_id())
        .await?
        .context("workspace has no snapshot to assign against")?;
    let engine = SnapshotEngine::new(ctx);
    let outcome = traversal::walk(
        &head,
        traversal::TraversalBudgets {
            node_budget: 10_000,
            ..traversal::TraversalBudgets::unlimited()
        },
        traversal::ParentOrder::LastFirst,
        &mut traversal::EngineLoader(&engine),
        &mut traversal::TargetFinder::new(about_snapshot),
    )
    .await?;
    match outcome {
        traversal::TraversalOutcome::Stopped { .. } => Ok(about_snapshot.to_string()),
        traversal::TraversalOutcome::Exhausted { reason, .. } => {
            bail!("about_snapshot is not reachable within the scan bound ({reason})")
        }
        traversal::TraversalOutcome::Complete { .. } => {
            bail!("about_snapshot is not reachable from the workspace head")
        }
    }
}

async fn send_assignment_request(
    ctx: &SyncCtx<'_>,
    dispatcher: &str,
    assignment: &PersistedIntegratorAssignment,
    attempt: u32,
    selected: &str,
    neutral_integrator: bool,
) -> Result<String> {
    let profile = encode_integrator_profile(&IntegratorProfile::Assignment {
        assignment_id: assignment.assignment_id.clone(),
        attempt,
        selected: selected.to_string(),
        about_snapshot: assignment.about_snapshot.clone(),
        roster_fingerprint: assignment.roster_fingerprint.clone(),
        neutral_integrator,
        task: assignment.task_summary.clone(),
    })?;
    let result = send_message(
        ctx,
        AgentMessageInput {
            to: selected.to_string(),
            kind: AgentMessageKind::Request,
            body: profile,
            about_snapshot: Some(assignment.about_snapshot.clone()),
            reply_to: None,
            from: Some(dispatcher.to_string()),
            about_workspace: None,
        },
    )
    .await?;
    Ok(result.message_id)
}

mod dispatch;
mod reply;
#[cfg(test)]
mod tests;

pub use dispatch::*;
pub(crate) use reply::offers_from_messages;
pub use reply::*;
