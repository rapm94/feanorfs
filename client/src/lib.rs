#[cfg(test)]
feanorfs_test_support::isolate_test_process!();

pub mod agent;
pub mod api;
pub mod backoff;
pub mod commands;
pub mod conflict_artifacts;
pub mod conflicts;
pub mod ctx;
mod endpoint;
pub mod fs_util;
pub mod hub;
pub mod hub_transfer;
pub mod join_preflight;
pub mod local;
pub mod lock;
pub mod migrate;
#[cfg(feature = "serve")]
pub mod migrate_sqlite;
pub mod predictive;
pub mod recent;
pub mod recovery;
pub mod summary;
pub mod tray;
pub mod tray_state;
pub mod watch;
pub mod workspace_path;

pub use agent::{inbox, send_message, signals_since};
pub use api::ApiClient;
pub use commands::{
    do_cat, do_hydrate, do_pull_only, do_push_only, do_status, do_sync, prune_ignored,
    AgentActivity, AgentActivityRow, CatResult, HydrateResult, MirrorState, PruneIgnoredResult,
    PullResult, PushResult, StatusResult, SyncResult,
};
pub use conflict_artifacts::{resolve_artifact, ArtifactRole};
pub use conflicts::{resolve_conflict, ResolveKeep};
pub use ctx::SyncCtx;
pub use feanorfs_agent_core::{
    agent_identity, answer_resolution, apply_resolution_job, bounded_wait, capabilities,
    capability_roster, check_agent, claim_scope, clean_agent, commit_agent, coordinate_pass,
    coordination_status, coordination_status_wait, defer_resolution, finish_work, guard_paths,
    integrator_assign, integrator_observe, integrator_offers, integrator_reply, integrator_resume,
    integrator_revoke, integrator_status, land_agent, list_agents, materialize_conflicts,
    materialize_resolution_legs, prepare_resolution_job, put_resolution_candidate, refresh_agent,
    refresh_agent_with_options, resolution_protocol_status, resolution_status,
    retire_workspace_state, send_human_answer, send_resolution_assignment, send_resolution_result,
    send_resolution_revoke, spawn_agent, submit_resolution_result, sweep_retired_state, work_amend,
    work_block, work_complete, work_decide, work_propose, work_settle, work_status, work_yield,
    IntegratorObserveOptions, LandOptions, ProtocolAssignmentState, RefreshOptions,
    ResolutionApplyOutcome, ResolutionJobStatus, ResolutionProtocolEntryStatus,
    ResolutionProtocolStatus, ResolutionStatusProjection, RetirementSweep, Runtime, SpawnOptions,
    TombstoneRecord, Workspace, MIN_SUPPORTED_SERVER_VERSION,
};
pub use feanorfs_common::{
    decode_invite, encode_invite, looks_like_invite, WorkspaceInvite, INVITE_PREFIX,
};
pub use feanorfs_common::{
    AgentCheckResult, AgentCommitResult, AgentLandResult, AgentRefreshResult, ConcurrentEdit,
    ConflictKind, ConflictRecord, ConflictResolution, FileState, LegacyPolicy, LogEntry, LogResult,
    UndoResult,
};
pub use feanorfs_common::{
    AgentCleanResult, AgentListEntry, AgentListOfflineResult, AgentListResult, SpawnResult,
};
pub use feanorfs_common::{
    AgentInboxQuery, AgentInboxResult, AgentMessage, AgentMessageInput, AgentMessageKind,
    AgentSendResult,
};
pub use feanorfs_common::{
    ConflictKeepResult, ConflictShowResult, RecentWorkspaceEntry, RecentWorkspacesResult,
    TrayAgentEntry, TrayAgentsSummary, TrayConflictEntry, TrayOverviewResult, TrayStatusResult,
    WorkerStatusSnapshot,
};
pub use feanorfs_common::{
    ConflictMaterializeEntry, ConflictMaterializeResult, EligibilityResult, IntegratorAssignInput,
    IntegratorAssignResult, IntegratorAssignmentState, IntegratorAttempt, IntegratorAttemptState,
    IntegratorAttemptStatus, IntegratorCandidate, IntegratorDigest, IntegratorDraw,
    IntegratorObserveResult, IntegratorOutcomeState, IntegratorProfile, IntegratorStatusResult,
    VerificationStatus, VerificationSummary,
};
pub use feanorfs_common::{
    WorkAmendInput, WorkAmendmentStatus, WorkBlockInput, WorkCompleteInput, WorkDecideInput,
    WorkDecisionAccept, WorkDecisionAcceptOverlap, WorkDecisionKind, WorkDecisionNarrow,
    WorkDecisionOrder, WorkDecisionReject, WorkDecisionStatus, WorkOverlap, WorkOverlapAcceptance,
    WorkOverlapKind, WorkProposalStatus, WorkProposeInput, WorkSendResult, WorkSettleInput,
    WorkStatusInput, WorkStatusResult, WorkTaskState, WorkTaskStatus, WorkVerification,
    WorkVerificationStatus, WorkYieldInput,
};
pub use hub_transfer::{transfer_hub, HubTransferResult};
pub use join_preflight::{preview_join, JoinPathGroup, JoinPreflight};
pub use local::{
    load_config, load_global_config, load_workspace_id, save_config, save_config_secure,
    save_global_config, save_global_config_secure, validate_e2ee_key, ClientDb, Config,
    CredentialProtection, GlobalConfig, LOCAL_HUB_URL,
};
pub use migrate::{legacy_policy_for_config, migrate_workspace};
pub use recent::{
    forget_unavailable_workspaces, list_recent_workspaces, register_workspace,
    set_active_workspace, try_list_recent_workspaces, unregister_workspace,
};
pub use recovery::{export_recovery_kit, open_recovery_kit};
pub use tray::{build_conflict_show, do_tray_status, invalidate_agent_cache};
pub use tray::{do_tray_status_with, invalidate_worker_status, publish_worker_status};
pub use tray_state::{
    clear_watch_pid, is_paused, is_syncing, is_watching, pause_and_wait, set_paused,
    write_watch_pid,
};

pub use commands::do_cat as cat;
pub use commands::do_hydrate as hydrate;
pub use commands::do_pull_only as pull;
pub use commands::do_push_only as push;
pub use commands::do_sync as sync;

use anyhow::Result;
use std::path::Path;

pub async fn open_client_db(workspace_root: &Path) -> Result<feanorfs_agent_core::ClientDb> {
    #[cfg(feature = "serve")]
    crate::migrate_sqlite::migrate_workspace_stores(workspace_root).await?;
    let state = feanorfs_agent_core::ensure_workspace_state(workspace_root)?;
    feanorfs_agent_core::ClientDb::new(state).await
}

/// Open an agent worktree's runtime cache database after running mandatory
/// workspace metadata migration.
pub async fn open_agent_runtime_db(
    workspace_root: &Path,
    agent_name: &str,
) -> Result<feanorfs_agent_core::ClientDb> {
    feanorfs_agent_core::validate_name(agent_name)?;
    #[cfg(feature = "serve")]
    crate::migrate_sqlite::migrate_workspace_stores(workspace_root).await?;
    let state = feanorfs_agent_core::ensure_workspace_state(workspace_root)?;
    feanorfs_agent_core::ClientDb::new(state.join("agents").join(agent_name).join("state/runtime"))
        .await
}

pub async fn open_api_client(
    workspace_root: &Path,
    config: &crate::local::Config,
) -> Result<feanorfs_agent_core::ApiClient> {
    #[cfg(feature = "serve")]
    crate::migrate_sqlite::migrate_workspace_stores(workspace_root).await?;
    let api = crate::endpoint::open(workspace_root, config).await?;
    api.ensure_server_compatible().await?;
    Ok(api)
}

/// Opens one configured workspace: its config, runtime database, and hub client.
pub async fn open_workspace(
    workspace_root: &Path,
) -> Result<(
    crate::local::Config,
    feanorfs_agent_core::ClientDb,
    feanorfs_agent_core::ApiClient,
)> {
    let config = crate::local::load_config(workspace_root)?;
    let db = open_client_db(workspace_root).await?;
    let api = open_api_client(workspace_root, &config).await?;
    Ok((config, db, api))
}

/// Open the configured relay transport directly after running mandatory local
/// metadata migration. Diagnostics use this to prove the tunnel itself rather
/// than succeeding through a direct LAN endpoint.
pub async fn open_relay_api_client(
    workspace_root: &Path,
    config: &crate::local::Config,
) -> Result<feanorfs_agent_core::ApiClient> {
    if config.relay.is_none() {
        anyhow::bail!("workspace has no opaque relay configured");
    }
    #[cfg(feature = "serve")]
    crate::migrate_sqlite::migrate_workspace_stores(workspace_root).await?;
    let api = feanorfs_agent_core::ApiClient::from_config(workspace_root, config).await?;
    api.ensure_server_compatible().await?;
    Ok(api)
}

// Back-compat type alias
pub use feanorfs_common::AgentCommitResult as CommitResult;
