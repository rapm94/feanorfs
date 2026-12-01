//! Guarded automatic conflict resolution.
//!
//! Owns the private, bounded, schema-versioned `ResolutionJob` store, the
//! immutable create-new candidate output beneath the protected workspace
//! `orchestrator/` boundary, candidate submission validation, and guarded
//! publication. Prepare/submit never touch the worktree, conflict registry,
//! artifacts, or head; apply revalidates every identity field and candidate
//! descriptor immediately before a single CAS and discards the plan on CAS
//! loss, restarting complete validation (never a path-removal retry).
//!
//! Losing state never authorizes a publication: corrupt or unsupported state
//! fails closed.

use crate::conflict_artifacts::{conflict_identity_from_edit, IdentityBinding};
use crate::ctx::SyncCtx;
use crate::durable::DurableJson;
use crate::integrator::{designate_conflict_owner, DesignationRefusalKind};
use crate::lock::SyncLock;
use crate::snapshot::{ResolutionPublication, SnapshotEngine, StalePublication};
use crate::state::ResolutionMethod;
use crate::work::WorkStore;
use anyhow::{bail, ensure, Context, Result};
use feanorfs_common::integrator_contract::VerificationCheck;
use feanorfs_common::resolution_contract::{
    validate_designation_evidence, validate_human_resolution_answer, HumanResolutionAnswer,
    HumanResolutionOption, OwnerDesignationEvidence, OwnerDesignationMethod,
};
use feanorfs_common::{
    compute_conflict_identity_fingerprint, validate_conflict_identity, validate_resolution_job,
    validate_resolution_result, CandidateDescriptor, PreventionReason, ResolutionJob,
    ResolutionOutcome, ResolutionResult, ResolutionStaleKind, VerificationStatus,
    VerificationSummary, WorkTaskState, EXECUTABLE_MODE, RESOLUTION_SCHEMA_VERSION,
    RESOLUTION_VERIFICATION_POLICY_ID,
};
use serde::{Deserialize, Serialize};
use std::io::ErrorKind;
use std::path::{Path, PathBuf};

const RESOLUTION_STORE_SCHEMA_VERSION: u32 = 1;
const RESOLUTION_STORE_FILE: &str = "resolution-state.json";
const RESOLUTION_JOB_FILE: &str = "job.json";
const RESOLUTION_MAX_JOBS: usize = 64;
const RESOLUTION_MAX_APPLY_REVALIDATIONS: usize = 3;
/// Bounded durable journal written before the guarded CAS so a crash can be
/// recovered (the journal names the planned new head).
const PUBLICATION_PENDING_JOURNAL_FILE: &str = "publication-pending.json";
/// Byte bound of the serialized `publication-pending` journal (the embedded
/// result is already bounded by `validate_resolution_result`).
const RESOLUTION_MAX_JOURNAL_BYTES: usize = 32 * 1024;
mod apply;
mod store;
#[cfg(test)]
mod tests;
mod verify;

#[allow(unused_imports)]
pub(crate) use apply::prepare_resolution_job_guarded;
pub use apply::*;
pub use store::*;
