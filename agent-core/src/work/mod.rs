//! Deterministic work-intent reducer (`ffwork1`).
//!
//! Consumes typed `AgentMessage` records from the existing encrypted signal
//! traversal (`messages::signals_since`) — never a second message store —
//! and projects a deterministic, rebuildable, private work state under the
//! protected workspace `orchestrator/` boundary.
//!
//! Authority model:
//! - Author transitions key by `(task_id, agent, sequence)`; a transition
//!   cannot decrease sequence, change immutable identity, skip required
//!   states, or act for another author.
//! - Coordinator decisions key by exact proposal message id plus the
//!   authorized coordinator identity (named by the proposal, supplied by the
//!   operating context, or `human`).
//! - Causal dominance wins. Concurrent same-author updates use the canonical
//!   message id only as a deterministic tie-breaker; the losing branch is
//!   retained as bounded protocol evidence.
//! - Duplicate delivery is idempotent. Clock fields are display/liveness
//!   hints only and never drive decisions.
//! - Cursor-reset rebuild walks a bounded reachable closure and marks the
//!   projection incomplete rather than inferring acceptance it cannot prove.

mod actions;
mod reducer;
#[cfg(test)]
mod tests;

pub use actions::{
    work_amend, work_block, work_complete, work_decide, work_propose, work_settle, work_status,
    work_yield,
};
pub(crate) use reducer::overlap_claim_matches;
pub use reducer::{
    WorkAmendmentRecord, WorkAuthorRestore, WorkDecisionRecord, WorkDecisionRestore,
    WorkEvidenceRecord, WorkPendingRecord, WorkProposalRecord, WorkStateFile, WorkStore,
    WorkTaskRecord,
};
