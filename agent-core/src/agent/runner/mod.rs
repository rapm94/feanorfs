//! Durable, body-free state machine for one unattended agent runner.

mod admission;
mod contract;
mod ownership;
mod session;
mod store;
#[cfg(test)]
mod test_hooks;

pub use contract::{
    RunnerAdmission, RunnerAttention, RunnerConfig, RunnerExecutionMode, RunnerInvocation,
    RunnerLaunch, RunnerOwnership, RunnerPhase, RunnerProcessMetadata, RunnerScopeMode,
    RunnerStatus, RunnerWorkWait, RunnerWorkWaitKind, ScopeChangePublishState,
    ScopeChangeRequestKey, WorkerCatalog,
};
#[cfg(test)]
use ownership::RunnerLifetimeLock;
pub(crate) use ownership::{
    configured_runner_is, ensure_no_interactive_owner, runner_lifetime_held, RunnerLifecycleLock,
    RunnerOperationGuard,
};
pub use session::RunnerExecutionSession;
pub use store::{remove_configured, runner_process_metadata, runner_status, RunnerStore};

#[cfg(test)]
mod tests;
