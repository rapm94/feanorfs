pub mod agent;
pub mod agent_live;
pub mod agent_runner;
pub mod conflicts;
pub mod coordination;
pub mod disk;
pub mod events;
pub mod help;
pub mod history;
pub mod hub_service;
pub mod hydrate;
pub mod integrate;
pub mod integrator;
pub mod mcp;
mod native_worker;
pub mod overview;
pub mod pair;
pub mod peer;
mod process_tree;
pub mod recovery;
pub mod resolution;
pub mod runner;
pub mod serve;
pub mod service;
pub mod start;
pub mod supervisor;
pub mod sync;
pub mod tray;
pub mod update;
pub mod util;
pub mod work;
pub mod workspace;

pub use util::{setup_logging, LoggingMode};

#[cfg(test)]
/// Owns the shared runner fixture slot for the lifetime of a test workspace.
///
/// Runner fixtures also exercise process-wide lifecycle and supervisor test
/// state, so temp directories alone do not isolate their teardown. Keep their
/// lifecycle operations serialized while preserving production lock behavior.
pub(crate) struct RunnerTestWorkspace {
    _serial_guard: std::sync::MutexGuard<'static, ()>,
    directory: tempfile::TempDir,
}

#[cfg(test)]
impl RunnerTestWorkspace {
    pub(crate) fn new() -> Self {
        static RUNNER_TEST_LOCK: std::sync::Mutex<()> = std::sync::Mutex::new(());
        let serial_guard = RUNNER_TEST_LOCK
            .lock()
            .unwrap_or_else(std::sync::PoisonError::into_inner);
        Self {
            _serial_guard: serial_guard,
            directory: tempfile::tempdir().expect("create isolated runner test workspace"),
        }
    }

    pub(crate) fn path(&self) -> &std::path::Path {
        self.directory.path()
    }
}

pub use agent::AgentAction;
pub use conflicts::ConflictsAction;
pub use hydrate::HydrateAction;
pub use peer::{FleetAction, PeerAction};
pub use sync::SyncAction;
pub use workspace::WorkspaceAction;
