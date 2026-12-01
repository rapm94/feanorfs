//! Continuous reconciliation controller for one active agent worktree.
//!
//! One controller owns one `(workspace, agent)` pair for a process lifetime.
//! It watches the agent worktree with the same bounded/debounced discipline
//! as the normal workspace watcher, waits on the opaque workspace head, and
//! drives the existing land/refresh machinery automatically:
//!
//! ```text
//! fs burst (500 ms quiet) -> bounded dirty generation -> automatic land
//! head change (tree root differs) -> shared sync -> automatic refresh
//! signal-only head (same tree root)  -> wakeup only, zero file work
//! ```
//!
//! The controller never merges content, never chooses conflict winners, and
//! never activates a dormant agent: only `agent run` (interactive) or an
//! enabled configured runner (worker-owned) start it.
//!
//! Layout:
//! - `controller`: the shared controller core, loop, and runner-owned handle.
//! - `interactive`: `agent run` lifecycle, child process ownership, and
//!   ephemeral cleanup.
//! - `tests`: controller and interactive unit coverage.

mod controller;
mod interactive;
#[cfg(test)]
mod tests;

pub use controller::{spawn_runner_controller, LiveFinalOutcome, RunnerControllerHandle};
pub use feanorfs_agent_core::live_reconciliation_health;
pub use interactive::run_agent_interactive_with_options;
