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
//! - `jail`: opt-in OS write-boundary confinement for the interactive child.
//! - `tests`: controller, interactive, and jail unit coverage.

mod controller;
mod interactive;
mod jail;
#[cfg(test)]
mod tests;

pub use controller::{spawn_runner_controller, LiveFinalOutcome, RunnerControllerHandle};
pub use feanorfs_agent_core::live_reconciliation_health;
pub use interactive::run_agent_interactive_with_run_options;
pub use jail::{AgentJailMode, InteractiveRunOptions};

/// Pass only the host settings needed for ordinary build tools. A checker
/// still runs as the invoking OS user, with that user's filesystem access.
pub(super) fn checker_environment(command: &mut tokio::process::Command) {
    command.env_clear();
    for key in [
        "PATH",
        "HOME",
        "USER",
        "LANG",
        "LC_ALL",
        "TMPDIR",
        "TMP",
        "TEMP",
        "SystemRoot",
        "COMSPEC",
        "PATHEXT",
        "USERPROFILE",
        "APPDATA",
        "LOCALAPPDATA",
        "RUSTUP_HOME",
        "CARGO_HOME",
        "DEVELOPER_DIR",
        "SDKROOT",
    ] {
        if let Some(value) = std::env::var_os(key) {
            command.env(key, value);
        }
    }
}
