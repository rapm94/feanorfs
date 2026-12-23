//! Global, project-litter-free workspace state layout.

mod identity;
mod migration;
mod paths;
#[cfg(test)]
mod tests;

#[cfg(any(unix, test))]
#[allow(unused_imports)]
pub(crate) use identity::unix_weak_identity;
pub use identity::workspace_state_id;
#[allow(unused_imports)]
pub(crate) use identity::{
    canonical_workspace, current_workspace_identity, read_workspace_identity,
    workspace_identity_matches, WorkspaceIdentity,
};
pub use migration::ensure_workspace_state;
#[allow(unused_imports)]
pub(crate) use migration::{ensure_workspace_state_in, unique_child};
#[allow(unused_imports)]
pub(crate) use paths::{
    bounded_slots, find_workspace_state_in, legacy_workspace_state_path, private_dir,
    retention_age, state_directory_exists, workspace_state_path_in, write_private,
    MAX_WORKSPACE_STATE_SLOTS,
};
pub use paths::{
    find_workspace_state, global_state_root, maintain_workspace_state,
    workspace_has_preferred_state, workspace_is_configured, workspace_state_path,
};
