//! Conflict gate, detection, registry, and resolution.
//!
//! Detection compares the last agreed tree, the local scan, and the server
//! view. Registry records plus base/local/cloud artifacts live in private
//! workspace state (`registry`), and a resolution publishes one explicit
//! choice (`resolve`). Conflicting file content is never merged automatically.

mod registry;
mod resolve;
#[cfg(test)]
mod tests;

pub use registry::{
    allocate_conflict_copy_name, case_conflict_paths, conflicts_pending,
    detect_placeholder_corruptions, detect_post_upload_collisions, detect_server_rollback,
    detect_workspace_conflicts, discard_excluded_conflict, filter_blocked_paths,
    load_last_synced_snapshot, load_server_view, load_server_view_with_head,
    negotiate_sync_with_conflict_gate, pending_conflict_paths, register_and_write_conflicts,
    register_placeholder_corruption, seed_last_synced_from_server,
};
pub use resolve::{resolve_all_cloud_conflicts, resolve_all_local_conflicts, resolve_conflict};

/// Explicit choice applied to one pending conflict.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum ResolveKeep {
    Local,
    Cloud,
    Both,
    File,
}
