//! Encrypted immutable tree and snapshot objects over the FeanorFS CAS.
//!
//! The store seals, caches, verifies, and uploads canonical trees and
//! snapshots. Submodules add `O(depth)` checkout-free reads (`virtual_fs`),
//! bounded diffs and searches (`diff_grep`), and manifest/reachability
//! bookkeeping (`store`). Nothing here understands file content: conflicts are
//! surfaced, never merged.

use crate::ctx::SyncCtx;
use feanorfs_common::{ConcurrentEdit, FileState};
use std::collections::HashMap;

mod diff_grep;
mod store;
#[cfg(test)]
mod tests;
mod virtual_fs;

pub use diff_grep::{VirtualGrepBudget, VirtualGrepMatch};
pub(crate) use store::{cached_object, is_pruned};
pub use virtual_fs::is_peer_secret_path;

/// Encrypted immutable tree/snapshot store backed by FeanorFS CAS.
pub struct ObjectStore<'ctx, 'a> {
    ctx: &'ctx SyncCtx<'a>,
}

#[derive(Clone, Default)]
pub(crate) struct LoadedTree {
    pub files: HashMap<String, FileState>,
    pub conflicts: Vec<ConcurrentEdit>,
}
