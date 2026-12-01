//! Linked peer workspaces, the fleet flow graph, and fleet manifests.
//!
//! Peers are read without a checkout: every verb resolves the peer's snapshot
//! root and then uses the checkout-free `ObjectStore` reads (`resolve_path`,
//! `list_dir`, `find_paths`, `grep_tree`, `read_entry_bytes`, `diff_tree_roots`).
//! Peer secrets (E2EE key, hub token, relay route) live only in the credential
//! store through `fleet::set_peer_secret`; `peers.json` holds an opaque
//! reference and never the secret itself.

mod args;
mod fleet;
mod flow;
mod inspect;
mod manage;
#[cfg(test)]
mod tests;

use anyhow::Result;
use std::path::{Path, PathBuf};
use std::time::{SystemTime, UNIX_EPOCH};

#[allow(unused_imports)]
pub use args::DirectionArg;
pub use args::{FleetAction, PeerAction};
pub use fleet::run_fleet;
pub use flow::run_flow;

pub(super) use super::util::{output_json, terminal_line};
#[allow(unused_imports)]
pub(crate) use fleet::{FleetServiceView, FleetStatusView};
pub(crate) use flow::flow_view_data;
pub(crate) use inspect::{cat_view, diff_view, dir_view, find_view, grep_view};
#[allow(unused_imports)]
pub(crate) use inspect::{
    watch_view, PeerCatView, PeerChangeView, PeerDiffView, PeerDirEntry, PeerDirView, PeerFindView,
    PeerGrepView, PeerWatchView,
};
pub(crate) use manage::status_view;
#[allow(unused_imports)]
pub(crate) use manage::{PeerStatusEntry, PeerStatusView};

fn fleet_state() -> Result<PathBuf> {
    feanorfs_agent_core::workspace_layout::global_state_root()
}

fn now_ms() -> i64 {
    SystemTime::now()
        .duration_since(UNIX_EPOCH)
        .ok()
        .and_then(|elapsed| i64::try_from(elapsed.as_millis()).ok())
        .unwrap_or(0)
}

/// Dispatches one `feanorfs peer` action.
pub async fn run(current_dir: &Path, action: PeerAction, json: bool) -> Result<()> {
    match action {
        PeerAction::Add {
            alias,
            target,
            direction,
            watch,
            expose,
        } => manage::run_add(&alias, &target, direction, watch, expose, json).await,
        PeerAction::Remove { alias } => manage::run_remove(&alias, json),
        PeerAction::Status => manage::run_status(json).await,
        PeerAction::Ls { alias, prefix, at } => {
            inspect::run_ls(current_dir, &alias, prefix.as_deref(), at.as_deref(), json).await
        }
        PeerAction::Find {
            alias,
            glob,
            at,
            limit,
        } => inspect::run_find(current_dir, &alias, &glob, at.as_deref(), limit, json).await,
        PeerAction::Grep {
            alias,
            pattern,
            path,
            at,
            limit,
        } => {
            inspect::run_grep(
                current_dir,
                &alias,
                &pattern,
                path.as_deref(),
                at.as_deref(),
                limit,
                json,
            )
            .await
        }
        PeerAction::Cat {
            alias,
            path,
            at,
            allow_secrets,
        } => {
            inspect::run_cat(
                current_dir,
                &alias,
                &path,
                at.as_deref(),
                allow_secrets,
                json,
            )
            .await
        }
        PeerAction::Diff {
            alias,
            path,
            since,
            wip,
        } => {
            inspect::run_diff(
                current_dir,
                &alias,
                path.as_deref(),
                since.as_deref(),
                wip,
                json,
            )
            .await
        }
        PeerAction::Watch {
            alias,
            timeout_secs,
        } => inspect::run_watch(current_dir, &alias, timeout_secs, json).await,
    }
}
