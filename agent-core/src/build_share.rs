//! Block sharing between identical files in build folders.
//!
//! Every Git worktree and agent checkout carries its own `node_modules/`,
//! `target/`, or `.venv/`, mostly byte-identical to the copy next door. A pass
//! makes such files share one set of disk blocks. Each path keeps its own
//! file: contents, permissions, and modification times stay the same, later
//! writes stay private to the file they touch, and nothing is deleted.
//!
//! The workspace's own build folders are only ever read, so tools watching the
//! main checkout see no events. Files in worktrees are compared byte for byte
//! before they share blocks, and recently changed ones wait for a later pass.

use crate::durable::{atomic_overwrite, create_lock_try_exclusive};
use crate::local::{has_valid_cachedir_tag, is_linked_git_worktree, DEFAULT_IGNORES};
use crate::workspace_read::{WalkCursor, WorkspaceReadRoot};
use anyhow::{Context as _, Result};
use serde::{Deserialize, Serialize};
use std::collections::BTreeMap;
use std::path::{Path, PathBuf};
use std::time::{Duration, SystemTime};

#[cfg(unix)]
mod directory;
#[cfg(target_os = "macos")]
#[path = "build_share/macos.rs"]
mod platform;
#[cfg(all(unix, not(target_os = "macos")))]
#[path = "build_share/linux.rs"]
mod platform;
#[cfg(unix)]
mod walk;

/// Files changed more recently than this may still belong to a running install
/// or build.
const QUIET_PERIOD: Duration = Duration::from_secs(10 * 60);
const MAX_SEARCH_DEPTH: usize = 32;
const MAX_BUILD_FOLDERS: usize = 4_096;
const STATE_FILE: &str = "build-share.json";
const LOCK_FILE: &str = "build-share.lock";

/// Outcome of one block-sharing pass.
#[derive(Debug, Clone, Default, PartialEq, Eq, Serialize, Deserialize)]
pub struct BuildShareResult {
    /// False when the platform or filesystem cannot share blocks.
    pub supported: bool,
    /// Build folders compared; unchanged ones are skipped.
    pub folders_checked: u64,
    pub files_shared: u64,
    /// Bytes no longer stored twice. Linux cannot tell which blocks were
    /// already shared, so there it is an upper bound.
    pub bytes_reclaimed: u64,
}

/// What the last pass learned about one folder.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize)]
struct Checked {
    fingerprint: u64,
    /// Whether later folders were compared with it.
    reference: bool,
}

/// Results of finished comparisons, keyed by absolute folder path.
type CheckedFolders = BTreeMap<String, Checked>;

/// One build folder, addressed below the directory that anchors every open.
#[derive(Debug, Clone, PartialEq, Eq)]
struct BuildFolder {
    anchor: PathBuf,
    path: PathBuf,
    /// The workspace's own copy, or the checkout a linked worktree came from.
    read_only: bool,
}

/// Shares blocks between identical files in the build folders of `base`, its
/// nested Git worktrees, and its agent worktrees. Fails with lock contention
/// while another pass runs on this computer.
pub fn share_build_folders(base: &Path) -> Result<BuildShareResult> {
    share_build_folders_after(base, QUIET_PERIOD)
}

fn share_build_folders_after(base: &Path, quiet: Duration) -> Result<BuildShareResult> {
    if !cfg!(unix) {
        return Ok(BuildShareResult::default());
    }
    let state = crate::workspace_layout::ensure_workspace_state(base)?;
    let global_state = crate::workspace_layout::global_state_root()?;
    // Workspaces can nest, so one pass runs at a time on this computer.
    let _lock = create_lock_try_exclusive(&global_state.join(LOCK_FILE))?.ok_or_else(|| {
        crate::lock::lock_contention("build files are already being shared".into())
    })?;
    let groups = group_build_folders(base, &state)?;
    let state_file = state.join(STATE_FILE);
    let checked = std::fs::read(&state_file)
        .ok()
        .and_then(|bytes| serde_json::from_slice(&bytes).ok())
        .unwrap_or_default();
    let cutoff = SystemTime::now()
        .checked_sub(quiet)
        .unwrap_or(SystemTime::UNIX_EPOCH);
    let (result, settled) = share_groups(&groups, &global_state, &checked, cutoff)?;
    if settled != checked {
        atomic_overwrite(&state_file, &serde_json::to_vec(&settled)?)
            .context("record checked build folders")?;
    }
    Ok(result)
}

#[cfg(unix)]
fn share_groups(
    groups: &BTreeMap<PathBuf, Vec<BuildFolder>>,
    global_state: &Path,
    checked: &CheckedFolders,
    cutoff: SystemTime,
) -> Result<(BuildShareResult, CheckedFolders)> {
    let staging = platform::Staging::open(global_state).context("open the staging folder")?;
    let mut result = BuildShareResult {
        supported: true,
        ..BuildShareResult::default()
    };
    let mut settled = CheckedFolders::new();
    // Agent checkouts may live on another filesystem than the workspace.
    let mut refused = false;
    for folders in groups.values().filter(|folders| folders.len() > 1) {
        refused |= !walk::share_group(
            folders,
            &staging,
            checked,
            cutoff,
            &mut result,
            &mut settled,
        );
    }
    result.supported = !refused || result.files_shared > 0;
    Ok((result, settled))
}

#[cfg(not(unix))]
fn share_groups(
    _groups: &BTreeMap<PathBuf, Vec<BuildFolder>>,
    _global_state: &Path,
    checked: &CheckedFolders,
    _cutoff: SystemTime,
) -> Result<(BuildShareResult, CheckedFolders)> {
    Ok((BuildShareResult::default(), checked.clone()))
}

/// Build folders keyed by their path inside their own checkout, so
/// `node_modules` is compared with `node_modules` and never with
/// `apps/web/node_modules`. Reference copies come first.
fn group_build_folders(base: &Path, state: &Path) -> Result<BTreeMap<PathBuf, Vec<BuildFolder>>> {
    let origin = main_checkout(base);
    let mut search = Search::new(base, origin.is_none())?;
    search.visit(Path::new(""), Path::new(""), 0);
    let mut groups = search.groups;
    if let Some(origin) = origin {
        for (relative, folders) in &mut groups {
            if origin.join(relative).is_dir() {
                folders.insert(
                    0,
                    BuildFolder {
                        anchor: origin.clone(),
                        path: relative.clone(),
                        read_only: true,
                    },
                );
            }
        }
    }
    let agents = state.join("agents");
    for entry in std::fs::read_dir(&agents).into_iter().flatten().flatten() {
        let worktree = entry.path().join("worktree");
        if !std::fs::symlink_metadata(&worktree).is_ok_and(|metadata| metadata.is_dir()) {
            continue;
        }
        let mut search = match Search::new(&worktree, false) {
            Ok(search) => search,
            Err(error) => {
                tracing::warn!("skipping {}: {error:#}", worktree.display());
                continue;
            }
        };
        search.visit(Path::new(""), Path::new(""), 0);
        for (relative, folders) in search.groups {
            groups.entry(relative).or_default().extend(folders);
        }
    }
    for folders in groups.values_mut() {
        // Older copies make steadier references than ones still being built.
        folders.sort_by_cached_key(|folder| {
            let modified = std::fs::symlink_metadata(folder.anchor.join(&folder.path))
                .and_then(|metadata| metadata.modified())
                .ok();
            (!folder.read_only, modified, folder.path.clone())
        });
    }
    Ok(groups)
}

/// The checkout a linked worktree belongs to: its `.git` file names
/// `<checkout>/.git/worktrees/<name>`.
fn main_checkout(base: &Path) -> Option<PathBuf> {
    let mut cursor = WalkCursor::new(WorkspaceReadRoot::open(base).ok()?);
    let git_dir = crate::local::linked_git_dir(&mut cursor, Path::new(""))?;
    let git = git_dir.parent()?.parent()?;
    (git.file_name()? == ".git" && git.is_absolute())
        .then(|| git.parent().map(Path::to_path_buf))
        .flatten()
}

struct Search {
    base: PathBuf,
    /// Whether build folders outside nested worktrees are only read.
    own_read_only: bool,
    cursor: WalkCursor,
    found: usize,
    groups: BTreeMap<PathBuf, Vec<BuildFolder>>,
}

impl Search {
    fn new(base: &Path, own_read_only: bool) -> Result<Self> {
        Ok(Self {
            base: base.to_path_buf(),
            own_read_only,
            cursor: WalkCursor::new(WorkspaceReadRoot::open(base)?),
            found: 0,
            groups: BTreeMap::new(),
        })
    }

    /// `checkout` is the innermost worktree holding `directory`; both are
    /// relative to the base. Unreadable directories are skipped.
    fn visit(&mut self, directory: &Path, checkout: &Path, depth: usize) {
        let Ok(entries) = std::fs::read_dir(self.base.join(directory)) else {
            return;
        };
        let mut children = Vec::new();
        let mut tagged = false;
        let mut linked = false;
        for entry in entries.flatten() {
            let Ok(kind) = entry.file_type() else {
                continue;
            };
            let name = entry.file_name();
            if kind.is_dir() {
                children.push(name);
            } else if kind.is_file() {
                tagged |= name == "CACHEDIR.TAG";
                linked |= name == ".git";
            }
        }
        let nested = !directory.as_os_str().is_empty();
        if nested && tagged && has_valid_cachedir_tag(&mut self.cursor, directory) {
            self.add(directory, checkout);
            return;
        }
        let checkout = if nested && linked && is_linked_git_worktree(&mut self.cursor, directory) {
            directory
        } else {
            checkout
        };
        for name in children {
            let child = directory.join(&name);
            if name == ".git" || name == ".jj" {
                continue;
            }
            if is_build_folder_name(&name) {
                self.add(&child, checkout);
            } else if depth < MAX_SEARCH_DEPTH {
                self.visit(&child, checkout, depth + 1);
            }
        }
    }

    fn add(&mut self, folder: &Path, checkout: &Path) {
        let Ok(relative) = folder.strip_prefix(checkout) else {
            return;
        };
        if self.found == MAX_BUILD_FOLDERS {
            tracing::warn!("more than {MAX_BUILD_FOLDERS} build folders; ignoring the rest");
        }
        self.found += 1;
        if self.found > MAX_BUILD_FOLDERS {
            return;
        }
        self.groups
            .entry(relative.to_path_buf())
            .or_default()
            .push(BuildFolder {
                anchor: self.base.clone(),
                path: folder.to_path_buf(),
                read_only: self.own_read_only && checkout.as_os_str().is_empty(),
            });
    }
}

/// Matches the directory names the scanner never syncs.
fn is_build_folder_name(name: &std::ffi::OsStr) -> bool {
    name.to_str().is_some_and(|name| {
        DEFAULT_IGNORES
            .iter()
            .any(|pattern| pattern.strip_suffix('/') == Some(name))
    })
}

#[cfg(all(test, unix))]
mod tests;
