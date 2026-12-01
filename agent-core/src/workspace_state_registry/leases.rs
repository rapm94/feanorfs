//! Full-lifetime per-slot state leases
//!
//! Shared holds never conflict; mutations take the exclusive dance.

use anyhow::{bail, Context as _, Result};
use fs2::FileExt;
use std::collections::BTreeMap;
use std::fs::{self, File, OpenOptions};
use std::path::{Path, PathBuf};
use std::sync::Mutex;
use std::time::Duration;

use crate::workspace_layout::{private_dir, workspace_state_id};

use super::records::state_location_matches;
use super::{valid_workspace_state_slot, STATE_LEASE_SUFFIX};

/// Shared lease files, held for the lifetime of this process. Keyed by the
/// global root and slot name so tests and `FEANORFS_HOME` overrides keep
/// independent leases. The open file descriptors are intentionally never
/// closed: the kernel releases the advisory lock when the process exits, and
/// no pid-based reclamation is ever needed.
static SHARED_STATE_LEASES: std::sync::LazyLock<Mutex<BTreeMap<(PathBuf, String), File>>> =
    std::sync::LazyLock::new(|| Mutex::new(BTreeMap::new()));

pub(super) fn shared_leases() -> &'static Mutex<BTreeMap<(PathBuf, String), File>> {
    &SHARED_STATE_LEASES
}

fn lease_file(workspaces: &Path, slot: &str) -> PathBuf {
    workspaces.join(format!(".{slot}{STATE_LEASE_SUFFIX}"))
}

pub(super) fn open_lease_file(workspaces: &Path, slot: &str) -> Result<File> {
    private_dir(workspaces)?;
    let path = lease_file(workspaces, slot);
    let mut options = OpenOptions::new();
    options.read(true).write(true).create(true);
    #[cfg(unix)]
    {
        use std::os::unix::fs::OpenOptionsExt as _;
        options.mode(0o600).custom_flags(libc::O_CLOEXEC);
    }
    let file = options
        .open(&path)
        .with_context(|| format!("open workspace-state lease for slot {slot}"))?;
    #[cfg(unix)]
    {
        use std::os::unix::fs::PermissionsExt as _;
        file.set_permissions(fs::Permissions::from_mode(0o600))?;
    }
    Ok(file)
}

/// Hold a shared workspace-state lease for `slot` for the rest of this
/// process's lifetime. Idempotent per (root, slot). Shared leases never
/// conflict with each other; an exclusive holder (a migration, quarantine, or
/// retirement) makes this block until it releases.
pub(crate) fn ensure_shared_state_lease(root: &Path, slot: &str) -> Result<()> {
    let mut leases = shared_leases()
        .lock()
        .unwrap_or_else(|poisoned| poisoned.into_inner());
    let key = (root.to_path_buf(), slot.to_string());
    let entry = leases.entry(key);
    if let std::collections::btree_map::Entry::Vacant(vacant) = entry {
        let file = open_lease_file(&root.join("workspaces"), slot)?;
        FileExt::lock_shared(&file)
            .with_context(|| format!("hold shared workspace-state lease for slot {slot}"))?;
        vacant.insert(file);
    }
    Ok(())
}

/// Drops this process's shared lifetime leases on every slot except the
/// path-hash slots of `keep`. A long-lived manager (the supervisor) calls this
/// after each roster pass so a workspace it stopped managing becomes
/// retirable without a restart. Nothing is moved or deleted; a kept workspace
/// whose state lives in a relocated slot simply re-takes its hold on the next
/// resolution.
pub fn release_state_leases_except(keep: &[&Path]) -> Result<()> {
    release_state_leases_except_in(&crate::workspace_layout::global_state_root()?, keep);
    Ok(())
}

pub(crate) fn release_state_leases_except_in(root: &Path, keep: &[&Path]) {
    let keep = keep
        .iter()
        .filter_map(|workspace| workspace_state_id(workspace).ok())
        .collect::<std::collections::BTreeSet<_>>();
    shared_leases()
        .lock()
        .unwrap_or_else(|poisoned| poisoned.into_inner())
        .retain(|(lease_root, slot), _| lease_root != root || keep.contains(slot));
}

/// A child forked by any thread of this process holds copies of every
/// descriptor until it execs, so a shared hold this process just released can
/// linger for that instant. Exclusive acquisition retries contention for at
/// most this window; a live holder in another process outlasts it.
const EXCLUSIVE_LEASE_ATTEMPTS: u32 = 25;
const EXCLUSIVE_LEASE_RETRY: Duration = Duration::from_millis(20);

/// A successful exclusive workspace-state lease. The caller may move or delete
/// the slot's bytes while this guard lives. Acquiring drops this process's own
/// shared hold first (advisory locks cannot be upgraded), so any other live
/// holder in another process makes acquisition fail closed; this process's
/// shared hold is restored after both successful and failed attempts.
#[derive(Debug)]
pub(crate) struct ExclusiveStateLease {
    file: Option<File>,
    root: PathBuf,
    slot: String,
    restore_shared: bool,
}

impl ExclusiveStateLease {
    pub(crate) fn try_acquire(root: &Path, slot: &str) -> Result<Self> {
        let key = (root.to_path_buf(), slot.to_string());
        let restore_shared = shared_leases()
            .lock()
            .unwrap_or_else(|poisoned| poisoned.into_inner())
            .remove(&key)
            .is_some();
        let file = match open_lease_file(&root.join("workspaces"), slot) {
            Ok(file) => file,
            Err(error) => {
                if restore_shared {
                    ensure_shared_state_lease(root, slot).context(
                        "restore shared workspace-state lease after failed exclusive open",
                    )?;
                }
                return Err(error);
            }
        };
        let contended = fs2::lock_contended_error().raw_os_error();
        let mut attempt = 1;
        let locked = loop {
            match FileExt::try_lock_exclusive(&file) {
                Err(error)
                    if error.raw_os_error() == contended && attempt < EXCLUSIVE_LEASE_ATTEMPTS =>
                {
                    attempt += 1;
                    std::thread::sleep(EXCLUSIVE_LEASE_RETRY);
                }
                result => break result,
            }
        };
        match locked {
            Ok(()) => Ok(Self {
                file: Some(file),
                root: root.to_path_buf(),
                slot: slot.to_string(),
                restore_shared,
            }),
            Err(error) => {
                drop(file);
                if restore_shared {
                    ensure_shared_state_lease(root, slot).with_context(|| {
                        format!(
                            "restore shared workspace-state lease for slot {slot} after contention"
                        )
                    })?;
                }
                Err(error).with_context(|| {
                    format!("workspace-state slot {slot} is held by other live processes")
                })
            }
        }
    }
}

impl Drop for ExclusiveStateLease {
    fn drop(&mut self) {
        let Some(file) = self.file.take() else {
            return;
        };
        drop(file);
        if self.restore_shared {
            if let Err(restore) = ensure_shared_state_lease(&self.root, &self.slot) {
                tracing::warn!(
                    "could not restore shared workspace-state lease for slot {}: {restore:#}",
                    self.slot
                );
            }
        }
    }
}

pub(super) fn lease_state_path(root: &Path, state: &Path) -> Result<String> {
    let slot = state
        .file_name()
        .and_then(|name| name.to_str())
        .context("workspace-state slot is not valid UTF-8")?;
    if !valid_workspace_state_slot(slot) {
        bail!("workspace-state slot name is invalid");
    }
    ensure_shared_state_lease(root, slot)?;
    Ok(slot.to_string())
}

pub(super) fn lease_matching_retirement_state(
    root: &Path,
    state: &Path,
    canonical_path: &str,
) -> Result<(String, PathBuf)> {
    let slot = lease_state_path(root, state)?;
    if !state_location_matches(state, canonical_path)? {
        bail!("workspace state changed while its lifetime lease was being acquired");
    }
    Ok((slot, state.to_path_buf()))
}
