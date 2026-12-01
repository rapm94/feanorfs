//! Retirement: tombstone -> grace -> quarantine -> verified deletion

use anyhow::{bail, Context as _, Result};
use serde::Serialize;
use std::fs;
use std::path::{Path, PathBuf};
use std::time::{Duration, SystemTime};

use crate::workspace_layout::{
    canonical_workspace, private_dir, read_workspace_identity, unique_child, workspace_state_id,
    write_private, MAX_WORKSPACE_STATE_SLOTS,
};

use super::index::{identity_index_fresh, index_lookup_location, remove_index_slot};
use super::leases::{
    ensure_shared_state_lease, lease_matching_retirement_state, lease_state_path,
    ExclusiveStateLease,
};
use super::records::{
    folder_matches_recorded_identity, read_location, read_slot_tombstone, state_directory_exists,
    state_location_matches, write_slot_tombstone,
};
use super::{quarantine_retention, unix_nanos_now, RETIREMENT_SWEEP_INTERVAL};

/// Reconstruct the canonical path a folder had while it existed, for a folder
/// that is now gone. Walking to the nearest existing ancestor and appending
/// the missing components reproduces what `fs::canonicalize` returned while
/// the folder was live (including macOS `/var` → `/private/var` resolution),
/// so the path-hash slot name and the recorded `location` still match.
fn canonical_path_for_missing_workspace(workspace: &Path) -> Result<PathBuf> {
    let absolute = if workspace.is_absolute() {
        workspace.to_path_buf()
    } else {
        std::env::current_dir()?.join(workspace)
    };
    let mut ancestor = absolute.as_path();
    let mut missing = Vec::new();
    while fs::symlink_metadata(ancestor).is_err() {
        let name = ancestor
            .file_name()
            .context("workspace path has no reconstructable parent")?;
        missing.push(name.to_os_string());
        ancestor = ancestor
            .parent()
            .context("workspace path has no reconstructable parent")?;
    }
    let mut canonical = fs::canonicalize(ancestor).context("canonicalize existing ancestor")?;
    for name in missing.into_iter().rev() {
        canonical.push(name);
    }
    Ok(canonical)
}

/// Resolve retirement by the authoritative recorded location. The path-hash
/// slot remains the common case, while a fresh location index finds state that
/// intentionally stayed in its original slot after a workspace move. A stale
/// or missing index falls back to a bounded scan and rejects ambiguity.
fn resolve_retirement_state(
    root: &Path,
    canonical: &Path,
    canonical_path: &str,
) -> Result<(String, PathBuf)> {
    let workspaces = root.join("workspaces");
    let preferred_slot = workspace_state_id(canonical)?;
    let preferred = workspaces.join(&preferred_slot);
    let preferred_exists = state_directory_exists(&preferred)?;
    if preferred_exists && state_location_matches(&preferred, canonical_path)? {
        return lease_matching_retirement_state(root, &preferred, canonical_path);
    }

    if identity_index_fresh(root, &workspaces)? {
        if let Some(candidate) = index_lookup_location(root, canonical_path)? {
            if state_location_matches(&candidate, canonical_path)? {
                return lease_matching_retirement_state(root, &candidate, canonical_path);
            }
        }
    }

    let entries = match fs::read_dir(&workspaces) {
        Ok(entries) => entries,
        Err(error) if error.kind() == std::io::ErrorKind::NotFound => {
            bail!("no workspace state is registered for {canonical_path}")
        }
        Err(error) => return Err(error).context("search workspace state for retirement"),
    };
    let mut matched = None;
    let mut scanned = 0usize;
    for entry in entries {
        let entry = entry.context("read workspace-state registry entry")?;
        if !entry
            .file_type()
            .context("inspect workspace-state registry entry")?
            .is_dir()
        {
            continue;
        }
        scanned = scanned.saturating_add(1);
        if scanned > MAX_WORKSPACE_STATE_SLOTS {
            bail!("global workspace registry exceeds bounded slot count");
        }
        let candidate = entry.path();
        if !state_location_matches(&candidate, canonical_path)? {
            continue;
        }
        if matched.replace(candidate).is_some() {
            bail!("workspace location is ambiguous across multiple state directories");
        }
    }
    if let Some(candidate) = matched {
        return lease_matching_retirement_state(root, &candidate, canonical_path);
    }

    if preferred_exists {
        let slot = lease_state_path(root, &preferred)?;
        if !state_directory_exists(&preferred)? {
            bail!("workspace state changed while its lifetime lease was being acquired");
        }
        return Ok((slot, preferred));
    }
    bail!("no workspace state is registered for {canonical_path}")
}

/// Typed result of one tombstone request (CLI `--json` surface).
#[derive(Debug, Clone, Serialize)]
pub struct TombstoneRecord {
    pub slot: String,
    pub tombstoned_unix_ns: u64,
    pub grace_seconds: u64,
    pub quarantined: bool,
}

/// Typed result of one retirement sweep (CLI `--json` surface).
#[derive(Debug, Clone, Default, Serialize)]
pub struct RetirementSweep {
    pub quarantined: Vec<String>,
    pub deleted: Vec<String>,
    pub retained: Vec<String>,
}

/// Tombstone the global workspace state registered for `workspace`.
///
/// Fails closed unless: the slot exists and carries a recorded identity, the
/// folder is gone or no longer matches that identity, the slot's recorded
/// location equals the requested path, and no other live
/// process holds the slot. A zero grace quarantines immediately; otherwise
/// the slot stays inert until a sweep sees the grace elapse.
pub fn retire_workspace_state(workspace: &Path, grace: Duration) -> Result<TombstoneRecord> {
    retire_workspace_state_in(
        &crate::workspace_layout::global_state_root()?,
        workspace,
        grace,
    )
}

pub(crate) fn retire_workspace_state_in(
    root: &Path,
    workspace: &Path,
    grace: Duration,
) -> Result<TombstoneRecord> {
    let canonical = if fs::symlink_metadata(workspace).is_ok() {
        canonical_workspace(workspace)?
    } else {
        canonical_path_for_missing_workspace(workspace)?
    };
    let canonical_str = canonical
        .to_str()
        .context("workspace path is not valid UTF-8 and cannot be retired portably")?;
    let (slot, state) = resolve_retirement_state(root, &canonical, canonical_str)?;
    let Some(identity) = read_workspace_identity(&state)? else {
        bail!(
            "workspace state at {} has no recorded identity; refusing to retire unauthenticated state",
            state.display()
        );
    };
    let Some(location) = read_location(&state)? else {
        bail!(
            "workspace state at {} has no recorded location; refusing to retire unauthenticated state",
            state.display()
        );
    };
    if location != canonical_str {
        bail!(
            "requested path {} does not match the recorded workspace location {}",
            canonical_str,
            location
        );
    }
    if folder_matches_recorded_identity(canonical_str, &identity)? {
        bail!(
            "workspace folder {} is still live; refusing to retire its state",
            canonical_str
        );
    }
    let _exclusive = ExclusiveStateLease::try_acquire(root, &slot)?;
    // Everything is revalidated after winning the exclusive lease, so a
    // concurrent ensure or retirement cannot be raced.
    if !state_directory_exists(&state)? {
        bail!("workspace state disappeared while retiring");
    }
    let Some(still) = read_workspace_identity(&state)? else {
        bail!("workspace state lost its recorded identity while retiring");
    };
    if still != identity {
        bail!("workspace state identity changed while retiring; refusing to retire");
    }
    if read_location(&state)?.as_deref() != Some(canonical_str) {
        bail!("workspace state location changed while retiring; refusing to retire");
    }
    if folder_matches_recorded_identity(canonical_str, &identity)? {
        bail!("workspace folder is still live; refusing to retire its state");
    }
    let requested = unix_nanos_now();
    let tombstone = super::SlotTombstone {
        version: 1,
        requested_unix_ns: requested,
        grace_seconds: grace.as_secs(),
        identity,
        canonical_path: canonical_str.to_string(),
        quarantined_unix_ns: None,
    };
    write_slot_tombstone(&state, &tombstone)?;
    remove_index_slot(root, &tombstone.identity, &slot)?;
    let mut record = TombstoneRecord {
        slot: slot.clone(),
        tombstoned_unix_ns: requested,
        grace_seconds: tombstone.grace_seconds,
        quarantined: false,
    };
    if grace.is_zero() {
        quarantine_slot(root, &slot, &state, &tombstone)?;
        record.quarantined = true;
    }
    Ok(record)
}

/// Move one tombstoned slot into `quarantine/`. The caller must hold the
/// slot's exclusive lease and must have verified the grace elapsed and the
/// folder no longer matches. The tombstone records the quarantine time before
/// the rename so the later deletion stage has both bindings.
fn quarantine_slot(
    root: &Path,
    slot: &str,
    state: &Path,
    tombstone: &super::SlotTombstone,
) -> Result<()> {
    let quarantine = root.join("quarantine");
    private_dir(&quarantine)?;
    let mut quarantined = super::SlotTombstone {
        quarantined_unix_ns: Some(unix_nanos_now()),
        ..(*tombstone).clone()
    };
    write_slot_tombstone(state, &quarantined)?;
    quarantined.quarantined_unix_ns = None;
    let destination = unique_child(&quarantine, &format!("workspace-{slot}"));
    fs::rename(state, &destination).with_context(|| {
        format!(
            "quarantine retired workspace state at {}",
            destination.display()
        )
    })?;
    tracing::info!(
        "Quarantined retired workspace state {} at {}",
        slot,
        destination.display()
    );
    Ok(())
}

/// Process expired tombstones: quarantine slots whose grace elapsed, then
/// delete quarantined state whose retention elapsed and whose recorded folder
/// is still verified gone. Every step is exclusive-leased and identity
/// revalidated; anything unproven or live is retained.
pub fn sweep_retired_state() -> Result<RetirementSweep> {
    sweep_retired_state_in(&crate::workspace_layout::global_state_root()?)
}

pub(crate) fn sweep_retired_state_in(root: &Path) -> Result<RetirementSweep> {
    let mut sweep = RetirementSweep::default();
    let now = unix_nanos_now();
    sweep_tombstoned_slots(root, now, &mut sweep)?;
    sweep_quarantine(root, now, &mut sweep)?;
    Ok(sweep)
}

pub(super) fn sweep_tombstoned_slots(
    root: &Path,
    now: u64,
    sweep: &mut RetirementSweep,
) -> Result<()> {
    let workspaces = root.join("workspaces");
    let entries = match fs::read_dir(&workspaces) {
        Ok(entries) => entries,
        Err(error) if error.kind() == std::io::ErrorKind::NotFound => return Ok(()),
        Err(error) => return Err(error).context("scan global workspace registry for retirement"),
    };
    let mut scanned = 0usize;
    for entry in entries {
        let entry = entry.context("read global workspace registry entry")?;
        if !entry
            .file_type()
            .context("inspect global workspace registry entry")?
            .is_dir()
        {
            continue;
        }
        scanned = scanned.saturating_add(1);
        if scanned > MAX_WORKSPACE_STATE_SLOTS {
            bail!("global workspace registry exceeds bounded slot count");
        }
        let state = entry.path();
        let Some(tombstone) = read_slot_tombstone(&state)? else {
            continue;
        };
        let grace_elapsed = now
            >= tombstone
                .requested_unix_ns
                .saturating_add(tombstone.grace_seconds.saturating_mul(1_000_000_000));
        if !grace_elapsed {
            continue;
        }
        let Some(slot) = state.file_name().and_then(|name| name.to_str()) else {
            sweep.retained.push(state.display().to_string());
            continue;
        };
        ensure_shared_state_lease(root, slot)?;
        let Ok(_exclusive) = ExclusiveStateLease::try_acquire(root, slot) else {
            sweep.retained.push(slot.to_string());
            continue;
        };
        // Revalidate under the exclusive lease; never move live or changed state.
        match retirement_binding_unchanged(&state, &tombstone) {
            Ok(true) => {}
            Ok(false) => {
                sweep.retained.push(slot.to_string());
                continue;
            }
            Err(error) => {
                tracing::warn!(
                    "Could not revalidate retired workspace state at {}: {error:#}; retained",
                    state.display()
                );
                sweep.retained.push(slot.to_string());
                continue;
            }
        }
        quarantine_slot(root, slot, &state, &tombstone)?;
        sweep.quarantined.push(slot.to_string());
    }
    Ok(())
}

/// Called only under the slot's exclusive lease. Compare the entire request
/// (including phase/timing), then bind it to the actual slot's identity and
/// location, not just to a previously scanned tombstone. Unproven state stays.
pub(super) fn retirement_binding_unchanged(
    state: &Path,
    expected: &super::SlotTombstone,
) -> Result<bool> {
    if expected.version != 1 || !state_directory_exists(state)? {
        return Ok(false);
    }
    if read_slot_tombstone(state)?.as_ref() != Some(expected)
        || read_workspace_identity(state)?.as_deref() != Some(expected.identity.as_str())
        || read_location(state)?.as_deref() != Some(expected.canonical_path.as_str())
    {
        return Ok(false);
    }
    Ok(!folder_matches_recorded_identity(
        &expected.canonical_path,
        &expected.identity,
    )?)
}

/// Extract the 64-hex slot name from a `workspace-<slot>-<stamp>` quarantine
/// directory name. Anything else returns `None` and is never deleted.
pub(super) fn quarantined_slot_name(directory: &Path) -> Option<String> {
    let name = directory.file_name()?.to_str()?;
    let rest = name.strip_prefix("workspace-")?;
    let slot = rest.get(..64)?;
    if !slot.chars().all(|character| character.is_ascii_hexdigit()) {
        return None;
    }
    rest.as_bytes().get(64).filter(|byte| **byte == b'-')?;
    Some(slot.to_string())
}

pub(super) fn sweep_quarantine(root: &Path, now: u64, sweep: &mut RetirementSweep) -> Result<()> {
    let quarantine = root.join("quarantine");
    let entries = match fs::read_dir(&quarantine) {
        Ok(entries) => entries,
        Err(error) if error.kind() == std::io::ErrorKind::NotFound => return Ok(()),
        Err(error) => return Err(error).context("scan workspace-state quarantine"),
    };
    let retention = quarantine_retention();
    let mut scanned = 0usize;
    for entry in entries {
        let entry = entry.context("read workspace-state quarantine entry")?;
        if !entry
            .file_type()
            .context("inspect workspace-state quarantine entry")?
            .is_dir()
        {
            continue;
        }
        scanned = scanned.saturating_add(1);
        if scanned > MAX_WORKSPACE_STATE_SLOTS {
            bail!("workspace-state quarantine exceeds bounded slot count");
        }
        let directory = entry.path();
        // Only explicit tombstones ever authorize deletion. Preservation
        // quarantine from legacy-migration conflicts has no tombstone and is
        // never touched here.
        let Some(tombstone) = read_slot_tombstone(&directory)? else {
            continue;
        };
        let Some(quarantined_ns) = tombstone.quarantined_unix_ns else {
            continue;
        };
        if now < quarantined_ns.saturating_add(retention.as_secs().saturating_mul(1_000_000_000)) {
            continue;
        }
        let Some(slot) = quarantined_slot_name(&directory) else {
            sweep.retained.push(directory.display().to_string());
            continue;
        };
        ensure_shared_state_lease(root, &slot)?;
        let Ok(_exclusive) = ExclusiveStateLease::try_acquire(root, &slot) else {
            sweep.retained.push(slot);
            continue;
        };
        match retirement_binding_unchanged(&directory, &tombstone) {
            Ok(true) => {
                fs::remove_dir_all(&directory).with_context(|| {
                    format!(
                        "delete quarantined workspace state at {}",
                        directory.display()
                    )
                })?;
                tracing::info!(
                    "Deleted quarantined workspace state for {}",
                    tombstone.canonical_path
                );
                sweep.deleted.push(slot);
            }
            Ok(false) => {
                tracing::warn!(
                    "Quarantined workspace state for {} is live or changed; retained",
                    tombstone.canonical_path
                );
                sweep.retained.push(slot);
            }
            Err(error) => {
                tracing::warn!(
                    "Could not revalidate quarantined workspace state at {}: {error:#}; retained",
                    directory.display()
                );
                sweep.retained.push(slot);
            }
        }
    }
    Ok(())
}

/// Best-effort global sweep gated by an hourly stamp. Routine `ensure` calls
/// run this without ever failing: a contended or unsupported lease merely
/// defers the sweep to the next window.
pub(crate) fn maybe_sweep_retired_state(root: &Path) {
    let stamp = root.join("retirement.stamp");
    if fs::metadata(&stamp)
        .ok()
        .and_then(|metadata| metadata.modified().ok())
        .and_then(|modified| SystemTime::now().duration_since(modified).ok())
        .is_some_and(|age| age < RETIREMENT_SWEEP_INTERVAL)
    {
        return;
    }
    match sweep_retired_state_in(root) {
        Ok(sweep) => {
            if !sweep.quarantined.is_empty() || !sweep.deleted.is_empty() {
                tracing::info!(
                    "Workspace-state retirement sweep: {} quarantined, {} deleted, {} retained",
                    sweep.quarantined.len(),
                    sweep.deleted.len(),
                    sweep.retained.len()
                );
            }
            if let Err(error) = write_private(&stamp, b"retirement sweep v1\n") {
                tracing::debug!("could not record retirement sweep stamp: {error:#}");
            }
        }
        Err(error) => tracing::warn!("workspace-state retirement sweep deferred: {error:#}"),
    }
}
