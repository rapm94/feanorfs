//! Crash-safe identity index
//!
//! `workspaces/.identity-index.json` maps identities and canonical locations
//! to state slots.

use anyhow::{bail, Context as _, Result};
use serde::{Deserialize, Serialize};
use std::collections::BTreeMap;
use std::fs::{self, OpenOptions};
use std::path::{Path, PathBuf};
use std::time::UNIX_EPOCH;

use crate::workspace_layout::{write_private, WorkspaceIdentity, MAX_WORKSPACE_STATE_SLOTS};

use super::{read_bounded, valid_workspace_state_slot, IDENTITY_INDEX_FILE, MAX_INDEX_BYTES};

#[derive(Serialize, Deserialize, Default)]
pub(super) struct IdentityIndexV1 {
    pub(super) version: u32,
    #[serde(default)]
    pub(super) entries: BTreeMap<String, String>,
    #[serde(default)]
    pub(super) locations: BTreeMap<String, String>,
}

pub(super) fn index_path(root: &Path) -> PathBuf {
    root.join("workspaces").join(IDENTITY_INDEX_FILE)
}

pub(super) fn load_identity_index(root: &Path) -> Result<IdentityIndexV1> {
    let path = index_path(root);
    let Some(bytes) = read_bounded(&path, MAX_INDEX_BYTES, "workspace identity index")? else {
        return Ok(IdentityIndexV1::default());
    };
    let index = serde_json::from_slice::<IdentityIndexV1>(&bytes)
        .context("parse workspace identity index")?;
    if index.version != 1 {
        return Ok(IdentityIndexV1::default());
    }
    if index.entries.len() > MAX_WORKSPACE_STATE_SLOTS
        || index.locations.len() > MAX_WORKSPACE_STATE_SLOTS
    {
        return Ok(IdentityIndexV1::default());
    }
    Ok(index)
}

fn save_identity_index(root: &Path, index: &IdentityIndexV1) -> Result<()> {
    let bytes = serde_json::to_vec(index).context("encode workspace identity index")?;
    if bytes.len() as u64 > MAX_INDEX_BYTES {
        return Ok(());
    }
    let path = index_path(root);
    write_private(&path, &bytes)?;

    // Atomic replacement updates the parent directory after writing the new
    // file, so its natural mtime can be microscopically older than the
    // directory and look stale immediately. Normalize the index mtime to the
    // post-rename directory mtime without another directory mutation. A crash
    // or concurrent slot mutation leaves the index stale and forces a scan.
    let workspaces = root.join("workspaces");
    let directory_mtime = fs::metadata(&workspaces)
        .context("inspect workspace registry after index update")?
        .modified()
        .context("read workspace registry modification time")?;
    let file = OpenOptions::new()
        .write(true)
        .open(&path)
        .context("open workspace identity index after update")?;
    file.set_modified(directory_mtime)
        .context("normalize workspace identity index freshness")?;
    if fs::metadata(&workspaces)
        .context("reinspect workspace registry after index update")?
        .modified()
        .context("reread workspace registry modification time")?
        != directory_mtime
    {
        file.set_modified(UNIX_EPOCH)
            .context("mark raced workspace identity index stale")?;
    }
    Ok(())
}

/// The index is authoritative only while no slot-level directory mutation
/// (create, remove, or rename) happened after it was written. Any mtime
/// mismatch with the `workspaces` directory forces the bounded scan,
/// preserving the fail-closed duplicate-identity detection: a second slot
/// claiming the same identity is exactly the kind of mutation this guard
/// re-verifies.
pub(crate) fn identity_index_fresh(root: &Path, workspaces: &Path) -> Result<bool> {
    let index_modified = match fs::metadata(index_path(root)) {
        Ok(metadata) => metadata.modified().ok(),
        Err(error) if error.kind() == std::io::ErrorKind::NotFound => return Ok(false),
        Err(error) => return Err(error).context("inspect workspace identity index"),
    };
    let workspaces_modified = match fs::metadata(workspaces) {
        Ok(metadata) => metadata.modified().ok(),
        Err(error) if error.kind() == std::io::ErrorKind::NotFound => return Ok(false),
        Err(error) => return Err(error).context("inspect global workspace registry"),
    };
    Ok(index_modified
        .zip(workspaces_modified)
        .is_some_and(|(index, workspaces)| index == workspaces))
}

/// Look up the slot recorded for `identity`. Both the stable and the exact
/// legacy representation are consulted; if they disagree the identity is
/// ambiguous and the caller must fail closed. Callers re-verify the candidate
/// against the slot's authoritative identity file.
pub(crate) fn index_lookup(root: &Path, identity: &WorkspaceIdentity) -> Result<Option<PathBuf>> {
    let index = load_identity_index(root)?;
    let stable = index.entries.get(&identity.stable);
    let legacy = identity
        .compatible_legacy
        .as_ref()
        .and_then(|legacy| index.entries.get(legacy));
    let slot = match (stable, legacy) {
        (Some(stable), Some(legacy)) if stable != legacy => {
            bail!("workspace identity is ambiguous across multiple state directories")
        }
        (Some(slot), _) | (None, Some(slot)) => slot,
        (None, None) => return Ok(None),
    };
    if !valid_workspace_state_slot(slot) {
        return Ok(None);
    }
    Ok(Some(root.join("workspaces").join(slot)))
}

/// Look up the state slot whose authoritative `location` was last recorded as
/// `canonical_path`. Retirement uses this only while the index is fresh and
/// re-verifies the location file before trusting the candidate.
pub(super) fn index_lookup_location(root: &Path, canonical_path: &str) -> Result<Option<PathBuf>> {
    let index = load_identity_index(root)?;
    let Some(slot) = index.locations.get(canonical_path) else {
        return Ok(None);
    };
    if !valid_workspace_state_slot(slot) {
        return Ok(None);
    }
    Ok(Some(root.join("workspaces").join(slot)))
}

/// Persist `identity -> slot` after a verified resolution. The index is a
/// verified cache: a crash or lost update merely forces the next lookup to
/// fall back to the bounded scan, which repairs it on the next `ensure`.
pub(crate) fn upsert_index_entry(
    root: &Path,
    identity: &str,
    canonical_path: &str,
    slot: &str,
) -> Result<()> {
    if !valid_workspace_state_slot(slot) {
        bail!("workspace identity index slot is invalid");
    }
    let mut index = load_identity_index(root)?;
    let recorded = index.version == 1
        && index
            .entries
            .get(identity)
            .is_some_and(|known| known == slot)
        && index
            .locations
            .iter()
            .all(|(path, known)| (known == slot) == (path == canonical_path))
        && index.locations.contains_key(canonical_path);
    if recorded && identity_index_fresh(root, &root.join("workspaces"))? {
        return Ok(());
    }
    index.version = 1;
    if !index.entries.contains_key(identity) && index.entries.len() >= MAX_WORKSPACE_STATE_SLOTS {
        return Ok(());
    }
    if !index.locations.contains_key(canonical_path)
        && index.locations.len() >= MAX_WORKSPACE_STATE_SLOTS
    {
        return Ok(());
    }

    index.entries.insert(identity.to_string(), slot.to_string());

    index
        .locations
        .retain(|path, indexed_slot| indexed_slot != slot || path == canonical_path);
    index
        .locations
        .insert(canonical_path.to_string(), slot.to_string());
    save_identity_index(root, &index)
}

/// Remove every identity and location cache entry for a tombstoned slot so
/// resolution and retirement can never rediscover it through a fast path.
pub(super) fn remove_index_slot(root: &Path, identity: &str, slot: &str) -> Result<()> {
    let mut index = load_identity_index(root)?;
    let entries_before = index.entries.len();
    index.entries.retain(|indexed_identity, indexed_slot| {
        indexed_identity != identity && indexed_slot != slot
    });
    let locations_before = index.locations.len();
    index
        .locations
        .retain(|_, indexed_slot| indexed_slot != slot);
    if index.entries.len() != entries_before || index.locations.len() != locations_before {
        save_identity_index(root, &index)?;
    }
    Ok(())
}
