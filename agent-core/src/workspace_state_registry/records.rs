//! Authenticated provenance and tombstone records
//!
//! Also owns the bounded slot inspection helpers.

use anyhow::{bail, Context as _, Result};
use serde::{Deserialize, Serialize};
use std::fs;
use std::path::Path;

use crate::workspace_layout::current_workspace_identity;

use super::{
    read_bounded, read_bounded_json, write_bounded_json, MAX_RECORD_BYTES, PROVENANCE_FILE,
    TOMBSTONE_FILE,
};

/// Prospective provenance recorded when a slot is first established (or
/// adopted from path-only state). Every field except `adopted_from` is
/// identity- or location-bound, so a later tombstone can be revalidated
/// against the same binding.
#[derive(Serialize, Deserialize)]
pub(crate) struct SlotProvenance {
    pub(crate) version: u32,
    pub(crate) established_unix_ns: u64,
    pub(crate) identity: String,
    pub(crate) canonical_path: String,
    #[serde(default)]
    pub(crate) adopted_from: Option<String>,
}

/// An explicit retirement request. A slot is inert once this exists: it is
/// excluded from the identity index, skipped by resolution scans, quarantined
/// after the grace period, and deleted only after re-verifying that the
/// recorded folder no longer matches the recorded identity.
#[derive(Serialize, Deserialize, Clone, PartialEq, Eq)]
pub(crate) struct SlotTombstone {
    pub(crate) version: u32,
    pub(crate) requested_unix_ns: u64,
    pub(crate) grace_seconds: u64,
    pub(crate) identity: String,
    pub(crate) canonical_path: String,
    #[serde(default)]
    pub(crate) quarantined_unix_ns: Option<u64>,
}

pub(crate) fn slot_tombstoned(slot: &Path) -> Result<bool> {
    Ok(fs::symlink_metadata(slot.join(TOMBSTONE_FILE))
        .is_ok_and(|metadata| metadata.is_file() && !metadata.file_type().is_symlink()))
}

pub(crate) fn read_slot_tombstone(slot: &Path) -> Result<Option<SlotTombstone>> {
    read_bounded_json(&slot.join(TOMBSTONE_FILE), "workspace-state tombstone")
}

pub(crate) fn write_slot_provenance(slot: &Path, provenance: &SlotProvenance) -> Result<()> {
    write_bounded_json(
        &slot.join(PROVENANCE_FILE),
        provenance,
        "workspace-state provenance",
    )
}

pub(super) fn write_slot_tombstone(slot: &Path, tombstone: &SlotTombstone) -> Result<()> {
    write_bounded_json(
        &slot.join(TOMBSTONE_FILE),
        tombstone,
        "workspace-state tombstone",
    )
}

pub(crate) fn clear_slot_tombstone(slot: &Path) -> Result<()> {
    match fs::remove_file(slot.join(TOMBSTONE_FILE)) {
        Ok(()) => Ok(()),
        Err(error) if error.kind() == std::io::ErrorKind::NotFound => Ok(()),
        Err(error) => Err(error).context("clear workspace-state tombstone"),
    }
}

pub(super) fn read_location(slot: &Path) -> Result<Option<String>> {
    let Some(bytes) = read_bounded(
        &slot.join("location"),
        MAX_RECORD_BYTES,
        "workspace location",
    )?
    else {
        return Ok(None);
    };
    let location = String::from_utf8(bytes)
        .context("workspace location is not valid UTF-8")?
        .trim()
        .to_string();
    Ok(Some(location))
}

/// The recorded folder is live when its current identity matches the
/// recorded one. `None` means the folder is gone; an error or a mismatch
/// means the identity no longer applies. Deletion revalidation treats only
/// `Ok(false)` as deletable.
pub(super) fn folder_matches_recorded_identity(path: &str, identity: &str) -> Result<bool> {
    Ok(current_workspace_identity(Path::new(path))?
        .is_some_and(|current| current.matches(Some(identity))))
}

pub(super) fn state_directory_exists(state: &Path) -> Result<bool> {
    match fs::symlink_metadata(state) {
        Ok(metadata) if metadata.is_dir() && !metadata.file_type().is_symlink() => Ok(true),
        Ok(_) => bail!(
            "workspace state is not a regular directory: {}",
            state.display()
        ),
        Err(error) if error.kind() == std::io::ErrorKind::NotFound => Ok(false),
        Err(error) => Err(error).context("inspect workspace state"),
    }
}

pub(super) fn state_location_matches(state: &Path, canonical_path: &str) -> Result<bool> {
    Ok(state_directory_exists(state)? && read_location(state)?.as_deref() == Some(canonical_path))
}
