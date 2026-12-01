//! Crash-safe workspace-state identity index, full-lifetime per-slot state
//! leases, and authenticated tombstone retirement.
//!
//! Three independent guarantees live here:
//!
//! 1. **Identity index.** `~/.feanorfs/workspaces/.identity-index.json` maps a
//!    stored workspace identity and its last authenticated canonical location
//!    to the state slot. Identity lookup replaces the bounded O(N)
//!    moved-workspace scan; location lookup lets explicit retirement find a
//!    relocated slot after the folder is gone. Files inside the slot stay
//!    authoritative, stale entries fall back to a bounded ambiguity-checking
//!    scan, and the next successful `ensure` repairs the cache.
//!
//! 2. **Full-lifetime state leases.** Every process that resolves a workspace
//!    state slot holds a shared advisory lock (`fs2`, flock/LockFileEx) on a
//!    per-slot lease file for its entire lifetime; the kernel releases it on
//!    process death, so there is no pid bookkeeping and no ABA window.
//!    Mutations that move or delete slot bytes — path-hash migration,
//!    quarantine, retirement — must win an exclusive lock first. The dance
//!    drops the caller's own shared hold, tries the exclusive lock, and
//!    restores the shared hold on contention, so any other live process makes
//!    the mutation fail closed instead of racing it.
//!
//! 3. **Authenticated tombstone retirement.** State is only ever quarantined
//!    or deleted after an explicit tombstone request that records the slot's
//!    identity and canonical path. Tombstoned slots stay in place for a grace
//!    period, then move to `quarantine/` for a further retention window, and
//!    are deleted only after the folder is re-verified gone (or non-matching)
//!    under an exclusive lease. Nothing is ever deleted because of age, a
//!    missing location, registry absence, or a temporary-looking name.

use anyhow::{bail, Context as _, Result};
use serde::{Deserialize, Serialize};
use std::fs::{self, File};
use std::io::Read as _;
use std::path::Path;
use std::time::{Duration, SystemTime, UNIX_EPOCH};

mod index;
mod leases;
mod records;
mod retire;
#[cfg(test)]
mod tests;

pub(crate) use index::{identity_index_fresh, index_lookup, upsert_index_entry};
pub use leases::release_state_leases_except;
pub(crate) use leases::{ensure_shared_state_lease, ExclusiveStateLease};
pub(crate) use records::{
    clear_slot_tombstone, slot_tombstoned, write_slot_provenance, SlotProvenance, SlotTombstone,
};
pub(crate) use retire::maybe_sweep_retired_state;
pub use retire::{retire_workspace_state, sweep_retired_state, RetirementSweep, TombstoneRecord};

pub(crate) const IDENTITY_INDEX_FILE: &str = ".identity-index.json";
pub(crate) const PROVENANCE_FILE: &str = "provenance.json";
pub(crate) const TOMBSTONE_FILE: &str = "tombstone.json";
pub const DEFAULT_RETIRE_GRACE_SECS: u64 = 7 * 24 * 60 * 60;
/// Default retention inside `quarantine/` before verified deletion.
const DEFAULT_QUARANTINE_RETENTION: Duration = Duration::from_secs(24 * 60 * 60);
const STATE_LEASE_SUFFIX: &str = ".lease";
const MAX_INDEX_BYTES: u64 = 8 * 1024 * 1024;
const MAX_RECORD_BYTES: u64 = 64 * 1024;
/// Opportunistic retirement sweep gate: one global sweep at most this often
/// per process, so routine `ensure` calls stay O(1).
pub(crate) const RETIREMENT_SWEEP_INTERVAL: Duration = Duration::from_secs(60 * 60);

fn valid_workspace_state_slot(slot: &str) -> bool {
    slot.len() == 64 && slot.bytes().all(|byte| byte.is_ascii_hexdigit())
}

fn unix_nanos_now() -> u64 {
    SystemTime::now()
        .duration_since(UNIX_EPOCH)
        .map(|duration| duration.as_nanos() as u64)
        .unwrap_or_default()
}

fn quarantine_retention() -> Duration {
    std::env::var("FEANORFS_RETIRE_QUARANTINE_SECS")
        .ok()
        .and_then(|value| value.parse::<u64>().ok())
        .map(Duration::from_secs)
        .unwrap_or(DEFAULT_QUARANTINE_RETENTION)
}

fn read_bounded(path: &Path, max_bytes: u64, label: &str) -> Result<Option<Vec<u8>>> {
    let metadata = match fs::symlink_metadata(path) {
        Ok(metadata) if metadata.is_file() && !metadata.file_type().is_symlink() => metadata,
        Ok(_) => bail!("{label} is not a regular file: {}", path.display()),
        Err(error) if error.kind() == std::io::ErrorKind::NotFound => return Ok(None),
        Err(error) => return Err(error).with_context(|| format!("inspect {label}")),
    };
    if metadata.len() > max_bytes {
        bail!("{label} exceeds bounded size");
    }
    let mut bytes = Vec::with_capacity(metadata.len() as usize);
    File::open(path)
        .with_context(|| format!("open {label}"))?
        .take(max_bytes + 1)
        .read_to_end(&mut bytes)
        .with_context(|| format!("read {label}"))?;
    if bytes.len() as u64 > max_bytes {
        bail!("{label} exceeds bounded size");
    }
    Ok(Some(bytes))
}

fn read_bounded_json<T: for<'de> Deserialize<'de>>(path: &Path, label: &str) -> Result<Option<T>> {
    let Some(bytes) = read_bounded(path, MAX_RECORD_BYTES, label)? else {
        return Ok(None);
    };
    let record = serde_json::from_slice::<T>(&bytes)
        .with_context(|| format!("parse {label} at {}", path.display()))?;
    Ok(Some(record))
}

fn write_bounded_json<T: Serialize>(path: &Path, record: &T, label: &str) -> Result<()> {
    let bytes = serde_json::to_vec(record).with_context(|| format!("encode {label}"))?;
    if bytes.len() as u64 > MAX_RECORD_BYTES {
        bail!("{label} exceeds bounded size");
    }
    crate::workspace_layout::write_private(path, &bytes)
}
