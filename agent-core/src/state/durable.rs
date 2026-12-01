use anyhow::{bail, Context, Result};
use serde::{Deserialize, Serialize};
use std::fs;
use std::io::{Read as _, Seek, SeekFrom, Write as _};
use std::path::{Path, PathBuf};

use super::{CacheEntryV1, LocalStateV1, MAX_LOCAL_STATE_BYTES, MAX_LOCAL_STATE_RECORDS};
use crate::durable::{
    atomic_overwrite_with, create_lock_acquire_exclusive, open_lock_exclusive, open_lock_shared,
};

/// Compact a WAL into `local_state.json` once it reaches either bound.
const WAL_COMPACT_BYTES: usize = 256 * 1024;
const WAL_COMPACT_RECORDS: usize = 512;

/// One append-only mutation recorded in `local_state.wal`.
///
/// Records are newline-delimited compact JSON (`serde_json::to_vec`), so an
/// interrupted append leaves at most one torn trailing line that replay
/// ignores. Ops are idempotent: replaying a compacted WAL after a crash between
/// the base rewrite and the WAL unlink yields the same state.
#[derive(Debug, Clone, Serialize, Deserialize)]
#[serde(tag = "op", rename_all = "snake_case")]
pub(crate) enum WalOp {
    UpsertCache {
        path: String,
        entry: CacheEntryV1,
    },
    DeleteCache {
        path: String,
    },
    ApplyCacheBatch {
        upserts: Vec<(String, CacheEntryV1)>,
        deletes: Vec<String>,
    },
}

/// A WAL line bound to the exact base JSON generation it mutates.
///
/// `base_hash` is the BLAKE3 hash of the committed `local_state.json` bytes.
/// After compaction writes a new base and crashes before unlinking the WAL,
/// the leftover records carry the old hash and are ignored instead of rolling
/// the committed state back.
#[derive(Debug, Clone, Serialize, Deserialize)]
struct WalRecord {
    base_hash: String,
    op: WalOp,
}

impl WalOp {
    fn apply(&self, state: &mut LocalStateV1) {
        match self {
            Self::UpsertCache { path, entry } => {
                state.local_files.insert(path.clone(), entry.clone());
            }
            Self::DeleteCache { path } => {
                state.local_files.remove(path);
            }
            Self::ApplyCacheBatch { upserts, deletes } => {
                for path in deletes {
                    state.local_files.remove(path);
                }
                for (path, entry) in upserts {
                    state.local_files.insert(path.clone(), entry.clone());
                }
            }
        }
    }
}

/// Cross-process locked, crash-safe JSON state persistence.
///
/// Each mutable operation follows: acquire exclusive lock → reload → mutate → commit.
/// Read operations use a shared lock. Small cache edits append to
/// `local_state.wal` under the same lock instead of rewriting the whole JSON
/// document; reads replay committed WAL records and `with_write` folds them
/// back into `local_state.json`.
#[derive(Debug)]
pub struct DurableState {
    state_path: PathBuf,
    wal_path: PathBuf,
    lock_path: PathBuf,
}

impl DurableState {
    pub fn new(fs_dir: &Path) -> Result<Self> {
        fs::create_dir_all(fs_dir).context("create feanorfs directory")?;
        let state_path = fs_dir.join("local_state.json");
        let wal_path = fs_dir.join("local_state.wal");
        let lock_path = fs_dir.join("local_state.lock");
        let lock_file = create_lock_acquire_exclusive(&lock_path)?;

        if state_path.exists() {
            load_state(&state_path, &wal_path)?;
        } else if wal_path.exists() {
            bail!(
                "{} is missing — local state is corrupt",
                state_path.display()
            );
        } else {
            let state = LocalStateV1::default();
            atomic_overwrite_with(&state_path, |file| state.write_json(file).map(|_| ()))?;
        }

        drop(lock_file);
        Ok(Self {
            state_path,
            wal_path,
            lock_path,
        })
    }

    /// Perform a read-only operation under a shared lock.
    pub fn with_read<F, T>(&self, operation: F) -> Result<T>
    where
        F: FnOnce(&LocalStateV1) -> Result<T>,
    {
        let lock = open_lock_shared(&self.lock_path)?;
        let loaded = load_state(&self.state_path, &self.wal_path)?;
        let result = operation(&loaded.state);
        drop(lock);
        result
    }

    /// Perform a mutating operation under an exclusive lock and commit it atomically.
    ///
    /// The base JSON is rewritten as the compacted state and any WAL is removed.
    pub fn with_write<F, T>(&self, operation: F) -> Result<T>
    where
        F: FnOnce(&mut LocalStateV1) -> Result<T>,
    {
        self.with_write_inner(MAX_LOCAL_STATE_BYTES, operation)
    }

    fn with_write_inner<F, T>(&self, max_bytes: usize, operation: F) -> Result<T>
    where
        F: FnOnce(&mut LocalStateV1) -> Result<T>,
    {
        let _lock = open_lock_exclusive(&self.lock_path)?;
        let mut state = load_state(&self.state_path, &self.wal_path)?.state;
        let result = operation(&mut state)?;
        atomic_overwrite_with(&self.state_path, |file| {
            state.write_json_with_limit(file, max_bytes).map(|_| ())
        })?;
        remove_wal(&self.wal_path)?;
        Ok(result)
    }

    /// Append cache deltas to the WAL (or compact when it grows past a bound).
    ///
    /// Runs under the exclusive state lock: reload base + WAL, validate the
    /// resulting state, then append one compact line and `sync_data` it. The
    /// whole JSON document is only rewritten when the WAL reaches
    /// [`WAL_COMPACT_BYTES`] / [`WAL_COMPACT_RECORDS`] or when the combined
    /// state would cross [`MAX_LOCAL_STATE_BYTES`].
    pub(crate) fn append_cache_delta(
        &self,
        upserts: &[(String, CacheEntryV1)],
        deletes: &[String],
    ) -> Result<()> {
        if upserts.is_empty() && deletes.is_empty() {
            return Ok(());
        }
        let _lock = open_lock_exclusive(&self.lock_path)?;
        let loaded = load_state(&self.state_path, &self.wal_path)?;
        let mut state = loaded.state;

        let op = if upserts.len() == 1 && deletes.is_empty() {
            WalOp::UpsertCache {
                path: upserts[0].0.clone(),
                entry: upserts[0].1.clone(),
            }
        } else if deletes.len() == 1 && upserts.is_empty() {
            WalOp::DeleteCache {
                path: deletes[0].clone(),
            }
        } else {
            WalOp::ApplyCacheBatch {
                upserts: upserts.to_vec(),
                deletes: deletes.to_vec(),
            }
        };
        op.apply(&mut state);
        state.validate_bounds()?;

        let record = WalRecord {
            base_hash: loaded.base_hash.clone(),
            op,
        };
        let mut delta = serde_json::to_vec(&record).context("serialize local state WAL record")?;
        delta.push(b'\n');

        let base_bytes = loaded.base_bytes;
        let wal_bytes = loaded.wal_committed_bytes;
        let combined = base_bytes
            .saturating_add(wal_bytes)
            .saturating_add(delta.len());
        let records = loaded.wal_records.saturating_add(1);
        if combined > MAX_LOCAL_STATE_BYTES
            || wal_bytes.saturating_add(delta.len()) >= WAL_COMPACT_BYTES
            || records >= WAL_COMPACT_RECORDS
        {
            return self.write_compacted(&state);
        }

        if loaded.wal_stale {
            // Never append onto a pre-unlink WAL from an older base generation.
            remove_wal(&self.wal_path)?;
        }
        let existed = self.wal_path.exists();
        let mut options = fs::OpenOptions::new();
        options.create(true).truncate(false).read(true).write(true);
        #[cfg(unix)]
        {
            use std::os::unix::fs::OpenOptionsExt as _;
            options.mode(0o600);
        }
        let mut file = options
            .open(&self.wal_path)
            .context("open local state WAL")?;
        if !loaded.wal_stale && loaded.wal_committed_bytes != loaded.wal_bytes {
            // Drop the torn trailing line so the next record stays parseable.
            file.set_len(as_u64(loaded.wal_committed_bytes))
                .context("truncate torn local state WAL tail")?;
        }
        file.seek(SeekFrom::End(0))
            .context("seek local state WAL")?;
        #[cfg(test)]
        crate::durable::check_pre_commit_fault()?;
        file.write_all(&delta).context("append local state WAL")?;
        let parent = self.wal_path.parent().unwrap_or_else(|| Path::new("."));
        if let Err(error) = file.sync_data() {
            return Err(crate::durable::durability_uncertain(parent, error));
        }
        crate::durable::check_post_commit_fault(&self.wal_path)?;
        if !existed {
            if let Err(error) = sync_parent_dir(&self.wal_path) {
                return Err(crate::durable::durability_uncertain(parent, error));
            }
        }
        Ok(())
    }

    fn write_compacted(&self, state: &LocalStateV1) -> Result<()> {
        atomic_overwrite_with(&self.state_path, |file| state.write_json(file).map(|_| ()))?;
        remove_wal(&self.wal_path)
    }

    #[cfg(test)]
    pub(crate) fn with_write_limit_for_test<F, T>(
        &self,
        max_bytes: usize,
        operation: F,
    ) -> Result<T>
    where
        F: FnOnce(&mut LocalStateV1) -> Result<T>,
    {
        self.with_write_inner(max_bytes, operation)
    }

    #[cfg(test)]
    pub(crate) fn state_path(&self) -> &Path {
        &self.state_path
    }

    #[cfg(test)]
    pub(crate) fn wal_path(&self) -> &Path {
        &self.wal_path
    }

    #[cfg(test)]
    pub(crate) fn lock_path(&self) -> &Path {
        &self.lock_path
    }
}

struct LoadedState {
    state: LocalStateV1,
    base_hash: String,
    base_bytes: usize,
    wal_bytes: usize,
    wal_committed_bytes: usize,
    wal_records: usize,
    wal_stale: bool,
}

fn load_state(state_path: &Path, wal_path: &Path) -> Result<LoadedState> {
    let base = read_local_state_text(state_path)?;
    let base_hash = feanorfs_common::hash_bytes(base.as_bytes());
    let mut state = LocalStateV1::from_json(&base)?;
    let Some(wal) = read_wal_bytes(wal_path)? else {
        return Ok(LoadedState {
            state,
            base_hash,
            base_bytes: base.len(),
            wal_bytes: 0,
            wal_committed_bytes: 0,
            wal_records: 0,
            wal_stale: false,
        });
    };
    if base.len().saturating_add(wal.total_bytes) > MAX_LOCAL_STATE_BYTES {
        bail!(
            "local_state.json plus local_state.wal exceed \
             {MAX_LOCAL_STATE_BYTES} byte limit"
        );
    }
    let (wal_records, wal_stale) = replay_wal(&wal.committed, &base_hash, &mut state)?;
    state.validate_bounds()?;
    Ok(LoadedState {
        state,
        base_hash,
        base_bytes: base.len(),
        wal_bytes: wal.total_bytes,
        wal_committed_bytes: if wal_stale { 0 } else { wal.committed_bytes },
        wal_records,
        wal_stale,
    })
}

/// Replay newline-terminated records. Records whose `base_hash` does not match
/// the current base are a pre-unlink leftover from an already-committed
/// compaction and are ignored; every committed line must still parse.
fn replay_wal(text: &str, base_hash: &str, state: &mut LocalStateV1) -> Result<(usize, bool)> {
    let mut records = 0usize;
    let mut stale = false;
    let mut first_hash: Option<String> = None;
    for line in text.split_inclusive('\n') {
        if !line.ends_with('\n') {
            break;
        }
        let body = line.trim_end_matches(['\n', '\r']);
        if body.is_empty() {
            continue;
        }
        let record: WalRecord =
            serde_json::from_str(body).context("parse local state WAL record")?;
        match first_hash.as_deref() {
            None => {
                stale = record.base_hash != base_hash;
                first_hash = Some(record.base_hash.clone());
            }
            Some(seen) if seen != record.base_hash => {
                bail!("local_state.wal records disagree on base hash");
            }
            Some(_) => {}
        }
        if !stale {
            record.op.apply(state);
            records = records.saturating_add(1);
        }
    }
    if records > MAX_LOCAL_STATE_RECORDS {
        bail!("local_state.wal contains too many records");
    }
    Ok((records, stale))
}

struct WalBytes {
    committed: String,
    committed_bytes: usize,
    total_bytes: usize,
}

fn read_wal_bytes(path: &Path) -> Result<Option<WalBytes>> {
    let metadata = match fs::metadata(path) {
        Ok(metadata) => metadata,
        Err(error) if error.kind() == std::io::ErrorKind::NotFound => return Ok(None),
        Err(error) => return Err(error).context("inspect local state WAL"),
    };
    if metadata.len() > as_u64(MAX_LOCAL_STATE_BYTES) {
        bail!("local_state.wal exceeds {MAX_LOCAL_STATE_BYTES} byte limit");
    }
    let file = fs::File::open(path).context("open local state WAL")?;
    let mut bytes = Vec::with_capacity(metadata.len() as usize);
    file.take(as_u64(MAX_LOCAL_STATE_BYTES.saturating_add(1)))
        .read_to_end(&mut bytes)
        .context("read local state WAL")?;
    if bytes.len() > MAX_LOCAL_STATE_BYTES {
        bail!("local_state.wal exceeds {MAX_LOCAL_STATE_BYTES} byte limit");
    }
    // Only the newline-terminated prefix is committed: a crash may leave a
    // torn trailing line (including a partial multi-byte UTF-8 character).
    let committed_bytes = bytes
        .iter()
        .rposition(|byte| *byte == b'\n')
        .map_or(0, |index| index + 1);
    let committed = std::str::from_utf8(&bytes[..committed_bytes])
        .context("local_state.wal is not UTF-8")?
        .to_owned();
    Ok(Some(WalBytes {
        committed,
        committed_bytes,
        total_bytes: bytes.len(),
    }))
}

/// Sync the directory holding a newly created WAL so its name survives power
/// loss (POSIX; Windows keeps atomic visibility only, as for the base file).
fn sync_parent_dir(path: &Path) -> Result<()> {
    #[cfg(unix)]
    if let Some(parent) = path.parent() {
        fs::File::open(parent)
            .context("open local state directory")?
            .sync_all()
            .context("sync local state directory")?;
    }
    #[cfg(not(unix))]
    let _ = path;
    Ok(())
}

fn remove_wal(path: &Path) -> Result<()> {
    match fs::remove_file(path) {
        Ok(()) => Ok(()),
        Err(error) if error.kind() == std::io::ErrorKind::NotFound => Ok(()),
        Err(error) => Err(error).context("remove local state WAL"),
    }
}

fn as_u64(value: usize) -> u64 {
    u64::try_from(value).unwrap_or(u64::MAX)
}

pub(crate) fn read_local_state_text(path: &Path) -> Result<String> {
    let metadata = match fs::metadata(path) {
        Ok(metadata) => metadata,
        Err(error) if error.kind() == std::io::ErrorKind::NotFound => {
            bail!("{} is missing — local state is corrupt", path.display())
        }
        Err(error) => return Err(error).context("inspect local state"),
    };
    if metadata.len() > as_u64(MAX_LOCAL_STATE_BYTES) {
        bail!("local_state.json exceeds {MAX_LOCAL_STATE_BYTES} byte limit");
    }
    let file = fs::File::open(path).context("open local state")?;
    let mut bytes = Vec::with_capacity(metadata.len() as usize);
    file.take(as_u64(MAX_LOCAL_STATE_BYTES.saturating_add(1)))
        .read_to_end(&mut bytes)
        .context("read local state")?;
    if bytes.len() > MAX_LOCAL_STATE_BYTES {
        bail!("local_state.json exceeds {MAX_LOCAL_STATE_BYTES} byte limit");
    }
    String::from_utf8(bytes).context("local_state.json is not UTF-8")
}

/// Reject any live `local_cache.db`; migration must run first.
pub fn check_no_legacy_db(fs_dir: &Path) -> Result<()> {
    let db_path = fs_dir.join("local_cache.db");
    if db_path.exists() {
        bail!(
            "Legacy SQLite database found at {}. \
             Run 'feanorfs migrate' from the workspace root to convert it.",
            db_path.display()
        );
    }
    Ok(())
}
