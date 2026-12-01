use anyhow::{bail, Context, Result};
use serde::{Deserialize, Serialize};
use std::fs;
use std::io::{Read as _, Seek, SeekFrom, Write as _};
use std::path::{Path, PathBuf};
use std::sync::{Mutex, MutexGuard, PoisonError};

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
    /// Record upload-pass server mtimes without rewriting the whole base file.
    /// Only paths that still exist are updated, matching the previous
    /// whole-document mutation.
    SetServerMtimes {
        updates: Vec<(String, i64)>,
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
            Self::SetServerMtimes { updates } => {
                for (path, server_mtime) in updates {
                    if let Some(entry) = state.local_files.get_mut(path) {
                        entry.server_mtime = *server_mtime;
                    }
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
///
/// An in-process generation cache validates itself *after* the OS file lock is
/// held, using file identity metadata rather than trust: a matching base and
/// WAL signature replays the cached state with no read, hash, or JSON parse,
/// and a base-matched WAL that only grew replays just the appended tail. A
/// second `DurableState` on the same directory therefore invalidates the first
/// one as soon as it appends or atomically replaces the base.
pub struct DurableState {
    state_path: PathBuf,
    wal_path: PathBuf,
    lock_path: PathBuf,
    cache: Mutex<Option<CachedState>>,
}

impl std::fmt::Debug for DurableState {
    fn fmt(&self, formatter: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        // Never dump the cached state graph: `Debug` is used in logs.
        formatter
            .debug_struct("DurableState")
            .field("state_path", &self.state_path)
            .field("wal_path", &self.wal_path)
            .field("lock_path", &self.lock_path)
            .finish_non_exhaustive()
    }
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
            cache: Mutex::new(None),
        })
    }

    /// Perform a read-only operation under a shared lock.
    pub fn with_read<F, T>(&self, operation: F) -> Result<T>
    where
        F: FnOnce(&LocalStateV1) -> Result<T>,
    {
        let lock = open_lock_shared(&self.lock_path)?;
        let loaded = self.load_locked()?;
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
        let mut state = self.load_locked()?.state;
        let result = operation(&mut state)?;
        match self.commit_base(&state, max_bytes) {
            Ok((base_hash, base_bytes)) => {
                if let Err(error) = remove_wal(&self.wal_path) {
                    self.invalidate_cache();
                    return Err(error);
                }
                self.cache_committed(LoadedState {
                    state,
                    base_hash,
                    base_bytes,
                    wal_bytes: 0,
                    wal_committed_bytes: 0,
                    wal_records: 0,
                    wal_stale: false,
                });
                Ok(result)
            }
            Err(error) => {
                self.invalidate_cache();
                Err(error)
            }
        }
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
        self.append_wal_op(op)
    }

    /// Record upload-pass server mtimes as a single WAL append.
    ///
    /// Replaces the previous full `local_state.json` rewrite plus WAL unlink
    /// that ran after every upload pass.
    pub(crate) fn append_server_mtimes(&self, updates: &[(String, i64)]) -> Result<()> {
        if updates.is_empty() {
            return Ok(());
        }
        self.append_wal_op(WalOp::SetServerMtimes {
            updates: updates.to_vec(),
        })
    }

    /// Append one op under the exclusive lock and update the in-process cache.
    fn append_wal_op(&self, op: WalOp) -> Result<()> {
        let _lock = open_lock_exclusive(&self.lock_path)?;
        let loaded = self.load_locked()?;
        let base_hash = loaded.base_hash.clone();
        let base_bytes = loaded.base_bytes;
        let wal_bytes = loaded.wal_bytes;
        let wal_committed_bytes = loaded.wal_committed_bytes;
        let wal_records = loaded.wal_records;
        let wal_stale = loaded.wal_stale;
        let mut state = loaded.state;

        op.apply(&mut state);
        state.validate_bounds()?;

        let record = WalRecord {
            base_hash: base_hash.clone(),
            op,
        };
        let mut delta = serde_json::to_vec(&record).context("serialize local state WAL record")?;
        delta.push(b'\n');

        let combined = base_bytes
            .saturating_add(wal_bytes)
            .saturating_add(delta.len());
        let records = wal_records.saturating_add(1);
        if combined > MAX_LOCAL_STATE_BYTES
            || wal_bytes.saturating_add(delta.len()) >= WAL_COMPACT_BYTES
            || records >= WAL_COMPACT_RECORDS
        {
            return self.compact_locked(state);
        }

        if wal_stale {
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
        if !wal_stale && wal_committed_bytes != wal_bytes {
            // Drop the torn trailing line so the next record stays parseable.
            file.set_len(as_u64(wal_committed_bytes))
                .context("truncate torn local state WAL tail")?;
        }
        file.seek(SeekFrom::End(0))
            .context("seek local state WAL")?;
        #[cfg(test)]
        crate::durable::check_pre_commit_fault()?;
        if let Err(error) = file.write_all(&delta) {
            self.invalidate_cache();
            return Err(error).context("append local state WAL");
        }
        let parent = self.wal_path.parent().unwrap_or_else(|| Path::new("."));
        if let Err(error) = file.sync_data() {
            self.invalidate_cache();
            return Err(crate::durable::durability_uncertain(parent, error));
        }
        if let Err(error) = crate::durable::check_post_commit_fault(&self.wal_path) {
            self.invalidate_cache();
            return Err(error);
        }
        if !existed {
            if let Err(error) = sync_parent_dir(&self.wal_path) {
                self.invalidate_cache();
                return Err(crate::durable::durability_uncertain(parent, error));
            }
        }

        let committed_before = if wal_stale {
            0
        } else if wal_committed_bytes != wal_bytes {
            wal_committed_bytes
        } else {
            wal_bytes
        };
        let new_wal_bytes = committed_before.saturating_add(delta.len());
        self.cache_committed(LoadedState {
            state,
            base_hash,
            base_bytes,
            wal_bytes: new_wal_bytes,
            wal_committed_bytes: new_wal_bytes,
            wal_records: if wal_stale {
                1
            } else {
                wal_records.saturating_add(1)
            },
            wal_stale: false,
        });
        Ok(())
    }

    /// Rewrite the base as the compacted state, then drop the WAL.
    fn compact_locked(&self, state: LocalStateV1) -> Result<()> {
        match self.commit_base(&state, MAX_LOCAL_STATE_BYTES) {
            Ok((base_hash, base_bytes)) => {
                if let Err(error) = remove_wal(&self.wal_path) {
                    self.invalidate_cache();
                    return Err(error);
                }
                self.cache_committed(LoadedState {
                    state,
                    base_hash,
                    base_bytes,
                    wal_bytes: 0,
                    wal_committed_bytes: 0,
                    wal_records: 0,
                    wal_stale: false,
                });
                Ok(())
            }
            Err(error) => {
                self.invalidate_cache();
                Err(error)
            }
        }
    }

    /// Serialize `state` into the atomic base file while hashing the exact
    /// committed bytes, so the WAL's `base_hash` binding stays available
    /// without a second read of the file.
    fn commit_base(&self, state: &LocalStateV1, max_bytes: usize) -> Result<(String, usize)> {
        let mut digest: Option<(String, usize)> = None;
        atomic_overwrite_with(&self.state_path, |file| {
            let mut writer = HashingWriter::new(file);
            let written = state.write_json_with_limit(&mut writer, max_bytes)?;
            digest = Some((writer.finish(), written));
            Ok(())
        })?;
        digest.ok_or_else(|| anyhow::anyhow!("local state commit produced no digest"))
    }

    fn cache_guard(&self) -> MutexGuard<'_, Option<CachedState>> {
        self.cache.lock().unwrap_or_else(PoisonError::into_inner)
    }

    fn invalidate_cache(&self) {
        *self.cache_guard() = None;
    }

    /// Store a just-committed state and re-stat the files it was committed to.
    /// The caller holds the exclusive OS lock, so the signatures are stable.
    fn cache_committed(&self, loaded: LoadedState) {
        let base_sig = file_sig(&self.state_path).ok().flatten();
        let wal_sig = file_sig(&self.wal_path).ok().flatten();
        let mut cache = self.cache_guard();
        *cache = base_sig.map(|base_sig| CachedState {
            loaded,
            base_sig,
            wal_sig,
        });
    }

    /// Load the current state, validated against the in-process cache.
    ///
    /// The caller must already hold the OS file lock (`local_state.lock`), so
    /// a matching signature proves the cached generation is the on-disk one.
    fn load_locked(&self) -> Result<LoadedState> {
        let base_sig = file_sig(&self.state_path)?;
        let wal_sig = file_sig(&self.wal_path)?;
        let lookup = {
            let cache = self.cache_guard();
            match (cache.as_ref(), base_sig.as_ref()) {
                (Some(cached), Some(base_sig))
                    if base_generation_matches(&cached.base_sig, base_sig) =>
                {
                    // `None == None` is also a full hit: no WAL either side.
                    if cached.wal_sig == wal_sig {
                        CacheLookup::Hit(cached.loaded.clone())
                    } else if let Some(wal_sig) = wal_sig.as_ref() {
                        match self.try_incremental(cached, wal_sig)? {
                            Some(loaded) => CacheLookup::Incremental(loaded),
                            None => CacheLookup::Miss,
                        }
                    } else {
                        CacheLookup::Miss
                    }
                }
                _ => CacheLookup::Miss,
            }
        };
        match lookup {
            CacheLookup::Hit(loaded) => return Ok(loaded),
            CacheLookup::Incremental(loaded) => {
                if let (Some(base_sig), Some(wal_sig)) = (base_sig, wal_sig) {
                    *self.cache_guard() = Some(CachedState {
                        loaded: loaded.clone(),
                        base_sig,
                        wal_sig: Some(wal_sig),
                    });
                }
                return Ok(loaded);
            }
            CacheLookup::Miss => {}
        }

        let loaded = load_state(&self.state_path, &self.wal_path)?;
        // All cooperating writers hold this lock, so the signatures taken just
        // before the read describe the bytes that were read.
        if let Some(base_sig) = base_sig {
            *self.cache_guard() = Some(CachedState {
                loaded: loaded.clone(),
                base_sig,
                wal_sig,
            });
        } else {
            self.invalidate_cache();
        }
        Ok(loaded)
    }

    /// Replay only the WAL bytes appended after `cached.wal_committed_bytes`.
    ///
    /// Returns `None` when the cache cannot prove the tail is a pure append
    /// onto the cached base, forcing a conservative full reload.
    fn try_incremental(
        &self,
        cached: &CachedState,
        wal_sig: &FileSig,
    ) -> Result<Option<LoadedState>> {
        let loaded = &cached.loaded;
        let Some(cached_wal_sig) = cached.wal_sig.as_ref() else {
            return Ok(None);
        };
        if loaded.wal_stale
            || loaded.wal_committed_bytes != loaded.wal_bytes
            || !wal_append_identity(cached_wal_sig, wal_sig)
            || wal_sig.len <= as_u64(loaded.wal_bytes)
        {
            return Ok(None);
        }
        let start = loaded.wal_committed_bytes;
        let expected = wal_sig.len.saturating_sub(as_u64(start));
        let total_bytes = loaded
            .base_bytes
            .saturating_add(usize::try_from(wal_sig.len).unwrap_or(usize::MAX));
        if total_bytes > MAX_LOCAL_STATE_BYTES {
            // Let the full loader produce its canonical bound error.
            return Ok(None);
        }

        let mut file = fs::File::open(&self.wal_path).context("open local state WAL")?;
        file.seek(SeekFrom::Start(as_u64(start)))
            .context("seek local state WAL")?;
        let mut tail = Vec::new();
        (&mut file)
            .take(expected)
            .read_to_end(&mut tail)
            .context("read local state WAL")?;
        if as_u64(tail.len()) != expected {
            // The file changed while reading; fall back to a full reload.
            return Ok(None);
        }

        // Only the newline-terminated suffix is committed; a torn trailing
        // line (possibly partial UTF-8) is ignored exactly like a full load.
        let committed_end = tail
            .iter()
            .rposition(|byte| *byte == b'\n')
            .map_or(0, |index| index + 1);
        let text =
            std::str::from_utf8(&tail[..committed_end]).context("local_state.wal is not UTF-8")?;

        let mut state = loaded.state.clone();
        let mut records = loaded.wal_records;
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
            if record.base_hash != loaded.base_hash {
                // Not a record for the cached base generation: reload fully so
                // the normal stale-base handling decides.
                return Ok(None);
            }
            record.op.apply(&mut state);
            records = records.saturating_add(1);
        }
        if records > MAX_LOCAL_STATE_RECORDS {
            // Let the full loader produce its canonical record-bound error.
            return Ok(None);
        }
        state.validate_bounds()?;

        Ok(Some(LoadedState {
            state,
            base_hash: loaded.base_hash.clone(),
            base_bytes: loaded.base_bytes,
            wal_bytes: usize::try_from(wal_sig.len).unwrap_or(usize::MAX),
            wal_committed_bytes: start.saturating_add(committed_end),
            wal_records: records,
            wal_stale: false,
        }))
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

enum CacheLookup {
    Hit(LoadedState),
    Incremental(LoadedState),
    Miss,
}

#[derive(Debug, Clone)]
struct LoadedState {
    state: LocalStateV1,
    base_hash: String,
    base_bytes: usize,
    wal_bytes: usize,
    wal_committed_bytes: usize,
    wal_records: usize,
    wal_stale: bool,
}

#[derive(Debug, Clone)]
struct CachedState {
    loaded: LoadedState,
    base_sig: FileSig,
    wal_sig: Option<FileSig>,
}

/// Generation identity of one state file (enough to detect any rewrite).
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
struct FileSig {
    len: u64,
    modified: Option<std::time::SystemTime>,
    #[cfg(unix)]
    dev_ino: (u64, u64),
}

fn file_sig(path: &Path) -> Result<Option<FileSig>> {
    let metadata = match fs::metadata(path) {
        Ok(metadata) => metadata,
        Err(error) if error.kind() == std::io::ErrorKind::NotFound => return Ok(None),
        Err(error) => return Err(error).context("inspect local state"),
    };
    #[cfg(unix)]
    let dev_ino = {
        use std::os::unix::fs::MetadataExt as _;
        (metadata.dev(), metadata.ino())
    };
    Ok(Some(FileSig {
        len: metadata.len(),
        modified: metadata.modified().ok(),
        #[cfg(unix)]
        dev_ino,
    }))
}

/// Whether the base file is provably the same generation as the cached one.
///
/// Unix atomic replacement changes `(dev, ino)`, so signature equality is a
/// reliable identity check. Elsewhere a same-length replacement inside one
/// coarse timestamp tick is indistinguishable from an unchanged file, so the
/// cache never hits and every read reloads conservatively.
fn base_generation_matches(cached: &FileSig, current: &FileSig) -> bool {
    #[cfg(unix)]
    {
        cached == current
    }
    #[cfg(not(unix))]
    {
        let _ = (cached, current);
        false
    }
}

/// Whether `current` is the same WAL file/descriptor as `cached`; growth is
/// checked separately.
fn wal_append_identity(cached: &FileSig, current: &FileSig) -> bool {
    #[cfg(unix)]
    {
        cached.dev_ino == current.dev_ino
    }
    #[cfg(not(unix))]
    {
        let _ = cached;
        let _ = current;
        true
    }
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

/// Hash and count the exact bytes written through it, so a base rewrite can
/// produce the WAL's `base_hash` binding without re-reading the file.
struct HashingWriter<W> {
    inner: W,
    hasher: blake3::Hasher,
}

impl<W: std::io::Write> HashingWriter<W> {
    fn new(inner: W) -> Self {
        Self {
            inner,
            hasher: blake3::Hasher::new(),
        }
    }

    fn finish(self) -> String {
        self.hasher.finalize().to_hex().to_string()
    }
}

impl<W: std::io::Write> std::io::Write for HashingWriter<W> {
    fn write(&mut self, buffer: &[u8]) -> std::io::Result<usize> {
        let written = self.inner.write(buffer)?;
        self.hasher.update(&buffer[..written]);
        Ok(written)
    }

    fn flush(&mut self) -> std::io::Result<()> {
        self.inner.flush()
    }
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
