use crate::workspace_read::{CandidateOpenError, WalkCursor, WorkspaceReadRoot};
use anyhow::{Context as _, Result};
use feanorfs_common::FileState;
use std::collections::{HashMap, HashSet};
use std::fs;
use std::io::{Read as _, Seek as _};
use std::path::Path;
use std::sync::OnceLock;

use super::walker::{
    build_ignore_matcher, build_workspace_walker_with_cursor, path_under_skipped_subtree,
    portable_mode, portable_rel_path, SharedCursor,
};
use super::{CacheEntry, ClientDb};

static WARNED_LEGACY_PASSWORD_SCAN: OnceLock<()> = OnceLock::new();

/// True when `relative` is skipped by the same policy the walker applies:
/// hard excludes, the ignore matcher (including ancestor directory patterns),
/// or a valid CACHEDIR.TAG / linked Git worktree ancestor.
fn path_is_policy_excluded(
    cursor: &SharedCursor,
    relative: &str,
    ignores: &Option<ignore::gitignore::Gitignore>,
) -> bool {
    let relative_path = Path::new(relative);
    if super::walker::is_always_excluded(relative_path) {
        return true;
    }
    if path_under_skipped_subtree(&mut cursor.lock(), relative_path) {
        return true;
    }
    let Some(matcher) = ignores.as_ref() else {
        return false;
    };
    if matcher.matched(relative, false).is_ignore() {
        return true;
    }
    // The walker prunes ignored directories before descending, so descendant
    // files never reach the matcher. Replicate that: a directory pattern like
    // `out/` excludes every ancestor chain member beneath the workspace root.
    let mut ancestor = relative_path.parent();
    while let Some(directory) = ancestor {
        if !directory.as_os_str().is_empty() && matcher.matched(directory, true).is_ignore() {
            return true;
        }
        ancestor = directory.parent();
    }
    false
}

pub async fn scan_local_directory(
    base_path: &Path,
    db: &ClientDb,
    password: Option<&str>,
) -> Result<HashMap<String, FileState>> {
    scan_local_directory_with_opts(base_path, db, password, false).await
}

pub async fn scan_local_directory_with_opts(
    base_path: &Path,
    db: &ClientDb,
    password: Option<&str>,
    no_default_ignores: bool,
) -> Result<HashMap<String, FileState>> {
    scan_local_directory_with_policy(base_path, db, password, no_default_ignores, None).await
}

/// Scan with optional in-memory workspace ignore rules.
///
/// This exists for safe join preview: the receiver can classify its files
/// under the encrypted mirror policy before saving it in global state.
pub async fn scan_local_directory_with_policy(
    base_path: &Path,
    db: &ClientDb,
    password: Option<&str>,
    no_default_ignores: bool,
    ignore_policy: Option<&str>,
) -> Result<HashMap<String, FileState>> {
    let (files, _) = scan(base_path, db, password, no_default_ignores, ignore_policy).await?;
    Ok(files)
}

/// Ordinary scan plus the sorted symlinks it skipped, from one walk.
pub async fn scan_local_directory_with_symlinks(
    base_path: &Path,
    db: &ClientDb,
    password: Option<&str>,
) -> Result<(HashMap<String, FileState>, Vec<String>)> {
    scan(base_path, db, password, false, None).await
}

async fn scan(
    base_path: &Path,
    db: &ClientDb,
    password: Option<&str>,
    no_default_ignores: bool,
    ignore_policy: Option<&str>,
) -> Result<(HashMap<String, FileState>, Vec<String>)> {
    let read_root = WorkspaceReadRoot::open(base_path)
        .with_context(|| format!("open workspace scan root {}", base_path.display()))?;
    let cursor = SharedCursor::new(read_root);
    let mut cached_entries = db.get_cache_entries().await?;
    let mut cache_hits = HashSet::new();
    let mut disk_files = HashMap::new();
    let mut symlinks = Vec::new();
    let password = scan_password(password);

    for result in build_workspace_walker_with_cursor(
        base_path,
        no_default_ignores,
        ignore_policy,
        cursor.clone(),
    )
    .build()
    {
        let entry = result.context("walk workspace during directory scan")?;
        let file_type = entry.file_type().with_context(|| {
            format!(
                "inspect admitted workspace entry {}",
                entry.path().display()
            )
        })?;
        if !file_type.is_file() && !file_type.is_symlink() {
            continue;
        }
        let absolute = entry.path();
        let native_relative = absolute.strip_prefix(base_path).with_context(|| {
            format!(
                "derive native relative path for admitted workspace entry {}",
                absolute.display()
            )
        })?;
        let Some(relative) = native_relative.to_str() else {
            continue;
        };
        let Some(path) = portable_rel_path(relative) else {
            continue;
        };
        if file_type.is_symlink() {
            symlinks.push(path);
            continue;
        }
        let mut admitted = AdmittedFile::inspect(&cursor, native_relative)
            .with_context(|| format!("open admitted workspace file {path}"))?;
        let Observation {
            observed,
            cache_hit,
        } = observe_file(
            &mut admitted,
            cached_entries.get(&path),
            EncryptionContext {
                password,
                relative_path: &path,
            },
        )?;
        if cache_hit {
            cache_hits.insert(path.clone());
        }
        let Some(observed) = observed else {
            continue;
        };

        let (cache_entry, file_state) = observed_entry(path, observed);
        disk_files.insert(file_state.path.clone(), (cache_entry, file_state));
    }

    let projected_records = cached_entries.len().saturating_add(
        disk_files
            .keys()
            .filter(|path| !cached_entries.contains_key(*path))
            .count(),
    );
    let mut final_files = HashMap::new();
    let mut dirty_entries = Vec::new();
    let mut tombstone_paths = Vec::new();
    let ignores = build_ignore_matcher(base_path, no_default_ignores, ignore_policy);
    for (path, cached) in cached_entries.drain() {
        if !disk_files.contains_key(&path) {
            // An existing tombstone keeps projecting a deletion even once its
            // path becomes excluded: freezing it would publish a live entry
            // whose bytes are gone from disk.
            let excluded =
                cached.deleted_at.is_none() && path_is_policy_excluded(&cursor, &path, &ignores);
            if excluded {
                // Previously-tracked path is now skipped by an ignore rule, a
                // CACHEDIR.TAG, or a linked worktree. Freeze it: report the
                // cached state unchanged so the remote copy survives and
                // nothing is re-downloaded, and never tombstone a path that
                // still exists on disk.
                final_files.insert(
                    path.clone(),
                    FileState {
                        path,
                        hash: cached.encrypted_hash,
                        size: cached.size,
                        mtime: cached.server_mtime,
                        deleted: false,
                        mode: cached.mode,
                    },
                );
                continue;
            }
            let tombstone_mtime = cached
                .deleted_at
                .unwrap_or_else(|| cached.server_mtime.max(cached.mtime).saturating_add(1));
            if cached.deleted_at.is_none() {
                let mut tombstone = cached.clone();
                tombstone.deleted_at = Some(tombstone_mtime);
                dirty_entries.push(tombstone);
            }
            tombstone_paths.push(path.clone());
            final_files.insert(
                path.clone(),
                FileState {
                    path,
                    hash: cached.encrypted_hash,
                    size: cached.size,
                    mtime: tombstone_mtime,
                    deleted: true,
                    mode: cached.mode,
                },
            );
        }
    }
    for (path, (cache_entry, file_state)) in disk_files {
        if !cache_hits.contains(&path) {
            dirty_entries.push(cache_entry);
        }
        final_files.insert(path, file_state);
    }
    // Tombstones are cleared only after a successful push, so a pass that
    // cannot persist its scan would never shrink state again. At the record
    // cap, drop persisted tombstones; this pass still reports the deletions.
    // ponytail: evicts every tombstone at the cap; a format-v<3 pass that
    // then fails forgets those deletes and the hub copy returns on next sync.
    if projected_records > crate::state::MAX_LOCAL_STATE_RECORDS && !tombstone_paths.is_empty() {
        tracing::warn!(
            "Local state reached {} records; dropping {} deletion records so sync can continue",
            projected_records,
            tombstone_paths.len()
        );
        dirty_entries.retain(|entry| entry.deleted_at.is_none());
        db.apply_cache_changes(&dirty_entries, &tombstone_paths)
            .await?;
    } else if !dirty_entries.is_empty() {
        db.bulk_upsert_cache_entries(&dirty_entries).await?;
    }
    symlinks.sort_unstable();
    symlinks.dedup();
    Ok((final_files, symlinks))
}

fn scan_password(password: Option<&str>) -> &str {
    password.unwrap_or_else(|| {
        WARNED_LEGACY_PASSWORD_SCAN.get_or_init(|| {
            tracing::warn!(
                "No E2EE password set. Using insecure legacy default for directory scan."
            );
        });
        feanorfs_common::LEGACY_DEFAULT_PASSWORD
    })
}

/// One inspected file's verdict, judged identically by both scans.
struct Observation {
    /// `None` means the file changed while it was read: keep whatever the
    /// cache held rather than reporting unstable bytes.
    observed: Option<ObservedFile>,
    cache_hit: bool,
}

fn observe_file(
    admitted: &mut AdmittedFile<'_>,
    cached: Option<&CacheEntry>,
    encryption: EncryptionContext<'_>,
) -> Result<Observation> {
    let Some(cached) = cached else {
        return Ok(Observation {
            observed: admitted.hash_stable(encryption)?,
            cache_hit: false,
        });
    };
    let metadata = admitted.metadata;
    // A tombstoned entry that reappears on disk with the identical
    // mtime/size (rsync -a, cp -p, backup restore) must still have
    // its `deleted_at` cleared: hashes stay valid, but a stale
    // tombstone later makes hydrate/cat/predictive hydration treat
    // the live file as deleted.
    let tombstoned = cached.deleted_at.is_some();
    if cached.hydrated && cached.size == metadata.size && cached.mtime == metadata.mtime {
        #[cfg(unix)]
        let observed_mode = metadata.mode;
        #[cfg(not(unix))]
        let observed_mode = cached.mode;
        return Ok(Observation {
            cache_hit: cached.mode == observed_mode && !tombstoned,
            observed: Some(ObservedFile::cached(
                cached,
                metadata.size,
                metadata.mtime,
                observed_mode,
                true,
            )),
        });
    }
    if !cached.hydrated && !tombstoned {
        return Ok(Observation {
            cache_hit: true,
            observed: Some(ObservedFile::cached(
                cached,
                cached.size,
                cached.mtime,
                cached.mode,
                false,
            )),
        });
    }
    match admitted.hash_stable(encryption)? {
        Some(observed) => Ok(Observation {
            observed: Some({
                #[cfg(unix)]
                {
                    observed
                }
                #[cfg(not(unix))]
                {
                    ObservedFile {
                        mode: cached.mode,
                        ..observed
                    }
                }
            }),
            cache_hit: false,
        }),
        None => Ok(Observation {
            cache_hit: true,
            observed: Some(ObservedFile::cached(
                cached,
                cached.size,
                cached.mtime,
                cached.mode,
                cached.hydrated,
            )),
        }),
    }
}

/// The cache row and portable state one observed file produces.
fn observed_entry(path: String, observed: ObservedFile) -> (CacheEntry, FileState) {
    let cache_entry = CacheEntry {
        path: path.clone(),
        plaintext_hash: observed.plaintext_hash,
        encrypted_hash: observed.encrypted_hash.clone(),
        size: observed.size,
        mtime: observed.mtime,
        server_mtime: observed.server_mtime,
        mode: observed.mode,
        hydrated: observed.hydrated,
        deleted_at: None,
    };
    let file_state = FileState {
        path,
        hash: observed.encrypted_hash,
        size: observed.size,
        mtime: observed.server_mtime,
        deleted: false,
        mode: observed.mode,
    };
    (cache_entry, file_state)
}

/// The state a cached row projects without touching disk.
fn cached_file_state(path: &str, cached: &CacheEntry) -> FileState {
    FileState {
        path: path.to_owned(),
        hash: cached.encrypted_hash.clone(),
        size: cached.size,
        mtime: cached.deleted_at.unwrap_or(cached.server_mtime),
        deleted: cached.deleted_at.is_some(),
        mode: cached.mode,
    }
}

/// True when the no-follow inspection failed because the path is gone.
fn error_is_missing(error: &anyhow::Error) -> bool {
    error.chain().any(|cause| {
        cause
            .downcast_ref::<CandidateOpenError>()
            .is_some_and(|kind| matches!(kind, CandidateOpenError::NotFound(_)))
    })
}

impl ClientDb {
    /// Incremental scan of one watcher burst: re-inspects only `dirty_paths`
    /// and seeds everything else from the cache.
    ///
    /// `None` means the caller must run a full [`scan_local_directory`]: the
    /// cache is unseeded (nothing to seed from), the burst is empty, or a
    /// dirty path is a directory, a symlink, unreadable, or now excluded, so
    /// its subtree could hide changes the burst never named.
    pub(crate) async fn scan_dirty_paths(
        &self,
        base_path: &Path,
        password: Option<&str>,
        dirty_paths: &[String],
    ) -> Result<Option<HashMap<String, FileState>>> {
        if dirty_paths.is_empty() {
            return Ok(None);
        }
        let cached_entries = self.get_cache_entries().await?;
        if cached_entries.is_empty() {
            return Ok(None);
        }
        let read_root = WorkspaceReadRoot::open(base_path)
            .with_context(|| format!("open workspace scan root {}", base_path.display()))?;
        let cursor = SharedCursor::new(read_root);
        let password = scan_password(password);
        let ignores = build_ignore_matcher(base_path, false, None);

        // Every cached row keeps projecting what it held; the burst below
        // replaces only the paths it names.
        let mut files = HashMap::with_capacity(cached_entries.len());
        for (path, cached) in &cached_entries {
            files.insert(path.clone(), cached_file_state(path, cached));
        }

        let mut upserts = Vec::new();
        let mut tombstone_paths = Vec::new();
        let mut seen = HashSet::new();
        for dirty in dirty_paths {
            // The walker's spelling is the cache key; the watcher's spelling
            // is the native path to open (macOS reports decomposed names).
            let Some(path) = portable_rel_path(dirty) else {
                return Ok(None);
            };
            if !seen.insert(path.clone()) {
                continue;
            }
            let cached = cached_entries.get(&path);
            if path_is_policy_excluded(&cursor, &path, &ignores) {
                // A full scan freezes a newly excluded path instead of
                // tombstoning it, and an excluded subtree may hide entries.
                return Ok(None);
            }
            let mut admitted = match AdmittedFile::inspect(&cursor, Path::new(dirty)) {
                Ok(admitted) => admitted,
                Err(error) if error_is_missing(&error) => {
                    if let Some(cached) = cached.filter(|entry| entry.deleted_at.is_none()) {
                        let tombstone_mtime =
                            cached.server_mtime.max(cached.mtime).saturating_add(1);
                        let mut tombstone = cached.clone();
                        tombstone.deleted_at = Some(tombstone_mtime);
                        upserts.push(tombstone);
                        tombstone_paths.push(path.clone());
                        files.insert(
                            path.clone(),
                            FileState {
                                path,
                                hash: cached.encrypted_hash.clone(),
                                size: cached.size,
                                mtime: tombstone_mtime,
                                deleted: true,
                                mode: cached.mode,
                            },
                        );
                    }
                    continue;
                }
                // A directory, symlink, or unreadable path may hide entries.
                Err(_) => return Ok(None),
            };
            let Observation {
                observed,
                cache_hit,
            } = observe_file(
                &mut admitted,
                cached,
                EncryptionContext {
                    password,
                    relative_path: &path,
                },
            )?;
            let Some(observed) = observed else {
                continue;
            };
            let (cache_entry, file_state) = observed_entry(path, observed);
            if !cache_hit {
                upserts.push(cache_entry);
            }
            files.insert(file_state.path.clone(), file_state);
        }

        // Same record cap as the full scan: at the cap, deletion rows are
        // dropped so state cannot deadlock above the limit.
        if files.len() > crate::state::MAX_LOCAL_STATE_RECORDS && !tombstone_paths.is_empty() {
            tracing::warn!(
                "Local state reached {} records; dropping {} deletion records so sync can continue",
                files.len(),
                tombstone_paths.len()
            );
            upserts.retain(|entry| entry.deleted_at.is_none());
            self.apply_cache_changes(&upserts, &tombstone_paths).await?;
        } else if !upserts.is_empty() {
            self.bulk_upsert_cache_entries(&upserts).await?;
        }
        Ok(Some(files))
    }
}

/// Module-level entry point for a dirty-path scan. The sync pass reaches the
/// same work through [`ClientDb::scan_dirty_paths`] because this module is
/// private to `local`; the password-less form keeps the legacy-default
/// behaviour of [`scan_local_directory`].
#[allow(dead_code)]
pub async fn scan_dirty_paths(
    base_path: &Path,
    db: &ClientDb,
    dirty_paths: &[String],
) -> Result<Option<HashMap<String, FileState>>> {
    db.scan_dirty_paths(base_path, None, dirty_paths).await
}

/// One file's refreshed state, from cache or disk.
struct ObservedFile {
    plaintext_hash: String,
    encrypted_hash: String,
    size: u64,
    mtime: i64,
    server_mtime: i64,
    mode: u32,
    hydrated: bool,
}

/// One walked file. Unchanged files are recognized from no-follow metadata
/// alone; a file is opened only when its bytes must be read, and everything
/// derived from those bytes uses metadata of that same descriptor.
struct AdmittedFile<'a> {
    cursor: &'a SharedCursor,
    relative: &'a Path,
    metadata: DiskMetadata,
    opened: Option<fs::File>,
}

impl<'a> AdmittedFile<'a> {
    fn inspect(cursor: &'a SharedCursor, relative: &'a Path) -> Result<Self> {
        let (metadata, opened) = DiskMetadata::inspect(&mut cursor.lock(), relative)?;
        Ok(Self {
            cursor,
            relative,
            metadata,
            opened,
        })
    }

    fn hash_stable(&mut self, encryption: EncryptionContext<'_>) -> Result<Option<ObservedFile>> {
        let mut file = match self.opened.take() {
            Some(file) => file,
            None => {
                let file = self
                    .cursor
                    .lock()
                    .open_regular(self.relative)
                    .with_context(|| {
                        format!("open admitted workspace file {}", encryption.relative_path)
                    })?;
                self.metadata = DiskMetadata::read(&file)?;
                file
            }
        };
        hash_stable_file(&mut file, encryption, self.metadata)
    }
}

#[derive(Clone, Copy)]
struct DiskMetadata {
    size: u64,
    mtime: i64,
    mode: u32,
}

impl DiskMetadata {
    /// Metadata of one regular file, plus the descriptor on platforms that
    /// must open it to inspect it without following links.
    fn inspect(cursor: &mut WalkCursor, relative: &Path) -> Result<(Self, Option<fs::File>)> {
        #[cfg(unix)]
        {
            let stat = cursor.stat_regular(relative)?;
            let metadata = Self {
                size: u64::try_from(stat.st_size).context("negative file size")?,
                mtime: stat_millis(&stat),
                mode: u32::from(stat.st_mode & 0o111 != 0),
            };
            Ok((metadata, None))
        }
        #[cfg(not(unix))]
        {
            let file = cursor.open_regular(relative)?;
            Ok((Self::read(&file)?, Some(file)))
        }
    }

    fn read(file: &fs::File) -> Result<Self> {
        let metadata = file.metadata()?;
        Ok(Self {
            size: metadata.len(),
            mtime: modified_millis(&metadata),
            mode: portable_mode(&metadata),
        })
    }
}

#[derive(Clone, Copy)]
struct EncryptionContext<'a> {
    password: &'a str,
    relative_path: &'a str,
}

impl ObservedFile {
    fn cached(entry: &CacheEntry, size: u64, mtime: i64, mode: u32, hydrated: bool) -> Self {
        Self {
            plaintext_hash: entry.plaintext_hash.clone(),
            encrypted_hash: entry.encrypted_hash.clone(),
            size,
            mtime,
            server_mtime: entry.server_mtime,
            mode,
            hydrated,
        }
    }
}

fn hash_stable_file(
    file: &mut fs::File,
    encryption: EncryptionContext<'_>,
    expected: DiskMetadata,
) -> Result<Option<ObservedFile>> {
    if crate::large_file::uses_chunk_transport(expected.size) {
        let fingerprint = crate::large_file::fingerprint_opened(
            file,
            encryption.password,
            encryption.relative_path,
        )?;
        let observed = DiskMetadata::read(file)?;
        if observed.size != expected.size || observed.mtime != expected.mtime {
            return Ok(None);
        }
        return Ok(Some(ObservedFile {
            plaintext_hash: fingerprint.plaintext_hash,
            encrypted_hash: fingerprint.encrypted_hash,
            size: expected.size,
            mtime: expected.mtime,
            server_mtime: expected.mtime,
            mode: expected.mode,
            hydrated: true,
        }));
    }

    file.rewind()
        .with_context(|| format!("rewind workspace file {}", encryption.relative_path))?;
    let capacity =
        usize::try_from(expected.size).context("small file size exceeds address space")?;
    let mut bytes = Vec::with_capacity(capacity);
    {
        let mut capped = file
            .by_ref()
            .take(crate::large_file::CHUNK_THRESHOLD_BYTES.saturating_add(1));
        capped
            .read_to_end(&mut bytes)
            .with_context(|| format!("read workspace file {}", encryption.relative_path))?;
    }
    let observed = DiskMetadata::read(file)?;
    if observed.size != expected.size
        || observed.mtime != expected.mtime
        || bytes.len() as u64 != expected.size
    {
        return Ok(None);
    }
    let plaintext_hash = feanorfs_common::hash_bytes(&bytes);
    let encrypted =
        feanorfs_common::pack_bytes(&bytes, encryption.password, encryption.relative_path)?;
    Ok(Some(ObservedFile {
        plaintext_hash,
        encrypted_hash: feanorfs_common::hash_bytes(&encrypted),
        size: expected.size,
        mtime: expected.mtime,
        server_mtime: expected.mtime,
        mode: expected.mode,
        hydrated: true,
    }))
}

/// Must agree with [`modified_millis`]: a difference would rehash every file.
#[cfg(unix)]
#[allow(clippy::unnecessary_cast)] // `stat` field widths differ by platform
fn stat_millis(stat: &libc::stat) -> i64 {
    let seconds = stat.st_mtime as i64;
    if seconds < 0 {
        return 0;
    }
    seconds
        .saturating_mul(1000)
        .saturating_add(stat.st_mtime_nsec as i64 / 1_000_000)
}

fn modified_millis(metadata: &fs::Metadata) -> i64 {
    metadata
        .modified()
        .ok()
        .and_then(|time| time.duration_since(std::time::UNIX_EPOCH).ok())
        .map(|duration| i64::try_from(duration.as_millis()).unwrap_or(i64::MAX))
        .unwrap_or(0)
}

#[cfg(test)]
mod tests {
    use super::{scan_dirty_paths, scan_local_directory, ClientDb};
    use std::fs;
    use std::path::Path;

    const PASSWORD: &str = "test-key";

    async fn seed_db(root: &Path) -> (tempfile::TempDir, ClientDb) {
        let state = tempfile::tempdir().expect("create scan state");
        let db = ClientDb::new(state.path())
            .await
            .expect("create scanner DB");
        scan_local_directory(root, &db, Some(PASSWORD))
            .await
            .expect("seed cache with a full scan");
        (state, db)
    }

    fn dirty(paths: &[&str]) -> Vec<String> {
        paths.iter().map(|path| (*path).to_owned()).collect()
    }

    #[tokio::test]
    async fn dirty_scan_converges_with_a_full_scan_on_edit_add_and_delete() {
        let workspace = tempfile::tempdir().expect("create workspace");
        let root = workspace.path();
        fs::write(root.join("keep.txt"), b"keep").expect("write keep");
        fs::write(root.join("edit.txt"), b"before").expect("write edit");
        fs::write(root.join("gone.txt"), b"gone").expect("write gone");
        let (_state, db) = seed_db(root).await;
        let seeded_edit = scan_local_directory(root, &db, Some(PASSWORD))
            .await
            .expect("read seeded cache")["edit.txt"]
            .hash
            .clone();

        fs::write(root.join("edit.txt"), b"after!").expect("edit file");
        fs::write(root.join("added.txt"), b"added").expect("add file");
        fs::remove_file(root.join("gone.txt")).expect("delete file");

        let dirty_files = db
            .scan_dirty_paths(
                root,
                Some(PASSWORD),
                &dirty(&["edit.txt", "added.txt", "gone.txt"]),
            )
            .await
            .expect("dirty scan")
            .expect("a file-only burst scans incrementally");

        let full = scan_local_directory(root, &db, Some(PASSWORD))
            .await
            .expect("full scan");
        assert_eq!(dirty_files, full, "dirty view must match the full scan");
        assert_ne!(
            dirty_files["edit.txt"].hash, seeded_edit,
            "the edited file must be rehashed"
        );
        assert!(dirty_files.contains_key("added.txt"));
        assert!(
            dirty_files["gone.txt"].deleted,
            "the deletion is a tombstone"
        );
        assert!(!dirty_files["keep.txt"].deleted);
    }

    #[tokio::test]
    async fn dirty_scan_defers_ambiguous_bursts_to_the_full_scan() {
        let workspace = tempfile::tempdir().expect("create workspace");
        let root = workspace.path();
        fs::write(root.join("a.txt"), b"a").expect("write a");
        let state = tempfile::tempdir().expect("create scan state");
        let db = ClientDb::new(state.path())
            .await
            .expect("create scanner DB");

        // An unseeded cache has nothing to seed the untouched entries from.
        assert!(db
            .scan_dirty_paths(root, Some(PASSWORD), &dirty(&["a.txt"]))
            .await
            .expect("dirty scan")
            .is_none());
        scan_local_directory(root, &db, Some(PASSWORD))
            .await
            .expect("seed cache");

        // An empty burst names no change.
        assert!(db
            .scan_dirty_paths(root, Some(PASSWORD), &[])
            .await
            .expect("dirty scan")
            .is_none());

        // A directory mutation can hide subtree entries.
        fs::create_dir_all(root.join("src/deep")).expect("create directory");
        fs::write(root.join("src/deep/main.rs"), b"fn main() {}").expect("write nested");
        assert!(db
            .scan_dirty_paths(root, Some(PASSWORD), &dirty(&["src"]))
            .await
            .expect("dirty scan")
            .is_none());

        // A newly excluded path must go through the freeze policy of the scan.
        fs::create_dir_all(root.join("target/debug")).expect("create build tree");
        fs::write(root.join("target/debug/object.o"), b"obj").expect("write build output");
        assert!(db
            .scan_dirty_paths(root, Some(PASSWORD), &dirty(&["target/debug/object.o"]))
            .await
            .expect("dirty scan")
            .is_none());

        // Spellings the scan would never store are refused, not joined.
        for unsafe_path in ["/etc/passwd", "../escape.txt", ""] {
            assert!(db
                .scan_dirty_paths(root, Some(PASSWORD), &dirty(&[unsafe_path]))
                .await
                .expect("dirty scan")
                .is_none());
        }

        #[cfg(unix)]
        {
            std::os::unix::fs::symlink("a.txt", root.join("link.txt")).expect("create symlink");
            assert!(db
                .scan_dirty_paths(root, Some(PASSWORD), &dirty(&["link.txt"]))
                .await
                .expect("dirty scan")
                .is_none());
        }
    }

    #[tokio::test]
    async fn dirty_scan_ignores_untracked_missing_paths() {
        let workspace = tempfile::tempdir().expect("create workspace");
        let root = workspace.path();
        fs::write(root.join("a.txt"), b"a").expect("write a");
        let (_state, db) = seed_db(root).await;

        // The module-level entry point keeps the legacy-default contract.
        let files = scan_dirty_paths(root, &db, &dirty(&["ghost.txt"]))
            .await
            .expect("dirty scan")
            .expect("a burst naming an untracked path still scans incrementally");
        let full = scan_local_directory(root, &db, Some(PASSWORD))
            .await
            .expect("full scan");
        assert_eq!(files, full, "no tombstone for a path that never existed");
        assert!(!files.contains_key("ghost.txt"));
    }
}
