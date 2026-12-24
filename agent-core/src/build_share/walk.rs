//! Compares one group of build folders and shares what is identical.

use super::directory::{timestamp, Directory, Kind, Stamp};
use super::platform::{Sharer, Staging};
use super::{BuildFolder, BuildShareResult, Checked, CheckedFolders};
use std::ffi::{CStr, OsStr};
use std::hash::{DefaultHasher, Hash as _, Hasher as _};
use std::io::{Error, ErrorKind, Result};
use std::os::unix::ffi::OsStrExt as _;
use std::path::{Path, PathBuf};
use std::time::SystemTime;

/// In a measured 3.6 GB `node_modules/`, 5% of files reach this size and hold
/// 83% of the bytes.
const MIN_SHARED_BYTES: u64 = 16 * 1024;
/// ponytail: six distinct dependency sets per group; raise it if projects with
/// more diverging worktrees leave duplicates behind.
const MAX_REFERENCES: usize = 6;
/// A folder becomes a reference when at least this share of it is new.
const NEW_CONTENT_DIVISOR: u64 = 20;
const MAX_DIRECTORIES: usize = 2_000_000;
/// Installs and builds touch a directory within this distance of the root.
const FINGERPRINT_DEPTH: usize = 2;

/// What one folder contributed to the pass.
#[derive(Default)]
pub(super) struct Shared {
    pub files: u64,
    pub bytes: u64,
    pub busy: bool,
}

pub(super) enum Outcome {
    /// Handled now, or on its way with the current batch.
    Shared,
    Different,
    /// Still changing; a later pass tries again.
    Busy,
    Unsupported,
}

struct Reference {
    root: Directory,
    fingerprint: u64,
}

#[derive(Default)]
struct Comparison {
    bytes: u64,
    new_bytes: u64,
    busy: bool,
    unsupported: bool,
}

/// Returns false when the filesystem cannot share blocks.
pub(super) fn share_group(
    folders: &[BuildFolder],
    staging: &Staging,
    checked: &CheckedFolders,
    cutoff: SystemTime,
    result: &mut BuildShareResult,
    settled: &mut CheckedFolders,
) -> bool {
    let mut references: Vec<Reference> = Vec::new();
    for folder in folders {
        let path = folder.anchor.join(&folder.path);
        let opened = Directory::open(&folder.anchor)
            .and_then(|anchor| anchor.descend(&folder.path))
            .and_then(|root| {
                let fingerprint = fingerprint(&root)?;
                Ok(Reference { root, fingerprint })
            });
        let folder_state = match opened {
            Ok(opened) => opened,
            Err(error) => {
                tracing::debug!("skipping build folder {}: {error}", path.display());
                continue;
            }
        };
        if folder.read_only || references.is_empty() {
            if references.len() < MAX_REFERENCES {
                references.push(folder_state);
            }
            continue;
        }
        // Unchanged since it was last compared with the same references.
        let mut hasher = DefaultHasher::new();
        folder_state.fingerprint.hash(&mut hasher);
        for reference in &references {
            reference.fingerprint.hash(&mut hasher);
        }
        let key = path.to_string_lossy().into_owned();
        let fingerprint = hasher.finish();
        if let Some(previous) = checked
            .get(&key)
            .filter(|previous| previous.fingerprint == fingerprint)
        {
            settled.insert(key, *previous);
            if previous.reference {
                references.push(folder_state);
            }
            continue;
        }
        result.folders_checked += 1;
        let comparison =
            match share_folder(&folder_state.root, &references, staging, cutoff, result) {
                Ok(comparison) => comparison,
                Err(error) => {
                    tracing::warn!("sharing build folder {} stopped: {error}", path.display());
                    continue;
                }
            };
        if comparison.unsupported {
            return false;
        }
        let reference = references.len() < MAX_REFERENCES
            && comparison.new_bytes > comparison.bytes / NEW_CONTENT_DIVISOR;
        if !comparison.busy {
            settled.insert(
                key,
                Checked {
                    fingerprint,
                    reference,
                },
            );
        }
        if reference {
            references.push(folder_state);
        }
    }
    true
}

fn share_folder(
    target: &Directory,
    references: &[Reference],
    staging: &Staging,
    cutoff: SystemTime,
    result: &mut BuildShareResult,
) -> Result<Comparison> {
    let mut sharer = Sharer::new(target, staging);
    let comparison = compare_folder(&mut sharer, target, references, cutoff);
    // What was shared before an error still counts.
    let shared = sharer.finish();
    result.files_shared += shared.files;
    result.bytes_reclaimed += shared.bytes;
    let mut comparison = comparison?;
    comparison.busy |= shared.busy;
    Ok(comparison)
}

fn compare_folder(
    sharer: &mut Sharer,
    target: &Directory,
    references: &[Reference],
    cutoff: SystemTime,
) -> Result<Comparison> {
    let cutoff = timestamp(cutoff);
    let mut comparison = Comparison::default();
    let all = (0..references.len()).collect::<Vec<_>>();
    let mut pending = vec![(PathBuf::new(), all)];
    let mut visited = 0_usize;
    while let Some((relative, candidates)) = pending.pop() {
        visited += 1;
        if visited > MAX_DIRECTORIES {
            return Err(Error::other(format!(
                "more than {MAX_DIRECTORIES} directories"
            )));
        }
        let Ok(directory) = target.descend(&relative) else {
            continue;
        };
        // References without this directory cannot match anything below it.
        let (candidates, sources): (Vec<_>, Vec<_>) = candidates
            .into_iter()
            .filter_map(|index| {
                let source = references[index].root.descend(&relative).ok()?;
                Some((index, source))
            })
            .unzip();
        let quiet = Stamp::of(directory.file())?.older_than(cutoff);
        for (name, kind) in directory.entries()? {
            match kind {
                Kind::Directory => {
                    let name = OsStr::from_bytes(name.to_bytes());
                    pending.push((relative.join(name), candidates.clone()));
                }
                Kind::File => {
                    let Ok(stat) = directory.stat(&name) else {
                        continue;
                    };
                    let stamp = Stamp::new(&stat);
                    if stamp.size < MIN_SHARED_BYTES || !is_replaceable(&stat) {
                        continue;
                    }
                    comparison.bytes += stamp.size;
                    if !quiet || !stamp.older_than(cutoff) {
                        comparison.busy = true;
                        continue;
                    }
                    match share_file(sharer, &sources, &directory, &relative, &name, &stamp)? {
                        Outcome::Shared => {}
                        Outcome::Different => comparison.new_bytes += stamp.size,
                        Outcome::Busy => comparison.busy = true,
                        Outcome::Unsupported => {
                            comparison.unsupported = true;
                            return Ok(comparison);
                        }
                    }
                }
            }
        }
    }
    Ok(comparison)
}

/// Shares one file with the first reference holding the same content.
fn share_file(
    sharer: &mut Sharer,
    sources: &[Directory],
    directory: &Directory,
    relative: &Path,
    name: &CStr,
    stamp: &Stamp,
) -> Result<Outcome> {
    for source in sources {
        let Ok(stat) = source.stat(name) else {
            continue;
        };
        let candidate = Stamp::new(&stat);
        if stat.st_mode & libc::S_IFMT != libc::S_IFREG
            || candidate.size != stamp.size
            || candidate.device != stamp.device
            || candidate.inode == stamp.inode
        {
            continue;
        }
        match sharer.share(source, directory, relative, name, stamp) {
            Ok(Outcome::Different) => {}
            Ok(outcome) => return Ok(outcome),
            Err(error) if error.kind() == ErrorKind::StorageFull => return Err(error),
            // One protected, vanished, or unreadable file must not hold back
            // the others.
            Err(error) => tracing::debug!("cannot share {name:?}: {error}"),
        }
    }
    Ok(Outcome::Different)
}

/// Hard-linked files belong to another store, and files of other users cannot
/// keep their owner.
fn is_replaceable(stat: &libc::stat) -> bool {
    // SAFETY: `geteuid` has no preconditions.
    stat.st_nlink == 1 && stat.st_uid == unsafe { libc::geteuid() }
}

/// Cheap change marker over the directories near the top. A missed change only
/// postpones sharing until the next one.
fn fingerprint(root: &Directory) -> Result<u64> {
    let mut hasher = DefaultHasher::new();
    let mut pending = vec![(PathBuf::new(), 0_usize)];
    let mut entries = 0_u64;
    let mut combined = 0_u64;
    while let Some((relative, depth)) = pending.pop() {
        let Ok(directory) = root.descend(&relative) else {
            continue;
        };
        let stamp = Stamp::of(directory.file())?;
        let mut entry = DefaultHasher::new();
        (relative.as_os_str(), stamp.inode, stamp.modified).hash(&mut entry);
        // Listing order may differ between runs.
        combined ^= entry.finish();
        entries += 1;
        if depth < FINGERPRINT_DEPTH {
            for (name, kind) in directory.entries()? {
                if matches!(kind, Kind::Directory) {
                    let name = OsStr::from_bytes(name.to_bytes());
                    pending.push((relative.join(name), depth + 1));
                }
            }
        }
    }
    (entries, combined).hash(&mut hasher);
    Ok(hasher.finish())
}
