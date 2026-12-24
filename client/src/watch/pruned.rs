use feanorfs_agent_core::local::{build_workspace_walker, is_always_excluded, IgnoreRules};
use feanorfs_common::normalize_path;
use notify::{Event, EventKind, RecursiveMode, Watcher};
use std::collections::{BTreeSet, HashSet};
use std::path::{Path, PathBuf};
use std::time::Duration;

/// True when a path component is a FeanorFS temp file. The atomic-write and
/// large-file temp names are `.feanorfs-tmp-<pid>-<seq>-<attempt>` (numeric
/// segments only), so a real user file merely sharing the prefix is still
/// watched.
fn is_feanorfs_temp_component(part: &str) -> bool {
    part.strip_prefix(".feanorfs-tmp-").is_some_and(|rest| {
        !rest.is_empty()
            && rest
                .split('-')
                .all(|segment| !segment.is_empty() && segment.bytes().all(|b| b.is_ascii_digit()))
    })
}

fn path_warrants_sync(path: &Path) -> bool {
    let Some(path_str) = path.to_str() else {
        return false;
    };
    let normalized = normalize_path(path_str);
    let ignored_component = normalized.split('/').any(|part| {
        matches!(part, ".feanorfs" | ".feanorfsignore" | ".git" | ".jj")
            || is_feanorfs_temp_component(part)
    });
    !ignored_component
}

pub fn event_paths_warrant_sync(paths: &[PathBuf]) -> bool {
    paths.iter().any(|path| path_warrants_sync(path))
}

/// Applies workspace ignore rules to event paths relative to the watched
/// root. This is required for agent worktrees stored below the private
/// `~/.feanorfs` state directory: the private ancestor is not part of the
/// worktree and must not cause every legitimate child event to be ignored.
pub fn event_paths_warrant_sync_under(root: &Path, paths: &[PathBuf]) -> bool {
    paths.iter().any(|path| {
        let relative = path.strip_prefix(root).unwrap_or(path);
        path_warrants_sync(relative)
    })
}

pub fn event_warrants_sync(event: &Event) -> bool {
    !matches!(event.kind, EventKind::Access(_)) && event_paths_warrant_sync(&event.paths)
}

pub fn event_warrants_sync_under(event: &Event, root: &Path) -> bool {
    !matches!(event.kind, EventKind::Access(_))
        && event_paths_warrant_sync_under(root, &event.paths)
}

/// Whether an event can change what a scan reports. Rescan notices mean the
/// operating system dropped events, below the named directory if there is one.
pub fn event_can_change_scan(event: &Event, root: &Path, rules: &mut IgnoreRules) -> bool {
    if event.need_rescan() {
        return !rescan_is_ignored(event, root, rules);
    }
    event_warrants_sync_under(event, root) && !event.paths.iter().all(|path| rules.ignores(path))
}

/// macOS names the directory whose events it dropped. A large build is enough
/// to cause that, and a scan would never look inside an ignored one.
fn rescan_is_ignored(event: &Event, root: &Path, rules: &mut IgnoreRules) -> bool {
    !event.paths.is_empty()
        && event.paths.iter().all(|path| {
            path.strip_prefix(root).is_ok_and(|relative| {
                !relative.as_os_str().is_empty()
                    && (!path_warrants_sync(relative) || rules.ignores(path))
            })
        })
}

/// Projects one filesystem event onto what the watcher must do: nothing, the
/// normalized workspace-relative paths that changed, or a full rescan when the
/// event cannot name its changes (rescan notice, unrecognized path spelling).
pub(crate) fn event_watch_signal(
    event: &Event,
    root: &Path,
    rules: &mut IgnoreRules,
) -> Option<WatchSignal> {
    if event.need_rescan() {
        return (!rescan_is_ignored(event, root, rules)).then_some(WatchSignal::FullRescan);
    }
    if matches!(event.kind, EventKind::Access(_)) {
        return None;
    }
    let mut dirty = BTreeSet::new();
    for path in &event.paths {
        let Ok(relative) = path.strip_prefix(root) else {
            // A spelling the root does not cover: let the scan decide.
            return Some(WatchSignal::FullRescan);
        };
        if relative.as_os_str().is_empty() || !path_warrants_sync(relative) || rules.ignores(path) {
            continue;
        }
        if let Some(text) = relative.to_str() {
            dirty.insert(normalize_path(text));
        }
    }
    (!dirty.is_empty()).then(|| WatchSignal::DirtyPaths(dirty.into_iter().collect()))
}

/// Paths a coalesced signal authorizes for a targeted scan. `FullRescan`
/// (dropped events, overflow, watch errors) must scan everything.
pub(crate) fn dirty_scan_paths(signal: &WatchSignal) -> Option<&[String]> {
    match signal {
        WatchSignal::DirtyPaths(paths) => Some(paths),
        WatchSignal::FullRescan => None,
    }
}

/// Longest burst of unique dirty paths kept per debounce window. A larger
/// burst collapses to a full rescan instead of an unbounded set.
pub const MAX_DIRTY_PATHS: usize = 256;

/// What one debounce window asks the watcher to do. `DirtyPaths` names the
/// unique normalized workspace-relative changes the events reported;
/// `FullRescan` means the events could not name them (rescan notice, watch
/// error, path overflow).
#[derive(Debug, Clone, PartialEq, Eq)]
pub enum WatchSignal {
    DirtyPaths(Vec<String>),
    FullRescan,
}

/// Merges every signal of one debounce burst into one bounded set of unique
/// normalized paths.
#[derive(Debug, Default)]
pub(crate) struct DirtyCoalescer {
    paths: BTreeSet<String>,
    full_rescan: bool,
}

impl DirtyCoalescer {
    pub(crate) fn push(&mut self, signal: WatchSignal) {
        if self.full_rescan {
            return;
        }
        match signal {
            WatchSignal::DirtyPaths(paths) => {
                self.paths.extend(paths);
                if self.paths.len() > MAX_DIRTY_PATHS {
                    self.full_rescan = true;
                    self.paths.clear();
                }
            }
            WatchSignal::FullRescan => {
                self.full_rescan = true;
                self.paths.clear();
            }
        }
    }

    pub(crate) fn into_signal(self) -> WatchSignal {
        if self.full_rescan {
            WatchSignal::FullRescan
        } else {
            WatchSignal::DirtyPaths(self.paths.into_iter().collect())
        }
    }
}

/// Sleeps out one debounce window, then merges everything queued after the
/// first signal into one coalesced signal. A burst that keeps arriving is
/// capped at 500 ms so a caller never waits on silence that never comes.
#[cfg(test)]
pub(crate) async fn coalesce_watch_burst(
    first: WatchSignal,
    rx: &mut tokio::sync::mpsc::Receiver<WatchSignal>,
    delay: Duration,
) -> WatchSignal {
    coalesce_watch_burst_bounded(first, rx, delay, delay.max(Duration::from_millis(500))).await
}

/// Adaptive bounded coalescing: a lone change settles after one `quiet`
/// window, while a burst that keeps arriving faster than `quiet` is flushed
/// at `max_wait` (draining whatever is already queued) instead of waiting for
/// a silence that may never arrive.
pub(crate) async fn coalesce_watch_burst_bounded(
    first: WatchSignal,
    rx: &mut tokio::sync::mpsc::Receiver<WatchSignal>,
    quiet: Duration,
    max_wait: Duration,
) -> WatchSignal {
    let mut coalescer = DirtyCoalescer::default();
    coalescer.push(first);
    if quiet.is_zero() || max_wait.is_zero() {
        drain_ready(rx, &mut coalescer);
        return coalescer.into_signal();
    }
    let deadline = tokio::time::Instant::now() + max_wait;
    // Settle for one quiet window first, so a lone save is dispatched
    // promptly; a burst still arriving extends the wait up to the cap.
    tokio::time::sleep(quiet.min(max_wait)).await;
    if !drain_ready(rx, &mut coalescer) {
        // Nothing followed the first signal within `quiet`: the burst ended.
        return coalescer.into_signal();
    }
    loop {
        let now = tokio::time::Instant::now();
        if now >= deadline {
            drain_ready(rx, &mut coalescer);
            break;
        }
        match tokio::time::timeout(quiet.min(deadline - now), rx.recv()).await {
            Ok(Some(signal)) => {
                coalescer.push(signal);
                drain_ready(rx, &mut coalescer);
            }
            Ok(None) | Err(_) => break,
        }
    }
    coalescer.into_signal()
}

/// Moves every already-queued signal into the coalescer, reporting whether it
/// drained anything.
fn drain_ready(
    rx: &mut tokio::sync::mpsc::Receiver<WatchSignal>,
    coalescer: &mut DirtyCoalescer,
) -> bool {
    let mut drained = false;
    while let Ok(signal) = rx.try_recv() {
        coalescer.push(signal);
        drained = true;
    }
    drained
}

/// The notify calls the pruner needs, so registration is testable without a
/// real operating-system watcher.
pub(crate) trait WatchRegistrar {
    fn register(&mut self, path: &Path, mode: RecursiveMode) -> notify::Result<()>;
    fn unregister(&mut self, path: &Path) -> notify::Result<()>;
}

impl<W: Watcher> WatchRegistrar for W {
    fn register(&mut self, path: &Path, mode: RecursiveMode) -> notify::Result<()> {
        self.watch(path, mode)
    }

    fn unregister(&mut self, path: &Path) -> notify::Result<()> {
        self.unwatch(path)
    }
}

/// One non-recursive watch per non-ignored directory, so builds and installs
/// inside ignored trees never reach the watcher. Falls back to one recursive
/// watch on the root if any directory cannot be registered.
pub(crate) struct PrunedWatch {
    root: PathBuf,
    watched: HashSet<PathBuf>,
    recursive: bool,
}

impl PrunedWatch {
    pub(crate) fn new(root: &Path) -> Self {
        Self {
            root: root.to_path_buf(),
            watched: HashSet::new(),
            recursive: false,
        }
    }

    #[cfg(test)]
    pub(crate) fn is_recursive(&self) -> bool {
        self.recursive
    }

    /// Registers the root and every directory the scan descends into. Safe to
    /// call again: already-registered directories are skipped.
    pub(crate) fn register_all(
        &mut self,
        registrar: &mut impl WatchRegistrar,
    ) -> notify::Result<()> {
        if self.recursive {
            return Ok(());
        }
        let root = self.root.clone();
        self.register_dir(registrar, &root)?;
        for dir in workspace_watch_dirs(&self.root) {
            self.register_dir(registrar, &dir)?;
        }
        Ok(())
    }

    /// Registers watches for directories named by a dirty burst. A batch that
    /// only names files changes nothing; a new directory re-walks the tree so
    /// a directory moved in with its content is covered too.
    pub(crate) fn handle_signal(
        &mut self,
        registrar: &mut impl WatchRegistrar,
        rules: &mut IgnoreRules,
        signal: &WatchSignal,
    ) -> notify::Result<()> {
        match signal {
            WatchSignal::FullRescan => self.register_all(registrar),
            WatchSignal::DirtyPaths(paths) => {
                if self.recursive || !paths.iter().any(|path| self.is_new_directory(rules, path)) {
                    return Ok(());
                }
                self.register_all(registrar)
            }
        }
    }

    fn is_new_directory(&self, rules: &mut IgnoreRules, relative: &str) -> bool {
        let path = self.root.join(relative);
        // shortcut: a deleted-and-recreated watched directory is only
        // re-registered by a FullRescan; the periodic backstop still syncs it.
        path.is_dir()
            && !self.watched.contains(&path)
            && !(is_always_excluded(Path::new(relative)) || rules.ignores(&path))
    }

    fn register_dir(
        &mut self,
        registrar: &mut impl WatchRegistrar,
        dir: &Path,
    ) -> notify::Result<()> {
        if self.recursive || !self.watched.insert(dir.to_path_buf()) {
            return Ok(());
        }
        if let Err(error) = registrar.register(dir, RecursiveMode::NonRecursive) {
            self.watched.remove(dir);
            tracing::warn!("Directory watch failed, falling back to recursive: {error}");
            return self.watch_recursively(registrar);
        }
        Ok(())
    }

    /// Replaces every directory watch with one recursive watch on the root.
    /// Events from ignored trees then reach the callback, which drops them.
    pub(crate) fn watch_recursively(
        &mut self,
        registrar: &mut impl WatchRegistrar,
    ) -> notify::Result<()> {
        for dir in std::mem::take(&mut self.watched) {
            let _ = registrar.unregister(&dir);
        }
        let root = self.root.clone();
        registrar.register(&root, RecursiveMode::Recursive)?;
        self.recursive = true;
        Ok(())
    }
}

/// The directories the workspace scan descends into, in walker order. Reuses
/// the scanner's own walker so `DEFAULT_IGNORES`, custom rules, `CACHEDIR.TAG`
/// trees, and linked Git worktrees prune here exactly as they do in a scan.
fn workspace_watch_dirs(root: &Path) -> Vec<PathBuf> {
    build_workspace_walker(root, false)
        .build()
        .filter_map(|entry| entry.ok())
        .filter(|entry| entry.file_type().is_some_and(|kind| kind.is_dir()))
        .map(ignore::DirEntry::into_path)
        .collect()
}
