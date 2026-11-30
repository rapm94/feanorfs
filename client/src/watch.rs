use crate::api::ApiClient;
use crate::backoff::{BackoffGrowth, BackoffReset, ExponentialBackoff};
use crate::commands::do_sync_guarded_dirty;
use crate::local::ClientDb;
use crate::tray_state::{clear_watch_pid, is_paused, write_watch_pid};
use anyhow::Result;
use feanorfs_agent_core::local::{build_workspace_walker, is_always_excluded, IgnoreRules};
use feanorfs_common::normalize_path;
use notify::{Event, EventKind, RecursiveMode, Watcher};
use std::collections::{BTreeSet, HashSet};
use std::path::{Path, PathBuf};
use std::time::{Duration, Instant};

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
/// operating system dropped events and usually name no path.
pub fn event_can_change_scan(event: &Event, root: &Path, rules: &mut IgnoreRules) -> bool {
    event.need_rescan()
        || (event_warrants_sync_under(event, root)
            && !event.paths.iter().all(|path| rules.ignores(path)))
}

/// Projects one filesystem event onto what the watcher must do: nothing, the
/// normalized workspace-relative paths that changed, or a full rescan when the
/// event cannot name its changes (rescan notice, unrecognized path spelling).
fn event_watch_signal(event: &Event, root: &Path, rules: &mut IgnoreRules) -> Option<WatchSignal> {
    if event.need_rescan() {
        return Some(WatchSignal::FullRescan);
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

const IDLE_POLL_INTERVAL: Duration = Duration::from_secs(45);
const DEBOUNCE_INTERVAL: Duration = Duration::from_millis(500);
/// Longest a watcher trusts filesystem events and head waits alone. A pass is
/// a full scan, so this only covers events the operating system dropped.
const RESCAN_BACKSTOP: Duration = Duration::from_secs(600);

/// Watcher sync-retry backoff: base 5 s doubling from the first failure,
/// 300 s cap. Sequence (failures 0..): 0, 10, 20, 40, 80, 160, 300, 300, ...
const WATCH_BACKOFF: ExponentialBackoff =
    ExponentialBackoff::new(Duration::from_secs(5), Duration::from_secs(300))
        .with_growth(BackoffGrowth::DoublesFromFirstFailure)
        .with_reset(BackoffReset::Immediate);

/// Paths a coalesced signal authorizes for a targeted scan. `FullRescan`
/// (dropped events, overflow, watch errors) must scan everything.
fn dirty_scan_paths(signal: &WatchSignal) -> Option<&[String]> {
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

/// Sleeps out the debounce window, then merges everything queued after the
/// first signal into one coalesced signal.
async fn coalesce_watch_burst(
    first: WatchSignal,
    rx: &mut tokio::sync::mpsc::Receiver<WatchSignal>,
    delay: Duration,
) -> WatchSignal {
    let mut coalescer = DirtyCoalescer::default();
    coalescer.push(first);
    tokio::time::sleep(delay).await;
    while let Ok(signal) = rx.try_recv() {
        coalescer.push(signal);
    }
    coalescer.into_signal()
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
    fn is_recursive(&self) -> bool {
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
            return self.fall_back_to_recursive(registrar);
        }
        Ok(())
    }

    fn fall_back_to_recursive(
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

/// The last successful pass, which an idle window may rely on.
struct CompletedPass {
    finished: Instant,
    mirror_state: crate::commands::MirrorState,
    /// Format v3: every remote change moves the head. Legacy flat rows can
    /// change without it, so they keep the periodic pass.
    head_is_authoritative: bool,
}

impl CompletedPass {
    fn can_stand_in(&self) -> bool {
        self.head_is_authoritative && self.finished.elapsed() < RESCAN_BACKSTOP
    }
}

/// Borrowed per-workspace watcher identity shared by every sync attempt.
pub struct WatchTarget<'a> {
    pub api: &'a ApiClient,
    pub db: &'a ClientDb,
    pub dir: &'a Path,
    pub workspace_id: &'a str,
    pub password: Option<&'a str>,
}

pub async fn run_watch(target: WatchTarget<'_>, lazy: bool) -> Result<()> {
    let WatchTarget {
        api,
        db,
        dir: current_dir,
        workspace_id,
        password,
    } = target;
    tracing::info!("Starting watcher on {}", current_dir.display());
    println!("Starting change watcher on {}...", current_dir.display());
    let (tx, mut rx) = tokio::sync::mpsc::channel::<WatchSignal>(100);

    let tx_clone = tx.clone();
    let mut ignore_rules = IgnoreRules::load(current_dir);
    let mut event_rules = IgnoreRules::load(current_dir);
    let event_root = current_dir.to_path_buf();
    let mut watcher = notify::recommended_watcher(move |res: notify::Result<notify::Event>| {
        event_rules.refresh();
        // A watch error can hide changes, so it warrants a pass too.
        match res {
            Ok(event) => {
                if let Some(signal) = event_watch_signal(&event, &event_root, &mut event_rules) {
                    let _ = tx_clone.try_send(signal);
                }
            }
            Err(_) => {
                let _ = tx_clone.try_send(WatchSignal::FullRescan);
            }
        }
    })?;

    let mut pruned = PrunedWatch::new(current_dir);
    pruned.register_all(&mut watcher)?;
    write_watch_pid(current_dir);
    struct WatchPidGuard<'a>(&'a Path);
    impl Drop for WatchPidGuard<'_> {
        fn drop(&mut self) {
            clear_watch_pid(self.0);
        }
    }
    let _watch_guard = WatchPidGuard(current_dir);
    println!("Watching for changes... (Press Ctrl+C to stop)");

    let mut consecutive_errors = 0u32;
    let mut retry = SyncRetryGate::new();
    let mut dirty = true;
    // Reusable bounded head observer: a healthy hub wakes the watcher as soon
    // as the opaque head changes; the periodic window remains the recovery
    // backstop for unsupported hubs and transient transport failures.
    let mut head_observer = feanorfs_agent_core::HeadObserver::new(api, workspace_id);
    let mut last_pass: Option<CompletedPass> = None;

    println!("Performing initial sync...");
    if !is_paused(current_dir) {
        match sync_once(
            api,
            db,
            current_dir,
            workspace_id,
            password,
            "initial sync",
            false,
            lazy,
            None,
            &mut head_observer,
            &mut last_pass,
        )
        .await
        {
            Ok(applied) => {
                dirty = !applied;
                retry.noted_success();
            }
            Err(e) => {
                consecutive_errors = consecutive_errors.saturating_add(1);
                retry.noted_failure(consecutive_errors);
                publish_sync_failure(current_dir, db).await;
                tracing::error!("Initial sync failed: {:?}", e);
                eprintln!("Initial sync failed: {e:?}");
                eprintln!("Offline — changes will sync when the server is reachable.");
            }
        }
    } else {
        println!("Sync paused — skipping initial sync.");
    }

    // Backoff is a real wait before the next attempt, not a permanent skip:
    // the old `if backoff > 0 { continue }` gate meant one failed sync (a
    // transient hub restart, an offline laptop) permanently silenced the
    // watcher — it kept refreshing `watch.pid` every poll so the tray still
    // reported "watching", but no sync ever ran again.
    loop {
        let paused = is_paused(current_dir);
        dirty |= paused;
        let previous_head = head_observer.known().map(str::to_owned);
        tokio::select! {
            maybe = rx.recv() => {
                let Some(first) = maybe else {
                    break;
                };
                dirty = true;
                let signal = coalesce_watch_burst(first, &mut rx, DEBOUNCE_INTERVAL).await;
                ignore_rules.refresh();
                // New directories must be watched before later passes, or
                // their events would only surface at the periodic backstop.
                if let Err(error) = pruned.handle_signal(&mut watcher, &mut ignore_rules, &signal)
                {
                    tracing::warn!("Watch registration update failed: {error}");
                }

                if !retry.ready() {
                    continue;
                }
                if is_paused(current_dir) {
                    continue;
                }

                match sync_once(
                    api,
                    db,
                    current_dir,
                    workspace_id,
                    password,
                    "Changes detected! Syncing",
                    true,
                    lazy,
                    dirty_scan_paths(&signal),
                    &mut head_observer,
                    &mut last_pass,
                )
                .await
                {
                    Ok(applied) => {
                        dirty = !applied;
                        consecutive_errors = 0;
                        retry.noted_success();
                    }
                    Err(e) => {
                        consecutive_errors = consecutive_errors.saturating_add(1);
                        retry.noted_failure(consecutive_errors);
                        publish_sync_failure(current_dir, db).await;
                        tracing::error!("Auto-sync failed: {:?}", e);
                        eprintln!("Auto-sync failed: {e:?}");
                    }
                }
            }
            observation = head_observer.observe(IDLE_POLL_INTERVAL), if !paused => {
                // Refresh the pid file so `is_watching` doesn't treat a
                // long-running watcher as stale (24h age cutoff).
                write_watch_pid(current_dir);
                if is_paused(current_dir) {
                    // observe() advances known internally. Undo that advance
                    // when pause prevents applying the observed publication.
                    head_observer.acknowledge(previous_head);
                    dirty = true;
                    continue;
                }
                if !retry.ready() {
                    dirty = true;
                    continue;
                }
                // Skip only when a wait-supported hub authoritatively
                // observed the whole window with an unchanged head; changed
                // heads, unsupported hubs, and errors keep the backstop.
                let unchanged_on_supported_hub = matches!(
                    observation.as_ref(),
                    Ok(observed) if !observed.changed && !observed.unsupported
                );
                let rules_changed = ignore_rules.refresh();
                let recent = last_pass.as_ref().filter(|pass| pass.can_stand_in());
                if let Some(pass) = recent
                    .filter(|_| unchanged_on_supported_hub && !dirty && !rules_changed)
                {
                    // Status also projects agents, resolutions, and reachability,
                    // which change without any file or head change.
                    let _ =
                        crate::tray::publish_worker_status(current_dir, &pass.mirror_state, db).await;
                    continue;
                }
                let label = if observation
                    .as_ref()
                    .map(|observed| observed.changed)
                    .unwrap_or(false)
                {
                    "Head change detected! Syncing"
                } else {
                    "Periodic sync"
                };
                match sync_once(
                    api,
                    db,
                    current_dir,
                    workspace_id,
                    password,
                    label,
                    true,
                    lazy,
                    None,
                    &mut head_observer,
                    &mut last_pass,
                )
                .await
                {
                    Ok(applied) => {
                        dirty = !applied;
                        consecutive_errors = 0;
                        retry.noted_success();
                    }
                    Err(e) => {
                        consecutive_errors = consecutive_errors.saturating_add(1);
                        retry.noted_failure(consecutive_errors);
                        publish_sync_failure(current_dir, db).await;
                        tracing::error!("Periodic sync failed: {:?}", e);
                    }
                }
            }
            // Pause markers live outside the watched worktree. Poll only
            // pending work so resume converges even without another FS/head event.
            _ = tokio::time::sleep(DEBOUNCE_INTERVAL), if dirty && retry.ready() => {
                if !is_paused(current_dir) {
                    retry.postpone(Duration::ZERO);
                }
            }
            _ = wait_for_retry(retry.deadline()) => {
                if is_paused(current_dir) {
                    retry.postpone(DEBOUNCE_INTERVAL);
                    continue;
                }
                match sync_once(
                    api,
                    db,
                    current_dir,
                    workspace_id,
                    password,
                    "Retrying sync",
                    true,
                    lazy,
                    None,
                    &mut head_observer,
                    &mut last_pass,
                )
                .await
                {
                    Ok(applied) => {
                        dirty = !applied;
                        consecutive_errors = 0;
                        retry.noted_success();
                    }
                    Err(e) => {
                        consecutive_errors = consecutive_errors.saturating_add(1);
                        retry.noted_failure(consecutive_errors);
                        publish_sync_failure(current_dir, db).await;
                        tracing::error!("Retry sync failed: {:?}", e);
                        eprintln!("Retry sync failed: {e:?}");
                    }
                }
            }
        }
    }

    Ok(())
}

/// Gates sync attempts after failures with a real wait, so a transient error
/// delays the next attempt instead of silencing the watcher forever.
struct SyncRetryGate {
    next_attempt: Option<Instant>,
    now: Box<dyn Fn() -> Instant>,
}

impl SyncRetryGate {
    fn new() -> Self {
        Self {
            next_attempt: None,
            now: Box::new(Instant::now),
        }
    }

    #[cfg(test)]
    fn with_clock(now: impl Fn() -> Instant + 'static) -> Self {
        Self {
            next_attempt: None,
            now: Box::new(now),
        }
    }

    fn ready(&self) -> bool {
        self.next_attempt
            .is_none_or(|deadline| (self.now)() >= deadline)
    }

    fn deadline(&self) -> Option<Instant> {
        self.next_attempt
    }

    fn noted_success(&mut self) {
        self.next_attempt = None;
    }

    fn noted_failure(&mut self, consecutive_errors: u32) {
        self.next_attempt = Some((self.now)() + WATCH_BACKOFF.delay(consecutive_errors));
    }

    fn postpone(&mut self, delay: Duration) {
        self.next_attempt = Some((self.now)() + delay);
    }
}

/// Sleeps until an armed retry deadline. An unarmed gate remains pending, so
/// it cannot create an immediate-select loop after a successful sync.
async fn wait_for_retry(deadline: Option<Instant>) {
    match deadline {
        Some(deadline) => tokio::time::sleep_until(tokio::time::Instant::from_std(deadline)).await,
        None => std::future::pending().await,
    }
}

async fn publish_sync_failure(current_dir: &Path, db: &ClientDb) {
    // Keep routine tray reads truthful without copying error text (which may
    // contain paths or endpoints) into the bounded secret-free snapshot.
    let _ =
        crate::tray::publish_worker_status(current_dir, &crate::commands::MirrorState::Offline, db)
            .await;
}

fn acquire_watcher_sync_guard(
    current_dir: &Path,
) -> Result<Option<feanorfs_agent_core::lock::SyncLock>> {
    let guard = feanorfs_agent_core::lock::SyncLock::acquire(current_dir)?;
    if is_paused(current_dir) {
        Ok(None)
    } else {
        Ok(Some(guard))
    }
}

#[allow(clippy::too_many_arguments)]
async fn sync_once(
    api: &ApiClient,
    db: &ClientDb,
    current_dir: &Path,
    workspace_id: &str,
    password: Option<&str>,
    label: &str,
    announce: bool,
    lazy: bool,
    dirty_paths: Option<&[String]>,
    head_observer: &mut feanorfs_agent_core::HeadObserver<'_>,
    last_pass: &mut Option<CompletedPass>,
) -> Result<bool> {
    let Some(guard) = acquire_watcher_sync_guard(current_dir)? else {
        return Ok(false);
    };
    // A pass that fails leaves nothing for an idle window to rely on.
    *last_pass = None;
    tracing::info!("{label}");
    if announce {
        println!("{label}...");
    }
    let result = do_sync_guarded_dirty(
        api,
        db,
        current_dir,
        workspace_id,
        password,
        lazy,
        dirty_paths,
        &guard,
    )
    .await?;
    println!(
        "Sync complete. Uploaded {}, Downloaded {} (lazy: {}), Local Deletes {}, Remote Deletes {}.",
        result.uploads,
        result.downloads,
        result.placeholders,
        result.deletes_local,
        result.deletes_remote
    );
    // Publish the bounded secret-free tray status snapshot so routine tray
    // refreshes never scan the project or take the sync lock.
    let _ = crate::tray::publish_worker_status(current_dir, &result.mirror_state, db).await;
    // The exact head this pass agreed on, so its own publication does not wake
    // it again. Never a freshly read head: that may hold changes published
    // after the pass, which must still be observed.
    *last_pass = Some(CompletedPass {
        finished: Instant::now(),
        mirror_state: result.mirror_state,
        head_is_authoritative: result.head.is_some(),
    });
    if result.head.is_some() {
        head_observer.acknowledge(result.head);
    }
    Ok(true)
}

#[cfg(test)]
mod tests {
    use super::{
        acquire_watcher_sync_guard, coalesce_watch_burst, dirty_scan_paths, event_can_change_scan,
        event_paths_warrant_sync, event_paths_warrant_sync_under, event_warrants_sync,
        event_warrants_sync_under, event_watch_signal, wait_for_retry, CompletedPass,
        DirtyCoalescer, PrunedWatch, SyncRetryGate, WatchRegistrar, WatchSignal, MAX_DIRTY_PATHS,
        RESCAN_BACKSTOP, WATCH_BACKOFF,
    };
    use feanorfs_agent_core::local::IgnoreRules;
    use notify::event::{AccessKind, AccessMode, ModifyKind};
    use notify::{Event, EventKind, RecursiveMode};
    use std::collections::HashSet;
    use std::path::{Path, PathBuf};
    use std::time::Duration;
    use std::time::Instant;

    /// Records what the pruner asked the operating-system watcher to do.
    #[derive(Default)]
    struct FakeRegistrar {
        registered: Vec<(PathBuf, RecursiveMode)>,
        unwatched: Vec<PathBuf>,
        fail: Option<PathBuf>,
    }

    impl FakeRegistrar {
        fn paths(&self) -> HashSet<PathBuf> {
            self.registered
                .iter()
                .map(|(path, _)| path.clone())
                .collect()
        }
    }

    impl WatchRegistrar for FakeRegistrar {
        fn register(&mut self, path: &Path, mode: RecursiveMode) -> notify::Result<()> {
            if self.fail.as_deref() == Some(path) {
                return Err(notify::Error::generic("registration denied"));
            }
            self.registered.push((path.to_path_buf(), mode));
            Ok(())
        }

        fn unregister(&mut self, path: &Path) -> notify::Result<()> {
            self.unwatched.push(path.to_path_buf());
            Ok(())
        }
    }

    #[test]
    fn watcher_rechecks_pause_after_acquiring_sync_lock() {
        let dir = tempfile::tempdir().unwrap();
        let base = dir.path().join("ws");
        std::fs::create_dir_all(&base).unwrap();
        crate::tray_state::set_paused(&base, true).unwrap();
        assert!(acquire_watcher_sync_guard(&base).unwrap().is_none());
    }

    #[test]
    fn sync_worthy_for_workspace_file() {
        assert!(event_paths_warrant_sync(&[PathBuf::from(
            "/workspace/src/main.rs"
        )]));
    }

    #[test]
    fn ignores_access_events_caused_by_the_scanner_itself() {
        let event = Event::new(EventKind::Access(AccessKind::Open(AccessMode::Read)))
            .add_path(PathBuf::from("/workspace/src"));
        assert!(!event_warrants_sync(&event));
    }

    #[test]
    fn accepts_mutating_events_for_workspace_files() {
        let event = Event::new(EventKind::Modify(ModifyKind::Any))
            .add_path(PathBuf::from("/workspace/src/main.rs"));
        assert!(event_warrants_sync(&event));
    }

    #[test]
    fn build_output_is_filtered_but_rescan_notices_are_not() {
        let dir = tempfile::tempdir().unwrap();
        let root = dir.path().canonicalize().unwrap();
        let mut rules = feanorfs_agent_core::local::IgnoreRules::load(&root);
        let modified =
            |path: &str| Event::new(EventKind::Modify(ModifyKind::Any)).add_path(root.join(path));
        let warrants = |rules: &mut _, event: &Event| event_can_change_scan(event, &root, rules);

        assert!(!warrants(&mut rules, &modified("target/debug/deps/a.o")));
        assert!(!warrants(
            &mut rules,
            &modified("web/node_modules/x/index.js")
        ));
        assert!(warrants(&mut rules, &modified("src/main.rs")));
        // A regular file may share a directory pattern's name.
        assert!(warrants(&mut rules, &modified("target")));
        // An allowlist ignores `src` as a file but the scan descends into it.
        let state = feanorfs_agent_core::ensure_workspace_state(&root).unwrap();
        std::fs::write(state.join("ignore"), "*\n!*/\n!*.rs\n").unwrap();
        assert!(rules.refresh());
        assert!(warrants(&mut rules, &modified("src")));
        assert!(warrants(&mut rules, &modified("src/main.rs")));
        std::fs::remove_file(state.join("ignore")).unwrap();
        assert!(rules.refresh());

        let mixed = modified("target/a").add_path(root.join("src/b.rs"));
        assert!(warrants(&mut rules, &mixed));

        let mut overflow = Event::new(EventKind::Other);
        overflow.attrs.set_flag(notify::event::Flag::Rescan);
        assert!(overflow.paths.is_empty() && warrants(&mut rules, &overflow));

        // `feanorfs ignore` applies to a running watcher.
        assert!(warrants(&mut rules, &modified("logs/out.txt")));
        std::fs::write(state.join("ignore"), "logs/\n").unwrap();
        assert!(rules.refresh() && !rules.refresh());
        assert!(!warrants(&mut rules, &modified("logs/out.txt")));
    }

    #[test]
    fn ignores_feanorfs_metadata_paths() {
        assert!(!event_paths_warrant_sync(&[PathBuf::from(
            "/workspace/.feanorfs/local_cache.db"
        )]));
        assert!(!event_paths_warrant_sync(&[PathBuf::from(
            "/workspace/.feanorfs/agents/ci1/foo.txt"
        )]));
    }

    #[test]
    fn agent_worktree_events_ignore_private_ancestor_but_not_relative_metadata() {
        let root =
            PathBuf::from("/home/test/.feanorfs/workspaces/opaque/agents/mac-opencode/worktree");
        assert!(event_paths_warrant_sync_under(
            &root,
            &[root.join("src/App.jsx")]
        ));
        assert!(!event_paths_warrant_sync_under(
            &root,
            &[root.join("src/.git/index")]
        ));

        let mutation =
            Event::new(EventKind::Modify(ModifyKind::Any)).add_path(root.join("src/App.jsx"));
        assert!(event_warrants_sync_under(&mutation, &root));
        let access = Event::new(EventKind::Access(AccessKind::Open(AccessMode::Read)))
            .add_path(root.join("src/App.jsx"));
        assert!(!event_warrants_sync_under(&access, &root));
    }

    #[test]
    fn ignores_only_numeric_feanorfs_temp_files() {
        assert!(!event_paths_warrant_sync(&[PathBuf::from(
            "/workspace/.feanorfs-tmp-123-0"
        )]));
        assert!(!event_paths_warrant_sync(&[PathBuf::from(
            "/workspace/.feanorfs-tmp-84583-2-1"
        )]));
        // A user file merely sharing the prefix must still be watched.
        assert!(event_paths_warrant_sync(&[PathBuf::from(
            "/workspace/.feanorfs-tmp-notes.txt"
        )]));
        assert!(event_paths_warrant_sync(&[PathBuf::from(
            "/workspace/.feanorfs-tmp-final"
        )]));
    }

    #[test]
    fn ignores_git_paths() {
        assert!(!event_paths_warrant_sync(&[PathBuf::from(
            "/workspace/.git/index"
        )]));
        assert!(!event_paths_warrant_sync(&[PathBuf::from(
            "/workspace/src/.git/config"
        )]));
        assert!(!event_paths_warrant_sync(&[PathBuf::from(
            "/workspace/.jj/repo/store"
        )]));
        assert!(!event_paths_warrant_sync(&[PathBuf::from(
            "/workspace/.feanorfsignore"
        )]));
    }

    #[test]
    fn events_in_structurally_skipped_folders_are_filtered_like_the_scan() {
        let dir = tempfile::tempdir().unwrap();
        let root = dir.path().canonicalize().unwrap();
        let write = |path: &str, content: &str| {
            let path = root.join(path);
            std::fs::create_dir_all(path.parent().unwrap()).unwrap();
            std::fs::write(path, content).unwrap();
        };
        write(
            ".claude/worktrees/a/.git",
            "gitdir: /repo/.git/worktrees/a\n",
        );
        write("vendor/sub/.git", "gitdir: ../../.git/modules/sub\n");
        write(
            "out/CACHEDIR.TAG",
            "Signature: 8a477f597d28d172789f06886806bc55\n",
        );
        // The workspace root itself may be a linked worktree and stays synced.
        write(".git", "gitdir: /repo/.git/worktrees/root\n");
        let mut rules = feanorfs_agent_core::local::IgnoreRules::load(&root);
        let mut warrants = |path: &str| {
            let event = Event::new(EventKind::Modify(ModifyKind::Any)).add_path(root.join(path));
            event_can_change_scan(&event, &root, &mut rules)
        };
        assert!(!warrants(".claude/worktrees/a/src/deep/main.rs"));
        assert!(!warrants(".claude/worktrees/a/other.rs"));
        assert!(!warrants("out/deep/object.o"));
        assert!(warrants("src/main.rs"));
        assert!(warrants("vendor/sub/lib.c"));
        assert!(warrants(".claude/worktrees/b/main.rs"));
        // Creating or removing the skipped folder itself still reports.
        assert!(warrants(".claude/worktrees/a"));
        // The marker decides at event time, not once.
        assert!(!warrants("out/deep/object.o"));
        std::fs::remove_file(root.join("out/CACHEDIR.TAG")).unwrap();
        assert!(warrants("out/deep/object.o"));
    }

    #[test]
    fn idle_windows_rely_only_on_a_recent_snapshot_pass() {
        let pass = |age: Duration, head_is_authoritative| CompletedPass {
            finished: Instant::now().checked_sub(age).unwrap_or_else(Instant::now),
            mirror_state: crate::commands::MirrorState::Idle,
            head_is_authoritative,
        };
        assert!(pass(Duration::ZERO, true).can_stand_in());
        assert!(!pass(Duration::ZERO, false).can_stand_in());
        assert!(!pass(RESCAN_BACKSTOP, true).can_stand_in());
    }

    #[test]
    fn backoff_grows_with_errors() {
        assert_eq!(WATCH_BACKOFF.delay(0), Duration::ZERO);
        assert_eq!(WATCH_BACKOFF.delay(1), Duration::from_secs(10));
        assert!(WATCH_BACKOFF.delay(10) <= Duration::from_secs(300));
    }

    #[test]
    fn retry_gate_waits_out_backoff_then_recovers() {
        // One failed sync must delay the next attempt, not silence the
        // watcher forever: the pre-fix loop skipped every sync while the
        // error count stayed positive.
        let clock = std::rc::Rc::new(std::cell::Cell::new(Instant::now()));
        let test_clock = std::rc::Rc::clone(&clock);
        let mut gate = SyncRetryGate::with_clock(move || test_clock.get());
        assert!(gate.ready());
        assert!(gate.deadline().is_none());
        gate.noted_failure(1);
        assert!(!gate.ready(), "attempt must wait out the backoff");
        assert!(gate.deadline().is_some(), "failure must arm a retry timer");
        clock.set(clock.get() + Duration::from_secs(9));
        assert!(!gate.ready());
        clock.set(clock.get() + Duration::from_secs(2));
        assert!(gate.ready(), "backoff elapsed; the next attempt may run");
        // A success clears the failure state so the next attempt is immediate.
        gate.noted_success();
        assert!(gate.ready());
        assert!(gate.deadline().is_none());
        // Failures compound up to the bounded maximum.
        gate.noted_failure(10);
        assert!(!gate.ready());
        clock.set(clock.get() + Duration::from_secs(300));
        assert!(gate.ready());
    }

    #[tokio::test]
    async fn retry_wait_is_pending_until_an_armed_deadline() {
        assert!(
            tokio::time::timeout(Duration::from_millis(20), wait_for_retry(None))
                .await
                .is_err(),
            "an unarmed retry must not create an immediate-select loop"
        );

        tokio::time::timeout(
            Duration::from_millis(250),
            wait_for_retry(Some(Instant::now() + Duration::from_millis(20))),
        )
        .await
        .expect("an armed retry deadline must wake the watcher");
    }

    #[tokio::test]
    async fn bulk_event_burst_coalesces_into_one_signal() {
        let (tx, mut rx) = tokio::sync::mpsc::channel(128);
        for _ in 0..100 {
            tx.try_send(WatchSignal::DirtyPaths(vec!["src/main.rs".to_owned()]))
                .expect("queue burst event");
        }
        drop(tx);

        let first = rx.recv().await.expect("receive initial event");
        let delay = Duration::from_millis(25);
        let started = tokio::time::Instant::now();
        let signal = coalesce_watch_burst(first, &mut rx, delay).await;

        assert!(
            started.elapsed() >= delay,
            "the debounce window must elapse"
        );
        assert_eq!(
            signal,
            WatchSignal::DirtyPaths(vec!["src/main.rs".to_owned()])
        );
        assert!(
            rx.try_recv().is_err(),
            "entire queued burst must be drained"
        );
    }

    #[test]
    fn coalesces_unique_paths_and_keeps_a_full_rescan_sticky() {
        let mut coalescer = DirtyCoalescer::default();
        coalescer.push(WatchSignal::DirtyPaths(vec![
            "b.ts".to_owned(),
            "a.ts".to_owned(),
        ]));
        coalescer.push(WatchSignal::DirtyPaths(vec!["a.ts".to_owned()]));
        coalescer.push(WatchSignal::DirtyPaths(Vec::new()));
        assert_eq!(
            coalescer.into_signal(),
            WatchSignal::DirtyPaths(vec!["a.ts".to_owned(), "b.ts".to_owned()])
        );

        let mut coalescer = DirtyCoalescer::default();
        coalescer.push(WatchSignal::FullRescan);
        coalescer.push(WatchSignal::DirtyPaths(vec!["a.ts".to_owned()]));
        assert_eq!(coalescer.into_signal(), WatchSignal::FullRescan);
    }

    #[test]
    fn dirty_path_overflow_falls_back_to_full_rescan() {
        let mut at_limit = DirtyCoalescer::default();
        for index in 0..MAX_DIRTY_PATHS {
            at_limit.push(WatchSignal::DirtyPaths(vec![format!("f{index}.rs")]));
        }
        match at_limit.into_signal() {
            WatchSignal::DirtyPaths(paths) => {
                assert_eq!(
                    paths.len(),
                    MAX_DIRTY_PATHS,
                    "a burst at the bound stays path-shaped"
                );
            }
            WatchSignal::FullRescan => panic!("a burst at the bound must stay path-shaped"),
        }

        let mut over_limit = DirtyCoalescer::default();
        for index in 0..=MAX_DIRTY_PATHS {
            over_limit.push(WatchSignal::DirtyPaths(vec![format!("f{index}.rs")]));
        }
        assert_eq!(over_limit.into_signal(), WatchSignal::FullRescan);
    }

    #[test]
    fn dirty_signals_select_the_targeted_scan() {
        let paths = vec!["src/main.rs".to_owned(), "README.md".to_owned()];
        assert_eq!(
            dirty_scan_paths(&WatchSignal::DirtyPaths(paths.clone())),
            Some(paths.as_slice()),
            "a path-shaped burst scans exactly those paths"
        );
        assert_eq!(
            dirty_scan_paths(&WatchSignal::FullRescan),
            None,
            "a rescan notice must scan everything"
        );

        let mut coalescer = DirtyCoalescer::default();
        coalescer.push(WatchSignal::DirtyPaths(paths.clone()));
        let mut sorted = paths.clone();
        sorted.sort();
        assert_eq!(
            dirty_scan_paths(&coalescer.into_signal()),
            Some(sorted.as_slice())
        );

        let mut overflow = DirtyCoalescer::default();
        for index in 0..=MAX_DIRTY_PATHS {
            overflow.push(WatchSignal::DirtyPaths(vec![format!("f{index}.rs")]));
        }
        assert_eq!(
            dirty_scan_paths(&overflow.into_signal()),
            None,
            "an overflowing burst falls back to a full scan"
        );
    }

    #[test]
    fn events_project_to_normalized_dirty_paths() {
        let dir = tempfile::tempdir().unwrap();
        let root = dir.path().canonicalize().unwrap();
        std::fs::create_dir_all(root.join("src")).unwrap();
        std::fs::create_dir_all(root.join("node_modules/pkg")).unwrap();
        let mut rules = IgnoreRules::load(&root);
        let modify =
            |path: &str| Event::new(EventKind::Modify(ModifyKind::Any)).add_path(root.join(path));

        assert_eq!(
            event_watch_signal(&modify("src/app.js"), &root, &mut rules),
            Some(WatchSignal::DirtyPaths(vec!["src/app.js".to_owned()]))
        );
        // The scan never descends into `node_modules`, so neither does the
        // watcher's signal.
        assert_eq!(
            event_watch_signal(&modify("node_modules/pkg/index.js"), &root, &mut rules),
            None
        );
        let access = Event::new(EventKind::Access(AccessKind::Open(AccessMode::Read)))
            .add_path(root.join("src/app.js"));
        assert_eq!(event_watch_signal(&access, &root, &mut rules), None);

        let mut rescan = Event::new(EventKind::Other);
        rescan.attrs.set_flag(notify::event::Flag::Rescan);
        assert_eq!(
            event_watch_signal(&rescan, &root, &mut rules),
            Some(WatchSignal::FullRescan)
        );
    }

    #[test]
    fn pruned_registration_skips_build_cache_and_ignored_trees() {
        let dir = tempfile::tempdir().unwrap();
        let root = dir.path().canonicalize().unwrap();
        for path in [
            "src",
            "src/deep",
            "node_modules/pkg",
            "target/debug",
            ".next/cache",
            ".git/objects",
            ".jj/repo",
            "out/nested",
        ] {
            std::fs::create_dir_all(root.join(path)).unwrap();
        }
        std::fs::write(
            root.join("out/CACHEDIR.TAG"),
            "Signature: 8a477f597d28d172789f06886806bc55\n",
        )
        .unwrap();

        let mut registrar = FakeRegistrar::default();
        PrunedWatch::new(&root)
            .register_all(&mut registrar)
            .unwrap();
        let watched = registrar.paths();

        for kept in [&root, &root.join("src"), &root.join("src/deep")] {
            assert!(watched.contains(kept), "{} must be watched", kept.display());
        }
        for pruned in [
            "node_modules",
            "node_modules/pkg",
            "target",
            "target/debug",
            ".next",
            ".next/cache",
            ".git",
            ".jj",
            "out",
            "out/nested",
        ] {
            assert!(
                !watched.contains(&root.join(pruned)),
                "{pruned} must not be watched"
            );
        }
        assert!(registrar
            .registered
            .iter()
            .all(|(_, mode)| *mode == RecursiveMode::NonRecursive));
    }

    #[test]
    fn newly_created_directories_are_watched() {
        let dir = tempfile::tempdir().unwrap();
        let root = dir.path().canonicalize().unwrap();
        std::fs::create_dir_all(root.join("src")).unwrap();
        let mut pruned = PrunedWatch::new(&root);
        let mut registrar = FakeRegistrar::default();
        pruned.register_all(&mut registrar).unwrap();
        assert_eq!(registrar.registered.len(), 2, "root plus src");
        let mut rules = IgnoreRules::load(&root);

        // A file-only burst registers nothing new.
        pruned
            .handle_signal(
                &mut registrar,
                &mut rules,
                &WatchSignal::DirtyPaths(vec!["src/main.rs".to_owned()]),
            )
            .unwrap();
        assert_eq!(registrar.registered.len(), 2);

        std::fs::create_dir_all(root.join("src/features/nested")).unwrap();
        pruned
            .handle_signal(
                &mut registrar,
                &mut rules,
                &WatchSignal::DirtyPaths(vec!["src/features".to_owned()]),
            )
            .unwrap();
        let watched = registrar.paths();
        assert!(watched.contains(&root.join("src/features")));
        assert!(watched.contains(&root.join("src/features/nested")));

        // A created build tree is pruned exactly like at startup.
        std::fs::create_dir_all(root.join("target/debug")).unwrap();
        let before = registrar.registered.len();
        pruned
            .handle_signal(
                &mut registrar,
                &mut rules,
                &WatchSignal::DirtyPaths(vec!["target".to_owned()]),
            )
            .unwrap();
        assert_eq!(registrar.registered.len(), before);
        assert!(!registrar.paths().contains(&root.join("target")));
    }

    #[test]
    fn failed_directory_registration_falls_back_to_recursive_root() {
        let dir = tempfile::tempdir().unwrap();
        let root = dir.path().canonicalize().unwrap();
        std::fs::create_dir_all(root.join("src")).unwrap();
        let mut registrar = FakeRegistrar {
            fail: Some(root.join("src")),
            ..FakeRegistrar::default()
        };
        let mut pruned = PrunedWatch::new(&root);
        pruned.register_all(&mut registrar).unwrap();

        assert!(pruned.is_recursive());
        assert_eq!(
            registrar.registered.last(),
            Some(&(root.clone(), RecursiveMode::Recursive))
        );
        assert!(registrar.unwatched.contains(&root));
        // Once recursive, later bursts never re-register directories.
        let mut rules = IgnoreRules::load(&root);
        std::fs::create_dir_all(root.join("src/again")).unwrap();
        let before = registrar.registered.len();
        pruned
            .handle_signal(
                &mut registrar,
                &mut rules,
                &WatchSignal::DirtyPaths(vec!["src/again".to_owned()]),
            )
            .unwrap();
        assert_eq!(registrar.registered.len(), before);
    }
}
