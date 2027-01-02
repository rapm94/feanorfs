//! Pruned filesystem watcher.
//!
//! `pruned` owns event filtering, dirty-path coalescing, and the per-directory
//! watch registration; `multiplex` owns the one-process multi-workspace
//! supervisor loop. This module runs one workspace: debounced passes, head
//! wakeups, the rescan backstop, and sync retry backoff.

mod build_share;
mod multiplex;
mod pruned;

#[cfg(test)]
mod tests;

use crate::api::ApiClient;
use crate::backoff::{BackoffGrowth, BackoffReset, ExponentialBackoff};
use crate::commands::do_sync_guarded_dirty;
use crate::local::ClientDb;
use crate::tray_state::{clear_watch_pid, is_paused, write_watch_pid};
use anyhow::Result;
use feanorfs_agent_core::local::IgnoreRules;
use std::path::Path;
use std::sync::atomic::{AtomicBool, Ordering};
use std::sync::Arc;
use std::time::{Duration, Instant};

#[doc(hidden)]
pub use multiplex::{
    changed_peer_paths, summarize_peer_paths, WatchAllStatus, WatchAllWorkspaceStatus,
    MAX_PEER_EVENT_DETAIL_BYTES, WATCH_ALL_STATUS_FILE,
};
pub use multiplex::{run_multiplexed_watch, MULTIPLEX_REFRESH_INTERVAL};
#[cfg(test)]
pub(crate) use multiplex::{run_multiplexed_watch_with, WorkspaceRetryDelay, WorkspaceWatchRunner};
#[cfg(test)]
pub(crate) use pruned::coalesce_watch_burst;
pub(crate) use pruned::{
    coalesce_watch_burst_bounded, dirty_scan_paths, event_watch_signal, PrunedWatch,
};
pub use pruned::{
    event_can_change_scan, event_paths_warrant_sync, event_paths_warrant_sync_under,
    event_warrants_sync, event_warrants_sync_under, WatchSignal, MAX_DIRTY_PATHS,
};
#[cfg(test)]
pub(crate) use pruned::{DirtyCoalescer, WatchRegistrar};

const IDLE_POLL_INTERVAL: Duration = Duration::from_secs(45);
/// A lone save settles after this much quiet; a continuous burst of writes is
/// flushed once `DEBOUNCE_MAX_WAIT` elapses, so it never starves the watcher.
const DEBOUNCE_QUIET_INTERVAL: Duration = Duration::from_millis(120);
const DEBOUNCE_MAX_WAIT: Duration = Duration::from_millis(500);

/// Longest a watcher trusts filesystem events and head waits alone. A pass is
/// a full scan, so this only covers events the operating system dropped.
const RESCAN_BACKSTOP: Duration = Duration::from_secs(600);

/// How long a pass waits for another one on the same folder.
const SYNC_LOCK_WAIT: Duration = Duration::from_secs(5);

/// Watcher sync-retry backoff: base 5 s doubling from the first failure,
/// 300 s cap. Sequence (failures 0..): 0, 10, 20, 40, 80, 160, 300, 300, ...
const WATCH_BACKOFF: ExponentialBackoff =
    ExponentialBackoff::new(Duration::from_secs(5), Duration::from_secs(300))
        .with_growth(BackoffGrowth::DoublesFromFirstFailure)
        .with_reset(BackoffReset::Immediate);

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

/// Queues one signal, or records that the queue was full: the dropped paths are
/// unknown then, so the next pass must scan everything.
fn queue_signal(
    queue: &tokio::sync::mpsc::Sender<WatchSignal>,
    overflowed: &AtomicBool,
    signal: WatchSignal,
) {
    if queue.try_send(signal).is_err() {
        overflowed.store(true, Ordering::Release);
        // The loop may have drained the queue before it could see the flag.
        // Either this wakes it, or a still-full queue will.
        let _ = queue.try_send(WatchSignal::FullRescan);
    }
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
    let overflowed = Arc::new(AtomicBool::new(false));
    let event_overflowed = Arc::clone(&overflowed);
    let mut watcher = notify::recommended_watcher(move |res: notify::Result<notify::Event>| {
        event_rules.refresh();
        let signal = match res {
            Ok(event) => event_watch_signal(&event, &event_root, &mut event_rules),
            // A watch error can hide changes, so it warrants a pass too.
            Err(_) => Some(WatchSignal::FullRescan),
        };
        if let Some(signal) = signal {
            queue_signal(&tx_clone, &event_overflowed, signal);
        }
    })?;

    let mut pruned = PrunedWatch::new(current_dir);
    // FSEvents always reports whole trees. Each extra watch only restarts the
    // stream and adds a comparison to every event, so 2,000 directories took 19
    // seconds to register. One recursive watch covers them at once.
    if cfg!(target_os = "macos") {
        pruned.watch_recursively(&mut watcher)?;
    } else {
        pruned.register_all(&mut watcher)?;
    }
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
                let mut signal =
                    coalesce_watch_burst_bounded(first, &mut rx, DEBOUNCE_QUIET_INTERVAL, DEBOUNCE_MAX_WAIT)
                        .await;
                if overflowed.swap(false, Ordering::AcqRel) {
                    signal = WatchSignal::FullRescan;
                }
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
            _ = tokio::time::sleep(DEBOUNCE_MAX_WAIT), if dirty && retry.ready() => {
                if !is_paused(current_dir) {
                    retry.postpone(Duration::ZERO);
                }
            }
            _ = wait_for_retry(retry.deadline()) => {
                if is_paused(current_dir) {
                    retry.postpone(DEBOUNCE_MAX_WAIT);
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
    now: Box<dyn Fn() -> Instant + Send + Sync>,
}

impl SyncRetryGate {
    fn new() -> Self {
        Self {
            next_attempt: None,
            now: Box::new(Instant::now),
        }
    }

    #[cfg(test)]
    fn with_clock(now: impl Fn() -> Instant + Send + Sync + 'static) -> Self {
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

async fn acquire_watcher_sync_guard(
    current_dir: &Path,
) -> Result<Option<feanorfs_agent_core::lock::SyncLock>> {
    // Agent controllers wake on the same head and hold this lock briefly, so
    // wait for them: failing at once costs a backoff of 10 s or more.
    let guard =
        feanorfs_agent_core::lock::try_acquire_sync_lock(current_dir, SYNC_LOCK_WAIT).await?;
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
    let Some(guard) = acquire_watcher_sync_guard(current_dir).await? else {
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
    // Publishing needs no sync lock; agent controllers are waiting for it.
    // The snapshot may briefly show a conflict resolved since; the next pass
    // corrects it.
    drop(guard);
    if result.head.is_some()
        && feanorfs_agent_core::claim::auto_coordinate_enabled(current_dir).unwrap_or(false)
    {
        // This watcher's normal head observation wakes up on both claims and
        // releases. A failed coordination pass must not fail the file sync.
        let coordinate = async {
            let config = crate::load_config(current_dir)?;
            let ctx = crate::SyncCtx::from_config(api, db, current_dir, &config)?;
            crate::coordinate_pass(&ctx, "human").await
        };
        if !matches!(
            tokio::time::timeout(Duration::from_secs(5), coordinate).await,
            Ok(Ok(_))
        ) {
            tracing::warn!("automatic coordination deferred until the next sync");
        }
    }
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
