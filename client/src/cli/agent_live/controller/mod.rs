//! Shared controller core for one continuous agent worktree.
//!
//! `state` owns status/probe/settlement transitions, `policy` owns the
//! accepted-work land guard and scope-change requests, `runner` owns the
//! land/refresh/flush operations, and `watcher` owns the bounded debounce
//! primitive. This module keeps the shared types and the single controller
//! loop.

use anyhow::{ensure, Context as _, Result};
use feanorfs_agent_core::{
    bounded_detail, ContinuousOwnerLock, HeadObserver, RunnerOwnership, ScopeChangePublishState,
};
use feanorfs_common::{ContinuousAttention, ContinuousPhase};
use std::path::{Path, PathBuf};
use std::sync::atomic::{AtomicBool, Ordering};
use std::sync::Arc;
use std::time::Duration;
use tokio::sync::{mpsc, oneshot, watch};

use super::interactive::{await_child, exit_status_code, InteractiveChild};
use crate::cli::process_tree;
use feanorfs_client::backoff::{BackoffGrowth, BackoffReset, ExponentialBackoff};
use feanorfs_client::watch::event_can_change_scan;
use notify::Watcher;

mod policy;
mod runner;
mod state;
mod watcher;

#[cfg(test)]
pub(super) use policy::{held_scope, revalidate_pinned_generation};
#[cfg(test)]
pub(super) use watcher::drain_event_burst;

/// A lone edit settles after this much quiet; a continuous burst of writes is
/// flushed once `DEBOUNCE_MAX_WAIT` elapses, so it never starves the loop.
const DEBOUNCE_QUIET_INTERVAL: Duration = Duration::from_millis(120);
const DEBOUNCE_MAX_WAIT: Duration = Duration::from_millis(500);
/// Bounded event channel; saturation keeps a dirty bit instead of growing.
const EVENT_CHANNEL_BOUND: usize = 100;
/// Longest one controller spend waiting for a remote head change; the
/// periodic pass remains the recovery backstop on unsupported hubs.
const HEAD_WAIT_WINDOW: Duration = Duration::from_secs(30);
/// Retry backoff after retryable transport failures: base 1 s doubling from
/// the first failure, 60 s cap. Sequence (failures 0..): 1, 2, 4, 8, 16, 32,
/// 60, 60, ... Callers always increment before asking, so the zero-failure
/// base delay only matters for direct unit use.
const LIVE_BACKOFF: ExponentialBackoff =
    ExponentialBackoff::new(Duration::from_secs(1), Duration::from_secs(60))
        .with_growth(BackoffGrowth::DoublesFromFirstFailure)
        .with_reset(BackoffReset::Base);
/// Lock contention means another pass on this folder is running, usually for
/// under a second, and a failed acquisition holds nothing: retry after 50 ms
/// doubling to 500 ms.
const LOCK_BACKOFF: ExponentialBackoff =
    ExponentialBackoff::new(Duration::from_millis(25), Duration::from_millis(500))
        .with_growth(BackoffGrowth::DoublesFromFirstFailure);
/// Quick retries (about 5 s in all) before contention backs off like any other
/// transient failure.
const LOCK_RETRIES: u32 = 12;
/// Bounded final-reconciliation budget on exit/flush.
const FINAL_FLUSH_BUDGET: Duration = Duration::from_secs(30);
/// Consecutive remote publications can each invalidate an inbound refresh.
/// Bound catch-up by both the pass count and a fixed wall-clock deadline.
const SETTLE_PASSES: u32 = 12;
/// Passes after SIGTERM or Ctrl+C: land the last edits once. Every further pass
/// would only chase newer heads and delay the exit the user asked for.
const STOP_PASSES: u32 = 1;

/// Honest terminal outcome of one controller lifecycle (CAD-10): settled,
/// retryably offline, or needs attention.
#[derive(Debug, Clone, PartialEq, Eq, serde::Serialize)]
pub struct LiveFinalOutcome {
    /// Every local generation reconciled and the tree is settled.
    pub settled: bool,
    /// Retryably offline: local work remains and nothing was lost.
    pub offline: bool,
    /// Fail-closed attention requiring explicit action.
    pub attention: Option<ContinuousAttention>,
    /// Latest reachable settled snapshot, when known.
    pub settled_snapshot: Option<String>,
    pub deferred_count: u32,
    /// Interactive child exit code, when the controller owned a child.
    #[serde(skip_serializing_if = "Option::is_none")]
    pub child_exit: Option<i32>,
}

pub(super) enum Owner {
    Interactive(ContinuousOwnerLock),
    Runner(RunnerOwnership),
}

pub(super) struct ControllerCore {
    pub(super) base: PathBuf,
    pub(super) agent: String,
    pub(super) owner: Owner,
    pub(super) api: Arc<feanorfs_agent_core::ApiClient>,
    pub(super) db: feanorfs_agent_core::ClientDb,
    pub(super) workspace_id: String,
    pub(super) format_version: u32,
    pub(super) password: Option<String>,
    pub(super) observer: HeadObserver<'static>,
    pub(super) phase: ContinuousPhase,
    pub(super) observed_head: Option<String>,
    pub(super) observed_tree: Option<String>,
    pub(super) settled_snapshot: Option<String>,
    pub(super) pending_local: bool,
    pub(super) pending_remote: bool,
    pub(super) deferred_count: u32,
    pub(super) attention: Option<ContinuousAttention>,
    pub(super) offline_failures: u32,
    /// Consecutive sync-lock contentions. Kept apart from `offline_failures`,
    /// which every successful probe resets: only a finished land or refresh
    /// proves the lock is free again.
    pub(super) lock_failures: u32,
    pub(super) retry_at: Option<tokio::time::Instant>,
    /// The pending local change may not land under the current scope; judge it
    /// again at this time, or sooner when a file or the hub head changes. The
    /// timer covers scope a runner binds locally, which changes neither.
    pub(super) held: Option<tokio::time::Instant>,
    /// Consecutive holds since a file or the hub head changed; they back off.
    pub(super) holds: u32,
    pub(super) owner_pid: u32,
    pub(super) owner_start_id: Option<String>,
    pub(super) active: bool,
    /// Agent base snapshot of the most recent authoritative probe; the
    /// scope-change operation derivation compares the worktree against it.
    pub(super) probe_agent_base: Option<String>,
    /// Dedup key of the last published scope-change request. Interactive
    /// controllers persist it durably (surviving `agent run` restarts);
    /// runner-owned controllers persist the record in runner state instead.
    pub(super) published_scope_change: Option<PublishedScopeChange>,
}

/// One deduplicated scope-change request key. The pre-publish gate compares
/// the full tuple (task, intent, fingerprint) — never the fingerprint alone —
/// so the same path set under a different task/intent or a different
/// operation set is not deduped.
#[derive(Debug, Clone, PartialEq, Eq, serde::Serialize, serde::Deserialize)]
#[serde(deny_unknown_fields)]
pub(super) struct PublishedScopeChange {
    task_id: String,
    intent_message_id: String,
    fingerprint: String,
    /// Message id of the sent request; `None` while publish-pending (the
    /// record is persisted before the send). A restart that finds a
    /// publish-pending record fails closed and never republishes.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    message_id: Option<String>,
}

/// Typed reason a runner-owned land is refused before any mutation.
pub(super) enum LandRefusal {
    /// The reducer projection is incomplete; acceptance cannot be proven.
    ProjectionIncomplete,
    /// The pinned generation is absent from the projection.
    GenerationMissing,
    /// The pinned generation was superseded or reached a terminal state.
    Superseded,
    /// The projection could not be read at all.
    UnreadableProjection(String),
}

/// Control messages sent to a spawned controller task.
pub(super) enum Control {
    /// Drain the current burst and attempt one bounded reconciliation.
    FlushFinal(oneshot::Sender<LiveFinalOutcome>),
}

/// Handle to a spawned runner-owned controller task.
pub struct RunnerControllerHandle {
    /// Bumped on every observed opaque head change (files or signals).
    pub head_generation: watch::Receiver<u64>,
    control: mpsc::Sender<Control>,
    terminal: watch::Receiver<ControllerTaskState>,
    task: tokio::task::JoinHandle<()>,
}

#[derive(Debug, Clone, Default)]
struct ControllerTaskState {
    finished: bool,
    error: Option<String>,
}

impl RunnerControllerHandle {
    /// Blocks until the controller has attempted to reconcile remaining local
    /// work and reports the honest outcome. The controller keeps running for
    /// the worker lifetime afterwards.
    pub async fn flush_final(&self) -> Result<LiveFinalOutcome> {
        let (tx, rx) = oneshot::channel();
        if self.control.send(Control::FlushFinal(tx)).await.is_err() {
            return Err(self
                .wait_for_stopped_error("continuous controller is not running")
                .await);
        }
        match rx.await {
            Ok(outcome) => Ok(outcome),
            Err(_) => Err(self
                .wait_for_stopped_error("continuous controller stopped before final reconciliation")
                .await),
        }
    }

    pub(in crate::cli) fn stopped_error(&self, fallback: &str) -> anyhow::Error {
        let state = self.terminal.borrow().clone();
        anyhow::anyhow!(state.error.unwrap_or_else(|| {
            if state.finished {
                "continuous controller stopped".to_string()
            } else {
                fallback.to_string()
            }
        }))
    }

    async fn wait_for_stopped_error(&self, fallback: &str) -> anyhow::Error {
        let mut terminal = self.terminal.clone();
        if !terminal.borrow().finished {
            let _ = tokio::time::timeout(Duration::from_secs(1), terminal.changed()).await;
        }
        self.stopped_error(fallback)
    }

    #[cfg(test)]
    pub(in crate::cli) fn stopped_for_test(error: &str) -> Self {
        let (generation_tx, generation_rx) = watch::channel(0u64);
        drop(generation_tx);
        let (control, control_rx) = mpsc::channel(1);
        drop(control_rx);
        let (_terminal_tx, terminal) = watch::channel(ControllerTaskState {
            finished: true,
            error: Some(error.to_string()),
        });
        Self {
            head_generation: generation_rx,
            control,
            terminal,
            task: tokio::spawn(async {}),
        }
    }
}

impl Drop for RunnerControllerHandle {
    fn drop(&mut self) {
        self.task.abort();
    }
}

pub async fn spawn_runner_controller(
    workspace_root: &Path,
    agent: &str,
    ownership: RunnerOwnership,
    shutdown: watch::Receiver<bool>,
) -> Result<RunnerControllerHandle> {
    // Preparation is the readiness handshake: config, API, authoritative
    // probe, and watcher installation all complete before the runner can
    // launch a configured child.
    let mut runtime = prepare_controller(
        workspace_root.to_path_buf(),
        agent.to_string(),
        Owner::Runner(ownership),
    )
    .await?;
    let (control_tx, control_rx) = mpsc::channel::<Control>(4);
    let (generation_tx, generation_rx) = watch::channel(1u64);
    let (terminal_tx, terminal_rx) = watch::channel(ControllerTaskState::default());
    let task = tokio::spawn(async move {
        // Keep the generation channel live until terminal task state has been
        // published, so a runner waking on channel closure can report the
        // actual controller error deterministically.
        let generation_liveness = generation_tx.clone();
        let result =
            run_controller_loop(&mut runtime, shutdown, control_rx, generation_tx, None).await;
        let state = ControllerTaskState {
            finished: true,
            error: result.err().map(|error| bounded_detail(&error)),
        };
        let _ = terminal_tx.send(state);
        drop(generation_liveness);
    });
    Ok(RunnerControllerHandle {
        head_generation: generation_rx,
        control: control_tx,
        terminal: terminal_rx,
        task,
    })
}

/// Affirmative `FEANORFS_SHARED_BUILD_CACHE` values (`1`, `true`, `yes`).
pub(super) struct ControllerRuntime {
    pub(super) core: ControllerCore,
    fs_rx: mpsc::Receiver<()>,
    burst_dirty: Arc<AtomicBool>,
    _watcher: notify::RecommendedWatcher,
}

pub(super) async fn prepare_controller(
    base: PathBuf,
    agent: String,
    owner: Owner,
) -> Result<ControllerRuntime> {
    let config = feanorfs_client::load_config(&base)?;
    ensure!(
        config.format_version >= 3,
        "continuous agent reconciliation requires a format-v3 workspace"
    );
    let api = Arc::new(feanorfs_client::open_api_client(&base, &config).await?);
    let db = feanorfs_client::open_client_db(&base).await?;
    let workspace_id = config.workspace_id.clone();
    let password = config.encryption_password.clone();
    let owner_pid = std::process::id();
    let owner_start_id = process_tree::process_start_identifier(owner_pid, "continuous-controller");

    let mut core = ControllerCore {
        base: base.clone(),
        agent: agent.clone(),
        owner,
        api: Arc::clone(&api),
        db,
        workspace_id: workspace_id.clone(),
        format_version: config.format_version,
        password,
        observer: HeadObserver::new_owned(api, &workspace_id),
        phase: ContinuousPhase::Starting,
        observed_head: None,
        observed_tree: None,
        settled_snapshot: None,
        pending_local: false,
        pending_remote: true,
        deferred_count: 0,
        attention: None,
        offline_failures: 0,
        lock_failures: 0,
        retry_at: None,
        held: None,
        holds: 0,
        owner_pid,
        owner_start_id: Some(owner_start_id),
        active: true,
        probe_agent_base: None,
        published_scope_change: None,
    };
    // Interactive dedup survives `agent run` restarts through the durable
    // record: an already-persisted request is never republished.
    if matches!(core.owner, Owner::Interactive(_)) {
        core.published_scope_change = core.load_persisted_scope_change_record();
    }
    core.publish_status();
    // Fail-closed restart recovery: a publish-pending scope-change record
    // means a previous process persisted the dedup record but the send
    // outcome is unknown. Never republish: mark it awaiting confirmation and
    // stop automatic mutation until explicit action.
    match &core.owner {
        Owner::Runner(ownership) => match ownership.scope_change_request_key(&base, &agent) {
            Ok(Some(key)) if key.publish_state == ScopeChangePublishState::PublishPending => {
                let _ = ownership.mark_scope_change_awaiting_confirmation(&base, &agent);
                core.enter_attention(ContinuousAttention {
                    reason: "scope_change_awaiting_confirmation".to_string(),
                    detail: "a previous scope-change request was persisted but never \
                                 confirmed; refusing automatic land until it is resolved"
                        .to_string(),
                });
            }
            Ok(_) | Err(_) => {}
        },
        Owner::Interactive(_) => {
            if core
                .published_scope_change
                .as_ref()
                .is_some_and(|record| record.message_id.is_none())
            {
                core.enter_attention(ContinuousAttention {
                    reason: "scope_change_awaiting_confirmation".to_string(),
                    detail: "a previous scope-change request was persisted but never confirmed; \
                             refusing automatic land until it is resolved"
                        .to_string(),
                });
            }
        }
    }

    // Install the watcher before the initial probe. Existing runner-owned
    // worktrees can change during a slow probe, and those events must survive
    // into the first reconciliation generation.
    let (fs_tx, fs_rx) = mpsc::channel::<()>(EVENT_CHANNEL_BOUND);
    let burst_dirty = Arc::new(AtomicBool::new(false));
    let burst_dirty_watch = Arc::clone(&burst_dirty);
    // Native events use the canonical path (e.g. /private/var on macOS).
    // Match that spelling once, otherwise stripping a /var root fails and
    // the private .feanorfs ancestor makes every real edit look ignored.
    let watched_dir = feanorfs_agent_core::agent_dir(&base, &agent)?
        .canonicalize()
        .context("canonicalize agent worktree for watching")?;
    let event_root = watched_dir.clone();
    let mut ignore_rules = feanorfs_agent_core::local::IgnoreRules::load(&watched_dir);
    let mut watcher =
        notify::recommended_watcher(move |result: std::result::Result<notify::Event, _>| {
            if let Ok(event) = result {
                ignore_rules.refresh();
                if event_can_change_scan(&event, &event_root, &mut ignore_rules)
                    && fs_tx.try_send(()).is_err()
                {
                    burst_dirty_watch.store(true, Ordering::Release);
                }
            }
        })
        .context("start agent worktree watcher")?;
    watcher
        .watch(&watched_dir, notify::RecursiveMode::Recursive)
        .context("watch agent worktree")?;

    let startup = match core.probe_authoritative_state().await {
        Ok(probe) => probe,
        Err(error) => {
            core.classify_operation_error(&error);
            core.active = false;
            core.publish_status();
            return Err(error).context("probe continuous agent state before launch");
        }
    };
    let startup_conflicts = startup.conflicts;
    core.apply_probe(startup);
    if startup_conflicts > 0 {
        core.enter_attention(ContinuousAttention {
            reason: "pending_conflicts".to_string(),
            detail: format!("{startup_conflicts} pre-existing overlap(s) need explicit resolution"),
        });
    } else {
        core.set_phase(core.pending_phase());
    }

    Ok(ControllerRuntime {
        core,
        fs_rx,
        burst_dirty,
        _watcher: watcher,
    })
}

/// The single controller loop shared by interactive and runner owners.
pub(super) async fn run_controller_loop(
    runtime: &mut ControllerRuntime,
    mut shutdown: watch::Receiver<bool>,
    mut control_rx: mpsc::Receiver<Control>,
    generation_tx: watch::Sender<u64>,
    mut child: Option<&mut InteractiveChild>,
) -> Result<LiveFinalOutcome> {
    let ControllerRuntime {
        core,
        fs_rx,
        burst_dirty,
        _watcher,
    } = runtime;

    let mut pending_flush: Option<oneshot::Sender<LiveFinalOutcome>> = None;
    let mut notified_head = None;
    // Register before entering the loop so a service-manager/user SIGTERM
    // cannot take the default process-exit path and orphan the already
    // admitted interactive process group.
    #[cfg(unix)]
    let mut terminate_signal: std::pin::Pin<Box<dyn std::future::Future<Output = ()> + Send>> =
        if child.is_some() {
            let mut signal =
                tokio::signal::unix::signal(tokio::signal::unix::SignalKind::terminate())
                    .context("install interactive SIGTERM handler")?;
            Box::pin(async move {
                let _ = signal.recv().await;
            })
        } else {
            Box::pin(std::future::pending())
        };
    #[cfg(not(unix))]
    let mut terminate_signal: std::pin::Pin<Box<dyn std::future::Future<Output = ()> + Send>> =
        Box::pin(std::future::pending());
    // One listener for the whole loop: a Ctrl+C during a pass is kept for the
    // next turn.
    let mut interrupt_signal = Box::pin(async {
        let _ = tokio::signal::ctrl_c().await;
    });

    loop {
        if let Some(tx) = pending_flush.take() {
            // Runner flush: include every queued filesystem generation before
            // the authoritative probe and bounded reconcile.
            watcher::capture_event_burst(core, fs_rx, burst_dirty, false).await;
            let outcome = core
                .flush_local(FINAL_FLUSH_BUDGET, SETTLE_PASSES, false)
                .await;
            let _ = tx.send(outcome);
        }
        // Refresh, land and flush also acknowledge heads. A signal arriving
        // during one of them may never reach the long-poll branch below.
        // Notify on the reconciled head regardless of how we learned it.
        if core.observed_head != notified_head {
            notified_head.clone_from(&core.observed_head);
            generation_tx.send_modify(|value| *value = value.saturating_add(1));
        }
        if burst_dirty.swap(false, Ordering::AcqRel) && core.attention.is_none() {
            core.mark_local_dirty();
        }
        if *shutdown.borrow() {
            break;
        }
        let now = tokio::time::Instant::now();
        let work = core.has_pending_work() && core.attention.is_none();
        // Offline or waiting for another pass: both generations stay queued,
        // and the hub is left alone until the retry window ends.
        let retry_at = core.retry_at.filter(|_| work).unwrap_or(now);
        let waiting = now < retry_at;
        let due = work && !waiting && (core.held.is_none() || core.retry_at.is_some());

        tokio::select! {
            // Requests to stop come first: a steady stream of new heads keeps
            // work due on every turn.
            biased;
            _ = shutdown.changed() => break,
            Some(Control::FlushFinal(tx)) = control_rx.recv() => {
                pending_flush = Some(tx);
            }
            exit = await_child(&mut child), if child.is_some() => {
                // Child exited: drain the final burst and make one bounded
                // final reconciliation attempt. A held change first gets a
                // bounded chance to be accepted; a signal ends that wait.
                watcher::capture_event_burst(core, fs_rx, burst_dirty, false).await;
                core.await_scope(FINAL_FLUSH_BUDGET, async {
                    tokio::select! {
                        () = &mut terminate_signal => {}
                        () = &mut interrupt_signal => {}
                    }
                })
                .await;
                let mut outcome = core.flush_local(FINAL_FLUSH_BUDGET, SETTLE_PASSES, true).await;
                outcome.child_exit = Some(match exit {
                    Some(Ok(status)) => exit_status_code(status),
                    Some(Err(error)) => {
                        tracing::warn!(?error, "wait for interactive agent child failed");
                        1
                    }
                    None => 1,
                });
                return Ok(outcome);
            }
            () = &mut terminate_signal, if child.is_some() => {
                // SIGTERM must follow the same bounded teardown as Ctrl+C,
                // including descendants and one final reconciliation pass.
                if let Some(child) = child.as_deref_mut() {
                    child.terminate().await;
                }
                watcher::capture_event_burst(core, fs_rx, burst_dirty, false).await;
                let mut outcome = core.flush_local(FINAL_FLUSH_BUDGET, STOP_PASSES, true).await;
                outcome.child_exit = Some(143);
                return Ok(outcome);
            }
            () = &mut interrupt_signal, if child.is_some() => {
                // The interactive child owns a separate process group/job, so
                // explicitly terminate the whole tree before final probing.
                if let Some(child) = child.as_deref_mut() {
                    child.terminate().await;
                }
                watcher::capture_event_burst(core, fs_rx, burst_dirty, false).await;
                let mut outcome = core.flush_local(FINAL_FLUSH_BUDGET, STOP_PASSES, true).await;
                outcome.child_exit = Some(130);
                return Ok(outcome);
            }
            () = std::future::ready(()), if due => {
                core.retry_at = None;
                if core.pending_local {
                    core.do_land().await;
                } else {
                    core.do_refresh().await;
                }
            }
            _ = tokio::time::sleep_until(retry_at), if waiting => {}
            _ = tokio::time::sleep_until(core.held.unwrap_or(now)), if core.held.is_some() => {
                core.held = None;
            }
            Some(()) = fs_rx.recv() => {
                watcher::capture_event_burst(core, fs_rx, burst_dirty, true).await;
                core.resume_after_resolution().await;
            }
            observation = core.observer.observe(HEAD_WAIT_WINDOW), if !waiting => {
                match observation {
                    Ok(observed) => {
                        if observed.changed {
                            // Any new head may carry an accepted scope.
                            core.release_hold();
                            let Some(head) = observed.head else {
                                core.observed_head = None;
                                core.observed_tree = None;
                                core.pending_remote = true;
                                core.settled_snapshot = None;
                                continue;
                            };
                            let previous_head = core.observed_head.clone();
                            match load_tree_root(core, &head).await {
                                Ok(tree) => {
                                    let tree_changed = core.observed_tree.as_deref() != Some(&tree);
                                    core.observed_head = Some(head.clone());
                                    core.observed_tree = Some(tree);
                                    if tree_changed {
                                        core.pending_remote = true;
                                        core.settled_snapshot = None;
                                    } else {
                                        // Signal-only snapshot: no file work.
                                        // Preserve the prior settled snapshot
                                        // so a terminal signal does not make
                                        // its own `about_snapshot` stale.
                                        core.update_settlement();
                                        core.publish_status();
                                    }
                                }
                                Err(error) => {
                                    // HeadObserver records a change before the
                                    // encrypted snapshot is loaded. Restore its
                                    // acknowledgement so a retry can observe
                                    // the same head again.
                                    core.observer.acknowledge(previous_head);
                                    core.pending_remote = true;
                                    core.settled_snapshot = None;
                                    core.classify_operation_error(&error);
                                }
                            }
                        }
                    }
                    Err(error)
                        if feanorfs_agent_core::api::is_retryable_transport_error(&error) =>
                    {
                        core.pending_remote = true;
                        core.settled_snapshot = None;
                        core.offline_failures = core.offline_failures.saturating_add(1);
                        core.retry_at = Some(
                            tokio::time::Instant::now() + LIVE_BACKOFF.delay(core.offline_failures),
                        );
                        core.set_phase(ContinuousPhase::Offline);
                    }
                    Err(error) => core.classify_operation_error(&error),
                }
                core.resume_after_resolution().await;
            }
        }
    }

    // Shutdown: drain and make one bounded final reconcile attempt.
    watcher::capture_event_burst(core, fs_rx, burst_dirty, false).await;
    if let Some(tx) = pending_flush.take() {
        let outcome = core
            .flush_local(FINAL_FLUSH_BUDGET, SETTLE_PASSES, false)
            .await;
        let _ = tx.send(outcome.clone());
        core.active = false;
        core.publish_status();
        return Ok(outcome);
    }
    Ok(core
        .flush_local(FINAL_FLUSH_BUDGET, SETTLE_PASSES, true)
        .await)
}

impl ControllerCore {
    pub(super) fn publish_status(&self) {
        let status = self.current_status();
        if let Err(error) =
            feanorfs_agent_core::write_continuous_status(&self.base, &self.agent, &status)
        {
            tracing::warn!(
                ?error,
                agent = self.agent,
                "publish continuous status failed"
            );
        }
    }
}

async fn load_tree_root(core: &ControllerCore, head: &str) -> Result<String> {
    let ctx = core.sync_ctx();
    let engine = feanorfs_agent_core::SnapshotEngine::new(&ctx);
    Ok(engine.load_snapshot(head).await?.root)
}
