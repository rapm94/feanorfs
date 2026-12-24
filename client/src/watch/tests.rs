use super::{
    acquire_watcher_sync_guard, coalesce_watch_burst, coalesce_watch_burst_bounded,
    dirty_scan_paths, event_can_change_scan, event_paths_warrant_sync,
    event_paths_warrant_sync_under, event_warrants_sync, event_warrants_sync_under,
    event_watch_signal, run_multiplexed_watch_with, wait_for_retry, CompletedPass, DirtyCoalescer,
    PrunedWatch, SyncRetryGate, WatchRegistrar, WatchSignal, WorkspaceRetryDelay,
    WorkspaceWatchRunner, MAX_DIRTY_PATHS, RESCAN_BACKSTOP, WATCH_BACKOFF,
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

#[tokio::test]
async fn watcher_waits_for_the_sync_lock_then_rechecks_pause() {
    let dir = tempfile::tempdir().unwrap();
    let base = dir.path().join("ws");
    std::fs::create_dir_all(&base).unwrap();
    let held = feanorfs_agent_core::lock::SyncLock::acquire(&base).unwrap();
    let mut guard = std::pin::pin!(acquire_watcher_sync_guard(&base));
    let early = tokio::time::timeout(std::time::Duration::from_millis(100), &mut guard).await;
    assert!(early.is_err(), "another pass is waited for, not failed");
    crate::tray_state::set_paused(&base, true).unwrap();
    drop(held);
    assert!(guard.await.unwrap().is_none());
}

#[tokio::test]
async fn a_pass_releases_the_sync_lock_before_publishing_status() {
    let dir = tempfile::tempdir().unwrap();
    let hub_dir = tempfile::tempdir().unwrap();
    let base = dir.path().to_path_buf();
    std::fs::write(base.join("file.txt"), "content").unwrap();
    // A live agent makes publication take the runner lifecycle lock. Holding
    // it here keeps publication from finishing.
    let worktree = feanorfs_agent_core::agent_dir(&base, "worker").unwrap();
    std::fs::create_dir_all(&worktree).unwrap();
    std::fs::create_dir_all(worktree.parent().unwrap().join("state")).unwrap();
    let status = feanorfs_agent_core::build_status(
        "worker",
        true,
        feanorfs_common::ContinuousPhase::Idle,
        None,
        None,
        None,
        false,
        0,
        None,
        Some(std::process::id()),
        None,
    );
    feanorfs_agent_core::write_continuous_status(&base, "worker", &status).unwrap();
    let agents = worktree.parent().unwrap().parent().unwrap();
    let lifecycle = std::fs::File::create(agents.join("runner-configure.lock")).unwrap();
    lifecycle.lock().unwrap();

    let hub = feanorfs_agent_core::LocalHub::open(hub_dir.path().to_path_buf(), None)
        .await
        .unwrap();
    let api = feanorfs_agent_core::ApiClient::local(hub.clone(), None);
    let workspace = base.clone();
    let pass = std::thread::spawn(move || {
        tokio::runtime::Runtime::new().unwrap().block_on(async {
            let api = feanorfs_agent_core::ApiClient::local(hub, None);
            let db = crate::open_client_db(&workspace).await.unwrap();
            let mut observer = feanorfs_agent_core::HeadObserver::new(&api, "publish-test");
            let password = "e".repeat(64);
            super::sync_once(
                &api,
                &db,
                &workspace,
                "publish-test",
                Some(&password),
                "test pass",
                false,
                false,
                None,
                &mut observer,
                &mut None,
            )
            .await
        })
    });

    // Once the pass has published its head, only status publication is left.
    tokio::time::timeout(Duration::from_secs(30), async {
        while api.get_head("publish-test").await.unwrap().is_none()
            || feanorfs_agent_core::lock::SyncLock::acquire(&base).is_err()
        {
            tokio::time::sleep(Duration::from_millis(10)).await;
        }
    })
    .await
    .expect("the sync lock is free while status publication is blocked");
    assert!(!pass.is_finished(), "publication is still waiting");
    drop(lifecycle);
    assert!(pass.join().unwrap().unwrap());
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
    let root = PathBuf::from("/home/test/.feanorfs/workspaces/opaque/agents/mac-opencode/worktree");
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
    let clock = std::sync::Arc::new(std::sync::Mutex::new(Instant::now()));
    let test_clock = std::sync::Arc::clone(&clock);
    let mut gate = SyncRetryGate::with_clock(move || *test_clock.lock().unwrap());
    assert!(gate.ready());
    assert!(gate.deadline().is_none());
    gate.noted_failure(1);
    assert!(!gate.ready(), "attempt must wait out the backoff");
    assert!(gate.deadline().is_some(), "failure must arm a retry timer");
    *clock.lock().unwrap() += Duration::from_secs(9);
    assert!(!gate.ready());
    *clock.lock().unwrap() += Duration::from_secs(2);
    assert!(gate.ready(), "backoff elapsed; the next attempt may run");
    // A success clears the failure state so the next attempt is immediate.
    gate.noted_success();
    assert!(gate.ready());
    assert!(gate.deadline().is_none());
    // Failures compound up to the bounded maximum.
    gate.noted_failure(10);
    assert!(!gate.ready());
    *clock.lock().unwrap() += Duration::from_secs(300);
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

#[tokio::test(start_paused = true)]
async fn single_save_settles_after_one_quiet_window() {
    let (tx, mut rx) = tokio::sync::mpsc::channel(8);
    tx.try_send(WatchSignal::DirtyPaths(vec!["src/main.rs".to_owned()]))
        .expect("queue one save");
    let first = rx.recv().await.expect("receive initial event");
    let quiet = Duration::from_millis(120);
    let max_wait = Duration::from_millis(500);

    let started = tokio::time::Instant::now();
    let signal = coalesce_watch_burst_bounded(first, &mut rx, quiet, max_wait).await;
    let elapsed = started.elapsed();

    assert!(
        elapsed >= quiet,
        "the quiet settle window must elapse before dispatching"
    );
    assert!(
        elapsed < max_wait,
        "a single save must not wait for the burst cap"
    );
    assert_eq!(
        signal,
        WatchSignal::DirtyPaths(vec!["src/main.rs".to_owned()])
    );
    drop(tx);
}

#[tokio::test(start_paused = true)]
async fn continuous_event_stream_flushes_at_the_max_wait_cap() {
    let (tx, mut rx) = tokio::sync::mpsc::channel(64);
    tx.try_send(WatchSignal::DirtyPaths(vec!["src/main.rs".to_owned()]))
        .expect("queue first event");
    let sender = tokio::spawn(async move {
        loop {
            tokio::time::sleep(Duration::from_millis(40)).await;
            if tx
                .send(WatchSignal::DirtyPaths(vec!["src/main.rs".to_owned()]))
                .await
                .is_err()
            {
                break;
            }
        }
    });
    let first = rx.recv().await.expect("receive initial event");
    let quiet = Duration::from_millis(120);
    let max_wait = Duration::from_millis(500);

    let started = tokio::time::Instant::now();
    let signal = coalesce_watch_burst_bounded(first, &mut rx, quiet, max_wait).await;
    let elapsed = started.elapsed();
    sender.abort();

    assert!(
        elapsed >= max_wait,
        "a continuous burst must flush once the cap elapses"
    );
    assert!(
        elapsed <= max_wait + quiet,
        "the burst must not run past the cap by more than one quiet window"
    );
    assert_eq!(
        signal,
        WatchSignal::DirtyPaths(vec!["src/main.rs".to_owned()]),
        "the whole burst collapses into one signal"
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
    // A notice that names its directory matters only if a scan looks there.
    for (path, matters) in [
        ("", true),
        ("src", true),
        ("node_modules/pkg", false),
        (".git/objects", false),
    ] {
        let named = rescan.clone().add_path(root.join(path));
        assert_eq!(
            event_watch_signal(&named, &root, &mut rules).is_some(),
            matters,
            "{path}"
        );
        assert_eq!(
            event_can_change_scan(&named, &root, &mut rules),
            matters,
            "{path}"
        );
    }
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

#[tokio::test]
async fn multiplexed_watcher_starts_and_stops_workspaces_dynamically() {
    use std::collections::VecDeque;
    use std::sync::{Arc, Mutex};

    let a = PathBuf::from("/tmp/multiplex-a");
    let b = PathBuf::from("/tmp/multiplex-b");
    let refreshes = Arc::new(Mutex::new(VecDeque::from([
        Some(vec![a.clone()]),
        Some(vec![a.clone(), b.clone()]),
        Some(vec![b.clone()]),
        None,
    ])));
    let refresh = {
        let refreshes = Arc::clone(&refreshes);
        move || {
            let next = refreshes.lock().unwrap().pop_front().unwrap();
            Ok(next)
        }
    };
    let (started_tx, mut started_rx) = tokio::sync::mpsc::unbounded_channel::<PathBuf>();
    let (stopped_tx, mut stopped_rx) = tokio::sync::mpsc::unbounded_channel::<PathBuf>();
    struct StopSignal {
        path: PathBuf,
        tx: tokio::sync::mpsc::UnboundedSender<PathBuf>,
    }
    impl Drop for StopSignal {
        fn drop(&mut self) {
            let _ = self.tx.send(self.path.clone());
        }
    }
    let runner: WorkspaceWatchRunner = Arc::new(move |workspace| {
        let started = started_tx.clone();
        let stopped = stopped_tx.clone();
        Box::pin(async move {
            let _stop = StopSignal {
                path: workspace.clone(),
                tx: stopped,
            };
            let _ = started.send(workspace);
            std::future::pending::<()>().await;
            Ok(())
        })
    });
    let releases = Arc::new(Mutex::new(Vec::<Vec<PathBuf>>::new()));
    let release = {
        let releases = Arc::clone(&releases);
        move |active: &[PathBuf]| releases.lock().unwrap().push(active.to_vec())
    };
    let retry: WorkspaceRetryDelay = Arc::new(|_| Duration::from_millis(5));
    let handle = tokio::spawn(run_multiplexed_watch_with(
        Duration::from_millis(10),
        refresh,
        runner,
        retry,
        release,
    ));

    let first = tokio::time::timeout(Duration::from_secs(1), started_rx.recv())
        .await
        .expect("first workspace watcher starts")
        .expect("start event");
    assert_eq!(first, a);
    let second = tokio::time::timeout(Duration::from_secs(1), started_rx.recv())
        .await
        .expect("added workspace watcher starts")
        .expect("start event");
    assert_eq!(second, b);
    let removed = tokio::time::timeout(Duration::from_secs(1), stopped_rx.recv())
        .await
        .expect("removed workspace watcher stops")
        .expect("stop event");
    assert_eq!(removed, a);

    handle
        .await
        .expect("multiplexer task exits")
        .expect("multiplexer exits on None");
    let stopped = tokio::time::timeout(Duration::from_secs(1), stopped_rx.recv())
        .await
        .expect("remaining workspace watcher stops on exit")
        .expect("stop event");
    assert_eq!(stopped, b);
    assert_eq!(
        *releases.lock().unwrap(),
        vec![vec![b.clone()]],
        "only removed workspace leases are released"
    );
}

#[tokio::test]
async fn multiplexed_watcher_isolates_workspace_errors() {
    use std::collections::VecDeque;
    use std::sync::atomic::{AtomicUsize, Ordering};
    use std::sync::{Arc, Mutex};

    let failing = PathBuf::from("/tmp/multiplex-failing");
    let healthy = PathBuf::from("/tmp/multiplex-healthy");
    let refreshes = Arc::new(Mutex::new(VecDeque::from([
        Some(vec![failing.clone(), healthy.clone()]),
        None,
    ])));
    let refresh = {
        let refreshes = Arc::clone(&refreshes);
        move || {
            let next = refreshes.lock().unwrap().pop_front().unwrap();
            Ok(next)
        }
    };
    let attempts = Arc::new(AtomicUsize::new(0));
    let (healthy_tx, mut healthy_rx) = tokio::sync::mpsc::unbounded_channel::<PathBuf>();
    let runner: WorkspaceWatchRunner = {
        let attempts = Arc::clone(&attempts);
        Arc::new(move |workspace| {
            if workspace == failing {
                attempts.fetch_add(1, Ordering::SeqCst);
                Box::pin(async { Err(anyhow::anyhow!("broken workspace state")) })
            } else {
                let healthy_tx = healthy_tx.clone();
                Box::pin(async move {
                    let _ = healthy_tx.send(workspace);
                    std::future::pending::<()>().await;
                    Ok(())
                })
            }
        })
    };
    let retry: WorkspaceRetryDelay = Arc::new(|_| Duration::from_millis(5));
    let handle = tokio::spawn(run_multiplexed_watch_with(
        Duration::from_millis(40),
        refresh,
        runner,
        retry,
        |_| {},
    ));

    let started = tokio::time::timeout(Duration::from_secs(1), healthy_rx.recv())
        .await
        .expect("healthy sibling keeps running")
        .expect("start event");
    assert_eq!(started, healthy);
    tokio::time::timeout(Duration::from_secs(1), async {
        while attempts.load(Ordering::SeqCst) < 2 {
            tokio::time::sleep(Duration::from_millis(5)).await;
        }
    })
    .await
    .expect("failing workspace retries independently");
    handle
        .await
        .expect("multiplexer task exits")
        .expect("multiplexer exits on None");
}

#[test]
fn a_full_queue_records_that_changes_were_dropped() {
    let (queue, mut signals) = tokio::sync::mpsc::channel(1);
    let overflowed = std::sync::atomic::AtomicBool::new(false);
    let dirty = |name: &str| WatchSignal::DirtyPaths(vec![name.to_owned()]);

    super::queue_signal(&queue, &overflowed, dirty("first"));
    assert!(!overflowed.load(std::sync::atomic::Ordering::Acquire));
    super::queue_signal(&queue, &overflowed, dirty("dropped"));

    assert!(overflowed.load(std::sync::atomic::Ordering::Acquire));
    assert_eq!(signals.try_recv().unwrap(), dirty("first"));
    assert!(signals.try_recv().is_err());
}
