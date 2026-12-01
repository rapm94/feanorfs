use super::controller::*;
use super::interactive::*;
use crate::cli::process_tree;
use feanorfs_agent_core::{ContinuousOwnerLock, HeadObserver};
use feanorfs_common::{ContinuousAttention, ContinuousPhase};
use std::path::Path;
use std::process::Stdio;
use std::sync::Arc;
use std::time::Duration;
use tokio::sync::mpsc;

#[test]
fn shared_build_cache_is_opt_in_and_preserves_isolation() {
    let root = Path::new("/workspace");
    assert_eq!(
        shared_build_cache_target_dir(Some("1"), root, true, None),
        Some(root.join("target"))
    );
    assert_eq!(
        shared_build_cache_target_dir(Some(" TRUE "), root, true, None),
        Some(root.join("target"))
    );
    assert!(shared_build_cache_target_dir(None, root, true, None).is_none());
    assert!(shared_build_cache_target_dir(Some("0"), root, true, None).is_none());
    assert!(shared_build_cache_target_dir(Some("false"), root, true, None).is_none());
    assert!(
        shared_build_cache_target_dir(Some("1"), root, false, None).is_none(),
        "a folder without Cargo.toml has no shared target directory"
    );
    assert!(
        shared_build_cache_target_dir(
            Some("1"),
            root,
            true,
            Some(std::ffi::OsStr::new("/elsewhere/target")),
        )
        .is_none(),
        "an explicit CARGO_TARGET_DIR always wins"
    );
}

#[tokio::test(start_paused = true)]
async fn continuous_events_cannot_starve_debounce_deadline() {
    let (tx, mut rx) = mpsc::channel(8);
    tx.send(()).await.unwrap();
    let sender = tokio::spawn(async move {
        loop {
            tokio::time::sleep(Duration::from_millis(100)).await;
            if tx.send(()).await.is_err() {
                break;
            }
        }
    });
    let result = tokio::time::timeout(
        Duration::from_secs(11),
        drain_event_burst(&mut rx, Duration::from_millis(500), false),
    )
    .await;
    sender.abort();
    assert!(result.expect("continuous writes must not starve control/shutdown"));
}

#[tokio::test(start_paused = true)]
async fn drain_reports_events_and_waits_for_the_final_quiet_period() {
    let (tx, mut rx) = mpsc::channel(8);
    tx.send(()).await.unwrap();
    let sender = tokio::spawn(async move {
        // The second event lands inside the original 10 ms quiet window
        // and the third one after its UNRESTARTED deadline (t=12 > 10):
        // consuming it is only possible if the timer restarted at the
        // previous event. Virtual time makes this ordering exact.
        tokio::time::sleep(Duration::from_millis(5)).await;
        tx.send(()).await.unwrap();
        tokio::time::sleep(Duration::from_millis(7)).await;
        tx.send(()).await.unwrap();
    });
    assert!(drain_event_burst(&mut rx, Duration::from_millis(10), false).await);
    sender.await.unwrap();
    assert!(
        rx.try_recv().is_err(),
        "quiet timer must restart after each burst event"
    );
}

#[tokio::test]
async fn retryable_refresh_failure_retains_pending_remote_work() {
    let base = tempfile::tempdir().unwrap();
    let listener = std::net::TcpListener::bind("127.0.0.1:0").unwrap();
    let unavailable = listener.local_addr().unwrap();
    drop(listener);
    let config = feanorfs_client::Config {
        server_url: format!("http://{unavailable}"),
        workspace_id: "continuous-refresh-test".to_string(),
        encryption_password: Some("e".repeat(64)),
        server_password: None,
        tls_ca_pem: None,
        format_version: 3,
        hub_local: false,
        relay: None,
        mesh: None,
    };
    feanorfs_client::save_config(base.path(), &config).unwrap();
    let worktree = feanorfs_agent_core::agent_dir(base.path(), "worker").unwrap();
    std::fs::create_dir_all(&worktree).unwrap();
    std::fs::create_dir_all(worktree.parent().unwrap().join("state")).unwrap();
    let owner = ContinuousOwnerLock::try_acquire(base.path(), "worker")
        .unwrap()
        .expect("interactive owner");
    let db = feanorfs_client::open_client_db(base.path()).await.unwrap();
    let api = Arc::new(feanorfs_agent_core::ApiClient::new(
        &config.server_url,
        None,
    ));
    let mut core = ControllerCore {
        base: base.path().to_path_buf(),
        agent: "worker".to_string(),
        owner: Owner::Interactive(owner),
        api: Arc::clone(&api),
        db,
        workspace_id: config.workspace_id,
        format_version: config.format_version,
        password: config.encryption_password,
        observer: HeadObserver::new_owned(api, "continuous-refresh-test"),
        phase: ContinuousPhase::Idle,
        observed_head: Some("a".repeat(64)),
        observed_tree: Some("b".repeat(64)),
        settled_snapshot: Some("a".repeat(64)),
        pending_local: false,
        pending_remote: false,
        deferred_count: 0,
        attention: None,
        offline_failures: 0,
        retry_at: None,
        owner_pid: std::process::id(),
        owner_start_id: None,
        active: true,
        probe_agent_base: None,
        published_scope_change: None,
    };

    core.do_refresh().await;

    assert!(
        core.pending_remote,
        "failed inbound work must remain queued"
    );
    assert!(core.settled_snapshot.is_none());
    assert_eq!(core.phase, ContinuousPhase::Offline);
    assert!(core.retry_at.is_some());
}

#[cfg(unix)]
#[tokio::test]
async fn interactive_child_exit_terminates_its_descendants() {
    let directory = tempfile::tempdir().unwrap();
    let pid_file = directory.path().join("descendant.pid");
    let mut command = tokio::process::Command::new("sh");
    command
        .arg("-c")
        .arg("sleep 30 & echo $! > \"$1\"")
        .arg("interactive-child-test")
        .arg(&pid_file)
        .stdin(Stdio::null())
        .stdout(Stdio::null())
        .stderr(Stdio::null());
    let mut child = InteractiveChild::spawn(&mut command).unwrap();
    let descendant_pid = tokio::time::timeout(Duration::from_secs(2), async {
        loop {
            if let Ok(value) = tokio::fs::read_to_string(&pid_file).await {
                if let Ok(pid) = value.trim().parse::<u32>() {
                    break pid;
                }
            }
            tokio::time::sleep(Duration::from_millis(10)).await;
        }
    })
    .await
    .expect("child published descendant pid");
    let identity = process_tree::ProcessIdentity::capture(descendant_pid)
        .expect("descendant is live before direct child cleanup");

    assert!(child.wait().await.unwrap().success());
    tokio::time::timeout(Duration::from_secs(2), async {
        while identity.is_current() {
            tokio::time::sleep(Duration::from_millis(10)).await;
        }
    })
    .await
    .expect("direct child exit must terminate descendants");
}

fn settled_outcome() -> LiveFinalOutcome {
    LiveFinalOutcome {
        settled: true,
        offline: false,
        attention: None,
        settled_snapshot: Some("a".repeat(64)),
        deferred_count: 0,
        child_exit: Some(0),
    }
}

#[test]
fn ephemeral_gate_requires_a_clean_settled_run() {
    assert!(ephemeral_cleanup_gate(&settled_outcome()).is_ok());

    let mut conflicted = settled_outcome();
    conflicted.attention = Some(ContinuousAttention {
        reason: "pending_conflicts".to_string(),
        detail: "overlap".to_string(),
    });
    assert!(ephemeral_cleanup_gate(&conflicted).is_err());

    let mut unlanded = settled_outcome();
    unlanded.settled = false;
    unlanded.offline = true;
    assert!(ephemeral_cleanup_gate(&unlanded).is_err());

    let mut deferred = settled_outcome();
    deferred.deferred_count = 1;
    assert!(ephemeral_cleanup_gate(&deferred).is_err());

    let mut child_failed = settled_outcome();
    child_failed.child_exit = Some(1);
    assert!(ephemeral_cleanup_gate(&child_failed).is_err());
}

#[tokio::test]
async fn ephemeral_cleanup_removes_only_a_settled_worktree() {
    let base = tempfile::tempdir().unwrap();
    feanorfs_client::save_config(
        base.path(),
        &feanorfs_client::Config {
            server_url: "http://127.0.0.1:1".to_string(),
            workspace_id: "ephemeral-test".to_string(),
            encryption_password: Some("e".repeat(64)),
            server_password: None,
            tls_ca_pem: None,
            format_version: 3,
            hub_local: false,
            relay: None,
            mesh: None,
        },
    )
    .unwrap();
    let worktree = feanorfs_agent_core::agent_dir(base.path(), "worker").unwrap();
    std::fs::create_dir_all(&worktree).unwrap();

    let mut conflicted = settled_outcome();
    conflicted.attention = Some(ContinuousAttention {
        reason: "pending_conflicts".to_string(),
        detail: "overlap".to_string(),
    });
    maybe_clean_ephemeral_worktree(base.path(), "worker", &conflicted)
        .await
        .unwrap();
    assert!(worktree.exists(), "conflicts must retain the worktree");

    maybe_clean_ephemeral_worktree(base.path(), "worker", &settled_outcome())
        .await
        .unwrap();
    assert!(!worktree.exists(), "a settled run removes its worktree");
}

#[cfg(test)]
mod pinned_generation_tests {
    use super::super::controller::{revalidate_pinned_generation, LandRefusal};
    use feanorfs_agent_core::AcceptedWorkDescriptor;
    use feanorfs_common::{
        WorkProposalStatus, WorkScope, WorkStatusResult, WorkTaskState, WorkTaskStatus,
    };

    fn hex_id(byte: u8) -> String {
        std::iter::repeat_n(byte as char, 64).collect()
    }

    fn proposal(state: WorkTaskState, sequence: u64, intent: u8) -> WorkProposalStatus {
        WorkProposalStatus {
            agent: "worker".to_string(),
            state,
            sequence,
            intent_message_id: hex_id(intent),
            coordinator: None,
            accepted_scope: WorkScope::default(),
            capabilities: vec![],
            decision: None,
            accepted_overlap: vec![],
            amendments: vec![],
            causal_refs: vec![],
            inspected_snapshot: None,
            verification: None,
            outcome: None,
            reason: None,
            source_message_id: hex_id(b's'),
            updated_at_ms: 0,
        }
    }

    fn projection(tasks: Vec<WorkTaskStatus>, incomplete: bool) -> WorkStatusResult {
        WorkStatusResult {
            cursor: hex_id(b'c'),
            cursor_reset: false,
            projection_incomplete: incomplete,
            messages_processed: 0,
            tasks,
            evidence_count: 0,
            dropped_count: 0,
            updated_at_ms: 0,
            applied_message_ids: vec![],
        }
    }

    fn descriptor(intent: u8, sequence: u64) -> AcceptedWorkDescriptor {
        AcceptedWorkDescriptor {
            schema_version: feanorfs_agent_core::ACCEPTED_WORK_SCHEMA_VERSION,
            task_id: "parser-impl".to_string(),
            agent: "worker".to_string(),
            intent_message_id: hex_id(intent),
            sequence,
            scope: WorkScope::default(),
            capabilities: vec![],
            coordinator: None,
            causal_base: None,
            base_snapshot: hex_id(b'b'),
            message_fingerprint: hex_id(b'f'),
            source_message_id: hex_id(b's'),
            updated_at_ms: 0,
        }
    }

    fn task(proposals: Vec<WorkProposalStatus>) -> WorkTaskStatus {
        WorkTaskStatus {
            task_id: "parser-impl".to_string(),
            state: WorkTaskState::Accepted,
            proposals,
        }
    }

    #[test]
    fn current_accepted_generation_passes() {
        let projection = projection(
            vec![task(vec![proposal(WorkTaskState::Accepted, 1, b'a')])],
            false,
        );
        assert!(revalidate_pinned_generation(&projection, &descriptor(b'a', 1)).is_ok());
    }

    #[test]
    fn incomplete_projection_refuses() {
        let projection = projection(
            vec![task(vec![proposal(WorkTaskState::Accepted, 1, b'a')])],
            true,
        );
        assert!(matches!(
            revalidate_pinned_generation(&projection, &descriptor(b'a', 1)),
            Err(LandRefusal::ProjectionIncomplete)
        ));
    }

    #[test]
    fn missing_task_or_proposal_refuses() {
        let empty = projection(vec![], false);
        assert!(matches!(
            revalidate_pinned_generation(&empty, &descriptor(b'a', 1)),
            Err(LandRefusal::GenerationMissing)
        ));
        let other_task = projection(
            vec![WorkTaskStatus {
                task_id: "other-task".to_string(),
                state: WorkTaskState::Accepted,
                proposals: vec![proposal(WorkTaskState::Accepted, 1, b'a')],
            }],
            false,
        );
        assert!(matches!(
            revalidate_pinned_generation(&other_task, &descriptor(b'a', 1)),
            Err(LandRefusal::GenerationMissing)
        ));
    }

    #[test]
    fn terminal_state_refuses() {
        let projection = projection(
            vec![task(vec![proposal(WorkTaskState::Completed, 1, b'a')])],
            false,
        );
        assert!(matches!(
            revalidate_pinned_generation(&projection, &descriptor(b'a', 1)),
            Err(LandRefusal::Superseded)
        ));
    }

    #[test]
    fn higher_sequence_supersedes() {
        let projection = projection(
            vec![task(vec![
                proposal(WorkTaskState::Accepted, 1, b'a'),
                proposal(WorkTaskState::Accepted, 2, b'b'),
            ])],
            false,
        );
        assert!(matches!(
            revalidate_pinned_generation(&projection, &descriptor(b'a', 1)),
            Err(LandRefusal::Superseded)
        ));
        // The newest generation itself still passes.
        assert!(revalidate_pinned_generation(&projection, &descriptor(b'b', 2)).is_ok());
    }

    #[test]
    fn equal_sequence_tie_breaks_toward_smallest_intent_id() {
        // hex_id(b'a') < hex_id(b'b'): the smaller id is the current
        // generation at equal sequence; the larger is superseded.
        let projection = projection(
            vec![task(vec![
                proposal(WorkTaskState::Accepted, 3, b'b'),
                proposal(WorkTaskState::Accepted, 3, b'a'),
            ])],
            false,
        );
        assert!(revalidate_pinned_generation(&projection, &descriptor(b'a', 3)).is_ok());
        assert!(matches!(
            revalidate_pinned_generation(&projection, &descriptor(b'b', 3)),
            Err(LandRefusal::Superseded)
        ));
    }
}
