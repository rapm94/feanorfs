use std::fs;

use super::super::DurableState;
use super::cache_entry;
use crate::durable::{
    atomic_overwrite, commit_durability_is_uncertain, set_atomic_faults, AtomicFaults,
};

#[test]
fn atomic_overwrite_happy_path_succeeds() {
    let dir = tempfile::tempdir().expect("create temp dir");
    set_atomic_faults(AtomicFaults::default());
    let path = dir.path().join("test.json");
    fs::write(&path, b"original").expect("seed file");

    atomic_overwrite(&path, b"replacement").expect("atomic overwrite should succeed");

    assert_eq!(fs::read_to_string(&path).expect("read back"), "replacement");
}

#[test]
fn atomic_overwrite_pre_commit_fault_preserves_old_bytes() {
    let dir = tempfile::tempdir().expect("create temp dir");
    let path = dir.path().join("test.json");
    fs::write(&path, b"original").expect("seed file");
    set_atomic_faults(AtomicFaults {
        fail_before_commit: true,
        fail_after_commit: false,
    });

    let error = atomic_overwrite(&path, b"replacement").expect_err("pre-commit fault must fail");

    assert!(error.to_string().contains("injected pre-commit fault"));
    assert_eq!(fs::read_to_string(&path).expect("read back"), "original");
    set_atomic_faults(AtomicFaults::default());
}

#[test]
fn atomic_overwrite_post_commit_fault_reports_uncertain_with_valid_new_bytes() {
    let dir = tempfile::tempdir().expect("create temp dir");
    let path = dir.path().join("test.json");
    fs::write(&path, b"original").expect("seed file");
    set_atomic_faults(AtomicFaults {
        fail_before_commit: false,
        fail_after_commit: true,
    });

    let error = atomic_overwrite(&path, b"replacement").expect_err("post-commit fault must fail");

    assert!(commit_durability_is_uncertain(&error));
    assert!(error
        .to_string()
        .contains("committed-but-durability-uncertain"));
    assert_eq!(fs::read_to_string(&path).expect("read back"), "replacement");
    set_atomic_faults(AtomicFaults::default());
}

#[test]
fn streaming_state_pre_commit_fault_preserves_old_bytes() {
    let dir = tempfile::tempdir().expect("create temp dir");
    let state_store = DurableState::new(dir.path()).expect("open durable state");
    let original = fs::read(state_store.state_path()).expect("read initial state");
    set_atomic_faults(AtomicFaults {
        fail_before_commit: true,
        fail_after_commit: false,
    });

    let error = state_store
        .with_write(|state| {
            state
                .local_files
                .insert("streamed.txt".into(), cache_entry("streamed", 1));
            Ok(())
        })
        .expect_err("pre-commit fault must fail");

    assert!(error.to_string().contains("injected pre-commit fault"));
    assert_eq!(
        fs::read(state_store.state_path()).expect("read state"),
        original
    );
    set_atomic_faults(AtomicFaults::default());
}

#[test]
fn streaming_state_post_commit_fault_reports_uncertain_with_new_bytes() {
    let dir = tempfile::tempdir().expect("create temp dir");
    let state_store = DurableState::new(dir.path()).expect("open durable state");
    set_atomic_faults(AtomicFaults {
        fail_before_commit: false,
        fail_after_commit: true,
    });

    let error = state_store
        .with_write(|state| {
            state
                .local_files
                .insert("streamed.txt".into(), cache_entry("streamed", 1));
            Ok(())
        })
        .expect_err("post-commit fault must fail");

    assert!(commit_durability_is_uncertain(&error));
    assert!(error
        .to_string()
        .contains("committed-but-durability-uncertain"));
    let persisted = fs::read_to_string(state_store.state_path()).expect("read state");
    assert!(persisted.contains("streamed.txt"));
    set_atomic_faults(AtomicFaults::default());
}

#[test]
fn wal_pre_commit_fault_preserves_old_state() {
    let dir = tempfile::tempdir().expect("create temp dir");
    set_atomic_faults(AtomicFaults::default());
    let state_store = DurableState::new(dir.path()).expect("open durable state");
    state_store
        .append_cache_delta(&[("before.txt".into(), cache_entry("before", 1))], &[])
        .expect("seed WAL state");
    set_atomic_faults(AtomicFaults {
        fail_before_commit: true,
        fail_after_commit: false,
    });

    let error = state_store
        .append_cache_delta(&[("dropped.txt".into(), cache_entry("dropped", 2))], &[])
        .expect_err("pre-commit fault must fail");

    assert!(error.to_string().contains("injected pre-commit fault"));
    set_atomic_faults(AtomicFaults::default());
    state_store
        .with_read(|state| {
            assert!(state.local_files.contains_key("before.txt"));
            assert!(!state.local_files.contains_key("dropped.txt"));
            Ok(())
        })
        .expect("read preserved WAL state");
}

#[test]
fn wal_post_commit_fault_reports_uncertain_with_committed_delta() {
    let dir = tempfile::tempdir().expect("create temp dir");
    set_atomic_faults(AtomicFaults::default());
    let state_store = DurableState::new(dir.path()).expect("open durable state");
    set_atomic_faults(AtomicFaults {
        fail_before_commit: false,
        fail_after_commit: true,
    });

    let error = state_store
        .append_cache_delta(&[("delta.txt".into(), cache_entry("delta", 3))], &[])
        .expect_err("post-commit fault must fail");

    assert!(commit_durability_is_uncertain(&error));
    assert!(error
        .to_string()
        .contains("committed-but-durability-uncertain"));
    set_atomic_faults(AtomicFaults::default());
    state_store
        .with_read(|state| {
            assert!(state.local_files.contains_key("delta.txt"));
            Ok(())
        })
        .expect("committed WAL delta must persist on reload");
}
