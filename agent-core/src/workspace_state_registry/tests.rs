use crate::workspace_layout::{
    ensure_workspace_state_in, find_workspace_state_in, workspace_state_id, workspace_state_path_in,
};
use fs2::FileExt;
use std::fs;
use std::path::{Path, PathBuf};
use std::time::Duration;

use super::index::{index_lookup_location, index_path, load_identity_index, remove_index_slot};
use super::leases::{
    open_lease_file, release_state_leases_except_in, shared_leases, ExclusiveStateLease,
};
use super::records::{read_slot_tombstone, write_slot_tombstone};
use super::retire::{
    quarantined_slot_name, retire_workspace_state_in, retirement_binding_unchanged,
    sweep_quarantine, sweep_retired_state_in, sweep_tombstoned_slots,
};
use super::*;

fn prepare_slot(root: &Path, workspace: &Path) -> (PathBuf, String) {
    let slot = workspace_state_id(workspace).unwrap();
    let state = crate::workspace_layout::ensure_workspace_state_in(workspace, root).unwrap();
    std::fs::write(state.join("config.json"), b"capability").unwrap();
    (state, slot)
}

#[test]
fn index_roundtrips_identity_and_location_entries() {
    let root = tempfile::tempdir().unwrap();
    let workspaces = root.path().join("workspaces");
    fs::create_dir_all(&workspaces).unwrap();
    let slot_a = "a".repeat(64);
    let slot_b = "b".repeat(64);

    upsert_index_entry(root.path(), "identity-a", "/workspace/a", &slot_a).unwrap();
    upsert_index_entry(root.path(), "identity-b", "/workspace/b", &slot_b).unwrap();
    let index = load_identity_index(root.path()).unwrap();
    assert_eq!(
        index.entries.get("identity-a").map(String::as_str),
        Some(slot_a.as_str())
    );
    assert_eq!(
        index.entries.get("identity-b").map(String::as_str),
        Some(slot_b.as_str())
    );
    assert_eq!(
        index_lookup_location(root.path(), "/workspace/a").unwrap(),
        Some(workspaces.join(&slot_a))
    );

    remove_index_slot(root.path(), "identity-a", &slot_a).unwrap();
    let index = load_identity_index(root.path()).unwrap();
    assert!(!index.entries.contains_key("identity-a"));
    assert!(index.entries.contains_key("identity-b"));
    assert!(!index.locations.contains_key("/workspace/a"));
    assert!(index.locations.contains_key("/workspace/b"));
}

#[test]
fn retire_refuses_live_and_unauthenticated_state() {
    let root = tempfile::tempdir().unwrap();
    let workspace = tempfile::tempdir().unwrap();
    let (state, _slot) = prepare_slot(root.path(), workspace.path());
    let identity = fs::read(state.join("identity")).unwrap();

    // Live folder: fail closed, bytes untouched.
    let error =
        retire_workspace_state_in(root.path(), workspace.path(), Duration::ZERO).unwrap_err();
    assert!(error.to_string().contains("still live"));
    assert_eq!(fs::read(state.join("config.json")).unwrap(), b"capability");

    // Unauthenticated (no identity): fail closed.
    fs::remove_file(state.join("identity")).unwrap();
    let error =
        retire_workspace_state_in(root.path(), workspace.path(), Duration::ZERO).unwrap_err();
    assert!(error.to_string().contains("unauthenticated"));

    // A recorded identity without its exact location is not enough to
    // authorize retirement.
    fs::write(state.join("identity"), identity).unwrap();
    fs::remove_file(state.join("location")).unwrap();
    let error =
        retire_workspace_state_in(root.path(), workspace.path(), Duration::ZERO).unwrap_err();
    assert!(error.to_string().contains("no recorded location"));
    assert_eq!(fs::read(state.join("config.json")).unwrap(), b"capability");
}

#[test]
fn relocated_workspace_state_can_be_retired_by_its_current_path() {
    let root = tempfile::tempdir().unwrap();
    let parent = tempfile::tempdir().unwrap();
    let original = parent.path().join("before");
    let relocated = parent.path().join("after");
    fs::create_dir(&original).unwrap();
    let state = crate::workspace_layout::ensure_workspace_state_in(&original, root.path()).unwrap();
    let slot = state.file_name().unwrap().to_str().unwrap().to_string();
    fs::write(state.join("config.json"), b"capability").unwrap();

    fs::rename(&original, &relocated).unwrap();
    let resolved =
        crate::workspace_layout::ensure_workspace_state_in(&relocated, root.path()).unwrap();
    assert_eq!(resolved, state);
    assert_eq!(
        index_lookup_location(
            root.path(),
            fs::canonicalize(&relocated).unwrap().to_str().unwrap()
        )
        .unwrap(),
        Some(state.clone())
    );

    fs::remove_dir_all(&relocated).unwrap();
    let record = retire_workspace_state_in(root.path(), &relocated, Duration::ZERO).unwrap();
    assert_eq!(record.slot, slot);
    assert!(record.quarantined);
    assert!(!state.exists());
}

#[test]
fn retire_grace_then_sweep_quarantines_and_deletes_verified_state() {
    std::env::set_var("FEANORFS_RETIRE_QUARANTINE_SECS", "0");
    let root = tempfile::tempdir().unwrap();
    let workspace = tempfile::tempdir().unwrap();
    let (state, slot) = prepare_slot(root.path(), workspace.path());
    fs::remove_dir_all(workspace.path()).unwrap();

    // Grace not elapsed: sweep retains in place.
    let record =
        retire_workspace_state_in(root.path(), workspace.path(), Duration::from_secs(3600))
            .unwrap();
    assert!(!record.quarantined);
    let sweep = sweep_retired_state_in(root.path()).unwrap();
    assert!(sweep.quarantined.is_empty() && sweep.deleted.is_empty() && sweep.retained.is_empty());
    assert!(state.is_dir());
    assert!(slot_tombstoned(&state).unwrap());

    // Zero grace: retire quarantines immediately; next sweep deletes.
    let record = retire_workspace_state_in(root.path(), workspace.path(), Duration::ZERO).unwrap();
    assert!(record.quarantined);
    assert!(!state.is_dir());
    let sweep = sweep_retired_state_in(root.path()).unwrap();
    assert_eq!(sweep.deleted, vec![slot]);
    let quarantine = root.path().join("quarantine");
    let remaining = fs::read_dir(&quarantine)
        .unwrap()
        .filter(|entry| entry.as_ref().unwrap().path().is_dir())
        .count();
    assert_eq!(remaining, 0);
}

#[test]
fn sweep_never_deletes_unproven_or_live_quarantine_entries() {
    std::env::set_var("FEANORFS_RETIRE_QUARANTINE_SECS", "0");
    let root = tempfile::tempdir().unwrap();
    let quarantine = root.path().join("quarantine");
    fs::create_dir_all(&quarantine).unwrap();

    // Preservation quarantine (legacy-migration conflict) has no
    // tombstone and must survive forever.
    let preserved = quarantine.join("workspace-aaaa-global-1-1");
    fs::create_dir_all(&preserved).unwrap();
    fs::write(preserved.join("config.json"), b"preserved bytes").unwrap();

    let sweep = sweep_retired_state_in(root.path()).unwrap();
    assert!(sweep.quarantined.is_empty() && sweep.deleted.is_empty());
    assert_eq!(
        fs::read(preserved.join("config.json")).unwrap(),
        b"preserved bytes"
    );

    // A tombstoned quarantine entry whose folder is live again is retained.
    let workspace = tempfile::tempdir().unwrap();
    let (_state, slot) = prepare_slot(root.path(), workspace.path());
    fs::remove_dir_all(workspace.path()).unwrap();
    let record = retire_workspace_state_in(root.path(), workspace.path(), Duration::ZERO).unwrap();
    assert!(record.quarantined);
    let quarantined = fs::read_dir(&quarantine)
        .unwrap()
        .map(|entry| entry.unwrap().path())
        .find(|path| path.is_dir() && *path != preserved)
        .unwrap();
    assert!(quarantined.join(TOMBSTONE_FILE).is_file());

    // Recreate the folder before the delete pass: identity differs, so
    // deletion is authorized for the old identity (the new folder gets a
    // fresh slot), and the quarantine entry goes away.
    fs::create_dir_all(workspace.path()).unwrap();
    let sweep = sweep_retired_state_in(root.path()).unwrap();
    assert_eq!(sweep.deleted, vec![slot]);
    assert!(!quarantined.exists());
}

#[test]
fn quarantine_retains_changed_slot_identity_or_location() {
    for field in ["identity", "location"] {
        let root = tempfile::tempdir().unwrap();
        let workspace = tempfile::tempdir().unwrap();
        let (_, slot) = prepare_slot(root.path(), workspace.path());
        fs::remove_dir_all(workspace.path()).unwrap();
        retire_workspace_state_in(root.path(), workspace.path(), Duration::ZERO).unwrap();
        let directory = fs::read_dir(root.path().join("quarantine"))
            .unwrap()
            .next()
            .unwrap()
            .unwrap()
            .path();
        fs::write(directory.join(field), "changed-binding").unwrap();
        let mut sweep = RetirementSweep::default();
        sweep_quarantine(root.path(), u64::MAX, &mut sweep).unwrap();
        assert!(sweep.deleted.is_empty());
        assert_eq!(sweep.retained, vec![slot]);
        assert_eq!(
            fs::read(directory.join("config.json")).unwrap(),
            b"capability"
        );
    }
}

#[test]
fn replaced_tombstone_is_rejected_under_lease_in_both_phases() {
    let root = tempfile::tempdir().unwrap();
    let workspace = tempfile::tempdir().unwrap();
    let (state, slot) = prepare_slot(root.path(), workspace.path());
    fs::remove_dir_all(workspace.path()).unwrap();
    retire_workspace_state_in(root.path(), workspace.path(), Duration::from_secs(3600)).unwrap();
    let exclusive = ExclusiveStateLease::try_acquire(root.path(), &slot).unwrap();
    let scanned = read_slot_tombstone(&state).unwrap().unwrap();
    let mut replacement = scanned.clone();
    replacement.grace_seconds += 1;
    write_slot_tombstone(&state, &replacement).unwrap();
    assert!(!retirement_binding_unchanged(&state, &scanned).unwrap());
    assert!(state.join("config.json").exists());
    write_slot_tombstone(&state, &scanned).unwrap();
    drop(exclusive);
    let mut sweep = RetirementSweep::default();
    sweep_tombstoned_slots(root.path(), u64::MAX, &mut sweep).unwrap();
    assert_eq!(sweep.quarantined, vec![slot.clone()]);
    let directory = fs::read_dir(root.path().join("quarantine"))
        .unwrap()
        .next()
        .unwrap()
        .unwrap()
        .path();
    let _exclusive = ExclusiveStateLease::try_acquire(root.path(), &slot).unwrap();
    let scanned = read_slot_tombstone(&directory).unwrap().unwrap();
    let mut replacement = scanned.clone();
    replacement.quarantined_unix_ns = Some(u64::MAX);
    write_slot_tombstone(&directory, &replacement).unwrap();
    assert!(!retirement_binding_unchanged(&directory, &scanned).unwrap());
    assert!(directory.join("config.json").exists());
}

#[test]
fn grace_sweep_retains_changed_slot_identity_or_location() {
    for field in ["identity", "location"] {
        let root = tempfile::tempdir().unwrap();
        let workspace = tempfile::tempdir().unwrap();
        let (state, slot) = prepare_slot(root.path(), workspace.path());
        fs::remove_dir_all(workspace.path()).unwrap();
        retire_workspace_state_in(root.path(), workspace.path(), Duration::from_secs(3600))
            .unwrap();
        fs::write(state.join(field), "changed-binding").unwrap();
        let mut sweep = RetirementSweep::default();
        sweep_tombstoned_slots(root.path(), u64::MAX, &mut sweep).unwrap();
        assert!(sweep.quarantined.is_empty());
        assert_eq!(sweep.retained, vec![slot]);
        assert!(state.join("config.json").exists());
    }
}

#[test]
fn tombstoned_slots_are_invisible_to_resolution_and_revivable_by_live_identity() {
    let root = tempfile::tempdir().unwrap();
    let workspace = tempfile::tempdir().unwrap();
    let (state, slot) = prepare_slot(root.path(), workspace.path());
    let identity = fs::read_to_string(state.join("identity")).unwrap();
    fs::remove_dir_all(workspace.path()).unwrap();
    retire_workspace_state_in(root.path(), workspace.path(), Duration::from_secs(3600)).unwrap();
    assert!(slot_tombstoned(&state).unwrap());

    // Index removed and tombstoned slots skipped: the resolution scan
    // cannot resurrect the retired slot for a fresh folder.
    let index = load_identity_index(root.path()).unwrap();
    assert!(!index.entries.contains_key(&identity));
    // Recreating the folder gives it a new identity: resolution must fail
    // closed instead of resurrecting the retired slot, and the tombstone
    // stays until the sweep re-verifies and removes the old state.
    fs::create_dir_all(workspace.path()).unwrap();
    let error =
        crate::workspace_layout::workspace_state_path_in(workspace.path(), root.path(), false)
            .unwrap_err();
    assert!(error.to_string().contains("different folder"));
    assert!(slot_tombstoned(&state).unwrap());
    let _ = slot;
}

#[test]
fn lease_contention_fails_closed_and_recovers() {
    let root = tempfile::tempdir().unwrap();
    let workspaces = root.path().join("workspaces");
    let key = (root.path().to_path_buf(), "slot".to_string());
    ensure_shared_state_lease(root.path(), "slot").unwrap();
    // A foreign open file description simulates another live process's
    // full-lifetime shared hold on the same slot.
    let foreign = open_lease_file(&workspaces, "slot").unwrap();
    FileExt::lock_shared(&foreign).unwrap();
    let error = ExclusiveStateLease::try_acquire(root.path(), "slot").unwrap_err();
    assert!(error.to_string().contains("other live processes"));
    FileExt::unlock(&foreign).unwrap();
    drop(foreign);
    // With no other holder the same process wins the exclusive dance.
    let exclusive = ExclusiveStateLease::try_acquire(root.path(), "slot").unwrap();
    drop(exclusive);
    assert!(shared_leases()
        .lock()
        .unwrap_or_else(|poisoned| poisoned.into_inner())
        .contains_key(&key));
    let contender = open_lease_file(&workspaces, "slot").unwrap();
    assert!(FileExt::try_lock_exclusive(&contender).is_err());
}

#[test]
fn exclusive_lease_outlasts_a_momentary_inherited_hold() {
    let root = tempfile::tempdir().unwrap();
    ensure_shared_state_lease(root.path(), "slot").unwrap();
    // A child forked by another thread holds a copy of the shared lease
    // until it execs; model that copy releasing shortly after the attempt.
    let inherited = open_lease_file(&root.path().join("workspaces"), "slot").unwrap();
    FileExt::lock_shared(&inherited).unwrap();
    let release = std::thread::spawn(move || {
        std::thread::sleep(Duration::from_millis(60));
        drop(inherited);
    });
    let exclusive = ExclusiveStateLease::try_acquire(root.path(), "slot").unwrap();
    release.join().unwrap();
    drop(exclusive);
}

#[test]
fn read_only_lookup_never_pins_or_creates_state() {
    let root = tempfile::tempdir().unwrap();
    let parent = tempfile::tempdir().unwrap();
    let original = parent.path().join("before");
    let relocated = parent.path().join("after");
    fs::create_dir(&original).unwrap();
    let state = crate::workspace_layout::ensure_workspace_state_in(&original, root.path()).unwrap();
    let slot = state.file_name().unwrap().to_str().unwrap().to_string();
    let key = (root.path().to_path_buf(), slot.clone());
    let held = || {
        shared_leases()
            .lock()
            .unwrap_or_else(|poisoned| poisoned.into_inner())
            .contains_key(&key)
    };
    // A long-lived observer process that never ran `ensure` itself.
    shared_leases()
        .lock()
        .unwrap_or_else(|poisoned| poisoned.into_inner())
        .remove(&key);

    let find = find_workspace_state_in;
    assert_eq!(find(&original, root.path()).unwrap(), Some(state.clone()));
    fs::rename(&original, &relocated).unwrap();
    assert_eq!(find(&relocated, root.path()).unwrap(), Some(state.clone()));
    assert!(
        !held(),
        "a read-only lookup must not take the lifetime lease"
    );
    // With no other holder, the slot stays retirable after observation.
    drop(ExclusiveStateLease::try_acquire(root.path(), &slot).unwrap());

    let unconfigured = parent.path().join("unconfigured");
    fs::create_dir(&unconfigured).unwrap();
    assert_eq!(find(&unconfigured, root.path()).unwrap(), None);
    let id = workspace_state_id(&unconfigured).unwrap();
    assert!(!root.path().join("workspaces").join(id).exists());
}

#[test]
fn released_leases_free_only_workspaces_no_longer_managed() {
    let root = tempfile::tempdir().unwrap();
    let parent = tempfile::tempdir().unwrap();
    let managed = parent.path().join("managed");
    let stopped = parent.path().join("stopped");
    fs::create_dir(&managed).unwrap();
    fs::create_dir(&stopped).unwrap();
    let slot = |workspace: &Path| {
        let state =
            crate::workspace_layout::ensure_workspace_state_in(workspace, root.path()).unwrap();
        (
            root.path().to_path_buf(),
            state.file_name().unwrap().to_str().unwrap().to_string(),
        )
    };
    let (managed_key, stopped_key) = (slot(&managed), slot(&stopped));
    let held = |key: &(PathBuf, String)| {
        shared_leases()
            .lock()
            .unwrap_or_else(|poisoned| poisoned.into_inner())
            .contains_key(key)
    };
    assert!(held(&managed_key) && held(&stopped_key));

    release_state_leases_except_in(root.path(), &[managed.as_path()]);
    assert!(held(&managed_key), "a managed workspace keeps its lease");
    assert!(!held(&stopped_key), "a stopped workspace is released");
    // Another process can now take the stopped slot exclusively.
    let contender = open_lease_file(&root.path().join("workspaces"), &stopped_key.1).unwrap();
    FileExt::try_lock_exclusive(&contender).unwrap();
}

#[test]
fn relocated_resolution_holds_the_returned_slot_lifetime_lease() {
    let root = tempfile::tempdir().unwrap();
    let parent = tempfile::tempdir().unwrap();
    let original = parent.path().join("before");
    let relocated = parent.path().join("after");
    fs::create_dir(&original).unwrap();
    let state = crate::workspace_layout::ensure_workspace_state_in(&original, root.path()).unwrap();
    let slot = state.file_name().unwrap().to_str().unwrap().to_string();
    let key = (root.path().to_path_buf(), slot.clone());
    assert_eq!(
        ensure_workspace_state_in(&original, root.path()).unwrap(),
        state
    );

    // Simulate a fresh process: the state and index exist, but this
    // process has not retained the original resolver's shared lease.
    shared_leases()
        .lock()
        .unwrap_or_else(|poisoned| poisoned.into_inner())
        .remove(&key);
    fs::rename(&original, &relocated).unwrap();
    let workspaces = root.path().join("workspaces");
    let index_mtime = fs::metadata(index_path(root.path()))
        .unwrap()
        .modified()
        .unwrap();
    let workspaces_mtime = fs::metadata(&workspaces).unwrap().modified().unwrap();
    assert!(
        identity_index_fresh(root.path(), &workspaces).unwrap(),
        "freshly written index is stale: index={index_mtime:?}, workspaces={workspaces_mtime:?}"
    );

    let resolved = workspace_state_path_in(&relocated, root.path(), false).unwrap();
    assert_eq!(resolved, state);
    assert!(shared_leases()
        .lock()
        .unwrap_or_else(|poisoned| poisoned.into_inner())
        .contains_key(&key));
    let contender = open_lease_file(&root.path().join("workspaces"), &slot).unwrap();
    assert!(FileExt::try_lock_exclusive(&contender).is_err());
}

#[test]
fn retirement_fails_closed_while_another_live_process_holds_the_slot() {
    let root = tempfile::tempdir().unwrap();
    let workspace = tempfile::tempdir().unwrap();
    let _state = prepare_slot(root.path(), workspace.path());
    let ready = root.path().join("lease-ready");

    let mut child = std::process::Command::new(std::env::current_exe().unwrap())
        .args([
            "--exact",
            "workspace_state_registry::tests::hold_state_lease_child",
            "--ignored",
        ])
        .env("FEANORFS_LEASE_CHILD_ROOT", root.path())
        .env("FEANORFS_LEASE_CHILD_WORKSPACE", workspace.path())
        .spawn()
        .expect("spawn lease-holding child");
    let deadline = std::time::Instant::now() + std::time::Duration::from_secs(30);
    while !ready.exists() {
        assert!(
            std::time::Instant::now() < deadline,
            "child never acquired its lease"
        );
        std::thread::sleep(std::time::Duration::from_millis(25));
    }

    // The folder itself is gone, so only the child's live lease can block
    // retirement.
    fs::remove_dir_all(workspace.path()).unwrap();
    let error =
        retire_workspace_state_in(root.path(), workspace.path(), Duration::ZERO).unwrap_err();
    assert!(error.to_string().contains("other live processes"));

    child.kill().expect("stop lease-holding child");
    child.wait().expect("reap lease-holding child");
    let record = retire_workspace_state_in(root.path(), workspace.path(), Duration::ZERO).unwrap();
    assert!(record.quarantined);
}

#[test]
fn quarantined_slot_name_parsing_is_exact() {
    let slot = "ab12".repeat(16);
    let directory_path = format!("/q/workspace-{slot}-123-456");
    let directory = Path::new(&directory_path);
    assert_eq!(
        quarantined_slot_name(directory).as_deref(),
        Some(slot.as_str())
    );
    let exact_path = format!("/q/workspace-{slot}");
    assert_eq!(quarantined_slot_name(Path::new(&exact_path)), None);
    assert_eq!(
        quarantined_slot_name(Path::new("/q/workspace-ab12-123-456")),
        None
    );
    assert_eq!(quarantined_slot_name(Path::new("/q/other-ab12ab12")), None);
}

#[test]
#[ignore]
fn hold_state_lease_child() {
    let root = PathBuf::from(std::env::var("FEANORFS_LEASE_CHILD_ROOT").unwrap());
    let workspace = PathBuf::from(std::env::var("FEANORFS_LEASE_CHILD_WORKSPACE").unwrap());
    crate::workspace_layout::workspace_state_path_in(&workspace, &root, false)
        .expect("resolve state in child");
    fs::write(root.join("lease-ready"), b"held").unwrap();
    std::thread::sleep(std::time::Duration::from_secs(60));
}
