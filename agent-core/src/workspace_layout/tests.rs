use super::identity::*;
use super::migration::*;
use super::paths::*;
use crate::state::ConflictRecordV1;
use crate::state::LocalStateV1;
use feanorfs_common::ConflictKind;
use std::fs;
use std::fs::OpenOptions;
use std::time::Duration;

#[test]
fn fresh_state_creates_no_project_metadata() {
    let project_parent = tempfile::tempdir().unwrap();
    let global = tempfile::tempdir().unwrap();
    let project = project_parent.path().join("project");
    fs::create_dir(&project).unwrap();

    let state = ensure_workspace_state_in(&project, global.path()).unwrap();

    assert!(state.starts_with(global.path().join("workspaces")));
    assert!(state.join("location").is_file());
    assert!(!project.join(LEGACY_STATE_DIR).exists());
    assert!(!project.join(LEGACY_IGNORE_FILE).exists());
}

#[test]
fn workspace_containing_global_state_does_not_migrate_the_root_into_itself() {
    let parent = tempfile::tempdir().unwrap();
    let workspace = parent.path().join("home");
    let global = workspace.join(LEGACY_STATE_DIR);
    fs::create_dir_all(&global).unwrap();
    fs::write(global.join("global-sentinel"), b"keep").unwrap();

    let state = ensure_workspace_state_in(&workspace, &global).unwrap();

    assert_eq!(fs::read(global.join("global-sentinel")).unwrap(), b"keep");
    assert!(state.starts_with(global.join("workspaces")));
    assert!(state.join("location").is_file());
}

#[cfg(target_os = "macos")]
#[test]
fn macos_identity_uses_volume_uuid_and_accepts_only_the_exact_legacy_device() {
    let project = tempfile::tempdir().unwrap();
    let identity = current_workspace_identity(project.path())
        .unwrap()
        .expect("temporary directory has a birth identity");
    assert!(identity.stable.starts_with("macos-v2:"));
    assert!(identity.matches(Some(&identity.stable)));

    let legacy = identity
        .compatible_legacy
        .as_deref()
        .expect("macOS identity retains the exact legacy representation");
    assert!(identity.matches(Some(legacy)));
    let (prefix, rest) = legacy.split_once(':').unwrap();
    let (device, tail) = rest.split_once(':').unwrap();
    let changed_device = device.parse::<u64>().unwrap().saturating_add(1);
    let mismatched = format!("{prefix}:{changed_device}:{tail}");
    assert!(!identity.matches(Some(&mismatched)));
}

#[cfg(target_os = "linux")]
#[test]
fn linux_identity_uses_file_handle_and_accepts_only_the_exact_legacy_device() {
    let fixture_root = std::env::var_os("FEANORFS_TEST_BTRFS_ROOT");
    let project = match fixture_root.as_ref() {
        Some(root) => tempfile::Builder::new().tempdir_in(root).unwrap(),
        None => tempfile::tempdir().unwrap(),
    };
    let file = fs::File::open(project.path()).unwrap();
    if !linux_file_is_btrfs(&file).unwrap() {
        assert!(
            fixture_root.is_none(),
            "FEANORFS_TEST_BTRFS_ROOT must identify a Btrfs filesystem"
        );
        return;
    }
    linux_file_identity(&file)
        .expect("Btrfs exposes an unprivileged descriptor-anchored file identity");
    let identity = current_workspace_identity(project.path())
        .unwrap()
        .expect("temporary directory has a birth identity");
    assert!(identity.stable.starts_with("linux-v2:"));
    assert!(identity.matches(Some(&identity.stable)));

    let global = match fixture_root.as_ref() {
        Some(root) => tempfile::Builder::new().tempdir_in(root).unwrap(),
        None => tempfile::tempdir().unwrap(),
    };
    let state = ensure_workspace_state_in(project.path(), global.path()).unwrap();
    fs::write(state.join("config.json"), b"preserved capability").unwrap();

    let legacy = identity
        .compatible_legacy
        .as_deref()
        .expect("Btrfs identity retains the exact legacy representation");
    assert!(identity.matches(Some(legacy)));
    let (prefix, rest) = legacy.split_once(':').unwrap();
    let (device, tail) = rest.split_once(':').unwrap();
    let changed_device = device.parse::<u64>().unwrap().saturating_add(1);
    let mismatched = format!("{prefix}:{changed_device}:{tail}");
    assert!(!identity.matches(Some(&mismatched)));

    fs::write(state.join("identity"), legacy).unwrap();
    let upgraded = ensure_workspace_state_in(project.path(), global.path()).unwrap();
    assert_eq!(upgraded, state);
    assert_eq!(
        fs::read(state.join("config.json")).unwrap(),
        b"preserved capability"
    );
    assert_eq!(
        fs::read_to_string(state.join("identity")).unwrap(),
        identity.stable
    );

    fs::write(state.join("identity"), &mismatched).unwrap();
    let error = ensure_workspace_state_in(project.path(), global.path()).unwrap_err();
    assert!(error.to_string().contains("different folder"));
    assert_eq!(
        fs::read(state.join("config.json")).unwrap(),
        b"preserved capability"
    );
    assert_eq!(
        fs::read_to_string(state.join("identity")).unwrap(),
        mismatched
    );
}

#[cfg(unix)]
#[test]
fn workspace_identity_revalidation_rejects_folder_substitution() {
    let first = tempfile::tempdir().unwrap();
    let second = tempfile::tempdir().unwrap();
    let expected = current_workspace_identity(first.path())
        .unwrap()
        .expect("first directory has a birth identity");

    let error = revalidate_workspace_identity(second.path(), Some(&expected)).unwrap_err();
    assert!(error.to_string().contains("workspace path changed"));
}

/// `write_private` is the private durable replacement
/// policy — 0o600 mode, atomic replace, no temp leftovers, and new bytes
/// fully visible after success (all-or-nothing rename).
#[test]
fn write_private_is_private_durable_replacement() {
    let root = tempfile::tempdir().unwrap();
    let parent = root.path().join("state");
    fs::create_dir(&parent).unwrap();
    let path = parent.join("location");

    write_private(&path, b"first").unwrap();
    assert_eq!(fs::read(&path).unwrap(), b"first");
    write_private(&path, b"second").unwrap();
    assert_eq!(fs::read(&path).unwrap(), b"second");

    #[cfg(unix)]
    {
        use std::os::unix::fs::PermissionsExt as _;
        assert_eq!(
            fs::metadata(&path).unwrap().permissions().mode() & 0o777,
            0o600
        );
    }

    let leftovers = fs::read_dir(&parent)
        .unwrap()
        .filter_map(Result::ok)
        .filter(|entry| {
            let name = entry.file_name();
            let name = name.to_string_lossy();
            name.starts_with(".location.") || name.starts_with(".feanorfs-tmp-")
        })
        .count();
    assert_eq!(leftovers, 0);
}

#[test]
fn legacy_state_and_ignore_rules_move_out_of_project() {
    let project_parent = tempfile::tempdir().unwrap();
    let global = tempfile::tempdir().unwrap();
    let project = project_parent.path().join("project");
    let legacy = project.join(LEGACY_STATE_DIR);
    fs::create_dir_all(legacy.join("conflicts/1")).unwrap();
    fs::write(legacy.join("config.json"), b"legacy config").unwrap();
    fs::write(project.join(LEGACY_IGNORE_FILE), b"server-data/\n").unwrap();
    let mut local = LocalStateV1::default();
    local.conflict_registry.insert(
        "src/lib.rs".into(),
        ConflictRecordV1 {
            path: "src/lib.rs".into(),
            kind: ConflictKind::EditEdit,
            conflict_dir: legacy.join("conflicts/1").to_string_lossy().into_owned(),
            opened_at: 1,
            status: crate::state::ConflictRecordStatus::Pending,
            conflict_fingerprint: None,
        },
    );
    fs::write(legacy.join("local_state.json"), local.to_json().unwrap()).unwrap();

    let state = ensure_workspace_state_in(&project, global.path()).unwrap();

    assert_eq!(
        fs::read(state.join("config.json")).unwrap(),
        b"legacy config"
    );
    assert_eq!(fs::read(state.join("ignore")).unwrap(), b"server-data/\n");
    assert!(!legacy.exists());
    assert!(!project.join(LEGACY_IGNORE_FILE).exists());
    let migrated =
        LocalStateV1::from_json(&fs::read_to_string(state.join("local_state.json")).unwrap())
            .unwrap();
    assert!(migrated.conflict_registry["src/lib.rs"]
        .conflict_dir
        .starts_with(&state.to_string_lossy().into_owned()));
}

#[test]
fn conflicting_partial_global_state_is_quarantined_and_legacy_wins() {
    let project_parent = tempfile::tempdir().unwrap();
    let global = tempfile::tempdir().unwrap();
    let project = project_parent.path().join("project");
    let legacy = project.join(LEGACY_STATE_DIR);
    fs::create_dir_all(&legacy).unwrap();
    fs::write(legacy.join("config.json"), b"active legacy").unwrap();
    let state = workspace_state_path_in(&project, global.path(), false).unwrap();
    fs::create_dir_all(&state).unwrap();
    fs::write(state.join("config.json"), b"partial global").unwrap();

    let state = ensure_workspace_state_in(&project, global.path()).unwrap();

    assert_eq!(
        fs::read(state.join("config.json")).unwrap(),
        b"active legacy"
    );
    assert!(!legacy.exists());
    let quarantine = global.path().join("quarantine");
    let preserved = fs::read_dir(quarantine)
        .unwrap()
        .map(|entry| entry.unwrap().path())
        .collect::<Vec<_>>();
    assert_eq!(preserved.len(), 1);
    assert_eq!(
        fs::read(preserved[0].join("config.json")).unwrap(),
        b"partial global"
    );
}

#[test]
fn renamed_folder_keeps_its_existing_global_state() {
    let project_parent = tempfile::tempdir().unwrap();
    let global = tempfile::tempdir().unwrap();
    let original = project_parent.path().join("before");
    let renamed = project_parent.path().join("after");
    fs::create_dir(&original).unwrap();
    let state = ensure_workspace_state_in(&original, global.path()).unwrap();
    fs::write(state.join("config.json"), b"configured").unwrap();

    fs::rename(&original, &renamed).unwrap();
    let relocated = ensure_workspace_state_in(&renamed, global.path()).unwrap();

    assert_eq!(relocated, state);
    assert_eq!(
        fs::read(relocated.join("config.json")).unwrap(),
        b"configured"
    );
    assert_eq!(
        fs::read_to_string(relocated.join("location")).unwrap(),
        fs::canonicalize(renamed).unwrap().to_string_lossy()
    );
}

#[cfg(unix)]
#[test]
fn same_path_identity_mismatch_never_inherits_existing_state() {
    let project_parent = tempfile::tempdir().unwrap();
    let global = tempfile::tempdir().unwrap();
    let project = project_parent.path().join("project");
    fs::create_dir(&project).unwrap();
    let state = ensure_workspace_state_in(&project, global.path()).unwrap();
    fs::write(state.join("config.json"), b"old capability").unwrap();
    fs::write(state.join("identity"), b"unix:0:0:0:0").unwrap();

    let error = ensure_workspace_state_in(&project, global.path()).unwrap_err();
    assert!(error.to_string().contains("different folder"));
    assert_eq!(
        fs::read(state.join("config.json")).unwrap(),
        b"old capability"
    );
}

#[test]
fn moved_lookup_rejects_duplicate_identity_matches() {
    let project_parent = tempfile::tempdir().unwrap();
    let global = tempfile::tempdir().unwrap();
    let original = project_parent.path().join("before");
    let renamed = project_parent.path().join("after");
    fs::create_dir(&original).unwrap();
    let state = ensure_workspace_state_in(&original, global.path()).unwrap();
    let duplicate = global.path().join("workspaces").join("f".repeat(64));
    fs::create_dir(&duplicate).unwrap();
    fs::copy(state.join("identity"), duplicate.join("identity")).unwrap();
    fs::rename(&original, &renamed).unwrap();

    let error = workspace_state_path_in(&renamed, global.path(), false).unwrap_err();
    assert!(error.to_string().contains("ambiguous"));
}

#[test]
fn verified_copy_preserves_nested_bytes() {
    let source = tempfile::tempdir().unwrap();
    let destination_parent = tempfile::tempdir().unwrap();
    fs::create_dir_all(source.path().join("objects/nested")).unwrap();
    fs::write(source.path().join("objects/nested/blob"), b"ciphertext").unwrap();
    let destination = destination_parent.path().join("copy");

    copy_tree(source.path(), &destination).unwrap();

    assert!(trees_equal(source.path(), &destination).unwrap());
}

#[test]
fn legacy_agent_content_is_separated_from_agent_metadata() {
    let state = tempfile::tempdir().unwrap();
    let agent = state.path().join("agents/coder");
    fs::create_dir_all(agent.join("src")).unwrap();
    fs::create_dir_all(agent.join(".feanorfs")).unwrap();
    fs::write(agent.join("src/lib.rs"), b"agent work").unwrap();
    fs::write(agent.join(".feanorfs/base-snapshot"), b"snapshot-id").unwrap();
    fs::write(agent.join(".feanorfs/local_state.json"), b"cache").unwrap();

    migrate_agent_layouts(state.path()).unwrap();

    assert_eq!(
        fs::read(agent.join("worktree/src/lib.rs")).unwrap(),
        b"agent work"
    );
    assert_eq!(
        fs::read(agent.join("state/base-snapshot")).unwrap(),
        b"snapshot-id"
    );
    assert!(agent.join("legacy-state/local_state.json").is_file());
    assert!(!agent.join("worktree/.feanorfs").exists());
}

#[test]
fn retention_removes_expired_children_and_rotates_oversized_log() {
    let state = tempfile::tempdir().unwrap();
    fs::create_dir(state.path().join("tmp")).unwrap();
    fs::write(state.path().join("tmp/old"), b"temporary").unwrap();
    std::thread::sleep(Duration::from_millis(2));
    purge_old_children(&state.path().join("tmp"), Duration::ZERO).unwrap();
    assert!(!state.path().join("tmp/old").exists());

    let log = state.path().join("feanorfs.log");
    let file = fs::File::create(&log).unwrap();
    file.set_len(MAX_LOG_BYTES + 1).unwrap();
    rotate_log(&log, Duration::from_secs(u64::MAX)).unwrap();
    assert!(!log.exists());
    assert!(!state.path().join("feanorfs.log.old").exists());
}

#[test]
fn temp_purge_visits_synced_directories_only() {
    let workspace = tempfile::tempdir().unwrap();
    let old = std::time::SystemTime::now() - TEMP_RETENTION * 2;
    let write = |relative: &str, modified: Option<std::time::SystemTime>| {
        let path = workspace.path().join(relative);
        fs::create_dir_all(path.parent().unwrap()).unwrap();
        let file = fs::File::create(&path).unwrap();
        if let Some(modified) = modified {
            file.set_modified(modified).unwrap();
        }
        path
    };
    let abandoned = write("src/deep/.feanorfs-tmp-old", Some(old));
    let active = write("src/deep/.feanorfs-tmp-new", None);
    let user_file = write("src/deep/notes.txt", Some(old));
    let ignored = write("node_modules/pkg/.feanorfs-tmp-old", Some(old));
    let custom = write("cache/.feanorfs-tmp-old", Some(old));
    let state = tempfile::tempdir().unwrap();
    fs::write(state.path().join("ignore"), "cache/\n").unwrap();

    purge_stale_worktree_temps(workspace.path(), state.path());

    assert!(!abandoned.exists());
    assert!(active.exists() && user_file.exists());
    assert!(ignored.exists() && custom.exists());
}

#[test]
fn log_maintenance_skips_a_writer_holding_the_shared_rotation_lock() {
    let state = tempfile::tempdir().unwrap();
    let log = state.path().join("feanorfs.log");
    let file = fs::File::create(&log).unwrap();
    file.set_len(MAX_LOG_BYTES + 1).unwrap();
    drop(file);
    let lock = OpenOptions::new()
        .read(true)
        .write(true)
        .create(true)
        .truncate(false)
        .open(log.with_extension("log.lock"))
        .unwrap();
    fs2::FileExt::lock_exclusive(&lock).unwrap();

    rotate_log(&log, Duration::from_secs(u64::MAX)).unwrap();
    assert!(log.exists(), "maintenance must not race an active writer");
}

#[cfg(unix)]
#[test]
fn same_path_folder_replacement_fails_closed_with_real_folders() {
    let project_parent = tempfile::tempdir().unwrap();
    let global = tempfile::tempdir().unwrap();
    let project = project_parent.path().join("project");
    fs::create_dir(&project).unwrap();
    let state = ensure_workspace_state_in(&project, global.path()).unwrap();
    fs::write(state.join("config.json"), b"old capability").unwrap();

    fs::remove_dir_all(&project).unwrap();
    fs::create_dir(&project).unwrap();

    let error = ensure_workspace_state_in(&project, global.path()).unwrap_err();
    assert!(error.to_string().contains("different folder"));
    assert_eq!(
        fs::read(state.join("config.json")).unwrap(),
        b"old capability"
    );
}

#[test]
fn path_only_slot_is_adopted_once_with_provenance() {
    let project_parent = tempfile::tempdir().unwrap();
    let global = tempfile::tempdir().unwrap();
    let project = project_parent.path().join("project");
    fs::create_dir(&project).unwrap();
    let state = workspace_state_path_in(&project, global.path(), false).unwrap();
    fs::create_dir_all(&state).unwrap();
    // Simulate a slot written by a version that never recorded identity
    // or provenance, with a recorded location for this exact path.
    fs::write(state.join("config.json"), b"preserved capability").unwrap();
    fs::write(
        state.join("location"),
        fs::canonicalize(&project)
            .unwrap()
            .as_os_str()
            .as_encoded_bytes(),
    )
    .unwrap();

    let adopted = ensure_workspace_state_in(&project, global.path()).unwrap();

    assert_eq!(adopted, state);
    assert_eq!(
        fs::read(state.join("config.json")).unwrap(),
        b"preserved capability"
    );
    assert!(state.join("identity").is_file());
    assert!(state.join("provenance.json").is_file());
    let provenance: crate::workspace_state_registry::SlotProvenance =
        serde_json::from_slice(&fs::read(state.join("provenance.json")).unwrap()).unwrap();
    assert_eq!(provenance.adopted_from.as_deref(), Some("absent-identity"));
    // Second access is a plain identity match, no second adoption.
    let again = ensure_workspace_state_in(&project, global.path()).unwrap();
    assert_eq!(again, state);
}

#[test]
fn path_only_slot_without_a_matching_location_never_adopts() {
    let project_parent = tempfile::tempdir().unwrap();
    let global = tempfile::tempdir().unwrap();
    let project = project_parent.path().join("project");
    fs::create_dir(&project).unwrap();
    let state = workspace_state_path_in(&project, global.path(), false).unwrap();
    fs::create_dir_all(&state).unwrap();
    fs::write(state.join("config.json"), b"preserved capability").unwrap();
    // No location file: nothing proves this slot belongs to this path.

    let error = ensure_workspace_state_in(&project, global.path()).unwrap_err();
    assert!(error.to_string().contains("different folder"));
    assert_eq!(
        fs::read(state.join("config.json")).unwrap(),
        b"preserved capability"
    );
}

#[test]
fn path_only_slot_loses_to_an_identity_matching_slot_without_silent_adoption() {
    let project_parent = tempfile::tempdir().unwrap();
    let global = tempfile::tempdir().unwrap();
    let project = project_parent.path().join("project");
    fs::create_dir(&project).unwrap();
    let state = workspace_state_path_in(&project, global.path(), false).unwrap();
    fs::create_dir_all(&state).unwrap();
    fs::write(
        state.join("location"),
        fs::canonicalize(&project)
            .unwrap()
            .as_os_str()
            .as_encoded_bytes(),
    )
    .unwrap();
    let identity = current_workspace_identity(&project)
        .unwrap()
        .expect("folder has an identity");
    let competing = global.path().join("workspaces").join("f".repeat(64));
    fs::create_dir(&competing).unwrap();
    fs::write(competing.join("identity"), identity.stable.as_bytes()).unwrap();

    // Exact identity wins over the unauthenticated path-only slot, and
    // the path-only bytes are preserved without being silently adopted.
    let resolved = ensure_workspace_state_in(&project, global.path()).unwrap();
    assert_eq!(resolved, competing);
    assert!(competing.join("identity").is_file());
    assert!(!state.join("identity").exists());
}

#[test]
fn weak_identity_formats_are_stable_and_exact() {
    let weak = unix_weak_identity(2049, 17);
    assert_eq!(weak, "unix-weak:2049:17");
    let identity = WorkspaceIdentity {
        stable: weak.clone(),
        compatible_legacy: None,
    };
    assert!(identity.matches(Some(&weak)));
    assert!(!identity.matches(Some("unix-weak:2049:18")));
    // A weak identity never claims a legacy identity it cannot verify.
    assert!(!identity.matches(Some("unix:2049:17:1:0")));
}

#[cfg(windows)]
#[test]
fn windows_identity_detects_same_path_replacement() {
    let project_parent = tempfile::tempdir().unwrap();
    let global = tempfile::tempdir().unwrap();
    let project = project_parent.path().join("project");
    fs::create_dir(&project).unwrap();
    let state = ensure_workspace_state_in(&project, global.path()).unwrap();
    fs::write(state.join("config.json"), b"old capability").unwrap();
    let stored = fs::read_to_string(state.join("identity")).unwrap();
    assert!(stored.starts_with("windows-v2:"));

    fs::remove_dir_all(&project).unwrap();
    fs::create_dir(&project).unwrap();

    let error = ensure_workspace_state_in(&project, global.path()).unwrap_err();
    assert!(error.to_string().contains("different folder"));
    assert_eq!(
        fs::read(state.join("config.json")).unwrap(),
        b"old capability"
    );
}

#[cfg(unix)]
#[test]
fn non_utf8_workspace_paths_and_utf8_symlink_aliases_fail_closed() {
    use std::ffi::OsString;
    use std::os::unix::ffi::OsStringExt as _;
    use std::os::unix::fs::symlink;

    let directory = tempfile::tempdir().unwrap();
    let first = directory
        .path()
        .join(OsString::from_vec(b"workspace-\xff".to_vec()));
    let second = directory
        .path()
        .join(OsString::from_vec(b"workspace-\xfe".to_vec()));
    assert!(workspace_state_id(&first).is_err());
    assert!(workspace_state_id(&second).is_err());

    // Some filesystems (including common macOS APFS configurations)
    // reject non-UTF-8 names before FeanorFS can observe them. Platforms
    // that permit such names also exercise the canonicalized symlink case.
    if fs::create_dir(&first).is_ok() {
        let alias = directory.path().join("utf8-alias");
        symlink(&first, &alias).unwrap();
        assert!(workspace_state_id(&alias).is_err());
    }
}
