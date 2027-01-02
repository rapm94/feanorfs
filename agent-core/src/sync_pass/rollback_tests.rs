use super::*;
use crate::local::ClientDb;
use crate::{ApiClient, LocalHub};
use feanorfs_common::{hash_bytes, pack_bytes, FileState, LegacyPolicy};
use std::os::unix::fs::MetadataExt as _;

/// What occupies the destination when recovery starts. Every case except
/// `Published` holds the staged bytes in a different file.
#[derive(Clone, Copy, PartialEq)]
enum Destination {
    Published,
    ReplacedNewFile,
    ReplacedOriginal,
    NeverMoved,
    RestoredBeforeBackupUnlink,
}

async fn recover_case(hydrated: bool, case: Destination) {
    let workspace = tempfile::tempdir().unwrap();
    let state = tempfile::tempdir().unwrap();
    let hub_dir = tempfile::tempdir().unwrap();
    let hub = LocalHub::open(hub_dir.path().to_path_buf(), None)
        .await
        .unwrap();
    let api = ApiClient::local(hub, None);
    let db = ClientDb::new(state.path()).await.unwrap();
    let password = feanorfs_common::generate_password().unwrap();
    let ctx = SyncCtx::new(
        &api,
        &db,
        workspace.path(),
        "recovery-test",
        Some(&password),
        LegacyPolicy::Reject,
    );
    let stage = workspace
        .path()
        .join(".feanorfs-tmp-materialize-regression");
    fs::create_dir_all(stage.join("new")).await.unwrap();
    let bytes: &[u8] = if hydrated {
        b"same bytes, different owner"
    } else {
        b""
    };
    let staged = stage.join("new/file.txt");
    let destination = workspace.path().join("file.txt");
    fs::write(&staged, bytes).await.unwrap();
    let backup = stage.join("backup/file.txt");
    if case == Destination::Published {
        fs::hard_link(&staged, &destination).await.unwrap();
    } else {
        fs::write(&destination, bytes).await.unwrap();
        assert_ne!(
            fs::metadata(&staged).await.unwrap().ino(),
            fs::metadata(&destination).await.unwrap().ino()
        );
    }
    if case == Destination::ReplacedOriginal {
        fs::create_dir(stage.join("backup")).await.unwrap();
        fs::write(&backup, b"moved original").await.unwrap();
    }
    if case == Destination::RestoredBeforeBackupUnlink {
        fs::create_dir(stage.join("backup")).await.unwrap();
        fs::hard_link(&destination, &backup).await.unwrap();
    }
    let destination_inode = fs::metadata(&destination).await.unwrap().ino();
    let had_original = !matches!(case, Destination::Published | Destination::ReplacedNewFile);
    let journal = MaterializationJournal {
        phase: "activating".into(),
        publication_progress_recorded: false,
        original_paths: vec!["file.txt".into()],
        original_readonly: had_original
            .then(|| ("file.txt".to_string(), false))
            .into_iter()
            .collect(),
        downloads: vec![JournalDownload {
            file: FileState {
                path: "file.txt".into(),
                hash: hash_bytes(&pack_bytes(bytes, &password, "file.txt").unwrap()),
                size: bytes.len() as u64,
                mtime: 0,
                deleted: false,
                mode: 0,
            },
            plaintext_hash: hash_bytes(bytes),
            hydrated,
        }],
        delete_paths: Vec::new(),
        published_paths: Vec::new(),
        publishing_path: None,
        created_directories: Vec::new(),
    };
    write_materialization_journal(&stage, &journal)
        .await
        .unwrap();
    for _ in 0..2 {
        let result = recover_materialization_stages(&ctx).await;
        match case {
            Destination::Published => {
                result.unwrap();
                assert!(!destination.exists());
                assert!(!stage.exists());
            }
            Destination::ReplacedNewFile | Destination::ReplacedOriginal => {
                assert!(
                    result.is_err(),
                    "ambiguous ownership must retain recovery state"
                );
                assert_eq!(fs::read(&staged).await.unwrap(), bytes);
                assert!(stage.join("journal.json").exists());
                if case == Destination::ReplacedOriginal {
                    assert_eq!(fs::read(&backup).await.unwrap(), b"moved original");
                }
            }
            Destination::NeverMoved | Destination::RestoredBeforeBackupUnlink => {
                result.unwrap();
                assert!(!stage.exists());
            }
        }
        if case != Destination::Published {
            assert_eq!(fs::read(&destination).await.unwrap(), bytes);
            assert_eq!(
                fs::metadata(&destination).await.unwrap().ino(),
                destination_inode
            );
        }
    }
}

#[tokio::test]
async fn backup_recovery_retries_after_previous_backup_was_restored() {
    let workspace = tempfile::tempdir().unwrap();
    let stage = tempfile::tempdir_in(workspace.path()).unwrap();
    fs::create_dir(stage.path().join("backup")).await.unwrap();
    fs::write(workspace.path().join("first.txt"), b"already restored")
        .await
        .unwrap();
    fs::write(stage.path().join("backup/second.txt"), b"still backed up")
        .await
        .unwrap();
    let anchors = open_materialization_anchors(workspace.path(), stage.path())
        .await
        .unwrap();
    assert!(matches!(
        inspect_backup_recovery(&anchors, "first.txt")
            .await
            .unwrap(),
        BackupRecoveryState::Missing
    ));
    assert!(matches!(
        inspect_backup_recovery(&anchors, "second.txt")
            .await
            .unwrap(),
        BackupRecoveryState::DestinationMissing
    ));
    restore_backup_no_follow(&anchors, "second.txt")
        .await
        .unwrap();
    for path in ["first.txt", "second.txt"] {
        assert!(matches!(
            inspect_backup_recovery(&anchors, path).await.unwrap(),
            BackupRecoveryState::Missing
        ));
    }
    assert_eq!(
        fs::read(workspace.path().join("first.txt")).await.unwrap(),
        b"already restored"
    );
    assert_eq!(
        fs::read(workspace.path().join("second.txt")).await.unwrap(),
        b"still backed up"
    );
}

#[tokio::test]
async fn recovery_preserves_same_bytes_different_inode() {
    recover_case(true, Destination::ReplacedNewFile).await;
}

#[tokio::test]
async fn recovery_preserves_replaced_lazy_placeholder() {
    recover_case(false, Destination::ReplacedNewFile).await;
}

#[tokio::test]
async fn recovery_removes_only_retained_publication_inode() {
    recover_case(true, Destination::Published).await;
}

#[tokio::test]
async fn recovery_refuses_replaced_publication_while_its_backup_exists() {
    for hydrated in [true, false] {
        recover_case(hydrated, Destination::ReplacedOriginal).await;
    }
}

#[tokio::test]
async fn recovery_keeps_an_original_that_already_equals_the_download() {
    for hydrated in [true, false] {
        recover_case(hydrated, Destination::NeverMoved).await;
        recover_case(hydrated, Destination::RestoredBeforeBackupUnlink).await;
    }
}

#[tokio::test]
async fn backup_retry_retains_both_the_original_and_a_new_local_file() {
    use crate::sync_pass::materialize::unix::backup_original_no_follow;
    let base = tempfile::tempdir().unwrap();
    let stage = tempfile::tempdir_in(base.path()).unwrap();
    let path = "nested/input";
    fs::create_dir(base.path().join("nested")).await.unwrap();
    let local = base.path().join(path);
    fs::write(&local, b"saved original").await.unwrap();
    let anchors = open_materialization_anchors(base.path(), stage.path())
        .await
        .unwrap();
    backup_original_no_follow(&anchors, path).await.unwrap();
    fs::write(&local, b"new work").await.unwrap();
    assert!(backup_original_no_follow(&anchors, path).await.is_err());
    assert!(restore_backup_no_follow(&anchors, path).await.is_err());
    assert_eq!(fs::read(&local).await.unwrap(), b"new work");
    assert_eq!(
        fs::read(stage.path().join("backup").join(path))
            .await
            .unwrap(),
        b"saved original"
    );
    fs::remove_file(&local).await.unwrap();
    fs::remove_dir(base.path().join("nested")).await.unwrap();
    restore_backup_no_follow(&anchors, path).await.unwrap();
    assert_eq!(fs::read(&local).await.unwrap(), b"saved original");
}
