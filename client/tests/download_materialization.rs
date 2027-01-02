feanorfs_test_support::isolate_test_process!();

mod support;

use feanorfs_client::{do_hydrate, land_agent};

use support::{
    agent_path, pull, pull_lazy, push, read_workspace_file, spawn, spawn_test_client,
    spawn_test_client_with_server, spawn_test_server, sync, write_workspace_file, TEST_PASSWORD,
};
#[cfg(unix)]
use support::{resume_sync, spawn_sync_paused_at, state_path};

#[tokio::test]
async fn materializer_rejects_duplicate_and_conflicting_paths_before_staging() {
    let server = spawn_test_server().await;
    let client = spawn_test_client_with_server(&server).await;
    let config = feanorfs_client::load_config(client.workspace.path()).unwrap();
    let ctx = feanorfs_client::SyncCtx::from_config(
        &server.api,
        &client.db,
        client.workspace.path(),
        &config,
    )
    .unwrap();
    let file = feanorfs_common::FileState {
        path: "duplicate.txt".to_string(),
        hash: "a".repeat(64),
        size: 1,
        mtime: 0,
        deleted: false,
        mode: 0,
    };
    let empty = std::collections::HashMap::new();
    let duplicate = feanorfs_common::SyncResponse {
        upload_required: Vec::new(),
        download_required: vec![file.clone(), file.clone()],
        delete_local: Vec::new(),
    };
    feanorfs_agent_core::sync_pass::process_downloads(&ctx, &duplicate, &empty, false)
        .await
        .expect_err("duplicate downloads must be rejected");
    let conflicting = feanorfs_common::SyncResponse {
        upload_required: Vec::new(),
        download_required: vec![file],
        delete_local: vec!["duplicate.txt".to_string()],
    };
    feanorfs_agent_core::sync_pass::process_downloads(&ctx, &conflicting, &empty, false)
        .await
        .expect_err("download/delete overlap must be rejected");
    assert!(std::fs::read_dir(client.workspace.path())
        .unwrap()
        .all(|entry| !entry
            .unwrap()
            .file_name()
            .to_string_lossy()
            .starts_with(".feanorfs-tmp-materialize-")));
}

#[tokio::test]
async fn sync_materializes_file_directory_transitions_in_both_directions() {
    let server = spawn_test_server().await;
    let first = spawn_test_client_with_server(&server).await;
    let second = spawn_test_client_with_server(&server).await;

    write_workspace_file(first.workspace.path(), "node", b"file-v1").await;
    sync(&server.api, &first.db, first.workspace.path()).await;
    sync(&server.api, &second.db, second.workspace.path()).await;

    tokio::fs::remove_file(first.workspace.path().join("node"))
        .await
        .unwrap();
    write_workspace_file(first.workspace.path(), "node/child.txt", b"child").await;
    sync(&server.api, &first.db, first.workspace.path()).await;
    sync(&server.api, &second.db, second.workspace.path()).await;
    assert!(second.workspace.path().join("node").is_dir());
    assert_eq!(
        read_workspace_file(second.workspace.path(), "node/child.txt").await,
        b"child"
    );

    tokio::fs::remove_dir_all(first.workspace.path().join("node"))
        .await
        .unwrap();
    write_workspace_file(first.workspace.path(), "node", b"file-v2").await;
    sync(&server.api, &first.db, first.workspace.path()).await;
    sync(&server.api, &second.db, second.workspace.path()).await;
    assert!(second.workspace.path().join("node").is_file());
    assert_eq!(
        read_workspace_file(second.workspace.path(), "node").await,
        b"file-v2"
    );
}

#[tokio::test]
async fn lazy_pull_materializes_structural_transitions_as_placeholders() {
    let server = spawn_test_server().await;
    let first = spawn_test_client_with_server(&server).await;
    let second = spawn_test_client_with_server(&server).await;
    write_workspace_file(first.workspace.path(), "node", b"file-v1").await;
    sync(&server.api, &first.db, first.workspace.path()).await;
    pull(&server.api, &second.db, second.workspace.path()).await;

    tokio::fs::remove_file(first.workspace.path().join("node"))
        .await
        .unwrap();
    write_workspace_file(first.workspace.path(), "node/child.txt", b"child").await;
    sync(&server.api, &first.db, first.workspace.path()).await;
    pull_lazy(&server.api, &second.db, second.workspace.path()).await;
    assert!(second.workspace.path().join("node").is_dir());
    assert_eq!(
        std::fs::metadata(second.workspace.path().join("node/child.txt"))
            .unwrap()
            .len(),
        0
    );

    tokio::fs::remove_dir_all(first.workspace.path().join("node"))
        .await
        .unwrap();
    write_workspace_file(first.workspace.path(), "node", b"file-v2").await;
    sync(&server.api, &first.db, first.workspace.path()).await;
    pull_lazy(&server.api, &second.db, second.workspace.path()).await;
    assert!(second.workspace.path().join("node").is_file());
    assert_eq!(
        std::fs::metadata(second.workspace.path().join("node"))
            .unwrap()
            .len(),
        0
    );
}

#[tokio::test]
async fn pull_lazy_creates_zero_byte_placeholder() {
    let server = spawn_test_server().await;

    let uploader = spawn_test_client().await;
    write_workspace_file(uploader.workspace.path(), "lazy.txt", b"lazy content").await;
    push(&server.api, &uploader.db, uploader.workspace.path()).await;

    let lazy_client = spawn_test_client().await;
    let result = pull_lazy(&server.api, &lazy_client.db, lazy_client.workspace.path()).await;

    assert_eq!(result.placeholders, 1);
    assert_eq!(result.downloads, 0);
    let placeholder = read_workspace_file(lazy_client.workspace.path(), "lazy.txt").await;
    assert!(placeholder.is_empty());

    let hydrated = do_hydrate(
        &server.api,
        &lazy_client.db,
        lazy_client.workspace.path(),
        Some("lazy.txt".to_string()),
        Some(TEST_PASSWORD),
    )
    .await
    .unwrap();
    assert_eq!(hydrated.hydrated, vec!["lazy.txt"]);
    assert_eq!(
        read_workspace_file(lazy_client.workspace.path(), "lazy.txt").await,
        b"lazy content"
    );
    assert!(
        lazy_client
            .db
            .get_cache_entries()
            .await
            .unwrap()
            .get("lazy.txt")
            .unwrap()
            .hydrated
    );
}

#[tokio::test]
async fn hydrate_does_not_recreate_a_deleted_lazy_placeholder() {
    let server = spawn_test_server().await;
    let uploader = spawn_test_client_with_server(&server).await;
    write_workspace_file(uploader.workspace.path(), "deleted-lazy.txt", b"remote").await;
    sync(&server.api, &uploader.db, uploader.workspace.path()).await;
    let lazy = spawn_test_client_with_server(&server).await;
    pull_lazy(&server.api, &lazy.db, lazy.workspace.path()).await;
    tokio::fs::remove_file(lazy.workspace.path().join("deleted-lazy.txt"))
        .await
        .unwrap();

    let result = do_hydrate(
        &server.api,
        &lazy.db,
        lazy.workspace.path(),
        Some("deleted-lazy.txt".to_string()),
        Some(TEST_PASSWORD),
    )
    .await
    .unwrap();
    assert!(result.skipped);
    assert!(result.hydrated.is_empty());
    assert!(!lazy.workspace.path().join("deleted-lazy.txt").exists());
    assert!(
        lazy.db.get_cache_entries().await.unwrap()["deleted-lazy.txt"]
            .deleted_at
            .is_some()
    );
}

#[cfg(unix)]
#[tokio::test]
async fn hydrate_rejects_a_touched_lazy_placeholder() {
    use std::os::unix::fs::PermissionsExt as _;

    let server = spawn_test_server().await;
    let uploader = spawn_test_client_with_server(&server).await;
    write_workspace_file(uploader.workspace.path(), "touched-lazy.txt", b"remote").await;
    sync(&server.api, &uploader.db, uploader.workspace.path()).await;
    let lazy = spawn_test_client_with_server(&server).await;
    pull_lazy(&server.api, &lazy.db, lazy.workspace.path()).await;
    let placeholder = lazy.workspace.path().join("touched-lazy.txt");
    let mut permissions = std::fs::metadata(&placeholder).unwrap().permissions();
    permissions.set_mode(0o600);
    std::fs::set_permissions(&placeholder, permissions).unwrap();

    do_hydrate(
        &server.api,
        &lazy.db,
        lazy.workspace.path(),
        Some("touched-lazy.txt".to_string()),
        Some(TEST_PASSWORD),
    )
    .await
    .expect_err("a touched placeholder must not be overwritten");
    assert!(tokio::fs::read(&placeholder).await.unwrap().is_empty());
    assert!(!lazy.db.get_cache_entries().await.unwrap()["touched-lazy.txt"].hydrated);
}

#[cfg(unix)]
#[tokio::test]
async fn hydration_rejects_same_metadata_placeholder_replacement() {
    let server = spawn_test_server().await;
    let uploader = spawn_test_client_with_server(&server).await;
    write_workspace_file(uploader.workspace.path(), "lazy.txt", b"first-remote").await;
    sync(&server.api, &uploader.db, uploader.workspace.path()).await;
    let lazy = spawn_test_client_with_server(&server).await;
    pull_lazy(&server.api, &lazy.db, lazy.workspace.path()).await;
    write_workspace_file(uploader.workspace.path(), "lazy.txt", b"second-remote").await;
    sync(&server.api, &uploader.db, uploader.workspace.path()).await;

    let lazy_path = lazy.workspace.path().to_path_buf();
    let lazy_state = state_path(&lazy_path);
    let sync = spawn_sync_paused_at(&server, &lazy_path, "before-final-validation").await;

    let placeholder = lazy_path.join("lazy.txt");
    let metadata = std::fs::metadata(&placeholder).unwrap();
    let modified = metadata.modified().unwrap();
    let permissions = metadata.permissions();
    let replacement = lazy_path.join("replacement-empty");
    let replacement_file = std::fs::File::create(&replacement).unwrap();
    replacement_file
        .set_times(std::fs::FileTimes::new().set_modified(modified))
        .unwrap();
    drop(replacement_file);
    std::fs::set_permissions(&replacement, permissions).unwrap();
    std::fs::rename(&replacement, &placeholder).unwrap();
    assert_eq!(
        std::fs::metadata(&placeholder).unwrap().modified().unwrap(),
        modified
    );
    resume_sync(&lazy_state).await;

    let error = sync
        .await
        .unwrap()
        .expect_err("same-metadata placeholder replacement must abort hydration");
    assert!(format!("{error:#}").contains("was replaced"));
    assert!(tokio::fs::read(&placeholder).await.unwrap().is_empty());
    assert!(!lazy.db.get_cache_entries().await.unwrap()["lazy.txt"].hydrated);
}

#[tokio::test]
async fn agent_land_materializes_file_directory_transitions() {
    let server = spawn_test_server().await;
    let main = spawn_test_client_with_server(&server).await;
    let base = main.workspace.path();
    write_workspace_file(base, "node", b"file-v1").await;
    sync(&server.api, &main.db, base).await;
    spawn(&server.api, &main.db, base, "shape-land").await;
    let agent = agent_path(base, "shape-land");

    tokio::fs::remove_file(agent.join("node")).await.unwrap();
    write_workspace_file(&agent, "node/child.txt", b"child").await;
    land_agent(base, &main.db, &server.api, "shape-land", false, false)
        .await
        .unwrap();
    assert!(base.join("node").is_dir());
    assert_eq!(read_workspace_file(base, "node/child.txt").await, b"child");

    tokio::fs::remove_dir_all(agent.join("node")).await.unwrap();
    write_workspace_file(&agent, "node", b"file-v2").await;
    land_agent(base, &main.db, &server.api, "shape-land", false, false)
        .await
        .unwrap();
    assert!(base.join("node").is_file());
    assert_eq!(read_workspace_file(base, "node").await, b"file-v2");
}

#[tokio::test]
async fn failed_refresh_upload_cannot_turn_peer_files_into_local_edits() {
    use std::sync::atomic::Ordering;
    let server = spawn_test_server().await;
    let main = spawn_test_client_with_server(&server).await;
    let base = main.workspace.path();
    write_workspace_file(base, "kept.txt", b"base").await;
    sync(&server.api, &main.db, base).await;
    spawn(&server.api, &main.db, base, "busy").await;
    let agent = agent_path(base, "busy");
    write_workspace_file(&agent, "kept.txt", b"private").await;
    write_workspace_file(base, "other.txt", b"peer").await;
    sync(&server.api, &main.db, base).await;

    server.swap_faults.reject_uploads.store(1, Ordering::SeqCst);
    let error = feanorfs_client::refresh_agent(base, &main.db, &server.api, "busy")
        .await
        .unwrap_err();
    assert!(error.to_string().contains("/api/upload"), "{error:#}");
    assert!(
        !agent.join("other.txt").exists(),
        "peer bytes installed before their base was prepared"
    );
    assert_eq!(read_workspace_file(&agent, "kept.txt").await, b"private");
    let retry = feanorfs_client::refresh_agent(base, &main.db, &server.api, "busy")
        .await
        .unwrap();
    assert_eq!(retry.refreshed, vec!["other.txt"]);
    assert_eq!(read_workspace_file(&agent, "other.txt").await, b"peer");
    let check = feanorfs_client::check_agent(base, &main.db, &server.api, "busy")
        .await
        .unwrap();
    assert_eq!(check.our_changes.len(), 1);
    assert_eq!(check.our_changes[0].path, "kept.txt");
}

#[tokio::test]
async fn agent_refresh_pulls_remote_additions_without_touching_agent_edits() {
    let server = spawn_test_server().await;
    let main = spawn_test_client_with_server(&server).await;
    let base = main.workspace.path();
    write_workspace_file(base, "kept.txt", b"base").await;
    sync(&server.api, &main.db, base).await;
    spawn(&server.api, &main.db, base, "refresh-add").await;
    let agent = agent_path(base, "refresh-add");
    write_workspace_file(&agent, "kept.txt", b"agent edit").await;
    write_workspace_file(base, "added.txt", b"remote addition").await;
    sync(&server.api, &main.db, base).await;

    let result = feanorfs_client::refresh_agent(base, &main.db, &server.api, "refresh-add")
        .await
        .unwrap();

    assert_eq!(result.refreshed, vec!["added.txt"]);
    assert_eq!(
        read_workspace_file(&agent, "added.txt").await,
        b"remote addition"
    );
    assert_eq!(read_workspace_file(&agent, "kept.txt").await, b"agent edit");
}

#[tokio::test]
async fn agent_refresh_materializes_file_directory_transitions() {
    let server = spawn_test_server().await;
    let main = spawn_test_client_with_server(&server).await;
    let base = main.workspace.path();
    write_workspace_file(base, "node", b"file-v1").await;
    sync(&server.api, &main.db, base).await;
    spawn(&server.api, &main.db, base, "refresh-shape").await;
    let agent = agent_path(base, "refresh-shape");

    tokio::fs::remove_file(base.join("node")).await.unwrap();
    write_workspace_file(base, "node/child.txt", b"child").await;
    sync(&server.api, &main.db, base).await;
    feanorfs_client::refresh_agent(base, &main.db, &server.api, "refresh-shape")
        .await
        .unwrap();
    assert!(agent.join("node").is_dir());
    assert_eq!(
        read_workspace_file(&agent, "node/child.txt").await,
        b"child"
    );

    tokio::fs::remove_dir_all(base.join("node")).await.unwrap();
    write_workspace_file(base, "node", b"file-v2").await;
    sync(&server.api, &main.db, base).await;
    feanorfs_client::refresh_agent(base, &main.db, &server.api, "refresh-shape")
        .await
        .unwrap();
    assert!(agent.join("node").is_file());
    assert_eq!(read_workspace_file(&agent, "node").await, b"file-v2");
}
