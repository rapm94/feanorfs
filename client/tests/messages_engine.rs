//! Agent signal protocol integration tests over a real HTTP hub: send/inbox
//! roundtrips, cursor deltas, multi-parent history, project-path isolation,
//! and hub-storage plaintext absence.

feanorfs_test_support::isolate_test_process!();

mod support;

use feanorfs_client::{check_agent, land_agent, refresh_agent, SyncCtx};
use feanorfs_common::{AgentMessageInput, AgentMessageKind, AGENT_MESSAGE_MAX_BODY_BYTES};
use support::{
    collect_files, contains_bytes, make_v3, message, push, read_inbox, read_workspace_file, send,
    spawn, spawn_test_client_with_server, spawn_test_server, status, write_workspace_file,
};

#[tokio::test]
async fn signal_roundtrip_and_cursor_delta_over_http_hub() {
    let server = spawn_test_server().await;
    let client = spawn_test_client_with_server(&server).await;
    let config = make_v3(&client);
    write_workspace_file(client.workspace.path(), "seed.txt", b"seed").await;
    let pushed = push(&server.api, &client.db, client.workspace.path()).await;
    assert_eq!(pushed.uploads, 1);
    let ctx =
        SyncCtx::from_config(&server.api, &client.db, client.workspace.path(), &config).unwrap();
    let before = ctx.api.get_head(ctx.workspace_id()).await.unwrap().unwrap();

    let first = send(
        &ctx,
        "linux-dev",
        "mac-test",
        AgentMessageKind::Request,
        "Run iOS simulator tests",
    )
    .await;
    let after_first = ctx.api.get_head(ctx.workspace_id()).await.unwrap().unwrap();
    send(&ctx, "linux-dev", "*", AgentMessageKind::Status, "heads up").await;
    let after_broadcast = ctx.api.get_head(ctx.workspace_id()).await.unwrap().unwrap();

    let between = read_inbox(&ctx, "mac-test", Some(after_first), 50).await;
    assert_eq!(
        between.messages.len(),
        1,
        "delta after first signal is the broadcast"
    );
    assert_eq!(between.messages[0].to, "*");

    let full = read_inbox(&ctx, "mac-test", None, 50).await;
    assert_eq!(
        full.messages.len(),
        2,
        "direct + broadcast must both arrive"
    );
    assert!(full.messages.iter().all(|m| m.from == "linux-dev"));

    let delta = read_inbox(&ctx, "mac-test", Some(before.clone()), 50).await;
    assert_eq!(delta.messages.len(), 2);
    assert!(!delta.cursor_reset);
    assert_eq!(delta.cursor, after_broadcast);

    let empty_delta = read_inbox(&ctx, "mac-test", Some(delta.cursor.clone()), 50).await;
    assert!(empty_delta.messages.is_empty());

    let unrelated = read_inbox(&ctx, "ci1", None, 50).await;
    assert_eq!(unrelated.messages.len(), 1);
    assert_eq!(unrelated.messages[0].to, "*");

    let reply = feanorfs_agent_core::send_message(
        &ctx,
        AgentMessageInput {
            reply_to: Some(first.message_id.clone()),
            ..message(
                "mac-test",
                "linux-dev",
                AgentMessageKind::Result,
                "Passed 42 tests",
            )
        },
    )
    .await
    .unwrap();
    let reply_snapshot = feanorfs_agent_core::SnapshotEngine::new(&ctx)
        .load_snapshot(&reply.message_id)
        .await
        .unwrap();
    assert_eq!(
        reply_snapshot.parents,
        vec![after_broadcast],
        "reply must parent the latest head"
    );
}

#[tokio::test]
async fn signal_snapshots_never_materialize_project_paths() {
    let server = spawn_test_server().await;
    let client = spawn_test_client_with_server(&server).await;
    let config = make_v3(&client);
    write_workspace_file(client.workspace.path(), "seed.txt", b"seed").await;
    push(&server.api, &client.db, client.workspace.path()).await;
    let ctx =
        SyncCtx::from_config(&server.api, &client.db, client.workspace.path(), &config).unwrap();

    let before: Vec<_> = std::fs::read_dir(client.workspace.path())
        .unwrap()
        .map(|entry| entry.unwrap().file_name())
        .collect();
    send(
        &ctx,
        "linux-dev",
        "mac-test",
        AgentMessageKind::Request,
        "no files please",
    )
    .await;
    read_inbox(&ctx, "mac-test", None, 50).await;

    let after: Vec<_> = std::fs::read_dir(client.workspace.path())
        .unwrap()
        .map(|entry| entry.unwrap().file_name())
        .collect();
    assert_eq!(
        before, after,
        "signals must not create or modify project paths"
    );
    assert_eq!(
        read_workspace_file(client.workspace.path(), "seed.txt").await,
        b"seed"
    );
}

#[tokio::test]
async fn land_refresh_and_signals_leave_the_shared_worktree_in_sync() {
    let server = spawn_test_server().await;
    let client = spawn_test_client_with_server(&server).await;
    let config = make_v3(&client);
    let root = client.workspace.path();
    write_workspace_file(root, "seed.txt", b"seed").await;
    push(&server.api, &client.db, root).await;
    for name in ["linux-dev", "mac-test"] {
        spawn(&server.api, &client.db, root, name).await;
    }

    let landed_path = write_workspace_file(
        &feanorfs_agent_core::agent_dir(root, "linux-dev").unwrap(),
        "landed.txt",
        b"landed",
    )
    .await;
    #[cfg(unix)]
    {
        use std::os::unix::fs::PermissionsExt;

        let mut permissions = std::fs::metadata(&landed_path).unwrap().permissions();
        permissions.set_mode(0o700);
        std::fs::set_permissions(&landed_path, permissions).unwrap();
    }
    let landed = land_agent(root, &client.db, &server.api, "linux-dev", false, false)
        .await
        .unwrap();
    let landed_id = landed.snapshot_id.unwrap();
    let ctx = SyncCtx::from_config(&server.api, &client.db, root, &config).unwrap();
    let request = feanorfs_agent_core::send_message(
        &ctx,
        AgentMessageInput {
            about_snapshot: Some(landed_id.clone()),
            ..message(
                "linux-dev",
                "mac-test",
                AgentMessageKind::Request,
                "test the landed snapshot",
            )
        },
    )
    .await
    .unwrap();

    let refreshed = refresh_agent(root, &client.db, &server.api, "mac-test")
        .await
        .unwrap();
    assert_eq!(refreshed.refreshed, vec!["landed.txt"]);
    assert!(refreshed.deferred.is_empty());
    let mac_status = check_agent(root, &client.db, &server.api, "mac-test")
        .await
        .unwrap();
    assert!(mac_status.our_changes.is_empty());
    assert!(mac_status.their_changes.is_empty());
    assert!(mac_status.conflicts.is_empty());

    feanorfs_agent_core::send_message(
        &ctx,
        AgentMessageInput {
            about_snapshot: Some(landed_id),
            reply_to: Some(request.message_id),
            ..message(
                "mac-test",
                "linux-dev",
                AgentMessageKind::Result,
                "landed snapshot passed",
            )
        },
    )
    .await
    .unwrap();

    assert_eq!(read_workspace_file(root, "landed.txt").await, b"landed");
    #[cfg(unix)]
    {
        use std::os::unix::fs::PermissionsExt;

        assert_ne!(
            std::fs::metadata(root.join("landed.txt"))
                .unwrap()
                .permissions()
                .mode()
                & 0o111,
            0,
            "agent land must preserve executable mode"
        );
    }
    let shared_status = status(&server.api, &client.db, root).await;
    assert!(shared_status.upload_required.is_empty());
    assert!(shared_status.download_required.is_empty());
    assert!(shared_status.delete_local.is_empty());
}

#[tokio::test]
async fn hub_storage_contains_no_signal_plaintext() {
    let server = spawn_test_server().await;
    let client = spawn_test_client_with_server(&server).await;
    let config = make_v3(&client);
    write_workspace_file(client.workspace.path(), "seed.txt", b"seed").await;
    push(&server.api, &client.db, client.workspace.path()).await;
    let ctx =
        SyncCtx::from_config(&server.api, &client.db, client.workspace.path(), &config).unwrap();

    let body = "unique-plaintext-body-7f3a91c2";
    let sender = "unique-sender-9d2b44e1";
    let recipient = "unique-recipient-5c8e77a3";
    send(&ctx, sender, recipient, AgentMessageKind::Request, body).await;

    let mut files = Vec::new();
    collect_files(server.data_dir(), &mut files);
    assert!(!files.is_empty(), "hub data dir must contain stored state");
    for path in files {
        let bytes = std::fs::read(&path).unwrap();
        for needle in [body, sender, recipient, "ffmsg1"] {
            assert!(
                !contains_bytes(&bytes, needle.as_bytes()),
                "hub storage leaked plaintext {needle:?} in {}",
                path.display()
            );
        }
    }
}

#[tokio::test]
async fn inbox_traverses_multi_parent_undo_history() {
    let server = spawn_test_server().await;
    let client = spawn_test_client_with_server(&server).await;
    let config = make_v3(&client);
    write_workspace_file(client.workspace.path(), "seed.txt", b"seed").await;
    push(&server.api, &client.db, client.workspace.path()).await;
    let ctx =
        SyncCtx::from_config(&server.api, &client.db, client.workspace.path(), &config).unwrap();
    let before = ctx.api.get_head(ctx.workspace_id()).await.unwrap().unwrap();

    send(
        &ctx,
        "linux-dev",
        "mac-test",
        AgentMessageKind::Request,
        "first signal",
    )
    .await;
    let mid = ctx.api.get_head(ctx.workspace_id()).await.unwrap().unwrap();

    // A two-parent undo snapshot sits between the two signals.
    let undo = feanorfs_agent_core::history::undo(&ctx, &before)
        .await
        .unwrap();
    assert_eq!(undo.restored_snapshot_id, before);

    send(
        &ctx,
        "linux-dev",
        "mac-test",
        AgentMessageKind::Request,
        "second signal",
    )
    .await;

    let delta = read_inbox(&ctx, "mac-test", Some(before.clone()), 50).await;
    assert!(!delta.cursor_reset, "cursor {before} must remain reachable");
    let bodies: Vec<&str> = delta.messages.iter().map(|m| m.body.as_str()).collect();
    assert!(
        bodies.contains(&"first signal") && bodies.contains(&"second signal"),
        "graph delta must find signals across the undo merge: {bodies:?}"
    );

    let before_second = read_inbox(&ctx, "mac-test", Some(mid.clone()), 50).await;
    assert!(
        before_second
            .messages
            .iter()
            .any(|m| m.body == "second signal"),
        "delta after the first signal must find the second through undo history"
    );
}

#[tokio::test]
async fn send_validation_failures_leak_no_body_plaintext() {
    let server = spawn_test_server().await;
    let client = spawn_test_client_with_server(&server).await;
    let config = make_v3(&client);
    write_workspace_file(client.workspace.path(), "seed.txt", b"seed").await;
    push(&server.api, &client.db, client.workspace.path()).await;
    let ctx =
        SyncCtx::from_config(&server.api, &client.db, client.workspace.path(), &config).unwrap();
    let head_before = ctx.api.get_head(ctx.workspace_id()).await.unwrap().unwrap();

    let secret_body = "never-in-errors-4e51d9a7";
    let oversized = message(
        "linux-dev",
        "mac-test",
        AgentMessageKind::Request,
        &"x".repeat(AGENT_MESSAGE_MAX_BODY_BYTES + 1),
    );
    let error = feanorfs_agent_core::send_message(&ctx, oversized)
        .await
        .unwrap_err();
    assert!(!error.to_string().contains(secret_body));
    assert!(error.to_string().contains("8 KiB"));

    let bad_about = AgentMessageInput {
        about_snapshot: Some(
            "ffffffffffffffffffffffffffffffffffffffffffffffffffffffffffffffff".into(),
        ),
        ..message(
            "linux-dev",
            "mac-test",
            AgentMessageKind::Request,
            secret_body,
        )
    };
    let error = feanorfs_agent_core::send_message(&ctx, bad_about)
        .await
        .unwrap_err();
    assert!(error.to_string().contains("reachable"));
    assert!(!error.to_string().contains(secret_body));

    assert_eq!(
        ctx.api.get_head(ctx.workspace_id()).await.unwrap().unwrap(),
        head_before,
        "failed sends must not advance the head"
    );
}
