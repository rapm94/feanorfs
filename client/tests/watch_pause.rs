//! Watcher startup and pause must preserve filesystem and remote wakeups.
feanorfs_test_support::isolate_test_process!();
mod support;

use feanorfs_client::{set_paused, watch};
use std::time::Duration;
use support::{
    spawn_test_client_with_server, spawn_test_server, sync, TEST_PASSWORD, WORKSPACE_ID,
};

#[tokio::test]
async fn paused_watcher_converges_local_edit_after_resume() {
    pause_resume_converges(true).await;
}

#[tokio::test]
async fn paused_watcher_converges_remote_publish_after_resume() {
    pause_resume_converges(false).await;
}

async fn clients() -> (
    support::TestServer,
    support::TestClient,
    support::TestClient,
) {
    let server = spawn_test_server().await;
    let local = spawn_test_client_with_server(&server).await;
    let remote = spawn_test_client_with_server(&server).await;
    for client in [&local, &remote] {
        let mut config = feanorfs_client::load_config(client.workspace.path()).unwrap();
        config.format_version = 3;
        feanorfs_client::save_config(client.workspace.path(), &config).unwrap();
    }
    (server, local, remote)
}

#[tokio::test]
async fn continuous_sync_survives_startup_lock_contention() {
    let (server, local, remote) = clients().await;
    support::write_workspace_file(remote.workspace.path(), "before.txt", b"before").await;
    sync(&server.api, &remote.db, remote.workspace.path()).await;
    let root = local.workspace.path().canonicalize().unwrap();
    let lock = feanorfs_client::lock::SyncLock::acquire(&root).unwrap();
    let mut command = tokio::process::Command::new(env!("CARGO_BIN_EXE_feanorfs"));
    command.current_dir(&root).arg("sync").kill_on_drop(true);
    let once = tokio::process::Command::new(env!("CARGO_BIN_EXE_feanorfs"))
        .current_dir(&root)
        .args(["sync", "--no-watch"])
        .output()
        .await
        .unwrap();
    assert!(!once.status.success());
    assert!(String::from_utf8_lossy(&once.stderr).contains("another sync is running"));
    let mut watcher = command.spawn().unwrap();
    tokio::time::timeout(Duration::from_secs(10), async {
        while !feanorfs_client::is_watching(&root) {
            assert_eq!(
                watcher.try_wait().unwrap(),
                None,
                "watcher exited on startup"
            );
            tokio::time::sleep(Duration::from_millis(20)).await;
        }
    })
    .await
    .expect("watcher should register even while an agent holds the lock");
    assert!(!root.join("before.txt").exists());
    drop(lock);
    tokio::time::timeout(Duration::from_secs(15), async {
        while tokio::fs::read(root.join("before.txt"))
            .await
            .ok()
            .as_deref()
            != Some(b"before")
        {
            assert_eq!(watcher.try_wait().unwrap(), None);
            tokio::time::sleep(Duration::from_millis(50)).await;
        }
    })
    .await
    .expect("watcher should catch up without another publication");
    watcher.kill().await.unwrap();
}

async fn pause_resume_converges(local_edit: bool) {
    let (server, local, remote) = clients().await;
    let root = local.workspace.path().canonicalize().unwrap();
    let watcher = watch::run_watch(
        watch::WatchTarget {
            api: &server.api,
            db: &local.db,
            dir: &root,
            workspace_id: WORKSPACE_ID,
            password: Some(TEST_PASSWORD),
        },
        false,
    );
    tokio::pin!(watcher);
    let scenario = async {
        tokio::time::timeout(Duration::from_secs(10), async {
            while !feanorfs_client::is_watching(&root) {
                tokio::time::sleep(Duration::from_millis(20)).await;
            }
        })
        .await
        .unwrap();
        // Finish the initial pass before pausing; pause remains a lock barrier.
        tokio::time::sleep(Duration::from_secs(1)).await;
        set_paused(&root, true).unwrap();
        let guard = feanorfs_client::lock::try_acquire_sync_lock(&root, Duration::from_secs(5))
            .await
            .unwrap();
        drop(guard);
        if local_edit {
            tokio::fs::write(root.join("local.txt"), b"local edit")
                .await
                .unwrap();
        } else {
            tokio::fs::write(remote.workspace.path().join("remote.txt"), b"remote edit")
                .await
                .unwrap();
        }
        sync(&server.api, &remote.db, remote.workspace.path()).await;
        tokio::time::sleep(Duration::from_secs(1)).await;
        assert!(
            !root.join("remote.txt").exists(),
            "pause must not apply remote files"
        );
        set_paused(&root, false).unwrap();
        tokio::time::timeout(Duration::from_secs(10), async {
            loop {
                sync(&server.api, &remote.db, remote.workspace.path()).await;
                let converged = if local_edit {
                    tokio::fs::read(remote.workspace.path().join("local.txt"))
                        .await
                        .ok()
                        .as_deref()
                        == Some(b"local edit")
                } else {
                    tokio::fs::read(root.join("remote.txt"))
                        .await
                        .ok()
                        .as_deref()
                        == Some(b"remote edit")
                };
                if converged {
                    break;
                }
                tokio::time::sleep(Duration::from_millis(100)).await;
            }
        })
        .await
        .expect("resume must reconcile without a new local event or remote publication");
    };
    tokio::select! {
        result = &mut watcher => panic!("watcher stopped unexpectedly: {result:?}"),
        _ = scenario => {}
    }
}
