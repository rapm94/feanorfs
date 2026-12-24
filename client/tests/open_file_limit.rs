//! Its own test process, because the open-file limit is process-wide.
#![cfg(unix)]
feanorfs_test_support::isolate_test_process!();

mod support;

use feanorfs_client::do_sync;
use support::{
    spawn_test_client_with_server, spawn_test_server, write_workspace_file, TEST_PASSWORD,
    WORKSPACE_ID,
};

/// macOS gives processes 256 descriptors. A clone used to hold several per
/// downloaded file until the whole batch committed, so it failed with EMFILE.
#[tokio::test]
async fn clone_holds_no_descriptor_per_downloaded_file() {
    const FILES: usize = 400;
    let server = spawn_test_server().await;
    let first = spawn_test_client_with_server(&server).await;
    let second = spawn_test_client_with_server(&server).await;
    for index in 0..FILES {
        let path = format!("dir{}/file{index}.txt", index % 20);
        write_workspace_file(first.workspace.path(), &path, path.as_bytes()).await;
    }
    let sync = |client| {
        let client: &support::TestClient = client;
        do_sync(
            &server.api,
            &client.db,
            client.workspace.path(),
            WORKSPACE_ID,
            Some(TEST_PASSWORD),
            false,
        )
    };
    sync(&first).await.unwrap();

    // SAFETY: `limit` is a valid rlimit for both calls.
    unsafe {
        let mut limit: libc::rlimit = std::mem::zeroed();
        assert_eq!(libc::getrlimit(libc::RLIMIT_NOFILE, &mut limit), 0);
        limit.rlim_cur = 256;
        assert_eq!(libc::setrlimit(libc::RLIMIT_NOFILE, &limit), 0);
    }
    sync(&second).await.unwrap();

    for index in 0..FILES {
        let path = format!("dir{}/file{index}.txt", index % 20);
        let content = std::fs::read(second.workspace.path().join(&path)).unwrap();
        assert_eq!(content, path.as_bytes());
    }
}
