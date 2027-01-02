#![allow(dead_code)]

use feanorfs_agent_core::{inbox, send_message, SyncCtx};
use feanorfs_client::{
    ApiClient, ClientDb, Config, PullResult, PushResult, StatusResult, SyncResult,
};
use feanorfs_common::{
    AgentInboxQuery, AgentInboxResult, AgentMessageInput, AgentMessageKind, AgentSendResult,
};
use feanorfs_server::{build_router, init_app_state};
use std::future::Future;
use std::path::{Path, PathBuf};
use tempfile::TempDir;

pub const TEST_PASSWORD: &str = "integration-test-password";
pub const WORKSPACE_ID: &str = "test-workspace";

pub fn state_path(workspace: &Path) -> PathBuf {
    feanorfs_agent_core::ensure_workspace_state(workspace).unwrap()
}

pub fn agent_path(workspace: &Path, name: &str) -> PathBuf {
    feanorfs_agent_core::agent_dir(workspace, name).unwrap()
}

pub fn write_test_config(workspace: &Path, server_url: &str) {
    let state = state_path(workspace);
    let cfg = Config {
        server_url: server_url.to_string(),
        workspace_id: WORKSPACE_ID.to_string(),
        encryption_password: Some(TEST_PASSWORD.to_string()),
        server_password: None,
        tls_ca_pem: None,
        format_version: 2,
        hub_local: false,
        relay: None,
        mesh: None,
    };
    let json = serde_json::to_string_pretty(&cfg).unwrap();
    std::fs::write(state.join("config.json"), json).unwrap();
    assert!(!workspace.join(".feanorfs").exists());
}

pub struct TestServer {
    pub api: ApiClient,
    pub url: String,
    pub db: std::sync::Arc<feanorfs_server::db::Db>,
    pub swap_faults: std::sync::Arc<SwapFaults>,
    _data_dir: TempDir,
    _handle: tokio::task::JoinHandle<()>,
}

/// Deterministic publication faults for a single isolated hub.
#[derive(Default)]
pub struct SwapFaults {
    /// Reject the next object uploads before any write.
    pub reject_uploads: std::sync::atomic::AtomicUsize,
    /// Not applied, and answered as a lost head race.
    pub refuse: std::sync::atomic::AtomicUsize,
    /// Applied, but answered with 503, so the client cannot know.
    pub hide: std::sync::atomic::AtomicUsize,
}

async fn inject_swap_faults(
    axum::extract::State((faults, db)): axum::extract::State<(
        std::sync::Arc<SwapFaults>,
        std::sync::Arc<feanorfs_server::db::Db>,
    )>,
    request: axum::extract::Request,
    next: axum::middleware::Next,
) -> axum::response::Response {
    use axum::http::{Method, StatusCode};
    use axum::response::IntoResponse as _;
    use std::sync::atomic::{AtomicUsize, Ordering::SeqCst};
    let take = |count: &AtomicUsize| {
        count
            .try_update(SeqCst, SeqCst, |left| left.checked_sub(1))
            .is_ok()
    };
    if request.method() == Method::POST
        && request.uri().path() == "/api/upload"
        && take(&faults.reject_uploads)
    {
        return StatusCode::INTERNAL_SERVER_ERROR.into_response();
    }
    if request.method() != Method::PUT || request.uri().path() != "/api/head" {
        return next.run(request).await;
    }
    if take(&faults.refuse) {
        // A lost race is a 409 that names the current head.
        let snapshot_id = db.get_head(WORKSPACE_ID).await.unwrap();
        let head = axum::Json(feanorfs_common::HeadResponse {
            snapshot_id,
            wait_supported: false,
        });
        return (StatusCode::CONFLICT, head).into_response();
    }
    let response = next.run(request).await;
    if take(&faults.hide) {
        return StatusCode::SERVICE_UNAVAILABLE.into_response();
    }
    response
}

impl TestServer {
    pub fn data_dir(&self) -> &Path {
        self._data_dir.path()
    }
}

pub async fn spawn_test_server() -> TestServer {
    spawn_test_server_with_gate(None).await
}

/// A deterministic transport outage for real-client journeys. Existing
/// requests may finish; every subsequent request fails until the gate opens.
pub async fn spawn_test_server_with_gate(
    online: Option<std::sync::Arc<std::sync::atomic::AtomicBool>>,
) -> TestServer {
    let data_dir = TempDir::new().unwrap();
    let state = init_app_state(data_dir.path().to_path_buf(), None)
        .await
        .unwrap();
    let db = std::sync::Arc::clone(&state.db);
    let swap_faults = std::sync::Arc::new(SwapFaults::default());
    let mut app = build_router(state).layer(axum::middleware::from_fn_with_state(
        (
            std::sync::Arc::clone(&swap_faults),
            std::sync::Arc::clone(&db),
        ),
        inject_swap_faults,
    ));
    if let Some(online) = online {
        app = app.layer(axum::middleware::from_fn(
            move |request: axum::extract::Request, next: axum::middleware::Next| {
                let online = std::sync::Arc::clone(&online);
                async move {
                    use axum::response::IntoResponse as _;
                    if online.load(std::sync::atomic::Ordering::SeqCst) {
                        next.run(request).await
                    } else {
                        axum::http::StatusCode::SERVICE_UNAVAILABLE.into_response()
                    }
                }
            },
        ));
    }
    let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
    let addr = listener.local_addr().unwrap();
    let handle = tokio::spawn(async move {
        axum::serve(listener, app).await.unwrap();
    });
    let url = format!("http://{addr}");
    TestServer {
        api: ApiClient::new(&url, None),
        url,
        db,
        swap_faults,
        _data_dir: data_dir,
        _handle: handle,
    }
}

pub struct TestClient {
    pub workspace: TempDir,
    pub db: ClientDb,
}

pub async fn spawn_test_client() -> TestClient {
    let workspace = TempDir::new().unwrap();
    let db = ClientDb::new(state_path(workspace.path())).await.unwrap();
    TestClient { workspace, db }
}

pub async fn spawn_test_client_with_server(server: &TestServer) -> TestClient {
    let client = spawn_test_client().await;
    write_test_config(client.workspace.path(), &server.url);
    client
}

pub async fn write_workspace_file(workspace: &Path, rel: &str, content: &[u8]) -> PathBuf {
    let path = workspace.join(rel);
    if let Some(parent) = path.parent() {
        tokio::fs::create_dir_all(parent).await.unwrap();
    }
    tokio::fs::write(&path, content).await.unwrap();
    path
}

pub async fn read_workspace_file(workspace: &Path, rel: &str) -> Vec<u8> {
    tokio::fs::read(workspace.join(rel)).await.unwrap()
}

/// Unwraps `work`, naming the calling test line when it fails.
#[track_caller]
fn unwrap_at_caller<T>(work: impl Future<Output = anyhow::Result<T>>) -> impl Future<Output = T> {
    let caller = std::panic::Location::caller();
    async move {
        work.await
            .unwrap_or_else(|error| panic!("{caller}: {error:?}"))
    }
}

/// Defines sync commands bound to the shared test workspace identity.
macro_rules! workspace_command {
    ($($name:ident, $try_name:ident => $command:ident($($lazy:expr)?) -> $output:ty;)*) => {$(
        pub fn $try_name<'a>(
            api: &'a ApiClient,
            db: &'a ClientDb,
            base: &'a Path,
        ) -> impl Future<Output = anyhow::Result<$output>> + 'a {
            feanorfs_client::$command(api, db, base, WORKSPACE_ID, Some(TEST_PASSWORD) $(, $lazy)?)
        }

        #[track_caller]
        pub fn $name<'a>(
            api: &'a ApiClient,
            db: &'a ClientDb,
            base: &'a Path,
        ) -> impl Future<Output = $output> + 'a {
            unwrap_at_caller($try_name(api, db, base))
        }
    )*};
}

workspace_command! {
    sync, try_sync => do_sync(false) -> SyncResult;
    push, try_push => do_push_only() -> PushResult;
    pull, try_pull => do_pull_only(false) -> PullResult;
    pull_lazy, try_pull_lazy => do_pull_only(true) -> PullResult;
    status, try_status => do_status() -> StatusResult;
}

/// Spawns agent `name` from the synchronized shared test workspace.
#[track_caller]
pub fn spawn<'a>(
    api: &'a ApiClient,
    db: &'a ClientDb,
    base: &'a Path,
    name: &'a str,
) -> impl Future<Output = usize> + 'a {
    let password = Some(TEST_PASSWORD);
    unwrap_at_caller(feanorfs_client::spawn_agent(
        base,
        db,
        api,
        WORKSPACE_ID,
        name,
        password,
        false,
        false,
    ))
}

/// Makes the next sync pass using `state` stop when it reaches `point`.
pub async fn pause_sync_at(state: &Path, point: &str) {
    tokio::fs::write(state.join("test-sync-pause"), point)
        .await
        .unwrap();
}

/// Makes the next materialization using `state` fail at `point`.
pub async fn fail_materialization_at(state: &Path, point: &str) {
    tokio::fs::write(state.join("test-materialize-failpoint"), point)
        .await
        .unwrap();
}

pub async fn wait_for_paused_sync(state: &Path) {
    let reached = state.join("test-sync-pause-reached");
    let deadline = tokio::time::Instant::now() + std::time::Duration::from_secs(10);
    while !reached.exists() {
        assert!(
            tokio::time::Instant::now() < deadline,
            "sync did not reach its pause point"
        );
        tokio::time::sleep(std::time::Duration::from_millis(5)).await;
    }
}

pub async fn resume_sync(state: &Path) {
    tokio::fs::remove_file(state.join("test-sync-pause"))
        .await
        .unwrap();
}

/// Starts a sync of `workspace` in the background and returns once it is
/// paused at `point`.
pub async fn spawn_sync_paused_at(
    server: &TestServer,
    workspace: &Path,
    point: &str,
) -> tokio::task::JoinHandle<anyhow::Result<SyncResult>> {
    let state = state_path(workspace);
    pause_sync_at(&state, point).await;
    let (url, base, task_state) = (server.url.clone(), workspace.to_path_buf(), state.clone());
    let task = tokio::spawn(async move {
        let api = ApiClient::new(&url, None);
        let db = ClientDb::new(task_state).await.unwrap();
        try_sync(&api, &db, &base).await
    });
    wait_for_paused_sync(&state).await;
    task
}

pub fn message(from: &str, to: &str, kind: AgentMessageKind, body: &str) -> AgentMessageInput {
    AgentMessageInput {
        to: to.to_string(),
        kind,
        body: body.to_string(),
        about_snapshot: None,
        reply_to: None,
        from: Some(from.to_string()),
        about_workspace: None,
    }
}

#[track_caller]
pub fn send<'a>(
    ctx: &'a SyncCtx<'a>,
    from: &str,
    to: &str,
    kind: AgentMessageKind,
    body: &str,
) -> impl Future<Output = AgentSendResult> + 'a {
    unwrap_at_caller(send_message(ctx, message(from, to, kind, body)))
}

#[track_caller]
pub fn read_inbox<'a>(
    ctx: &'a SyncCtx<'a>,
    recipient: &str,
    after: Option<String>,
    limit: usize,
) -> impl Future<Output = AgentInboxResult> + 'a {
    let recipient = recipient.to_string();
    unwrap_at_caller(inbox(
        ctx,
        AgentInboxQuery {
            recipient,
            after,
            limit,
        },
    ))
}

/// Moves the client's workspace to format v3 and returns its config.
pub fn make_v3(client: &TestClient) -> Config {
    let mut config = feanorfs_client::load_config(client.workspace.path()).unwrap();
    config.format_version = 3;
    feanorfs_client::save_config(client.workspace.path(), &config).unwrap();
    config
}

pub fn collect_files(dir: &Path, out: &mut Vec<PathBuf>) {
    let Ok(entries) = std::fs::read_dir(dir) else {
        return;
    };
    for entry in entries.flatten() {
        let path = entry.path();
        if path.is_dir() {
            collect_files(&path, out);
        } else {
            out.push(path);
        }
    }
}

pub fn contains_bytes(haystack: &[u8], needle: &[u8]) -> bool {
    haystack
        .windows(needle.len())
        .any(|window| window == needle)
}
