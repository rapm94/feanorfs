#[cfg(test)]
mod version_tests {
    use super::super::{
        api_failure_kind, busy_retry_delay, check_server_version, is_retryable_transport_error,
        request_status_error, ApiClient, ApiFailureKind, BUSY_RETRIES, BUSY_RETRY_BASE,
        MAX_IN_FLIGHT_UPLOAD_REQUESTS,
    };
    use std::sync::atomic::{AtomicUsize, Ordering};
    use std::sync::Arc;
    use std::time::Duration;

    #[derive(Clone, Default)]
    struct UploadProbe {
        active: Arc<AtomicUsize>,
        peak: Arc<AtomicUsize>,
    }

    struct ActiveUpload(Arc<AtomicUsize>);

    impl Drop for ActiveUpload {
        fn drop(&mut self) {
            self.0.fetch_sub(1, Ordering::SeqCst);
        }
    }

    async fn serve(router: axum::Router) -> (String, tokio::task::JoinHandle<()>) {
        let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
        let address = listener.local_addr().unwrap();
        let task = tokio::spawn(async move {
            axum::serve(listener, router).await.unwrap();
        });
        (format!("http://{address}"), task)
    }

    #[tokio::test]
    async fn nested_uploads_share_the_hub_admission_bound() {
        async fn upload(
            axum::extract::State(probe): axum::extract::State<UploadProbe>,
        ) -> http::StatusCode {
            let active = probe.active.fetch_add(1, Ordering::SeqCst) + 1;
            probe.peak.fetch_max(active, Ordering::SeqCst);
            let _active = ActiveUpload(Arc::clone(&probe.active));
            if active > MAX_IN_FLIGHT_UPLOAD_REQUESTS {
                return http::StatusCode::SERVICE_UNAVAILABLE;
            }
            tokio::time::sleep(Duration::from_millis(40)).await;
            http::StatusCode::OK
        }

        let probe = UploadProbe::default();
        let router = axum::Router::new()
            .route("/api/upload", axum::routing::post(upload))
            .with_state(probe.clone());
        let (url, task) = serve(router).await;
        let client = ApiClient::new(&url, None);
        let hash = "a".repeat(64);
        let uploads = (0..16).map(|_| client.upload_object("workspace", &hash, vec![1]));
        let results = futures_util::future::join_all(uploads).await;
        task.abort();

        for result in results {
            result.unwrap();
        }
        assert_eq!(probe.active.load(Ordering::SeqCst), 0);
        assert_eq!(
            probe.peak.load(Ordering::SeqCst),
            MAX_IN_FLIGHT_UPLOAD_REQUESTS
        );
    }

    /// Serves 503 for the first `busy` requests, then 200.
    async fn busy_hub(path: &str, busy: usize) -> (String, Arc<AtomicUsize>, impl Drop) {
        struct Stop(tokio::task::JoinHandle<()>);
        impl Drop for Stop {
            fn drop(&mut self) {
                self.0.abort();
            }
        }
        let requests = Arc::new(AtomicUsize::new(0));
        let seen = Arc::clone(&requests);
        let router = axum::Router::new().route(
            path,
            axum::routing::post(move |body: axum::body::Bytes| async move {
                if seen.fetch_add(1, Ordering::SeqCst) < busy {
                    (http::StatusCode::SERVICE_UNAVAILABLE, Vec::new())
                } else {
                    (http::StatusCode::OK, body.to_vec())
                }
            }),
        );
        let (url, task) = serve(router).await;
        (url, requests, Stop(task))
    }

    #[tokio::test]
    async fn busy_hub_uploads_and_manifests_wait_and_retry() {
        let hash = "a".repeat(64);
        let (url, requests, _stop) = busy_hub("/api/manifest", 3).await;
        ApiClient::new(&url, None)
            .upload_manifest("workspace", &hash, std::slice::from_ref(&hash))
            .await
            .unwrap();
        assert_eq!(requests.load(Ordering::SeqCst), 4);

        let (url, requests, _stop) = busy_hub("/api/upload", 2).await;
        ApiClient::new(&url, None)
            .upload_object("workspace", &hash, vec![1])
            .await
            .unwrap();
        assert_eq!(requests.load(Ordering::SeqCst), 3);
    }

    /// Reads a `POST /api/upload` request until its entire body has arrived.
    ///
    /// Reading only the headers leaves unread body bytes in the kernel receive
    /// buffer; closing such a socket sends an immediate TCP RST on Windows,
    /// which can destroy the response the client is still reading.
    async fn drain_http_post_request(stream: &mut tokio::net::TcpStream, expected_body_len: usize) {
        use tokio::io::AsyncReadExt as _;

        let mut request = Vec::new();
        let header_end = loop {
            let mut chunk = [0_u8; 8 * 1024];
            let read = stream.read(&mut chunk).await.unwrap();
            assert!(read > 0, "connection closed before the HTTP headers ended");
            request.extend_from_slice(&chunk[..read]);
            if let Some(position) = request.windows(4).position(|window| window == b"\r\n\r\n") {
                break position + 4;
            }
        };

        let mut body_read = request.len() - header_end;
        while body_read < expected_body_len {
            let mut chunk = [0_u8; 64 * 1024];
            let read = stream.read(&mut chunk).await.unwrap();
            assert!(read > 0, "connection closed before the HTTP body ended");
            body_read += read;
        }
    }

    #[tokio::test]
    #[cfg_attr(
        windows,
        ignore = "Windows reports this loopback reset as a read timeout; see TODO.md AI-12"
    )]
    async fn uploads_retry_a_dropped_connection_but_not_an_unreachable_hub() {
        use tokio::io::{AsyncReadExt as _, AsyncWriteExt as _};

        let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
        let address = listener.local_addr().unwrap();
        let hub = tokio::spawn(async move {
            // Rejects the first upload without reading its body.
            let (mut first, _) = listener.accept().await.unwrap();
            first.read_exact(&mut [0_u8; 16]).await.unwrap();
            drop(first);
            let (mut second, _) = listener.accept().await.unwrap();
            drain_http_post_request(&mut second, BODY).await;
            second
                .write_all(b"HTTP/1.1 200 OK\r\ncontent-length: 0\r\nconnection: close\r\n\r\n")
                .await
                .unwrap();
            second.flush().await.unwrap();
            let _ = second.shutdown().await;
            listener
        });
        const BODY: usize = 4 * 1024 * 1024;
        let hash = "a".repeat(64);
        let client = ApiClient::new(&format!("http://{address}"), None);
        client
            .upload_object("workspace", &hash, vec![1; BODY])
            .await
            .unwrap();

        drop(hub.await.unwrap());
        let error = client
            .upload_object("workspace", &hash, vec![1])
            .await
            .unwrap_err();
        assert!(!super::super::connection_dropped(&error), "{error:#}");
    }

    #[test]
    fn connection_dropped_classifies_wrapped_io_errors() {
        use std::io::{Error, ErrorKind};

        for kind in [
            ErrorKind::ConnectionReset,
            ErrorKind::ConnectionAborted,
            ErrorKind::BrokenPipe,
            ErrorKind::UnexpectedEof,
        ] {
            let error = anyhow::Error::new(Error::from(kind)).context("wrapped transport failure");
            assert!(
                super::super::connection_dropped(&error),
                "{kind:?} must be retryable"
            );
        }

        for kind in [ErrorKind::TimedOut, ErrorKind::ConnectionRefused] {
            let error = anyhow::Error::new(Error::from(kind)).context("wrapped transport failure");
            assert!(
                !super::super::connection_dropped(&error),
                "{kind:?} must fail closed"
            );
        }
    }

    #[tokio::test]
    async fn uploads_retry_an_early_503_before_reading_the_body() {
        use tokio::io::{AsyncReadExt as _, AsyncWriteExt as _};

        const BODY: usize = 4 * 1024 * 1024;
        let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
        let address = listener.local_addr().unwrap();
        let (done_tx, done_rx) = tokio::sync::oneshot::channel::<()>();
        let hub = tokio::spawn(async move {
            // Rejects the first upload with an early 503, then closes without
            // draining the rest of the 4 MiB request body.
            let (mut first, _) = listener.accept().await.unwrap();
            first.read_exact(&mut [0_u8; 16]).await.unwrap();
            first
                .write_all(
                    b"HTTP/1.1 503 Service Unavailable\r\ncontent-length: 0\r\nconnection: close\r\n\r\n",
                )
                .await
                .unwrap();
            let _ = first.flush().await;
            drop(first);

            let (mut second, _) = listener.accept().await.unwrap();
            drain_http_post_request(&mut second, BODY).await;
            second
                .write_all(b"HTTP/1.1 200 OK\r\ncontent-length: 0\r\nconnection: close\r\n\r\n")
                .await
                .unwrap();
            second.flush().await.unwrap();
            let _ = second.shutdown().await;
            // Hold the listener and socket until the client has read the
            // whole response; dropping them early races the client on Windows.
            let _ = done_rx.await;
        });

        let hash = "a".repeat(64);
        let client = ApiClient::new(&format!("http://{address}"), None);
        client
            .upload_object("workspace", &hash, vec![1; BODY])
            .await
            .unwrap();
        let _ = done_tx.send(());
        hub.await.unwrap();
    }

    #[tokio::test]
    async fn busy_hub_retries_are_bounded_and_limited_to_idempotent_publication() {
        let hash = "a".repeat(64);
        let (url, requests, _stop) = busy_hub("/api/manifest", usize::MAX).await;
        let error = ApiClient::new(&url, None)
            .upload_manifest("workspace", &hash, std::slice::from_ref(&hash))
            .await
            .unwrap_err();
        assert!(error.to_string().contains("503"), "{error:#}");
        assert!(is_retryable_transport_error(&error));
        assert_eq!(requests.load(Ordering::SeqCst), BUSY_RETRIES as usize + 1);

        let (url, requests, _stop) = busy_hub("/api/workspace/format", usize::MAX).await;
        ApiClient::new(&url, None)
            .set_workspace_format("workspace", 3)
            .await
            .unwrap_err();
        assert_eq!(requests.load(Ordering::SeqCst), 1);

        // A legacy row upload repeated later could overwrite a newer version.
        let (url, requests, _stop) = busy_hub("/api/upload", usize::MAX).await;
        ApiClient::new(&url, None)
            .upload_tombstone("workspace", "a.txt", &hash, 0)
            .await
            .unwrap_err();
        assert_eq!(requests.load(Ordering::SeqCst), 1);
    }

    #[test]
    fn busy_retry_delays_grow_to_a_cap_without_overflow() {
        for (attempt, factor) in [(0, 1), (1, 2), (5, 32), (6, 40), (40, 40), (u32::MAX, 40)] {
            let ceiling = BUSY_RETRY_BASE * factor;
            let delay = busy_retry_delay(attempt);
            assert!(
                delay >= ceiling / 2 && delay <= ceiling,
                "{attempt}: {delay:?}"
            );
        }
    }

    #[test]
    fn server_version_check_fails_closed_below_minimum() {
        let error = check_server_version("0.6.9").unwrap_err();
        assert!(error.to_string().contains("minimum supported"));
        assert!(error.to_string().contains("0.7.0"));
    }

    #[test]
    fn server_version_check_accepts_minimum_and_newer() {
        check_server_version("0.7.0").unwrap();
        check_server_version("0.7.11").unwrap();
        check_server_version("0.8.0").unwrap();
        check_server_version("1.0.0").unwrap();
    }

    #[test]
    fn server_version_check_rejects_unparsable_advertisements() {
        let error = check_server_version("not-a-version").unwrap_err();
        assert!(error.to_string().contains("unparsable"));
    }

    #[tokio::test]
    async fn incompatible_advertised_hub_fails_over_real_http() {
        let router = axum::Router::new().route(
            "/api/version",
            axum::routing::get(|| async { axum::Json(serde_json::json!({ "version": "0.6.9" })) }),
        );
        let (url, task) = serve(router).await;
        let error = ApiClient::new(&url, Some("test-token"))
            .ensure_server_compatible()
            .await
            .unwrap_err();
        task.abort();
        assert!(error.to_string().contains("hub version 0.6.9"));
        assert!(error.to_string().contains("Upgrade the hub"));
    }

    #[tokio::test]
    async fn silent_hub_fails_bounded_instead_of_hanging_forever() {
        // A hub that accepts the connection but never sends a response must
        // fail the request within the read timeout instead of wedging sync,
        // the watcher, and every CLI command on a blackholed connection.
        let router = axum::Router::new().route(
            "/api/head",
            axum::routing::get(|| async {
                std::future::pending::<axum::response::Response>().await
            }),
        );
        let (url, task) = serve(router).await;
        let client = ApiClient::new_with_timeouts(
            &url,
            Some("test-token"),
            Duration::from_secs(2),
            Duration::from_millis(400),
        )
        .unwrap();
        let start = std::time::Instant::now();
        let error = client.get_head("ws-1").await.unwrap_err();
        assert!(
            start.elapsed() < Duration::from_secs(10),
            "request hung on a silent hub"
        );
        assert!(is_retryable_transport_error(&error), "{error:#}");
        task.abort();
    }

    #[tokio::test]
    async fn object_download_is_bounded_before_body_growth() {
        let router = axum::Router::new().route(
            "/api/download/{hash}",
            axum::routing::get(|| async { vec![0_u8; 5] }),
        );
        let (url, task) = serve(router).await;
        let error = ApiClient::new(&url, Some("test-token"))
            .download_file_bounded(&"a".repeat(64), 4)
            .await
            .unwrap_err();
        task.abort();
        assert!(error.to_string().contains("exceeds 4 byte limit"));
    }

    #[tokio::test]
    async fn endpointless_hub_404_remains_explicitly_compatible() {
        let (url, task) = serve(axum::Router::new()).await;
        ApiClient::new(&url, Some("test-token"))
            .ensure_server_compatible()
            .await
            .unwrap();
        task.abort();
    }

    #[tokio::test]
    async fn typed_head_status_errors_classify_only_retryable_server_failures() {
        for status in [
            http::StatusCode::INTERNAL_SERVER_ERROR,
            http::StatusCode::BAD_GATEWAY,
            http::StatusCode::SERVICE_UNAVAILABLE,
            http::StatusCode::GATEWAY_TIMEOUT,
        ] {
            assert!(is_retryable_transport_error(&request_status_error(
                "GET",
                "/api/head",
                status,
                &[]
            )));
        }
        assert!(!is_retryable_transport_error(&request_status_error(
            "GET",
            "/api/head",
            http::StatusCode::NOT_IMPLEMENTED,
            &[]
        )));

        let retryable = axum::Router::new().route(
            "/api/head",
            axum::routing::get(|| async {
                (http::StatusCode::SERVICE_UNAVAILABLE, "temporary outage")
            }),
        );
        let (url, task) = serve(retryable).await;
        let error = ApiClient::new(&url, None)
            .get_head("runner-test")
            .await
            .unwrap_err();
        task.abort();
        assert!(error
            .to_string()
            .contains("GET /api/head failed with status 503"));
        assert!(is_retryable_transport_error(&error));

        let unauthorized = axum::Router::new().route(
            "/api/head",
            axum::routing::get(|| async { http::StatusCode::UNAUTHORIZED }),
        );
        let (url, task) = serve(unauthorized).await;
        let error = ApiClient::new(&url, None)
            .get_head("runner-test")
            .await
            .unwrap_err();
        task.abort();
        assert!(error.to_string().contains("valid access token"));
        assert!(!is_retryable_transport_error(&error));
    }

    #[tokio::test]
    async fn typed_api_statuses_and_local_io_are_not_broadly_retryable() {
        let router = axum::Router::new().route(
            "/api/workspaces",
            axum::routing::get(|| async { (http::StatusCode::BAD_REQUEST, "bad request") }),
        );
        let (url, task) = serve(router).await;
        let error = ApiClient::new(&url, None)
            .get_workspaces()
            .await
            .unwrap_err();
        task.abort();
        assert!(error
            .to_string()
            .contains("GET /api/workspaces failed with status 400"));
        assert!(!is_retryable_transport_error(&error));
        assert!(!is_retryable_transport_error(&anyhow::Error::from(
            std::io::Error::other("local runner state failure")
        )));
    }

    #[test]
    fn manifest_missing_blob_classifies_by_endpoint_and_status_only() {
        // Exact manifest-endpoint 412 is the missing-blob signal.
        let missing = request_status_error(
            "POST",
            "/api/manifest",
            http::StatusCode::PRECONDITION_FAILED,
            b"412 precondition body",
        );
        assert_eq!(
            api_failure_kind(&missing),
            Some(ApiFailureKind::ManifestReferencesMissingBlob)
        );

        // Malicious or unrelated body text on the same endpoint cannot spoof
        // or negate the classification: the body is never read.
        let malicious = request_status_error(
            "POST",
            "/api/manifest",
            http::StatusCode::PRECONDITION_FAILED,
            b"SECRET precondition body text",
        );
        assert_eq!(
            api_failure_kind(&malicious),
            Some(ApiFailureKind::ManifestReferencesMissingBlob)
        );
        let empty_body = request_status_error(
            "POST",
            "/api/manifest",
            http::StatusCode::PRECONDITION_FAILED,
            &[],
        );
        assert_eq!(
            api_failure_kind(&empty_body),
            Some(ApiFailureKind::ManifestReferencesMissingBlob)
        );

        // The same status on another endpoint is a different precondition
        // (for example a missing head manifest on swap) and must not retry
        // object re-uploads.
        let swap_head = request_status_error(
            "PUT",
            "/api/head",
            http::StatusCode::PRECONDITION_FAILED,
            b"412 precondition body",
        );
        assert_eq!(api_failure_kind(&swap_head), Some(ApiFailureKind::Other));

        // A 500 with missing-blob text on the manifest endpoint is not the
        // typed precondition either.
        let five_hundred = request_status_error(
            "POST",
            "/api/manifest",
            http::StatusCode::INTERNAL_SERVER_ERROR,
            b"412 precondition body",
        );
        assert_eq!(api_failure_kind(&five_hundred), Some(ApiFailureKind::Other));

        // Transport and other non-status errors carry no typed kind.
        assert_eq!(
            api_failure_kind(&anyhow::anyhow!("connection refused")),
            None
        );

        // Context layers around the typed error preserve the classification.
        let wrapped = missing.context("upload reachability manifest");
        assert_eq!(
            api_failure_kind(&wrapped),
            Some(ApiFailureKind::ManifestReferencesMissingBlob)
        );
    }
}

/// D5: the one bounded response-body reader, exercised through both call
/// sites (JSON response read and blob download) over both transports (real
/// HTTP against an axum test server, and the in-process LocalHub).
#[cfg(test)]
mod response_reader_tests {
    use super::super::{
        hash_mismatch_error, request_error_status, ApiClient, ResponseReadError,
        MAX_API_ERROR_BYTES,
    };
    use std::time::Duration;

    const HASH: &str = "aaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaa";

    async fn serve(router: axum::Router) -> (String, tokio::task::JoinHandle<()>) {
        let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
        let address = listener.local_addr().unwrap();
        let task = tokio::spawn(async move {
            axum::serve(listener, router).await.unwrap();
        });
        (format!("http://{address}"), task)
    }

    /// The JSON array `["<name>"]` serializes to exactly `name.len() + 4`
    /// bytes, giving the boundary tests a response whose exact size is known.
    fn json_array_body(name: &str) -> (Vec<u8>, usize) {
        let body = serde_json::to_vec(&vec![name]).unwrap();
        let len = body.len();
        assert_eq!(len, name.len() + 4);
        (body, len)
    }

    async fn expect_over_limit(error: anyhow::Error, limit: usize) {
        assert!(
            error.chain().any(|cause| matches!(
                cause.downcast_ref::<ResponseReadError>(),
                Some(ResponseReadError::OverLimit { limit: found }) if *found == limit
            )),
            "expected over-limit error with limit {limit}, got: {error:#}"
        );
    }

    #[tokio::test]
    async fn http_json_limit_minus_one_is_rejected() {
        let (body, len) = json_array_body("abcdefghijklm");
        let router = axum::Router::new().route(
            "/api/workspaces",
            axum::routing::get(move || {
                let body = body.clone();
                async move {
                    let mut response = axum::response::Response::new(axum::body::Body::from(body));
                    response.headers_mut().insert(
                        http::header::CONTENT_TYPE,
                        http::header::HeaderValue::from_static("application/json"),
                    );
                    response
                }
            }),
        );
        let (url, task) = serve(router).await;
        let error = ApiClient::new(&url, None)
            .get_json_bounded::<Vec<String>>("/api/workspaces", "", len - 1)
            .await
            .unwrap_err();
        task.abort();
        expect_over_limit(error, len - 1).await;
    }

    #[tokio::test]
    async fn http_json_exact_limit_is_accepted() {
        let (body, len) = json_array_body("abcdefghijklm");
        let router = axum::Router::new().route(
            "/api/workspaces",
            axum::routing::get(move || {
                let body = body.clone();
                async move {
                    let mut response = axum::response::Response::new(axum::body::Body::from(body));
                    response.headers_mut().insert(
                        http::header::CONTENT_TYPE,
                        http::header::HeaderValue::from_static("application/json"),
                    );
                    response
                }
            }),
        );
        let (url, task) = serve(router).await;
        let workspaces: Vec<String> = ApiClient::new(&url, None)
            .get_json_bounded("/api/workspaces", "", len)
            .await
            .unwrap();
        task.abort();
        assert_eq!(workspaces, vec!["abcdefghijklm".to_string()]);
    }

    #[tokio::test]
    async fn http_json_plus_one_is_accepted() {
        // A response one byte under the limit is accepted and decoded.
        let (body, len) = json_array_body("abcdefghijklm");
        let router = axum::Router::new().route(
            "/api/workspaces",
            axum::routing::get(move || {
                let body = body.clone();
                async move { axum::body::Body::from(body) }
            }),
        );
        let (url, task) = serve(router).await;
        let workspaces: Vec<String> = ApiClient::new(&url, None)
            .get_json_bounded("/api/workspaces", "", len + 1)
            .await
            .unwrap();
        task.abort();
        assert_eq!(workspaces, vec!["abcdefghijklm".to_string()]);
    }

    #[tokio::test]
    async fn http_download_limit_minus_one_is_rejected() {
        let blob = vec![7_u8; 13];
        let blob_len = blob.len();
        let route_blob = blob.clone();
        let router = axum::Router::new().route(
            "/api/download/{hash}",
            axum::routing::get(move || {
                let blob = route_blob.clone();
                async move { blob }
            }),
        );
        let (url, task) = serve(router).await;
        let error = ApiClient::new(&url, None)
            .download_file_bounded(HASH, blob_len - 1)
            .await
            .unwrap_err();
        task.abort();
        expect_over_limit(error, blob_len - 1).await;
    }

    #[tokio::test]
    async fn http_download_exact_limit_is_accepted() {
        let blob = vec![7_u8; 13];
        let blob_len = blob.len();
        let route_blob = blob.clone();
        let router = axum::Router::new().route(
            "/api/download/{hash}",
            axum::routing::get(move || {
                let blob = route_blob.clone();
                async move { blob }
            }),
        );
        let (url, task) = serve(router).await;
        let bytes = ApiClient::new(&url, None)
            .download_file_bounded(HASH, blob_len)
            .await
            .unwrap();
        task.abort();
        assert_eq!(bytes, blob);
    }

    #[tokio::test]
    async fn http_download_plus_one_is_accepted() {
        let blob = vec![7_u8; 13];
        let blob_len = blob.len();
        let route_blob = blob.clone();
        let router = axum::Router::new().route(
            "/api/download/{hash}",
            axum::routing::get(move || {
                let blob = route_blob.clone();
                async move { blob }
            }),
        );
        let (url, task) = serve(router).await;
        let bytes = ApiClient::new(&url, None)
            .download_file_bounded(HASH, blob_len + 1)
            .await
            .unwrap();
        task.abort();
        assert_eq!(bytes, blob);
    }

    #[tokio::test]
    async fn local_json_limit_boundaries() {
        // GET /api/workspace/format returns a fixed-size JSON object
        // (`{"format_version":2}`) with no workspace seeded, giving the
        // boundary tests a response whose exact size is known.
        let directory = tempfile::tempdir().unwrap();
        let hub = crate::LocalHub::open(directory.path().join("hub"), None)
            .await
            .unwrap();
        let api = ApiClient::local(hub, None);
        let response: super::super::WorkspaceFormatResponse = api
            .get_json("/api/workspace/format", "workspace_id=ws")
            .await
            .unwrap();
        assert_eq!(response.format_version, 2);
        let len = serde_json::to_vec(&response).unwrap().len();
        assert_eq!(len, "{\"format_version\":2}".len());

        // Limit at minus one: rejected as over-limit.
        let error = api
            .get_json_bounded::<super::super::WorkspaceFormatResponse>(
                "/api/workspace/format",
                "workspace_id=ws",
                len - 1,
            )
            .await
            .unwrap_err();
        expect_over_limit(error, len - 1).await;

        // Exact limit: accepted.
        let response: super::super::WorkspaceFormatResponse = api
            .get_json_bounded("/api/workspace/format", "workspace_id=ws", len)
            .await
            .unwrap();
        assert_eq!(response.format_version, 2);

        // Plus one: also accepted (the exact limit is a minimum bound).
        let response: super::super::WorkspaceFormatResponse = api
            .get_json_bounded("/api/workspace/format", "workspace_id=ws", len + 1)
            .await
            .unwrap();
        assert_eq!(response.format_version, 2);
    }

    #[tokio::test]
    async fn local_download_limit_boundaries() {
        let blob = vec![9_u8; 17];
        let directory = tempfile::tempdir().unwrap();
        let hub = crate::LocalHub::open(directory.path().join("hub"), None)
            .await
            .unwrap();
        let hash = feanorfs_common::hash_bytes(&blob);
        hub.migration_db().store_blob(&hash, &blob).unwrap();
        let api = ApiClient::local(hub, None);

        let error = api
            .download_file_bounded(&hash, blob.len() - 1)
            .await
            .unwrap_err();
        expect_over_limit(error, blob.len() - 1).await;

        let bytes = api.download_file_bounded(&hash, blob.len()).await.unwrap();
        assert_eq!(bytes, blob);

        let bytes = api
            .download_file_bounded(&hash, blob.len() + 1)
            .await
            .unwrap();
        assert_eq!(bytes, blob);
    }

    #[tokio::test]
    async fn local_json_decode_failure_is_typed() {
        // A hub route returning non-JSON on success (simulated by requesting
        // an unknown blob) must surface as a status error, not a hang.
        let directory = tempfile::tempdir().unwrap();
        let hub = crate::LocalHub::open(directory.path().join("hub"), None)
            .await
            .unwrap();
        let api = ApiClient::local(hub, None);
        let error = api
            .get_json_bounded::<Vec<String>>("/api/download/not-a-blob", "", MAX_API_ERROR_BYTES)
            .await
            .unwrap_err();
        assert!(request_error_status(&error).is_some(), "{error:#}");
    }

    #[tokio::test]
    async fn stalled_http_body_fails_bounded_with_typed_timeout() {
        // The server sends headers and a first chunk, then stops answering.
        // The shared reader must fail within the read bound with the typed
        // timeout instead of buffering forever.
        let router = axum::Router::new().route(
            "/api/download/{hash}",
            axum::routing::get(|| async {
                let stream = futures_util::stream::iter(vec![
                    Ok::<_, std::convert::Infallible>(axum::body::Bytes::from_static(b"start")),
                    Box::pin(async {
                        tokio::time::sleep(Duration::from_secs(5)).await;
                        Ok::<_, std::convert::Infallible>(axum::body::Bytes::from_static(b"end"))
                    })
                    .await,
                ]);
                axum::body::Body::from_stream(stream)
            }),
        );
        let (url, task) = serve(router).await;
        let client = ApiClient::new_with_timeouts(
            &url,
            None,
            Duration::from_secs(2),
            Duration::from_millis(400),
        )
        .unwrap();
        let start = std::time::Instant::now();
        let error = client.download_file_bounded(HASH, 1024).await.unwrap_err();
        task.abort();
        assert!(
            start.elapsed() < Duration::from_secs(10),
            "request hung on a stalled body"
        );
        // The transport read bound fires at the request level (reqwest's own
        // timeout) or at the body-stream level (typed Timeout variant);
        // either way the stalled body must fail bounded and be classified as
        // retryable transport, never hang or buffer unbounded.
        assert!(
            super::super::is_retryable_transport_error(&error),
            "{error:#}"
        );
        assert!(
            error.chain().any(|cause| {
                cause
                    .downcast_ref::<ResponseReadError>()
                    .is_some_and(|read_error| {
                        matches!(read_error, ResponseReadError::Timeout { .. })
                    })
            }) || error.chain().any(|cause| {
                cause
                    .downcast_ref::<reqwest::Error>()
                    .is_some_and(|transport| transport.is_timeout())
            }),
            "expected a bounded timeout failure, got: {error:#}"
        );
    }

    #[tokio::test]
    async fn premature_http_eof_fails_with_typed_transport_error() {
        // A raw HTTP server declares a 100-byte body but sends 5 bytes and
        // closes the connection. The client reads the first chunk, then the
        // transport ends early; the shared reader must surface the truncated
        // body as a typed transport error instead of returning a short body.
        let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
        let address = listener.local_addr().unwrap();
        let server = tokio::spawn(async move {
            let (mut socket, _) = listener.accept().await.unwrap();
            let response = "HTTP/1.1 200 OK\r\nContent-Length: 100\r\n\r\nshort";
            use tokio::io::AsyncWriteExt as _;
            socket.write_all(response.as_bytes()).await.unwrap();
        });
        let url = format!("http://{address}");
        let error = ApiClient::new(&url, None)
            .download_file_bounded(HASH, 4096)
            .await
            .unwrap_err();
        let _ = server.await;
        // Windows surfaces the abort at the hyper send-request layer
        // (os error 10053) instead of as a mid-body read failure; both are
        // bounded transport failures. The invariant under test is the
        // retryable-transport classification, not which layer reports it.
        assert!(
            error.chain().any(|cause| {
                cause
                    .downcast_ref::<ResponseReadError>()
                    .is_some_and(|read_error| {
                        matches!(
                            read_error,
                            ResponseReadError::Transport { .. } | ResponseReadError::Timeout { .. }
                        )
                    })
            }) || error.chain().any(|cause| {
                cause
                    .downcast_ref::<reqwest::Error>()
                    .is_some_and(|transport| {
                        transport.is_request() || transport.is_connect() || transport.is_body()
                    })
            }),
            "expected typed transport error for truncated body, got: {error:#}"
        );
        assert!(
            super::super::is_retryable_transport_error(&error),
            "truncated body must classify as retryable transport: {error:#}"
        );
    }

    #[test]
    fn corrupt_blob_hash_is_a_typed_error() {
        let error = hash_mismatch_error(HASH);
        assert!(error.to_string().contains("hash mismatch"));
        assert!(error.to_string().contains(HASH));
        assert!(error.chain().any(|cause| matches!(
            cause.downcast_ref::<ResponseReadError>(),
            Some(ResponseReadError::HashMismatch { expected }) if expected == HASH
        )));
    }
}
