use anyhow::{bail, ensure, Context, Result};
use axum::body::HttpBody as _;
use feanorfs_common::{SyncRequest, SyncResponse};
use futures_util::StreamExt as _;

use crate::hub::LocalHub;

use super::client::check_server_version;
use super::{
    ApiClient, ApiFailureKind, Backend, ExpectedStatus, RequestStatusError, ResponseReadError,
    VersionResponse, WorkspaceFormatResponse, BUSY_RETRIES, MAX_API_ERROR_BYTES,
    MAX_VERSION_RESPONSE_BYTES, VERSION_PROBE_TIMEOUT,
};

impl ApiClient {
    /// One bounded hub response reader shared by every API call path.
    ///
    /// Reads the full body as a stream so large responses never buffer
    /// beyond their exact byte limit, and applies the expected-status policy:
    /// non-success statuses are read with the smaller error-body bound and,
    /// when the policy rejects them, returned as a typed
    /// [`ResponseReadError::Status`] instead of a value. The caller keeps
    /// interpreting the returned status (authorization handling, status
    /// errors, conflict outcomes) exactly as before.
    pub(super) async fn read_response_http(
        &self,
        response: reqwest::Response,
        expected: ExpectedStatus,
        success_limit: usize,
    ) -> Result<(http::StatusCode, Vec<u8>), ResponseReadError> {
        let status = response.status();
        let limit = if status.is_success() {
            success_limit
        } else {
            MAX_API_ERROR_BYTES
        };
        let body = read_http_body_bounded(response, limit).await?;
        apply_expected_status(expected, status, body)
    }

    /// LocalHub twin of [`Self::read_response_http`]. The in-process backend
    /// materializes its response body in memory, so the bounded read is the
    /// hub's own bounded body reader. Over-limit responses are classified
    /// into the same typed [`ResponseReadError::OverLimit`] as the HTTP
    /// path: the hub's exact-size body advertises its length up front, and
    /// the bounded reader's length-limit failure is recognized as well.
    pub(super) async fn read_response_local(
        &self,
        response: axum::response::Response<axum::body::Body>,
        expected: ExpectedStatus,
        success_limit: usize,
    ) -> Result<(http::StatusCode, Vec<u8>), ResponseReadError> {
        let status = response.status();
        let limit = if status.is_success() {
            success_limit
        } else {
            MAX_API_ERROR_BYTES
        };
        if response
            .body()
            .size_hint()
            .exact()
            .is_some_and(|length| length > limit as u64)
        {
            return Err(ResponseReadError::OverLimit { limit });
        }
        let (_, body) = LocalHub::read_body_bounded(response, limit)
            .await
            .map_err(|error| {
                let message = error.to_string();
                if message.contains("length limit exceeded") {
                    ResponseReadError::OverLimit { limit }
                } else {
                    ResponseReadError::LocalBody { message }
                }
            })?;
        apply_expected_status(expected, status, body)
    }

    async fn post_sync_endpoint(
        &self,
        endpoint: &str,
        request: &SyncRequest,
    ) -> Result<SyncResponse> {
        self.post_json(&format!("/api/sync/{endpoint}"), request)
            .await
    }

    pub async fn peek_sync(&self, request: &SyncRequest) -> Result<SyncResponse> {
        self.post_sync_endpoint("peek", request).await
    }

    pub async fn upload_file(
        &self,
        workspace_id: &str,
        file: &feanorfs_common::FileState,
        content: Vec<u8>,
    ) -> Result<()> {
        let query = format!(
            "workspace_id={}&path={}&hash={}&size={}&mtime={}&mode={}&deleted=false",
            urlencoding_path(workspace_id),
            urlencoding_path(&file.path),
            urlencoding_path(&file.hash),
            file.size,
            file.mtime,
            file.mode
        );
        self.post_bytes("/api/upload", &query, content).await
    }

    pub async fn upload_tombstone(
        &self,
        workspace_id: &str,
        path: &str,
        hash: &str,
        mtime: i64,
    ) -> Result<()> {
        let query = format!(
            "workspace_id={}&path={}&hash={}&size=0&mtime={}&deleted=true",
            urlencoding_path(workspace_id),
            urlencoding_path(path),
            urlencoding_path(hash),
            mtime
        );
        self.post_bytes("/api/upload", &query, Vec::new()).await
    }

    pub async fn upload_object(
        &self,
        workspace_id: &str,
        hash: &str,
        content: Vec<u8>,
    ) -> Result<()> {
        let query = format!(
            "workspace_id={}&path=object&hash={}&size={}&mtime=0&deleted=false&object=true",
            urlencoding_path(workspace_id),
            urlencoding_path(hash),
            content.len()
        );
        self.post_bytes_retrying("/api/upload", &query, content, BUSY_RETRIES)
            .await
    }

    pub async fn upload_manifest(
        &self,
        workspace_id: &str,
        snapshot_id: &str,
        hashes: &[String],
    ) -> Result<()> {
        let query = format!(
            "workspace_id={}&snapshot_id={}",
            urlencoding_path(workspace_id),
            urlencoding_path(snapshot_id)
        );
        let canonical = feanorfs_common::canonical_manifest_hash_list(snapshot_id, hashes)?;
        let mut manifest = canonical.join("\n").into_bytes();
        manifest.push(b'\n');
        self.post_bytes_retrying("/api/manifest", &query, manifest, BUSY_RETRIES)
            .await
    }

    pub async fn set_workspace_format(&self, workspace_id: &str, version: u32) -> Result<()> {
        let query = format!(
            "workspace_id={}&format_version={version}",
            urlencoding_path(workspace_id)
        );
        self.post_bytes("/api/workspace/format", &query, Vec::new())
            .await
    }

    /// Confirms a workspace is format v3 at most once per client instance.
    pub async fn ensure_workspace_format_v3(&self, workspace_id: &str) -> Result<()> {
        let confirmed = {
            let guard = self
                .confirmed_format_v3
                .lock()
                .unwrap_or_else(std::sync::PoisonError::into_inner);
            guard.contains(workspace_id)
        };
        if confirmed {
            return Ok(());
        }
        self.set_workspace_format(workspace_id, 3).await?;
        self.confirmed_format_v3
            .lock()
            .unwrap_or_else(std::sync::PoisonError::into_inner)
            .insert(workspace_id.to_string());
        Ok(())
    }

    pub async fn workspace_format(&self, workspace_id: &str) -> Result<u32> {
        let query = format!("workspace_id={}", urlencoding_path(workspace_id));
        let response: WorkspaceFormatResponse =
            self.get_json("/api/workspace/format", &query).await?;
        Ok(response.format_version)
    }

    /// Returns the hub's advertised version, or `None` when the hub predates
    /// the version endpoint. Embedded local hubs always report this build.
    pub async fn server_version(&self) -> Result<Option<String>> {
        match &self.backend {
            Backend::Local(_) => Ok(Some(env!("CARGO_PKG_VERSION").to_string())),
            Backend::Http {
                client, server_url, ..
            } => {
                let mut request = client
                    .get(format!("{server_url}/api/version"))
                    .timeout(VERSION_PROBE_TIMEOUT)
                    .header("X-FeanorFS-Format", "3");
                if let Some(password) = &self.server_password {
                    request = request.bearer_auth(password);
                }
                let mut response = request.send().await.context("probe hub version")?;
                if response.status() == http::StatusCode::NOT_FOUND {
                    return Ok(None);
                }
                let status = response.status();
                if status == http::StatusCode::UNAUTHORIZED {
                    bail!(
                        "Server requires a valid access token. Paste its fnh1/fnr1 invite into `feanorfs start`, or set one with `feanorfs connect <URL> --token <TOKEN>`"
                    );
                }
                if !status.is_success() {
                    return Err(request_status_error("GET", "/api/version", status, &[]));
                }
                if let Some(length) = response.content_length() {
                    ensure!(
                        length <= MAX_VERSION_RESPONSE_BYTES as u64,
                        "hub version response is unexpectedly large"
                    );
                }
                let mut body = Vec::new();
                while let Some(chunk) = response
                    .chunk()
                    .await
                    .context("read hub version response")?
                {
                    ensure!(
                        chunk.len() <= MAX_VERSION_RESPONSE_BYTES.saturating_sub(body.len()),
                        "hub version response is unexpectedly large"
                    );
                    body.extend_from_slice(&chunk);
                }
                let response: VersionResponse =
                    serde_json::from_slice(&body).context("parse hub version response")?;
                Ok(Some(response.version))
            }
        }
    }

    /// Fails closed when an authenticated hub advertises an unsupported
    /// protocol version. A 404 remains compatible with the previous release,
    /// which predates the version endpoint.
    pub async fn ensure_server_compatible(&self) -> Result<()> {
        let Some(advertised) = self.server_version().await? else {
            return Ok(());
        };
        check_server_version(&advertised)
    }

    pub async fn begin_migration(&self, workspace_id: &str) -> Result<()> {
        let query = format!("workspace_id={}", urlencoding_path(workspace_id));
        self.post_bytes("/api/workspace/migration", &query, Vec::new())
            .await
    }

    pub async fn download_file(&self, hash: &str) -> Result<Vec<u8>> {
        self.download_file_bounded(hash, 100 * 1024 * 1024).await
    }

    pub async fn download_file_bounded(&self, hash: &str, max_bytes: usize) -> Result<Vec<u8>> {
        let path = format!("/api/download/{hash}");
        let (status, body) = match &self.backend {
            Backend::Http {
                client, server_url, ..
            } => {
                let url = format!("{server_url}{path}");
                let mut request = client.get(&url).header("X-FeanorFS-Format", "3");
                if let Some(password) = &self.server_password {
                    request = request.bearer_auth(password);
                }
                if let Some(token) = &self.migration_token {
                    request = request.header("X-FeanorFS-Migration", token);
                }
                let response = request
                    .send()
                    .await
                    .with_context(|| format!("Failed to send request to {url}"))?;
                self.read_response_http(response, ExpectedStatus::Success, max_bytes)
                    .await
                    .map_err(download_status_error("GET", &path))?
            }
            Backend::Local(hub) => {
                let response = hub
                    .request(
                        http::Method::GET,
                        &path,
                        "",
                        Vec::new(),
                        (
                            self.server_password.as_deref(),
                            self.migration_token.as_deref(),
                        ),
                        None,
                    )
                    .await?;
                self.read_response_local(response, ExpectedStatus::Success, max_bytes)
                    .await
                    .map_err(download_status_error("GET", &path))?
            }
        };
        if status == http::StatusCode::UNAUTHORIZED {
            bail!(
                "Server requires a valid access token. Paste its fnh1/fnr1 invite into `feanorfs start`, or set one with `feanorfs connect <URL> --token <TOKEN>`"
            );
        }
        Ok(body)
    }

    pub async fn get_workspaces(&self) -> Result<Vec<String>> {
        self.get_json("/api/workspaces", "").await
    }
}

fn bounded_error_body(bytes: &[u8]) -> String {
    let text = String::from_utf8_lossy(bytes);
    let mut output = String::new();
    for character in text.chars().take(4096) {
        if character.is_control() {
            output.extend(character.escape_default());
        } else {
            output.push(character);
        }
    }
    output
}

pub(crate) fn request_error_status(error: &anyhow::Error) -> Option<http::StatusCode> {
    error.chain().find_map(|cause| {
        cause
            .downcast_ref::<RequestStatusError>()
            .map(|error| error.status)
    })
}

/// Classifies a failed API response by endpoint and status alone.
///
/// Returns `None` when the error chain contains no typed status error (for
/// example a transport failure). The body is never consulted, so unrelated or
/// malicious response text cannot change the classification.
pub fn api_failure_kind(error: &anyhow::Error) -> Option<ApiFailureKind> {
    error.chain().find_map(|cause| {
        let status_error = cause.downcast_ref::<RequestStatusError>()?;
        let references_missing_blob = status_error.path == "/api/manifest"
            && status_error.status == http::StatusCode::PRECONDITION_FAILED;
        Some(if references_missing_blob {
            ApiFailureKind::ManifestReferencesMissingBlob
        } else {
            ApiFailureKind::Other
        })
    })
}

pub(crate) fn request_status_error(
    method: &'static str,
    path: &str,
    status: http::StatusCode,
    body: &[u8],
) -> anyhow::Error {
    RequestStatusError {
        method,
        path: path.to_string(),
        status,
        body: bounded_error_body(body),
    }
    .into()
}

/// Returns a typed hash-mismatch error for a downloaded blob whose bytes do
/// not verify against the expected ciphertext hash.
///
/// The message keeps the endpoint download context (`downloaded object hash
/// mismatch for {expected}`) so callers that historically matched on rendered
/// text keep working, while the typed variant stays inspectable.
pub fn hash_mismatch_error(expected: &str) -> anyhow::Error {
    ResponseReadError::HashMismatch {
        expected: expected.to_string(),
    }
    .into()
}

/// Applies the expected-status policy to a fully read response: a rejected
/// non-success status becomes the typed [`ResponseReadError::Status`] (with
/// its already-bounded error body) instead of a returned value.
fn apply_expected_status(
    expected: ExpectedStatus,
    status: http::StatusCode,
    body: Vec<u8>,
) -> Result<(http::StatusCode, Vec<u8>), ResponseReadError> {
    if expected == ExpectedStatus::Success && !status.is_success() {
        return Err(ResponseReadError::Status { status, body });
    }
    Ok((status, body))
}

/// Reads one HTTP response body as a stream, bounded by an exact byte limit.
///
/// The limit is enforced both against the declared `Content-Length` and
/// against the bytes actually received, so a hub that lies about its length
/// or streams without bound still fails within the cap. Streamed reads keep
/// large downloads from being buffered beyond the limit.
async fn read_http_body_bounded(
    response: reqwest::Response,
    limit: usize,
) -> Result<Vec<u8>, ResponseReadError> {
    if response
        .content_length()
        .is_some_and(|length| length > limit as u64)
    {
        return Err(ResponseReadError::OverLimit { limit });
    }
    let mut bytes = Vec::with_capacity(
        response
            .content_length()
            .and_then(|length| usize::try_from(length).ok())
            .unwrap_or(0)
            .min(limit),
    );
    let mut stream = response.bytes_stream();
    while let Some(chunk) = stream.next().await {
        let chunk = match chunk {
            Ok(chunk) => chunk,
            Err(error) if error.is_timeout() => {
                return Err(ResponseReadError::Timeout { source: error });
            }
            Err(error) => return Err(ResponseReadError::Transport { source: error }),
        };
        if bytes.len().saturating_add(chunk.len()) > limit {
            return Err(ResponseReadError::OverLimit { limit });
        }
        bytes.extend_from_slice(&chunk);
    }
    Ok(bytes)
}

/// Maps a typed [`ResponseReadError`] from the shared reader back into the
/// caller-visible error chain for a download. Status rejections become the
/// existing typed [`RequestStatusError`] so status classification and
/// retryability keep working; all other variants pass through unchanged.
fn download_status_error<'a>(
    method: &'static str,
    path: &'a str,
) -> impl Fn(ResponseReadError) -> anyhow::Error + 'a {
    move |error| match error {
        ResponseReadError::Status { status, body } => {
            request_status_error(method, path, status, &body)
        }
        other => anyhow::Error::from(other),
    }
}

fn urlencoding_path(s: &str) -> String {
    urlencoding::encode(s).into_owned()
}
