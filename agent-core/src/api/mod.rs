//! Hub API client.
//!
//! One client fronts both transports: a remote HTTP(S) hub and the embedded
//! [`LocalHub`]. Constructors, TLS pinning, and retry classification live in
//! `client`, endpoint methods and bounded response reads in `transport`, and
//! this module owns the public types, constants, and error taxonomy shared by
//! both.

mod client;
mod transport;

#[cfg(test)]
mod tests;

pub use client::is_retryable_transport_error;
#[cfg(test)]
pub(crate) use client::{busy_retry_delay, check_server_version, connection_dropped};
pub use transport::{api_failure_kind, hash_mismatch_error};
pub(crate) use transport::{ensure_authorized, request_error_status, request_status_error};

use reqwest::Client;
use serde::{Deserialize, Serialize};
use std::sync::Arc;
use std::time::Duration;

use crate::hub::LocalHub;

enum Backend {
    Http {
        client: Client,
        server_url: String,
        _tunnel: Option<crate::tunnel::ClientTunnel>,
    },
    Local(Arc<LocalHub>),
}

pub struct ApiClient {
    backend: Backend,
    server_password: Option<String>,
    migration_token: Option<String>,
    /// Shared across every nested file/chunk upload path for this endpoint.
    /// The hub admits four upload bodies; waiting here prevents locally
    /// generated concurrency from being misclassified as a remote outage.
    upload_requests: Arc<tokio::sync::Semaphore>,
    /// Workspaces this client already confirmed as format v3, so the format
    /// endpoint is not posted on every sync pass.
    confirmed_format_v3: Arc<std::sync::Mutex<std::collections::HashSet<String>>>,
}

#[derive(Deserialize, Serialize, Debug)]
struct WorkspaceFormatResponse {
    format_version: u32,
}

#[derive(Deserialize)]
struct VersionResponse {
    version: String,
}

/// Oldest hub version whose advertised protocol this client accepts.
pub const MIN_SUPPORTED_SERVER_VERSION: &str = "0.7.0";

const MAX_VERSION_RESPONSE_BYTES: usize = 1024;
const MAX_API_RESPONSE_BYTES: usize = 100 * 1024 * 1024;
const MAX_API_ERROR_BYTES: usize = 64 * 1024;
const VERSION_PROBE_TIMEOUT: Duration = Duration::from_secs(8);

/// Upper bound for establishing one hub connection (DNS + TCP + TLS).
/// An unreachable or silently dropped hub must fail a sync instead of
/// blocking on the OS connect timeout.
const HTTP_CONNECT_TIMEOUT: Duration = Duration::from_secs(15);

/// Idle bound for reading one hub response. The timer resets on every byte
/// the hub sends, so slow-but-live transfers are never aborted; a peer that
/// stops answering (blackholed network, paused hub process) fails within the
/// bound instead of wedging sync, the watcher, and CLI commands forever.
const HTTP_READ_TIMEOUT: Duration = Duration::from_secs(60);
const MAX_IN_FLIGHT_UPLOAD_REQUESTS: usize = 4;

/// The hub answers 503 before reading a body when its upload or manifest slots
/// are taken, which is normal while several agents publish at once; a client
/// still sending the body can see that as a dropped connection instead. Object
/// and manifest uploads are idempotent, so they wait and retry: ten delays
/// doubling from 50 ms to 2 s, at most 11.15 s in total, before the failure
/// surfaces. Legacy file and tombstone uploads overwrite a row and never retry
/// here.
const BUSY_RETRIES: u32 = 10;
const BUSY_RETRY_BASE: Duration = Duration::from_millis(if cfg!(test) { 1 } else { 50 });
const BUSY_RETRY_CAP_FACTOR: u32 = 40;

#[derive(Debug)]
struct RequestStatusError {
    method: &'static str,
    path: String,
    status: http::StatusCode,
    body: String,
}

impl std::fmt::Display for RequestStatusError {
    fn fmt(&self, formatter: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        write!(
            formatter,
            "{} {} failed with status {}: {}",
            self.method, self.path, self.status, self.body
        )
    }
}

impl std::error::Error for RequestStatusError {}

/// Endpoint-aware classification of one failed API response.
///
/// Bounded by construction: it carries only the request endpoint and status,
/// never the response body, so server text cannot leak into control flow or
/// spoof a classification.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum ApiFailureKind {
    /// The reachability-manifest endpoint (`POST /api/manifest`) rejected the
    /// manifest with 412 because a referenced blob is missing (fresh/restored
    /// hub data or a GC race). Recovery re-uploads all objects.
    ManifestReferencesMissingBlob,
    /// Any other failed API response with a typed status error.
    Other,
}

/// Expected-status policy for one bounded response read. The policy is the
/// single place that decides which byte limit applies (the exact success
/// limit or the error-body bound) and whether a non-success status is a
/// typed [`ResponseReadError::Status`] instead of a returned value.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum ExpectedStatus {
    /// Accept any status; the caller inspects the returned status itself.
    Any,
    /// Reject non-success statuses with a typed [`ResponseReadError::Status`].
    Success,
}

/// Typed failure of one bounded hub response read.
///
/// Every variant carries only bounded data (a limit, a status, a bounded
/// error body, or a fixed-size hash), so server-controlled text cannot drive
/// unbounded allocation or control flow. Callers convert these into their
/// existing error chains; the variants exist so response-reading failure
/// modes are inspectable instead of being inferred from rendered text.
#[derive(Debug)]
pub enum ResponseReadError {
    /// The response body exceeded the exact byte limit.
    OverLimit { limit: usize },
    /// The response stalled or failed to complete within the transport
    /// bounds (HTTP read/connect timeout, or a truncated body).
    Timeout { source: reqwest::Error },
    /// A transport-level failure while reading the response body (for
    /// example a truncated connection). Carries the original error so
    /// retryability classification keeps working.
    Transport { source: reqwest::Error },
    /// The in-process hub failed to read its (already materialized) response
    /// body, for example when it exceeds the byte limit.
    LocalBody { message: String },
    /// A non-success status was rejected by the expected-status policy.
    Status {
        status: http::StatusCode,
        body: Vec<u8>,
    },
    /// A JSON response did not decode into the expected type.
    Decode { path: String, message: String },
    /// A downloaded blob failed its ciphertext hash verification.
    HashMismatch { expected: String },
}

impl std::fmt::Display for ResponseReadError {
    fn fmt(&self, formatter: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        match self {
            ResponseReadError::OverLimit { limit } => {
                write!(formatter, "HTTP response exceeds {limit} byte limit")
            }
            ResponseReadError::Timeout { source } => {
                write!(
                    formatter,
                    "timed out or stalled while reading hub response: {source}"
                )
            }
            ResponseReadError::Transport { source } => {
                write!(formatter, "read HTTP response body: {source}")
            }
            ResponseReadError::LocalBody { message } => {
                write!(formatter, "read bounded response body: {message}")
            }
            ResponseReadError::Status { status, .. } => {
                write!(formatter, "HTTP response has unexpected status {status}")
            }
            ResponseReadError::Decode { path, message } => {
                write!(formatter, "Failed to parse {path} response: {message}")
            }
            ResponseReadError::HashMismatch { expected } => {
                write!(formatter, "downloaded object hash mismatch for {expected}")
            }
        }
    }
}

impl std::error::Error for ResponseReadError {
    fn source(&self) -> Option<&(dyn std::error::Error + 'static)> {
        match self {
            ResponseReadError::Timeout { source } | ResponseReadError::Transport { source } => {
                Some(source)
            }
            _ => None,
        }
    }
}
