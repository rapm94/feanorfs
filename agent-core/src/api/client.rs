use anyhow::{bail, Context, Result};
use axum::body::Bytes;
use feanorfs_common::RelayConfig;
use reqwest::{Certificate, Client};
use std::net::SocketAddr;
use std::path::Path;
use std::sync::Arc;
use std::time::Duration;

use crate::hub::LocalHub;
use crate::local::{load_config, Config};

use super::transport::{request_error_status, request_status_error};
use super::{
    ApiClient, Backend, ExpectedStatus, ResponseReadError, BUSY_RETRY_BASE, BUSY_RETRY_CAP_FACTOR,
    HTTP_CONNECT_TIMEOUT, HTTP_READ_TIMEOUT, MAX_API_RESPONSE_BYTES, MAX_IN_FLIGHT_UPLOAD_REQUESTS,
    MIN_SUPPORTED_SERVER_VERSION,
};

impl ApiClient {
    pub fn new(server_url: &str, server_password: Option<&str>) -> Self {
        let client = Self::build_http_client(None, None)
            .expect("build FeanorFS HTTP client with default transport timeouts");
        Self {
            backend: Backend::Http {
                client,
                server_url: server_url.trim_end_matches('/').to_string(),
                _tunnel: None,
            },
            server_password: server_password.map(str::to_string),
            migration_token: None,
            upload_requests: Arc::new(tokio::sync::Semaphore::new(MAX_IN_FLIGHT_UPLOAD_REQUESTS)),
            confirmed_format_v3: Arc::new(std::sync::Mutex::new(std::collections::HashSet::new())),
        }
    }

    pub fn new_with_tls(
        server_url: &str,
        server_password: Option<&str>,
        tls_ca_pem: Option<&str>,
    ) -> Result<Self> {
        Self::new_with_tls_resolution(server_url, server_password, tls_ca_pem, None)
    }

    /// Builds a normally verified TLS client while overriding address lookup
    /// for the URL hostname. The URL hostname remains the TLS SNI/name check;
    /// this is safe for mDNS-discovered addresses only when the CA is pinned.
    pub fn new_with_tls_resolved(
        server_url: &str,
        server_password: Option<&str>,
        tls_ca_pem: Option<&str>,
        hostname: &str,
        addresses: &[SocketAddr],
    ) -> Result<Self> {
        Self::new_with_tls_resolution(
            server_url,
            server_password,
            tls_ca_pem,
            Some((hostname, addresses)),
        )
    }

    fn new_with_tls_resolution(
        server_url: &str,
        server_password: Option<&str>,
        tls_ca_pem: Option<&str>,
        resolution: Option<(&str, &[SocketAddr])>,
    ) -> Result<Self> {
        let client = Self::build_http_client(tls_ca_pem, resolution)
            .context("build FeanorFS HTTP client")?;
        Ok(Self {
            backend: Backend::Http {
                client,
                server_url: server_url.trim_end_matches('/').to_string(),
                _tunnel: None,
            },
            server_password: server_password.map(str::to_string),
            migration_token: None,
            upload_requests: Arc::new(tokio::sync::Semaphore::new(MAX_IN_FLIGHT_UPLOAD_REQUESTS)),
            confirmed_format_v3: Arc::new(std::sync::Mutex::new(std::collections::HashSet::new())),
        })
    }

    /// Builds the shared hub HTTP client with bounded connect/read timeouts
    /// so a silent or unreachable hub fails requests instead of hanging every
    /// sync, watcher, and CLI command indefinitely.
    fn build_http_client(
        tls_ca_pem: Option<&str>,
        resolution: Option<(&str, &[SocketAddr])>,
    ) -> Result<Client> {
        let mut builder = Client::builder();
        builder = builder
            .connect_timeout(HTTP_CONNECT_TIMEOUT)
            .read_timeout(HTTP_READ_TIMEOUT);
        if let Some(pem) = tls_ca_pem {
            let certificate = Certificate::from_pem(pem.as_bytes())
                .context("parse FeanorFS hub CA certificate")?;
            // A pinned hub CA replaces, never extends, the system roots.
            builder = builder.tls_certs_only([certificate]);
        }
        if let Some((hostname, addresses)) = resolution {
            builder = builder.resolve_to_addrs(hostname, addresses);
        }
        builder.build().context("build FeanorFS HTTP client")
    }

    /// Test-only constructor with explicit transport timeouts.
    #[cfg(test)]
    pub(crate) fn new_with_timeouts(
        server_url: &str,
        server_password: Option<&str>,
        connect_timeout: Duration,
        read_timeout: Duration,
    ) -> Result<Self> {
        let mut builder = Client::builder();
        builder = builder
            .connect_timeout(connect_timeout)
            .read_timeout(read_timeout);
        let client = builder.build().context("build test FeanorFS HTTP client")?;
        Ok(Self {
            backend: Backend::Http {
                client,
                server_url: server_url.trim_end_matches('/').to_string(),
                _tunnel: None,
            },
            server_password: server_password.map(str::to_string),
            migration_token: None,
            upload_requests: Arc::new(tokio::sync::Semaphore::new(MAX_IN_FLIGHT_UPLOAD_REQUESTS)),
            confirmed_format_v3: Arc::new(std::sync::Mutex::new(std::collections::HashSet::new())),
        })
    }

    pub fn local(hub: Arc<LocalHub>, server_password: Option<String>) -> Self {
        Self {
            backend: Backend::Local(hub),
            server_password,
            migration_token: None,
            upload_requests: Arc::new(tokio::sync::Semaphore::new(MAX_IN_FLIGHT_UPLOAD_REQUESTS)),
            confirmed_format_v3: Arc::new(std::sync::Mutex::new(std::collections::HashSet::new())),
        }
    }

    pub async fn open_for_workspace(workspace: &Path) -> Result<Self> {
        let config = load_config(workspace)?;
        Self::from_config(workspace, &config).await
    }

    pub async fn from_config(workspace: &Path, config: &Config) -> Result<Self> {
        if config.is_local_hub() {
            let hub_dir = config.hub_data_dir(workspace)?;
            let hub = LocalHub::open(hub_dir, config.server_password.clone()).await?;
            Ok(Self::local(hub, config.server_password.clone()))
        } else if let Some(relay) = config
            .relay
            .as_ref()
            .filter(|_| !url_is_loopback(&config.server_url))
        {
            Self::new_with_relay(
                &config.server_url,
                config.server_password.as_deref(),
                config.tls_ca_pem.as_deref(),
                relay,
            )
            .await
        } else {
            Self::from_config_direct(workspace, config).await
        }
    }

    pub async fn from_config_direct(workspace: &Path, config: &Config) -> Result<Self> {
        if config.is_local_hub() {
            let hub_dir = config.hub_data_dir(workspace)?;
            let hub = LocalHub::open(hub_dir, config.server_password.clone()).await?;
            Ok(Self::local(hub, config.server_password.clone()))
        } else {
            Self::new_with_tls(
                &config.server_url,
                config.server_password.as_deref(),
                config.tls_ca_pem.as_deref(),
            )
        }
    }

    async fn new_with_relay(
        server_url: &str,
        server_password: Option<&str>,
        tls_ca_pem: Option<&str>,
        relay: &RelayConfig,
    ) -> Result<Self> {
        let tunnel = crate::tunnel::ClientTunnel::start(relay, server_url).await?;
        let address = tunnel.address();
        let mut api = Self::new_with_tls_resolved(
            tunnel.server_url(),
            server_password,
            tls_ca_pem,
            tunnel.hostname(),
            &[address],
        )?;
        if let Backend::Http { _tunnel, .. } = &mut api.backend {
            *_tunnel = Some(tunnel);
        }
        Ok(api)
    }

    pub fn is_local(&self) -> bool {
        matches!(self.backend, Backend::Local(_))
    }

    #[must_use]
    pub fn with_migration_token(mut self, token: String) -> Self {
        self.migration_token = Some(token);
        self
    }

    pub(crate) async fn get_json<T: serde::de::DeserializeOwned>(
        &self,
        path: &str,
        query: &str,
    ) -> Result<T> {
        self.get_json_bounded(path, query, MAX_API_RESPONSE_BYTES)
            .await
    }

    /// JSON response read through the shared bounded reader with an exact
    /// byte limit. `get_json` uses the default API bound; tests use smaller
    /// limits to exercise the reader's boundary behavior.
    pub(crate) async fn get_json_bounded<T: serde::de::DeserializeOwned>(
        &self,
        path: &str,
        query: &str,
        limit: usize,
    ) -> Result<T> {
        let (status, body) = self
            .raw_request(http::Method::GET, path, query, Bytes::new(), None)
            .await?;
        if status == http::StatusCode::UNAUTHORIZED {
            bail!(
                "Server requires a valid access token. Paste its fnh1/fnr1 invite into `feanorfs start`, or set one with `feanorfs connect <URL> --token <TOKEN>`"
            );
        }
        if !status.is_success() {
            return Err(request_status_error("GET", path, status, &body));
        }
        if body.len() > limit {
            return Err(ResponseReadError::OverLimit { limit }.into());
        }
        match serde_json::from_slice(&body) {
            Ok(value) => Ok(value),
            Err(error) => Err(anyhow::Error::from(ResponseReadError::Decode {
                path: path.to_string(),
                message: error.to_string(),
            }))
            .with_context(|| format!("Failed to parse GET {path} response")),
        }
    }

    pub(crate) async fn post_json<T: serde::de::DeserializeOwned>(
        &self,
        path: &str,
        body: &impl serde::Serialize,
    ) -> Result<T> {
        let payload = serde_json::to_vec(body).context("serialize request body")?;
        let (status, bytes) = self
            .raw_request(
                http::Method::POST,
                path,
                "",
                payload.into(),
                Some("application/json"),
            )
            .await?;
        if status == http::StatusCode::UNAUTHORIZED {
            bail!(
                "Server requires a valid access token. Paste its fnh1/fnr1 invite into `feanorfs start`, or set one with `feanorfs connect <URL> --token <TOKEN>`"
            );
        }
        if !status.is_success() {
            return Err(request_status_error("POST", path, status, &bytes));
        }
        serde_json::from_slice(&bytes)
            .with_context(|| format!("Failed to parse POST {path} response"))
    }

    pub(crate) async fn post_bytes(&self, path: &str, query: &str, body: Vec<u8>) -> Result<()> {
        self.post_bytes_retrying(path, query, body, 0).await
    }

    pub(crate) async fn post_bytes_retrying(
        &self,
        path: &str,
        query: &str,
        body: Vec<u8>,
        retries: u32,
    ) -> Result<()> {
        let _upload_permit = if path == "/api/upload" {
            Some(
                Arc::clone(&self.upload_requests)
                    .acquire_owned()
                    .await
                    .context("wait for bounded upload capacity")?,
            )
        } else {
            None
        };
        // The embedded hub has no admission limits to wait out.
        let retries = if self.is_local() { 0 } else { retries };
        let mut body = Bytes::from(body);
        let mut attempt = 0;
        let (status, bytes) = loop {
            let payload = if attempt < retries {
                body.clone()
            } else {
                std::mem::take(&mut body)
            };
            let response = self
                .raw_request(http::Method::POST, path, query, payload, None)
                .await;
            let busy = match &response {
                Ok((status, _)) => *status == http::StatusCode::SERVICE_UNAVAILABLE,
                Err(error) => connection_dropped(error),
            };
            if !busy || attempt >= retries {
                break response?;
            }
            let delay = busy_retry_delay(attempt);
            attempt += 1;
            tracing::debug!(path, attempt, ?delay, "hub is busy; retrying");
            tokio::time::sleep(delay).await;
        };
        if status == http::StatusCode::UNAUTHORIZED {
            bail!(
                "Server requires a valid access token. Paste its fnh1/fnr1 invite into `feanorfs start`, or set one with `feanorfs connect <URL> --token <TOKEN>`"
            );
        }
        if !status.is_success() {
            return Err(request_status_error("POST", path, status, &bytes));
        }
        Ok(())
    }

    pub(crate) async fn raw_request(
        &self,
        method: http::Method,
        path: &str,
        query: &str,
        body: Bytes,
        content_type: Option<&str>,
    ) -> Result<(http::StatusCode, Vec<u8>)> {
        match &self.backend {
            Backend::Http {
                client, server_url, ..
            } => {
                let url = if query.is_empty() {
                    format!("{server_url}{path}")
                } else {
                    format!("{server_url}{path}?{query}")
                };
                let mut req = client.request(method, &url);
                req = req.header("X-FeanorFS-Format", "3");
                if let Some(pass) = &self.server_password {
                    req = req.bearer_auth(pass);
                }
                if let Some(token) = &self.migration_token {
                    req = req.header("X-FeanorFS-Migration", token);
                }
                if let Some(ct) = content_type {
                    req = req.header("Content-Type", ct);
                }
                if !body.is_empty() {
                    req = req.body(body);
                }
                let resp = req
                    .send()
                    .await
                    .with_context(|| format!("Failed to send request to {url}"))?;
                self.read_response_http(resp, ExpectedStatus::Any, MAX_API_RESPONSE_BYTES)
                    .await
                    .map_err(Into::into)
            }
            Backend::Local(hub) => {
                let resp = hub
                    .request(
                        method,
                        path,
                        query,
                        body.into(),
                        (
                            self.server_password.as_deref(),
                            self.migration_token.as_deref(),
                        ),
                        content_type,
                    )
                    .await?;
                self.read_response_local(resp, ExpectedStatus::Any, MAX_API_RESPONSE_BYTES)
                    .await
                    .map_err(Into::into)
            }
        }
    }
}

/// Returns whether a failed HTTP operation may be retried as unavailable
/// transport. Authentication, malformed responses, local I/O, and ordinary
/// client errors remain fail-closed.
pub fn is_retryable_transport_error(error: &anyhow::Error) -> bool {
    request_error_status(error).is_some_and(retryable_server_status)
        || error.chain().any(|cause| {
            cause.downcast_ref::<reqwest::Error>().is_some_and(|error| {
                error.is_request() || error.is_connect() || error.is_timeout() || error.is_body()
            })
        })
}

const fn retryable_server_status(status: http::StatusCode) -> bool {
    matches!(
        status,
        http::StatusCode::INTERNAL_SERVER_ERROR
            | http::StatusCode::BAD_GATEWAY
            | http::StatusCode::SERVICE_UNAVAILABLE
            | http::StatusCode::GATEWAY_TIMEOUT
    )
}

/// An established connection broke while the request was in flight. An
/// unreachable, refused, or silent hub is not included: those fail without
/// retrying, even when a reset or timeout appears elsewhere in the chain.
pub(crate) fn connection_dropped(error: &anyhow::Error) -> bool {
    let mut dropped = false;
    for cause in error.chain() {
        if let Some(reqwest) = cause.downcast_ref::<reqwest::Error>() {
            if reqwest.is_connect() || reqwest.is_timeout() {
                return false;
            }
            if reqwest.is_request() || reqwest.is_body() {
                dropped = true;
            }
        }
        if let Some(io) = cause.downcast_ref::<std::io::Error>() {
            match io.kind() {
                std::io::ErrorKind::TimedOut | std::io::ErrorKind::ConnectionRefused => {
                    return false;
                }
                std::io::ErrorKind::ConnectionReset
                | std::io::ErrorKind::ConnectionAborted
                | std::io::ErrorKind::BrokenPipe
                | std::io::ErrorKind::UnexpectedEof => dropped = true,
                _ => {}
            }
        }
    }
    dropped
}

/// Delay before busy retry `attempt` (from 0): a random point in the upper half
/// of the doubled, capped step, so competing clients spread out.
pub(crate) fn busy_retry_delay(attempt: u32) -> Duration {
    let factor = 1_u32
        .checked_shl(attempt)
        .unwrap_or(u32::MAX)
        .min(BUSY_RETRY_CAP_FACTOR);
    let half = BUSY_RETRY_BASE.saturating_mul(factor) / 2;
    let mut random = [0_u8; 2];
    // Without randomness the delay is merely unjittered.
    let _ = getrandom::fill(&mut random);
    half + half.mul_f64(f64::from(u16::from_le_bytes(random)) / f64::from(u16::MAX))
}

fn url_is_loopback(value: &str) -> bool {
    reqwest::Url::parse(value)
        .ok()
        .and_then(|url| url.host_str().map(str::to_owned))
        .is_some_and(|host| {
            host.eq_ignore_ascii_case("localhost")
                || host
                    .parse::<std::net::IpAddr>()
                    .is_ok_and(|address| address.is_loopback())
        })
}

pub(crate) fn check_server_version(advertised: &str) -> Result<()> {
    let server = semver::Version::parse(advertised)
        .map_err(|_| anyhow::anyhow!("hub advertised an unparsable version"))?;
    let floor = semver::Version::parse(MIN_SUPPORTED_SERVER_VERSION)?;
    if server < floor {
        bail!(
            "hub version {advertised} is below the minimum supported protocol \
             version {MIN_SUPPORTED_SERVER_VERSION}. Upgrade the hub to the current release \
             (run `feanorfs serve` or `feanorfs start --host` with the new binary) before syncing."
        );
    }
    Ok(())
}
