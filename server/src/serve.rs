use anyhow::{Context as _, Result};
use std::fs;
use std::net::{IpAddr, Ipv4Addr, SocketAddr};
use std::path::{Path, PathBuf};
use std::time::Duration;

const HEADER_READ_TIMEOUT: Duration = if cfg!(test) {
    Duration::from_secs(1)
} else {
    Duration::from_secs(10)
};
const H2_KEEPALIVE_INTERVAL: Duration = Duration::from_secs(30);
const H2_KEEPALIVE_TIMEOUT: Duration = Duration::from_secs(10);

#[derive(Clone)]
pub struct ServeOptions {
    pub data_dir: PathBuf,
    pub bind_ip: IpAddr,
    pub port: u16,
    pub token: Option<String>,
    pub allow_open: bool,
    pub allow_http: bool,
    pub tls_cert: Option<PathBuf>,
    pub tls_key: Option<PathBuf>,
    pub tls_ca: Option<PathBuf>,
    pub mdns: bool,
    pub relay: bool,
    pub gc_interval_secs: u64,
    pub gc_grace_minutes: u64,
    pub tombstone_retention_days: u64,
    pub snapshot_retention_days: u64,
    pub snapshot_keep_last: usize,
}

impl std::fmt::Debug for ServeOptions {
    fn fmt(&self, formatter: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        formatter
            .debug_struct("ServeOptions")
            .field("data_dir", &self.data_dir)
            .field("bind_ip", &self.bind_ip)
            .field("port", &self.port)
            .field("token", &self.token.as_ref().map(|_| "<redacted>"))
            .field("allow_open", &self.allow_open)
            .field("allow_http", &self.allow_http)
            .field("tls_cert", &self.tls_cert)
            .field("tls_key", &self.tls_key)
            .field("tls_ca", &self.tls_ca)
            .field("mdns", &self.mdns)
            .field("relay", &self.relay)
            .field("gc_interval_secs", &self.gc_interval_secs)
            .field("gc_grace_minutes", &self.gc_grace_minutes)
            .field("tombstone_retention_days", &self.tombstone_retention_days)
            .field("snapshot_retention_days", &self.snapshot_retention_days)
            .field("snapshot_keep_last", &self.snapshot_keep_last)
            .finish()
    }
}

impl Default for ServeOptions {
    fn default() -> Self {
        Self {
            data_dir: PathBuf::from("server-data"),
            bind_ip: IpAddr::V4(Ipv4Addr::UNSPECIFIED),
            port: 3030,
            token: None,
            allow_open: false,
            allow_http: false,
            tls_cert: None,
            tls_key: None,
            tls_ca: None,
            mdns: false,
            relay: false,
            gc_interval_secs: 0,
            gc_grace_minutes: 10,
            tombstone_retention_days: 30,
            snapshot_retention_days: 30,
            snapshot_keep_last: 50,
        }
    }
}

#[derive(Debug)]
struct GcDurationOverflow {
    option: &'static str,
}

impl std::fmt::Display for GcDurationOverflow {
    fn fmt(&self, formatter: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        write!(formatter, "{} exceeds the supported duration", self.option)
    }
}

impl std::error::Error for GcDurationOverflow {}

fn gc_duration(count: u64, seconds_per_unit: u64, option: &'static str) -> Result<Duration> {
    count
        .checked_mul(seconds_per_unit)
        .map(Duration::from_secs)
        .ok_or_else(|| GcDurationOverflow { option }.into())
}

const MIN_GC_GRACE_MINUTES: u64 = 1;

struct GcDurations {
    grace: Duration,
    tombstone_retention: Duration,
    snapshot_retention: Duration,
}

impl GcDurations {
    fn from_options(opts: &ServeOptions) -> Result<Self> {
        anyhow::ensure!(
            opts.gc_grace_minutes >= MIN_GC_GRACE_MINUTES,
            "--gc-grace-minutes must be at least {MIN_GC_GRACE_MINUTES}; unpublished uploads need a grace window"
        );
        Ok(Self {
            grace: gc_duration(opts.gc_grace_minutes, 60, "gc_grace_minutes")?,
            tombstone_retention: gc_duration(
                opts.tombstone_retention_days,
                86400,
                "tombstone_retention_days",
            )?,
            snapshot_retention: gc_duration(
                opts.snapshot_retention_days,
                86400,
                "snapshot_retention_days",
            )?,
        })
    }
}

// Also abort on cancellation of the enclosing server future. Normal returns
// send a cooperative shutdown and await termination before releasing the hub
// runtime guard, so no batch is abandoned mid-sweep.
struct GcTask {
    shutdown: tokio::sync::watch::Sender<bool>,
    handle: tokio::task::JoinHandle<()>,
}

impl GcTask {
    async fn shutdown(mut self) {
        let _ = self.shutdown.send(true);
        // Aborting a task is a request, not proof that it has stopped.
        // Retain runtime ownership inside the worker until it really exits.
        let _ = (&mut self.handle).await;
    }
}

impl Drop for GcTask {
    fn drop(&mut self) {
        self.handle.abort();
    }
}

pub fn resolve_or_create_auth_token(
    data_dir: &Path,
    token: Option<String>,
    allow_open: bool,
) -> Result<Option<String>> {
    crate::ensure_recovery_complete(data_dir)?;
    if allow_open {
        if token.is_some() {
            anyhow::bail!("--allow-open conflicts with --token");
        }
        tracing::warn!("--allow-open: server accepts unauthenticated requests (development only)");
        return Ok(None);
    }

    crate::private_file::create_private_dir(data_dir)?;
    let lock = crate::private_file::open_private_lock(&data_dir.join("auth-token.lock"))?;
    fs2::FileExt::lock_exclusive(&lock).context("lock hub authentication token")?;
    let path = data_dir.join("auth-token");
    let resolved = match token {
        Some(token) => {
            validate_auth_token(&token)?;
            crate::private_file::atomic_private_write(&path, token.as_bytes())?;
            token
        }
        None if path.exists() => {
            let token = fs::read_to_string(&path)
                .with_context(|| format!("read hub authentication token {}", path.display()))?;
            validate_auth_token(&token)?;
            token
        }
        None => {
            let token = feanorfs_common::generate_password()?;
            crate::private_file::atomic_private_write(&path, token.as_bytes())?;
            token
        }
    };
    Ok(Some(resolved))
}

pub(crate) fn validate_auth_token(token: &str) -> Result<()> {
    if token.is_empty() || token.chars().any(char::is_whitespace) {
        anyhow::bail!("hub authentication token must be non-empty and contain no whitespace");
    }
    Ok(())
}

#[cfg(not(target_os = "macos"))]
fn mdns_service_info(port: u16, tls: Option<&crate::TlsIdentity>) -> Result<mdns_sd::ServiceInfo> {
    let mut addresses: Vec<Ipv4Addr> = if_addrs::get_if_addrs()
        .unwrap_or_default()
        .into_iter()
        .filter_map(|interface| match interface.ip() {
            IpAddr::V4(address) if !address.is_loopback() => Some(address),
            _ => None,
        })
        .collect();
    addresses.sort_unstable();
    addresses.dedup();
    let addresses = addresses
        .iter()
        .map(ToString::to_string)
        .collect::<Vec<_>>()
        .join(",");
    mdns_service_info_with_addresses(port, tls, &addresses)
}

#[cfg(any(not(target_os = "macos"), test))]
fn mdns_service_info_with_addresses(
    port: u16,
    tls: Option<&crate::TlsIdentity>,
    addresses: &str,
) -> Result<mdns_sd::ServiceInfo> {
    use mdns_sd::ServiceInfo;

    let scheme = if tls.is_some() { "https" } else { "http" };
    let mut props = vec![("v", "1"), ("scheme", scheme)];
    if let Some(fingerprint) = tls.and_then(|identity| identity.fingerprint.as_deref()) {
        props.push(("ca", fingerprint));
    }
    let hostname = tls
        .and_then(|identity| identity.mdns_hostname.as_deref())
        .unwrap_or("feanorfs-server.local");
    let instance = hostname.strip_suffix(".local").unwrap_or(hostname);
    ServiceInfo::new(
        feanorfs_common::HUB_MDNS_SERVICE,
        instance,
        &format!("{hostname}."),
        addresses,
        port,
        &props[..],
    )
    .map_err(Into::into)
}

enum MdnsRegistration {
    #[cfg(target_os = "macos")]
    Native {
        _registration: dns_sd_native::ServiceRegistration,
    },
    #[cfg(not(target_os = "macos"))]
    Rust {
        daemon: mdns_sd::ServiceDaemon,
        refresh_task: tokio::task::JoinHandle<()>,
    },
}

#[cfg(not(target_os = "macos"))]
impl Drop for MdnsRegistration {
    fn drop(&mut self) {
        match self {
            Self::Rust {
                daemon,
                refresh_task,
            } => {
                refresh_task.abort();
                let _ = daemon.shutdown();
            }
        }
    }
}

#[cfg(target_os = "macos")]
async fn register_mdns(port: u16, tls: Option<&crate::TlsIdentity>) -> Result<MdnsRegistration> {
    use dns_sd_native::ServiceRegistrationBuilder;

    let scheme = if tls.is_some() { "https" } else { "http" };
    let hostname = tls
        .and_then(|identity| identity.mdns_hostname.as_deref())
        .unwrap_or("feanorfs-server.local");
    let instance = hostname.strip_suffix(".local").unwrap_or(hostname);
    let service_type = feanorfs_common::HUB_MDNS_SERVICE
        .strip_suffix(".local.")
        .unwrap_or(feanorfs_common::HUB_MDNS_SERVICE);
    let mut builder = ServiceRegistrationBuilder::new(service_type, port);
    builder
        .name(instance)
        .domain("local.")
        .add_txt_record_key_string("v", "1")
        .add_txt_record_key_string("scheme", scheme);
    if let Some(fingerprint) = tls.and_then(|identity| identity.fingerprint.as_deref()) {
        builder.add_txt_record_key_string("ca", fingerprint);
    }
    let registration = builder.register().await?;
    Ok(MdnsRegistration::Native {
        _registration: registration,
    })
}

#[cfg(not(target_os = "macos"))]
async fn register_mdns(port: u16, tls: Option<&crate::TlsIdentity>) -> Result<MdnsRegistration> {
    use mdns_sd::{DaemonEvent, ServiceDaemon};
    use tokio::time::MissedTickBehavior;

    let daemon = ServiceDaemon::new()?;
    let monitor = daemon.monitor()?;
    daemon.register(mdns_service_info(port, tls)?)?;
    let update_daemon = daemon.clone();
    let update_tls = tls.cloned();
    let refresh_task = tokio::spawn(async move {
        let mut periodic = tokio::time::interval(Duration::from_secs(30));
        periodic.set_missed_tick_behavior(MissedTickBehavior::Delay);
        periodic.tick().await;
        loop {
            tokio::select! {
                event = monitor.recv_async() => match event {
                    Ok(DaemonEvent::IpAdd(IpAddr::V4(_)) | DaemonEvent::IpDel(IpAddr::V4(_))) => {
                        match mdns_service_info(port, update_tls.as_ref())
                            .and_then(|info| update_daemon.register(info).map_err(Into::into))
                        {
                            Ok(()) => tracing::info!(
                                "mDNS service refreshed after a network address change"
                            ),
                            Err(error) => tracing::warn!(
                                "Failed to refresh mDNS service after a network address change: {error}"
                            ),
                        }
                    }
                    Ok(DaemonEvent::Error(error)) => {
                        tracing::warn!("mDNS service error: {error}");
                    }
                    Ok(_) => {}
                    Err(_) => break,
                },
                _ = periodic.tick() => {
                    match mdns_service_info(port, update_tls.as_ref())
                        .and_then(|info| update_daemon.register(info).map_err(Into::into))
                    {
                        Ok(()) => tracing::debug!("mDNS service periodically refreshed"),
                        Err(error) => tracing::warn!(
                            "Failed to periodically refresh mDNS service: {error}"
                        ),
                    }
                }
            }
        }
    });
    Ok(MdnsRegistration::Rust {
        daemon,
        refresh_task,
    })
}

pub async fn run_http_server(opts: ServeOptions) -> Result<()> {
    GcDurations::from_options(&opts)?;
    let guard = crate::acquire_hub_runtime(&opts.data_dir)?;
    run_http_server_guarded(opts, guard).await
}

pub async fn run_http_server_guarded(
    mut opts: ServeOptions,
    guard: crate::HubRuntimeGuard,
) -> Result<()> {
    let runtime = std::sync::Arc::new(guard);
    let durations = GcDurations::from_options(&opts)?;
    crate::ensure_recovery_complete(&opts.data_dir)?;
    let tls = crate::prepare_tls(&mut opts)?;
    let token = resolve_or_create_auth_token(&opts.data_dir, opts.token.take(), opts.allow_open)?;
    let state = crate::init_app_state(opts.data_dir.clone(), token.clone()).await?;
    let gc_db = state.db.clone();
    let publication_lock = state.publication_lock.clone();
    let app = if opts.relay {
        crate::app::build_router_with_relay(state)
    } else {
        crate::build_router(state)
    };

    let addr = SocketAddr::new(opts.bind_ip, opts.port);
    let scheme = if tls.is_some() { "https" } else { "http" };
    tracing::info!(
        "FeanorFS Sync Server starting on {}://{} (data: {})",
        scheme,
        addr,
        opts.data_dir.display()
    );

    let _mdns_daemon = if opts.mdns {
        match register_mdns(addr.port(), tls.as_ref()).await {
            Ok(d) => {
                tracing::info!("mDNS service registered (discoverable on local network)");
                Some(d)
            }
            Err(e) => {
                tracing::warn!("Failed to register mDNS service: {}", e);
                None
            }
        }
    } else {
        tracing::info!("mDNS disabled (default). Use --mdns to enable LAN discovery.");
        None
    };

    if token.is_some() {
        tracing::info!("Authentication enabled (token required)");
    }
    if opts.relay {
        tracing::info!("Opaque pairing and inner-TLS tunnel relay enabled");
    }

    let listener = tokio::net::TcpListener::bind(addr).await?;
    let mut server = axum_server::from_tcp(listener.into_std()?)?;
    server
        .http_builder()
        .http1()
        .timer(hyper_util::rt::TokioTimer::new())
        .header_read_timeout(HEADER_READ_TIMEOUT);
    server
        .http_builder()
        .http2()
        .timer(hyper_util::rt::TokioTimer::new())
        .keep_alive_interval(H2_KEEPALIVE_INTERVAL)
        .keep_alive_timeout(H2_KEEPALIVE_TIMEOUT);
    let make = app.into_make_service_with_connect_info::<std::net::SocketAddr>();

    let server: std::pin::Pin<Box<dyn std::future::Future<Output = std::io::Result<()>> + Send>> =
        if let Some(identity) = tls {
            let config = axum_server::tls_rustls::RustlsConfig::from_pem_file(
                identity.cert_path,
                identity.key_path,
            )
            .await
            .context("load TLS server identity")?;
            let acceptor = axum_server::tls_rustls::RustlsAcceptor::new(config);
            Box::pin(server.acceptor(acceptor).serve(make))
        } else {
            Box::pin(server.serve(make))
        };

    let gc_task = if opts.gc_interval_secs > 0 {
        let data_dir = opts.data_dir.clone();
        let db = gc_db.clone();
        let publication_lock = publication_lock.clone();
        let grace = durations.grace;
        let retention = durations.tombstone_retention;
        let snapshot_retention = durations.snapshot_retention;
        let snapshot_keep_last = opts.snapshot_keep_last;
        let interval = Duration::from_secs(opts.gc_interval_secs);
        let (shutdown, mut shutdown_rx) = tokio::sync::watch::channel(false);
        let handle = tokio::spawn(async move {
            // Retain runtime ownership inside the worker until it really exits.
            let _runtime = runtime;
            loop {
                tokio::select! {
                    _ = tokio::time::sleep(interval) => {}
                    changed = shutdown_rx.changed() => {
                        if changed.is_err() || *shutdown_rx.borrow() {
                            break;
                        }
                        continue;
                    }
                }
                if *shutdown_rx.borrow() {
                    break;
                }
                match crate::gc::run_gc_with_shutdown(
                    &db,
                    &data_dir,
                    grace,
                    retention,
                    snapshot_retention,
                    snapshot_keep_last,
                    &publication_lock,
                    Some(&mut shutdown_rx),
                )
                .await
                {
                    Ok(s) => tracing::info!("{}", crate::gc::summary(&s)),
                    Err(_) => tracing::error!("{}", crate::gc::FAILURE_LOG),
                }
                if *shutdown_rx.borrow() {
                    break;
                }
            }
        });
        Some(GcTask { shutdown, handle })
    } else {
        None
    };

    let result = server.await;
    if let Some(task) = gc_task {
        task.shutdown().await;
    }
    result.map_err(Into::into)
}

pub async fn run_gc(opts: &ServeOptions) -> Result<crate::gc::GcStats> {
    let durations = GcDurations::from_options(opts)?;
    let _guard = crate::acquire_hub_runtime(&opts.data_dir)?;
    crate::ensure_recovery_complete(&opts.data_dir)?;
    let db = crate::db::Db::new(opts.data_dir.join("db.sqlite")).await?;
    let publication_lock = tokio::sync::RwLock::new(());
    crate::gc::run_gc(
        &db,
        &opts.data_dir,
        durations.grace,
        durations.tombstone_retention,
        durations.snapshot_retention,
        opts.snapshot_keep_last,
        &publication_lock,
    )
    .await
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn gc_duration_checks_zero_boundary_and_overflow() {
        for unit in [60, 86400] {
            assert_eq!(gc_duration(0, unit, "test").unwrap(), Duration::ZERO);
            assert_eq!(
                gc_duration(u64::MAX / unit, unit, "test")
                    .unwrap()
                    .as_secs(),
                (u64::MAX / unit) * unit
            );
            let error = gc_duration(u64::MAX / unit + 1, unit, "test").unwrap_err();
            assert_eq!(
                error.downcast_ref::<GcDurationOverflow>().unwrap().option,
                "test"
            );
        }
    }

    #[tokio::test]
    async fn gc_option_overflow_rejects_before_creating_server_state() {
        let data = tempfile::tempdir().unwrap();
        for option in [
            "gc_grace_minutes",
            "tombstone_retention_days",
            "snapshot_retention_days",
        ] {
            let mut opts = ServeOptions {
                data_dir: data.path().join(option),
                allow_http: true,
                ..ServeOptions::default()
            };
            match option {
                "gc_grace_minutes" => opts.gc_grace_minutes = u64::MAX,
                "tombstone_retention_days" => opts.tombstone_retention_days = u64::MAX,
                _ => opts.snapshot_retention_days = u64::MAX,
            }
            let serve_error = run_http_server(opts.clone()).await.unwrap_err();
            assert_eq!(
                serve_error
                    .downcast_ref::<GcDurationOverflow>()
                    .unwrap()
                    .option,
                option
            );
            let gc_error = run_gc(&opts).await.unwrap_err();
            assert_eq!(
                gc_error
                    .downcast_ref::<GcDurationOverflow>()
                    .unwrap()
                    .option,
                option
            );
            assert!(
                !opts.data_dir.exists(),
                "validation must precede runtime state writes"
            );
        }
    }

    #[tokio::test]
    async fn zero_gc_grace_is_rejected_before_creating_server_state() {
        let data = tempfile::tempdir().unwrap();
        let opts = ServeOptions {
            data_dir: data.path().join("zero"),
            allow_http: true,
            gc_grace_minutes: 0,
            ..ServeOptions::default()
        };
        assert!(run_http_server(opts.clone()).await.is_err());
        assert!(run_gc(&opts).await.is_err());
        assert!(!opts.data_dir.exists());
    }

    #[tokio::test]
    async fn slow_header_connections_are_closed() {
        use tokio::io::{AsyncReadExt as _, AsyncWriteExt as _};
        let data = tempfile::tempdir().unwrap();
        let port = {
            let probe = std::net::TcpListener::bind((Ipv4Addr::LOCALHOST, 0)).unwrap();
            probe.local_addr().unwrap().port()
        };
        let opts = ServeOptions {
            data_dir: data.path().join("slow"),
            allow_http: true,
            bind_ip: IpAddr::V4(Ipv4Addr::LOCALHOST),
            port,
            token: Some("slow-header-test-token".to_string()),
            ..ServeOptions::default()
        };
        let server = tokio::spawn(run_http_server(opts));
        let addr = SocketAddr::new(IpAddr::V4(Ipv4Addr::LOCALHOST), port);
        let mut stream = None;
        for _ in 0..50 {
            if let Ok(connected) = tokio::net::TcpStream::connect(addr).await {
                stream = Some(connected);
                break;
            }
            tokio::time::sleep(Duration::from_millis(100)).await;
        }
        let mut stream = stream.expect("server must accept connections");
        stream
            .write_all(b"GET /api/version HTTP/1.1\r\n")
            .await
            .unwrap();
        let mut buf = [0_u8; 1];
        let closed = tokio::time::timeout(
            HEADER_READ_TIMEOUT + Duration::from_secs(2),
            stream.read(&mut buf),
        )
        .await
        .expect("server must close a stalled request head within the header timeout");
        assert!(matches!(closed, Ok(0) | Err(_)));
        server.abort();
    }

    #[tokio::test]
    async fn dropping_gc_task_aborts_background_work() {
        let (ready_tx, ready_rx) = tokio::sync::oneshot::channel();
        let (done_tx, done_rx) = tokio::sync::oneshot::channel::<()>();
        let (shutdown, _shutdown_rx) = tokio::sync::watch::channel(false);
        let task = GcTask {
            shutdown,
            handle: tokio::spawn(async move {
                let _done = done_tx;
                ready_tx.send(()).unwrap();
                std::future::pending::<()>().await;
            }),
        };
        ready_rx.await.unwrap();
        drop(task);
        assert!(tokio::time::timeout(Duration::from_secs(2), done_rx)
            .await
            .unwrap()
            .is_err());
    }

    #[tokio::test(flavor = "multi_thread", worker_threads = 2)]
    async fn gc_task_cooperative_shutdown_drains_before_releasing_runtime() {
        let data = tempfile::tempdir().unwrap();
        let runtime = std::sync::Arc::new(crate::acquire_hub_runtime(data.path()).unwrap());
        let (shutdown, mut shutdown_rx) = tokio::sync::watch::channel(false);
        let (started_tx, started_rx) = tokio::sync::oneshot::channel();
        let (done_tx, done_rx) = tokio::sync::oneshot::channel::<()>();
        let task = GcTask {
            shutdown,
            handle: tokio::spawn(async move {
                let _runtime = runtime;
                started_tx.send(()).unwrap();
                let _ = shutdown_rx.changed().await;
                let _done = done_tx;
            }),
        };
        started_rx.await.unwrap();
        task.shutdown().await;
        assert!(done_rx.await.is_err(), "worker must run to completion");
        assert!(crate::acquire_hub_runtime(data.path()).is_ok());
    }

    #[tokio::test(flavor = "multi_thread", worker_threads = 2)]
    async fn gc_cancellation_retains_runtime_lock_until_critical_section_finishes() {
        let data = tempfile::tempdir().unwrap();
        let runtime = std::sync::Arc::new(crate::acquire_hub_runtime(data.path()).unwrap());
        let publication = std::sync::Arc::new(tokio::sync::RwLock::new(()));
        let worker_publication = publication.clone();
        let (entered_tx, entered_rx) = tokio::sync::oneshot::channel();
        let (release_tx, release_rx) = std::sync::mpsc::channel();
        let (shutdown, _shutdown_rx) = tokio::sync::watch::channel(false);
        let task = GcTask {
            shutdown,
            handle: tokio::spawn(async move {
                let _runtime = runtime;
                let _publication = worker_publication.write().await;
                entered_tx.send(()).unwrap();
                // Model the non-yielding unlink critical section. A finite receive
                // avoids wedging test shutdown even if an assertion fails.
                release_rx.recv_timeout(Duration::from_secs(5)).unwrap();
                std::future::pending::<()>().await;
            }),
        };
        tokio::time::timeout(Duration::from_secs(2), entered_rx)
            .await
            .unwrap()
            .unwrap();
        let mut task = task;
        task.handle.abort();
        let runtime_still_locked = crate::acquire_hub_runtime(data.path()).is_err();
        let publication_still_locked = publication.try_read().is_err();
        release_tx.send(()).unwrap();
        assert!(
            tokio::time::timeout(Duration::from_secs(2), &mut task.handle)
                .await
                .unwrap()
                .unwrap_err()
                .is_cancelled()
        );
        assert!(
            runtime_still_locked,
            "runtime lock released before GC critical section ended"
        );
        assert!(publication_still_locked);
        assert!(crate::acquire_hub_runtime(data.path()).is_ok());
        assert!(publication.try_read().is_ok());
    }

    #[test]
    fn generated_auth_token_is_durable_and_rotatable() {
        let data = tempfile::tempdir().unwrap();
        let first = resolve_or_create_auth_token(data.path(), None, false)
            .unwrap()
            .unwrap();
        assert_eq!(first.len(), 64);
        assert_eq!(
            resolve_or_create_auth_token(data.path(), None, false)
                .unwrap()
                .as_deref(),
            Some(first.as_str())
        );
        assert_eq!(
            resolve_or_create_auth_token(data.path(), Some("rotated-token".into()), false)
                .unwrap()
                .as_deref(),
            Some("rotated-token")
        );
    }

    #[cfg(unix)]
    #[test]
    fn generated_auth_token_is_private() {
        use std::os::unix::fs::PermissionsExt as _;

        let data = tempfile::tempdir().unwrap();
        resolve_or_create_auth_token(data.path(), None, false).unwrap();
        assert_eq!(
            fs::metadata(data.path().join("auth-token"))
                .unwrap()
                .permissions()
                .mode()
                & 0o777,
            0o600
        );
    }

    #[test]
    fn allow_open_rejects_ambiguous_token() {
        let data = tempfile::tempdir().unwrap();
        assert!(resolve_or_create_auth_token(data.path(), Some("token".into()), true).is_err());
        assert_eq!(
            resolve_or_create_auth_token(data.path(), None, true).unwrap(),
            None
        );
    }

    #[test]
    fn managed_mdns_tracks_interfaces_without_advertising_secrets() {
        let identity = crate::TlsIdentity {
            cert_path: PathBuf::from("server-cert.pem"),
            key_path: PathBuf::from("server-key.pem"),
            public_ca_pem: Some("public-ca".into()),
            fingerprint: Some("0123456789abcdef".into()),
            mdns_hostname: Some("feanorfs-0123456789abcdef.local".into()),
        };
        let info =
            mdns_service_info_with_addresses(3030, Some(&identity), "192.0.2.10,198.51.100.20")
                .unwrap();

        assert!(!info.is_addr_auto());
        assert_eq!(info.get_addresses().len(), 2);
        assert!(info
            .get_addresses_v4()
            .contains(&Ipv4Addr::new(192, 0, 2, 10)));
        assert_eq!(info.get_hostname(), "feanorfs-0123456789abcdef.local.");
        assert_eq!(info.get_property_val_str("v"), Some("1"));
        assert_eq!(info.get_property_val_str("scheme"), Some("https"));
        assert_eq!(info.get_property_val_str("ca"), Some("0123456789abcdef"));
        let rendered = format!("{info:?}");
        assert!(!rendered.contains("token"));
        assert!(!rendered.contains("PRIVATE KEY"));
    }
}
