use crate::ServeOptions;
use clap::Args;
use std::path::PathBuf;

/// Hub options shared by `feanorfs serve` and the standalone server binary.
#[derive(Args, Clone)]
pub struct ServeArgs {
    /// Bearer token (default: generate and persist one in the hub data directory)
    #[arg(long, env = "FEANORFS_TOKEN", visible_alias = "password")]
    pub token: Option<String>,
    #[arg(long)]
    pub allow_open: bool,
    /// Disable native TLS (development or an external TLS reverse proxy only)
    #[arg(long, conflicts_with_all = ["tls_cert", "tls_key", "tls_ca"])]
    pub allow_http: bool,
    /// PEM certificate chain (default: generate a private hub CA and leaf certificate)
    #[arg(long, requires = "tls_key")]
    pub tls_cert: Option<PathBuf>,
    /// PEM private key matching --tls-cert
    #[arg(long, requires = "tls_cert")]
    pub tls_key: Option<PathBuf>,
    /// Optional PEM private CA certificate to embed in secure hub invites
    #[arg(long, requires = "tls_cert")]
    pub tls_ca: Option<PathBuf>,
    #[arg(long)]
    pub mdns: bool,
    /// Enable public, opaque pairing and inner-TLS tunnel relay routes
    #[arg(long, visible_alias = "pair-relay")]
    pub relay: bool,
    #[arg(long, default_value = "3030", env = "FEANORFS_PORT")]
    pub port: u16,
    /// Address to listen on (use 127.0.0.1 for local maintenance)
    #[arg(
        long,
        default_value = "0.0.0.0",
        env = "FEANORFS_BIND",
        value_parser = parse_bind_ip
    )]
    pub bind: Box<std::net::IpAddr>,
    #[arg(long, default_value = "server-data", env = "FEANORFS_DATA_DIR")]
    pub data_dir: PathBuf,
    #[arg(long, env = "FEANORFS_GC_INTERVAL", default_value = "0")]
    pub gc_interval: u64,
    #[arg(long, default_value = "10")]
    pub gc_grace_minutes: u64,
    #[arg(long, default_value = "30")]
    pub tombstone_retention_days: u64,
    #[arg(long, default_value = "30")]
    pub snapshot_retention_days: u64,
    #[arg(long, default_value = "50")]
    pub snapshot_keep_last: usize,
}

fn parse_bind_ip(value: &str) -> Result<Box<std::net::IpAddr>, std::net::AddrParseError> {
    value.parse().map(Box::new)
}

impl From<ServeArgs> for ServeOptions {
    fn from(args: ServeArgs) -> Self {
        Self {
            data_dir: args.data_dir,
            bind_ip: *args.bind,
            port: args.port,
            token: args.token,
            allow_open: args.allow_open,
            allow_http: args.allow_http,
            tls_cert: args.tls_cert,
            tls_key: args.tls_key,
            tls_ca: args.tls_ca,
            mdns: args.mdns,
            relay: args.relay,
            gc_interval_secs: args.gc_interval,
            gc_grace_minutes: args.gc_grace_minutes,
            tombstone_retention_days: args.tombstone_retention_days,
            snapshot_retention_days: args.snapshot_retention_days,
            snapshot_keep_last: args.snapshot_keep_last,
        }
    }
}

/// Runs one garbage collection and prints what it freed.
pub async fn run_gc_and_report(opts: &ServeOptions) -> anyhow::Result<()> {
    let stats = crate::run_gc(opts).await?;
    println!(
        "GC complete: {} blobs deleted ({} bytes), {} tombstones purged",
        stats.blobs_deleted, stats.bytes_freed, stats.tombstones_purged
    );
    Ok(())
}
