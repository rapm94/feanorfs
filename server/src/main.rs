use clap::{Parser, Subcommand};
use feanorfs_server::{run_http_server, ServeArgs, ServeOptions};
use std::path::PathBuf;

#[derive(Parser)]
#[command(name = "feanorfs-server")]
#[command(about = "Content-addressed blob storage and sync metadata server for FeanorFS")]
struct Cli {
    #[command(subcommand)]
    command: Option<Commands>,

    #[command(flatten)]
    serve: ServeArgs,
}

#[derive(Subcommand)]
enum Commands {
    /// Run the secure sync server (default).
    Serve(ServeArgs),
    /// Garbage-collect unreferenced blobs and old tombstones.
    Gc(GcArgs),
}

#[derive(Parser)]
struct GcArgs {
    #[arg(long, default_value = "server-data", env = "FEANORFS_DATA_DIR")]
    data_dir: PathBuf,
    #[arg(long, default_value = "10")]
    gc_grace_minutes: u64,
    #[arg(long, default_value = "30")]
    tombstone_retention_days: u64,
    #[arg(long, default_value = "30")]
    snapshot_retention_days: u64,
    #[arg(long, default_value = "50")]
    snapshot_keep_last: usize,
}

#[tokio::main]
async fn main() -> anyhow::Result<()> {
    tracing_subscriber::fmt()
        .with_env_filter(
            tracing_subscriber::EnvFilter::try_from_default_env()
                .unwrap_or_else(|_| "feanorfs_server=info,tower_http=info".into()),
        )
        .init();

    let cli = Cli::parse();
    match cli.command {
        Some(Commands::Gc(args)) => run_gc_once(&args).await,
        Some(Commands::Serve(args)) => run_http_server(args.into()).await,
        None => run_http_server(cli.serve.into()).await,
    }
}

async fn run_gc_once(args: &GcArgs) -> anyhow::Result<()> {
    let opts = ServeOptions {
        data_dir: args.data_dir.clone(),
        gc_grace_minutes: args.gc_grace_minutes,
        tombstone_retention_days: args.tombstone_retention_days,
        snapshot_retention_days: args.snapshot_retention_days,
        snapshot_keep_last: args.snapshot_keep_last,
        ..ServeOptions::default()
    };
    feanorfs_server::run_gc_and_report(&opts).await
}
