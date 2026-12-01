use clap::Subcommand;
use feanorfs_client::{register_workspace, transfer_hub};
use std::path::{Path, PathBuf};

use super::serve::{run_serve, ServeCli};
use super::start::{run_start, run_start_json, StartOptions};
use super::util::join_from_invite;
use commands::{
    run_attach, run_config, run_connect, run_doctor, run_ignore, run_join_interactive,
    run_migration_report, run_retire, run_setup, run_stop, run_summary, run_workspaces,
};

mod commands;
#[cfg(test)]
mod tests;

#[derive(Subcommand)]
pub enum WorkspaceAction {
    /// Begin or resume: create, join, sync, and run automatically at login
    Start {
        /// Server URL, fnh1-… hub invite, fnp1/fnp2 pair capability, fnr1 invite, or folder
        target: Option<String>,
        /// Folder to mirror when TARGET is a server, pair code, or invite
        folder: Option<std::path::PathBuf>,
        /// Explicit workspace ID (advanced; generated securely when omitted)
        #[arg(short, long)]
        workspace: Option<String>,
        /// Workspace encryption key (manual link — requires --workspace)
        #[arg(long, requires = "workspace")]
        encryption_key: Option<String>,
        /// Server access token
        #[arg(long, visible_alias = "token")]
        server_token: Option<String>,
        /// Discover server on local network via mDNS
        #[arg(long)]
        lan: bool,
        /// Embedded local hub (no remote server)
        #[arg(long)]
        local: bool,
        /// Host a private encrypted hub on this computer
        #[arg(long, conflicts_with_all = ["local", "lan", "server_token"])]
        host: bool,
        /// Reach this private hub through an opaque HTTPS/WSS relay
        #[arg(long, env = "FEANORFS_RELAY")]
        relay: Option<String>,
        /// Sync once and exit without entering watch mode
        #[arg(long, conflicts_with = "foreground")]
        no_watch: bool,
        /// Keep sync attached to this terminal instead of installing a background service
        #[arg(long)]
        foreground: bool,
        /// Accept the displayed non-empty-folder join plan without prompting
        #[arg(long)]
        accept_join: bool,
    },
    /// Stop mirroring a folder while keeping its files and encrypted setup
    Stop {
        /// Workspace folder (default: current directory)
        folder: Option<std::path::PathBuf>,
    },
    /// Run the secure sync hub
    Serve(ServeCli),
    /// Manage automatic background sync for this workspace
    Service {
        #[command(subcommand)]
        action: super::service::ServiceAction,
    },
    /// Pair another computer with a single-use capability
    Pair {
        /// Seconds before the pairing code expires (30–900)
        #[arg(long, default_value_t = 300)]
        expires: u64,
        /// Public HTTPS/WSS rendezvous for pairing across networks (advanced)
        #[arg(long, env = "FEANORFS_RELAY")]
        relay: Option<String>,
        /// Emit an ephemeral ready event for the bundled tray UI.
        #[arg(long, hide = true)]
        tray: bool,
    },
    /// Create or restore a passphrase-encrypted workspace recovery kit
    Recovery {
        #[command(subcommand)]
        action: super::recovery::RecoveryAction,
    },
    /// Show connection and workspace configuration
    Config {
        /// Show full encryption key and invite (copies to clipboard)
        #[arg(long)]
        key: bool,
    },
    /// Diagnose connection and configuration issues
    Doctor {
        /// Report aggregate local format adoption without workspace details or credentials
        #[arg(long)]
        migration_report: bool,
    },
    /// List folders mirrored on this computer
    Folders,
    /// List or change this folder's global ignore rules (no project file is created)
    Ignore {
        /// Pattern to add; omit to list current rules
        pattern: Option<String>,
        /// Remove PATTERN instead of adding it
        #[arg(long, conflicts_with = "clear")]
        remove: bool,
        /// Remove all custom rules
        #[arg(long, conflicts_with = "remove")]
        clear: bool,
    },
    /// Summarize files that changed since you last opened this workspace
    Summary {
        /// Shell out to FEANORFS_SUMMARY_CMD to produce prose instead of listing paths
        #[arg(long)]
        summarize: bool,
        /// Do not save the current snapshot as the baseline for the next catch-up diff
        #[arg(long)]
        no_remember: bool,
    },
    /// Re-seal legacy blobs and upgrade to format v3 encrypted snapshots
    Migrate {
        #[arg(long)]
        rekey: bool,
    },
    /// Move this encrypted workspace history to another configured hub.
    #[command(hide = true)]
    TransferHub {
        /// Temporary source hub URL; plaintext is restricted to loopback
        #[arg(long)]
        source_url: String,
        /// A workspace already connected to the destination hub
        destination: PathBuf,
    },
    /// Mirror this folder (legacy — prefer `feanorfs start`)
    #[command(alias = "init", hide = true)]
    Setup {
        #[arg(short, long, default_value = "default")]
        workspace: String,
        server_url: Option<String>,
        #[arg(long)]
        encryption_key: Option<String>,
        #[arg(long, visible_alias = "token")]
        server_token: Option<String>,
        #[arg(long)]
        lan: bool,
        #[arg(long)]
        local: bool,
    },
    /// Join via invite or manual flags (legacy — prefer `feanorfs start`)
    #[command(hide = true)]
    Join {
        invite: Option<String>,
        #[arg(long)]
        workspace: Option<String>,
        #[arg(long)]
        encryption_key: Option<String>,
        #[arg(long)]
        server_url: Option<String>,
        #[arg(long, visible_alias = "token")]
        server_token: Option<String>,
        #[arg(long)]
        lan: bool,
    },
    /// Link with explicit flags (legacy — prefer `feanorfs start --encryption-key …`)
    #[command(hide = true)]
    Attach {
        workspace: String,
        #[arg(long)]
        encryption_key: String,
        #[arg(long)]
        server_url: Option<String>,
        #[arg(long, visible_alias = "token")]
        server_token: Option<String>,
        #[arg(long)]
        lan: bool,
    },
    /// Cache server URL in ~/.feanorfs/global.json (legacy — prefer `feanorfs start <URL>`)
    #[command(hide = true)]
    Connect {
        url: Option<String>,
        #[arg(long = "token")]
        token: Option<String>,
        #[arg(long)]
        lan: bool,
    },
    /// Show E2EE key (legacy — prefer `feanorfs config --key`)
    #[command(hide = true)]
    ShowKey,
    /// List workspaces on the server (legacy)
    #[command(hide = true, aliases = ["list", "ls"])]
    Workspaces { server_url: Option<String> },
    /// NDJSON event stream for orchestrators
    #[command(hide = true)]
    Events,
    /// Stdio MCP tool server for orchestrators
    #[command(hide = true)]
    Mcp,
    /// Retire the global workspace state registered for a folder (explicit
    /// tombstone with grace, quarantine, and verified deletion).
    #[command(hide = true)]
    Retire {
        path: Option<String>,
        /// Grace in seconds before the tombstoned state is quarantined.
        #[arg(long)]
        grace: Option<u64>,
        /// Process expired tombstones and quarantined state without retiring
        /// a specific folder.
        #[arg(long)]
        sweep: bool,
    },
    /// Tray companion commands (status, pause, recent workspaces).
    #[command(hide = true)]
    Tray {
        #[command(subcommand)]
        action: super::tray::TrayAction,
    },
    /// Register FeanorFS MCP and collaboration skill with detected agent hosts (Codex, Claude, Gemini, OpenCode, Cursor)
    Integrate(super::integrate::IntegrateCli),
}
pub async fn run(current_dir: &Path, action: WorkspaceAction, json: bool) -> anyhow::Result<()> {
    match action {
        WorkspaceAction::Start {
            target,
            folder,
            workspace,
            encryption_key,
            server_token,
            lan,
            local,
            host,
            relay,
            no_watch,
            foreground,
            accept_join,
        } => {
            let opts = StartOptions {
                target,
                folder,
                workspace,
                encryption_key,
                server_token,
                lan,
                local,
                host,
                relay,
                no_watch,
                foreground,
                accept_join,
                recovery_invite: None,
                pair_code: None,
            };
            if json {
                Box::pin(run_start_json(current_dir, opts)).await
            } else {
                Box::pin(run_start(current_dir, opts)).await
            }
        }
        WorkspaceAction::Setup {
            workspace,
            server_url,
            encryption_key,
            server_token,
            lan,
            local,
        } => {
            run_setup(
                current_dir,
                workspace,
                server_url,
                encryption_key,
                server_token,
                lan,
                local,
            )
            .await
        }
        WorkspaceAction::Stop { folder } => run_stop(current_dir, folder.as_deref(), json),
        WorkspaceAction::Join {
            invite,
            workspace,
            encryption_key,
            server_token,
            server_url,
            lan,
        } => {
            if let Some(ref key) = encryption_key {
                let ws = workspace.ok_or_else(|| {
                    anyhow::anyhow!("--workspace is required with --encryption-key")
                })?;
                return run_attach(current_dir, ws, key.clone(), server_url, server_token, lan)
                    .await;
            }
            if let Some(token) = invite {
                return join_from_invite(current_dir, &token, true, false).await;
            }
            run_join_interactive(current_dir, lan).await
        }
        WorkspaceAction::Attach {
            workspace,
            encryption_key,
            server_url,
            server_token,
            lan,
        } => {
            run_attach(
                current_dir,
                workspace,
                encryption_key,
                server_url,
                server_token,
                lan,
            )
            .await
        }
        WorkspaceAction::Connect { url, token, lan } => run_connect(url, token, lan).await,
        WorkspaceAction::Serve(args) => run_serve(args, json).await,
        WorkspaceAction::Service { action } => super::service::run(current_dir, action, json).await,
        WorkspaceAction::Pair {
            expires,
            mut relay,
            tray,
        } => {
            if json {
                anyhow::bail!("`feanorfs pair` is interactive and does not support --json");
            }
            if !(30..=900).contains(&expires) {
                anyhow::bail!("--expires must be between 30 and 900 seconds");
            }
            let presentation = if tray {
                super::pair::PairPresentation::Tray
            } else {
                super::pair::PairPresentation::Human
            };
            if relay.is_none() {
                relay = std::env::var("FEANORFS_PAIR_RELAY").ok();
            }
            super::pair::offer(
                current_dir,
                std::time::Duration::from_secs(expires),
                presentation,
                relay.as_deref(),
            )
            .await
        }
        WorkspaceAction::Recovery { action } => {
            super::recovery::run(current_dir, action, json).await
        }
        WorkspaceAction::Config { key } => run_config(current_dir, key),
        WorkspaceAction::ShowKey => run_config(current_dir, true),
        WorkspaceAction::Doctor { migration_report } => {
            if migration_report {
                run_migration_report(current_dir, json)
            } else {
                run_doctor(current_dir, json).await
            }
        }
        WorkspaceAction::Folders => {
            super::tray::run(current_dir, super::tray::TrayAction::Recent, json).await
        }
        WorkspaceAction::Ignore {
            pattern,
            remove,
            clear,
        } => run_ignore(current_dir, pattern.as_deref(), remove, clear, json).await,
        WorkspaceAction::Workspaces { server_url } => {
            run_workspaces(current_dir, json, server_url).await
        }
        WorkspaceAction::Summary {
            summarize,
            no_remember,
        } => run_summary(current_dir, json, summarize, no_remember).await,
        WorkspaceAction::Migrate { rekey } => {
            feanorfs_client::migrate_workspace(current_dir, rekey).await
        }
        WorkspaceAction::TransferHub {
            source_url,
            destination,
        } => {
            if json {
                anyhow::bail!("`feanorfs transfer-hub` does not support --json");
            }
            let was_running = super::service::stop_for_start(current_dir)?;
            let result = match transfer_hub(current_dir, &source_url, &destination).await {
                Ok(result) => result,
                Err(error) => {
                    if was_running {
                        let _ = super::service::restore_after_failed_start(current_dir);
                    }
                    return Err(error);
                }
            };
            if let Err(error) = register_workspace(current_dir) {
                eprintln!("Warning: transfer succeeded, but tray registration failed: {error}");
            }
            super::service::install_and_start(current_dir)?;
            println!(
                "Transferred {} encrypted objects across {} snapshots.",
                result.objects, result.snapshots
            );
            println!(
                "Prepared {} current local file objects for conflict-safe continuation.",
                result.local_objects_seeded
            );
            println!("This folder now uses {}.", result.destination_url);
            println!("The previous hub data was preserved as a rollback copy.");
            Ok(())
        }
        WorkspaceAction::Retire { path, grace, sweep } => {
            run_retire(path.as_deref(), grace, sweep, json)
        }
        WorkspaceAction::Events => super::events::run_events(current_dir).await,
        WorkspaceAction::Mcp => super::mcp::run_mcp(current_dir).await,
        WorkspaceAction::Tray { action } => super::tray::run(current_dir, action, json).await,
        WorkspaceAction::Integrate(cli) => super::integrate::run(current_dir, cli, json).await,
    }
}
