//! Clap surface and argument parsing for peer, flow, and fleet commands.

use anyhow::{ensure, Context, Result};
use clap::{Subcommand, ValueEnum};
use feanorfs_common::PeerDirection;
use std::path::PathBuf;

/// Direction of a peer relationship relative to this workspace.
#[derive(Debug, Clone, Copy, Default, PartialEq, Eq, ValueEnum)]
pub enum DirectionArg {
    /// This workspace consumes work from the peer.
    Upstream,
    /// This workspace feeds work to the peer.
    Downstream,
    /// Symmetric collaboration.
    #[default]
    Peer,
}

impl std::fmt::Display for DirectionArg {
    fn fmt(&self, formatter: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        formatter.write_str(match self {
            Self::Upstream => "upstream",
            Self::Downstream => "downstream",
            Self::Peer => "peer",
        })
    }
}

impl From<DirectionArg> for PeerDirection {
    fn from(direction: DirectionArg) -> Self {
        match direction {
            DirectionArg::Upstream => Self::Upstream,
            DirectionArg::Downstream => Self::Downstream,
            DirectionArg::Peer => Self::Peer,
        }
    }
}

/// Linked peer workspace commands.
#[derive(Subcommand)]
pub enum PeerAction {
    /// Link a peer by local workspace folder or `fnr1-…` invite.
    Add {
        /// Local alias used by every other `peer` verb.
        alias: String,
        /// Local workspace folder path or `fnr1-…` workspace invite.
        target: String,
        /// Relationship of this workspace to the peer.
        #[arg(long, value_enum, default_value_t = DirectionArg::Peer)]
        direction: DirectionArg,
        /// Globs whose changes raise a peer watch event.
        #[arg(long = "watch")]
        watch: Vec<String>,
        /// Globs this workspace exposes to the peer.
        #[arg(long = "expose")]
        expose: Vec<String>,
    },
    /// Forget a linked peer (never its files or snapshots).
    Remove { alias: String },
    /// Report linked peers without contacting them.
    Status,
    /// List one peer directory without a checkout.
    Ls {
        alias: String,
        prefix: Option<String>,
        /// Snapshot id; defaults to the peer head.
        #[arg(long)]
        at: Option<String>,
    },
    /// Glob-search peer paths without a checkout.
    Find {
        alias: String,
        glob: String,
        /// Snapshot id; defaults to the peer head.
        #[arg(long)]
        at: Option<String>,
        #[arg(long, default_value_t = 200)]
        limit: usize,
    },
    /// Search peer file contents without a checkout.
    Grep {
        alias: String,
        pattern: String,
        /// Only paths under this prefix.
        #[arg(long)]
        path: Option<String>,
        /// Snapshot id; defaults to the peer head.
        #[arg(long)]
        at: Option<String>,
        #[arg(long, default_value_t = 100)]
        limit: usize,
    },
    /// Read one peer file without a checkout.
    Cat {
        alias: String,
        path: String,
        /// Snapshot id; defaults to the peer head.
        #[arg(long)]
        at: Option<String>,
        /// Allow reading a credential-looking path (redacted by default).
        #[arg(long)]
        allow_secrets: bool,
    },
    /// Changed paths or a unified diff for one peer.
    Diff {
        alias: String,
        /// File path for a unified patch; omitted lists changed paths.
        path: Option<String>,
        /// Explicit baseline snapshot id.
        #[arg(long)]
        since: Option<String>,
        /// Diff uncommitted work since the peer's Git baseline anchor.
        #[arg(long)]
        wip: bool,
    },
    /// Long-poll one peer head and record a watched-path change event.
    Watch {
        alias: String,
        #[arg(long, default_value_t = 30)]
        timeout_secs: u64,
    },
}

/// Fleet manifest commands.
#[derive(Subcommand)]
pub enum FleetAction {
    /// Create or extend the fleet manifest from this workspace.
    Init {
        /// Service alias for this workspace inside the fleet.
        fleet_id: String,
        /// Optional dedicated fleet signal workspace (`fsw1-…`).
        #[arg(long)]
        signal_workspace: Option<String>,
    },
    /// Import a fleet manifest and choose which services to materialize.
    Join {
        manifest_file: PathBuf,
        /// Service aliases to materialize; every other service stays virtual.
        #[arg(long)]
        materialize: Vec<String>,
        /// Link a sibling peer explicitly as `ALIAS=TARGET`, where TARGET is a
        /// local workspace folder or a `fnr1-…` workspace invite (repeatable).
        #[arg(long = "link", value_name = "ALIAS=TARGET")]
        link: Vec<String>,
    },
    /// Report which manifest services are materialized and which stay virtual.
    Status,
}

/// One parsed `--link ALIAS=TARGET` request.
#[derive(Debug, Clone, PartialEq, Eq)]
pub(super) struct LinkRequest {
    pub(super) alias: String,
    pub(super) target: String,
}

/// Parses repeatable `--link ALIAS=TARGET` values, rejecting malformed or
/// duplicate aliases before any state is written.
pub(super) fn parse_links(raw_links: &[String]) -> Result<Vec<LinkRequest>> {
    let mut links = Vec::with_capacity(raw_links.len());
    let mut seen = std::collections::BTreeSet::new();
    for raw in raw_links {
        let (alias, target) = raw.split_once('=').with_context(|| {
            format!("--link expects ALIAS=TARGET (a local folder or fnr1-… invite); got {raw:?}")
        })?;
        let alias = alias.trim();
        let target = target.trim();
        ensure!(
            !alias.is_empty(),
            "--link alias must not be empty; expected ALIAS=TARGET, got {raw:?}"
        );
        ensure!(
            !target.is_empty(),
            "--link target for alias {alias:?} must not be empty; expected ALIAS=TARGET"
        );
        feanorfs_client::agent::validate_name(alias)
            .with_context(|| format!("--link alias {alias:?} is not a valid peer alias"))?;
        ensure!(
            seen.insert(alias.to_string()),
            "--link alias {alias:?} was given more than once"
        );
        links.push(LinkRequest {
            alias: alias.to_string(),
            target: target.to_string(),
        });
    }
    Ok(links)
}
