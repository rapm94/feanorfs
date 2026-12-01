//! Peer registry management: add, remove, status, and connection secrets.
//!
//! `peers.json` holds only an opaque reference; the full connection (including
//! the E2EE key and hub token) lives in the credential store through
//! `fleet::set_peer_secret`.

use anyhow::{bail, ensure, Context, Result};
use feanorfs_agent_core::fleet::{
    add_peer, list_peers, load_peer_secret, read_peer_events, record_peer_event, remove_peer,
    set_peer_secret,
};
use feanorfs_client::{load_config, Config};
use feanorfs_common::{
    decode_invite, is_valid_workspace_ref, PeerDirection, PeerEntry, PeerEvent, PeerEventKind,
    PeerRegistry, WorkspaceInvite,
};
use serde::{Deserialize, Serialize};
use std::path::{Path, PathBuf};

use super::args::DirectionArg;
use super::{fleet_state, now_ms};

/// Everything needed to reach one peer again, persisted only as a secret.
#[derive(Serialize, Deserialize)]
pub(super) struct PeerConnection {
    pub(super) config: Config,
    /// Local workspace folder for folder-linked peers; `None` for invites.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub(super) base: Option<PathBuf>,
    #[serde(default)]
    pub(super) watch: Vec<String>,
    #[serde(default)]
    pub(super) expose: Vec<String>,
}

impl PeerConnection {
    pub(super) fn workspace_id(&self) -> &str {
        &self.config.workspace_id
    }

    pub(super) fn peer_entry(&self, alias: &str, direction: DirectionArg) -> PeerEntry {
        PeerEntry {
            alias: alias.to_string(),
            workspace: self.config.workspace_id.clone(),
            direction: direction.into(),
            endpoint: Some(self.config.server_url.clone()),
            credential_ref: None,
        }
    }

    pub(super) fn selected_globs(&self) -> &[String] {
        if self.watch.is_empty() {
            &self.expose
        } else {
            &self.watch
        }
    }
}

#[derive(Serialize)]
pub(crate) struct PeerStatusView {
    pub peers: Vec<PeerStatusEntry>,
    pub events: Vec<PeerEvent>,
}

#[derive(Serialize)]
pub(crate) struct PeerStatusEntry {
    pub alias: String,
    pub workspace: String,
    pub direction: PeerDirection,
    pub endpoint: Option<String>,
    pub has_secret: bool,
    pub watch: Vec<String>,
    pub expose: Vec<String>,
}

/// Builds a connection from a local folder or a `fnr1-…` invite.
pub(super) fn connection_from_target(
    target: &str,
    watch: Vec<String>,
    expose: Vec<String>,
) -> Result<PeerConnection> {
    if feanorfs_common::looks_like_hub_invite(target) {
        bail!("a hub invite (fnh1-…) does not identify a workspace; use a fnr1-… workspace invite");
    }
    if feanorfs_common::looks_like_invite(target) {
        return connection_from_invite(decode_invite(target)?, watch, expose);
    }
    let base = Path::new(target)
        .canonicalize()
        .with_context(|| format!("resolve peer workspace folder {target}"))?;
    let config = load_config(&base)
        .with_context(|| format!("read workspace config under {}", base.display()))?;
    Ok(PeerConnection {
        config,
        base: Some(base),
        watch,
        expose,
    })
}

fn connection_from_invite(
    invite: WorkspaceInvite,
    watch: Vec<String>,
    expose: Vec<String>,
) -> Result<PeerConnection> {
    ensure!(
        is_valid_workspace_ref(&invite.workspace_id),
        "invite workspace id is not a bounded opaque reference"
    );
    Ok(PeerConnection {
        config: Config {
            server_url: invite.server_url,
            workspace_id: invite.workspace_id,
            encryption_password: Some(invite.encryption_key),
            server_password: invite.server_token,
            tls_ca_pem: invite.tls_ca_pem,
            format_version: 3,
            hub_local: invite.hub_local,
            relay: invite.relay,
            mesh: invite.mesh,
        },
        base: None,
        watch,
        expose,
    })
}

pub(super) fn connection_secret(connection: &PeerConnection) -> Result<String> {
    serde_json::to_string(connection).context("encode peer connection secret")
}

pub(super) fn load_connection(state: &Path, alias: &str) -> Result<PeerConnection> {
    let registry = list_peers(state)?;
    let peer = registry
        .peers
        .into_iter()
        .find(|peer| peer.alias == alias)
        .with_context(|| format!("peer {alias:?} is not registered"))?;
    let secret = load_peer_secret(state, alias)?
        .with_context(|| format!("peer {alias:?} has no stored connection secret"))?;
    let connection: PeerConnection =
        serde_json::from_str(&secret).context("decode peer connection secret")?;
    ensure!(
        connection.config.workspace_id == peer.workspace,
        "peer secret workspace does not match peers.json"
    );
    Ok(connection)
}

/// Registers an already-resolved connection as a peer and records the link
/// event. Callers decide whether an existing alias may be replaced.
pub(super) fn link_connection(
    state: &Path,
    alias: &str,
    connection: PeerConnection,
    direction: DirectionArg,
) -> Result<(PeerEntry, PeerRegistry)> {
    let entry = connection.peer_entry(alias, direction);
    add_peer(state, entry.clone())?;
    set_peer_secret(state, alias, &connection_secret(&connection)?)?;
    record_peer_event(
        state,
        PeerEventKind::Added,
        Some(alias),
        Some("peer linked"),
        now_ms(),
    )?;
    Ok((entry, list_peers(state)?))
}

/// Resolves and registers one peer from a local folder or invite.
pub(super) fn link_peer(
    state: &Path,
    alias: &str,
    target: &str,
    direction: DirectionArg,
    watch: Vec<String>,
    expose: Vec<String>,
) -> Result<(PeerEntry, PeerRegistry)> {
    let connection = connection_from_target(target, watch, expose)?;
    link_connection(state, alias, connection, direction)
}

pub(super) async fn run_add(
    alias: &str,
    target: &str,
    direction: DirectionArg,
    watch: Vec<String>,
    expose: Vec<String>,
    json: bool,
) -> Result<()> {
    let state = fleet_state()?;
    let connection = connection_from_target(target, watch, expose)?;
    let base = connection.base.clone();
    let (entry, _) = link_connection(&state, alias, connection, direction)?;
    if json {
        return super::output_json(&entry);
    }
    println!(
        "Linked peer {alias} (workspace {}, direction {}, {}).",
        entry.workspace,
        direction,
        match &base {
            Some(base) => format!("folder {}", base.display()),
            None => "invite".to_string(),
        }
    );
    Ok(())
}

pub(super) fn run_remove(alias: &str, json: bool) -> Result<()> {
    let state = fleet_state()?;
    let registry = remove_peer(&state, alias)?;
    record_peer_event(
        &state,
        PeerEventKind::Removed,
        Some(alias),
        Some("peer unlinked"),
        now_ms(),
    )?;
    if json {
        return super::output_json(&registry);
    }
    println!("Removed peer {alias}.");
    Ok(())
}

pub(crate) async fn status_view() -> Result<PeerStatusView> {
    let state = fleet_state()?;
    let registry = list_peers(&state)?;
    let events = read_peer_events(&state)?.events;
    let mut peers = Vec::with_capacity(registry.peers.len());
    for peer in registry.peers {
        let connection = load_connection(&state, &peer.alias).ok();
        peers.push(PeerStatusEntry {
            alias: peer.alias,
            workspace: peer.workspace,
            direction: peer.direction,
            endpoint: peer.endpoint,
            has_secret: peer.credential_ref.is_some(),
            watch: connection
                .as_ref()
                .map(|connection| connection.watch.clone())
                .unwrap_or_default(),
            expose: connection
                .as_ref()
                .map(|connection| connection.expose.clone())
                .unwrap_or_default(),
        });
    }
    Ok(PeerStatusView { peers, events })
}

pub(super) async fn run_status(json: bool) -> Result<()> {
    let view = status_view().await?;
    if json {
        return super::output_json(&view);
    }
    if view.peers.is_empty() {
        println!("No linked peers. Link one with `feanorfs peer add <alias> <folder|fnr1-…>`.");
    }
    for peer in &view.peers {
        println!(
            "{}: workspace {} ({}), {}",
            peer.alias,
            peer.workspace,
            direction_name(peer.direction),
            peer.endpoint.as_deref().unwrap_or("no endpoint")
        );
        if !peer.watch.is_empty() {
            println!("  watching: {}", peer.watch.join(", "));
        }
        if !peer.expose.is_empty() {
            println!("  exposing: {}", peer.expose.join(", "));
        }
    }
    if !view.events.is_empty() {
        println!("Recent events:");
        for event in &view.events {
            println!(
                "  #{} {:?} {}",
                event.seq,
                event.kind,
                event.alias.as_deref().unwrap_or("-")
            );
        }
    }
    Ok(())
}

pub(super) fn direction_name(direction: PeerDirection) -> &'static str {
    match direction {
        PeerDirection::Upstream => "upstream",
        PeerDirection::Downstream => "downstream",
        PeerDirection::Peer => "peer",
    }
}
