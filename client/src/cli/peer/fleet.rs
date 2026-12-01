//! Fleet manifest lifecycle: init, join (with sibling auto-linking), status.

use anyhow::{bail, ensure, Context, Result};
use feanorfs_agent_core::fleet::{
    list_peers, load_fleet_manifest, record_peer_event, save_fleet_manifest,
};
use feanorfs_client::load_config;
use feanorfs_common::{
    is_valid_workspace_ref, FleetManifest, FleetService, PeerEntry, PeerEventKind,
};
use serde::Serialize;
use std::path::Path;

use super::args::{parse_links, DirectionArg, FleetAction, LinkRequest};
use super::manage::{connection_from_target, link_connection, link_peer};
use super::{fleet_state, now_ms};

/// A joined manifest file is small topology, never content.
const MAX_MANIFEST_FILE_BYTES: u64 = 1024 * 1024;
/// Service alias used for an optional dedicated fleet signal workspace.
const SIGNAL_SERVICE_ALIAS: &str = "fleet-signal";

#[derive(Serialize)]
pub(crate) struct FleetStatusView {
    pub services: Vec<FleetServiceView>,
    pub materialized: Vec<String>,
    pub virtual_services: Vec<String>,
}

#[derive(Serialize)]
pub(crate) struct FleetServiceView {
    pub alias: String,
    pub workspace: String,
    pub materialized: bool,
}

/// One peer that `fleet join` linked or found already linked.
#[derive(Debug, Serialize)]
pub(crate) struct FleetLinkOutcome {
    pub alias: String,
    pub workspace: String,
}

/// One sibling that `fleet join` deliberately did not link.
#[derive(Debug, Serialize)]
pub(crate) struct FleetLinkSkipped {
    pub alias: String,
    pub reason: String,
}

/// Additive join projection: the pre-existing status fields plus link detail.
#[derive(Serialize)]
pub(crate) struct FleetJoinResult {
    #[serde(flatten)]
    pub view: FleetStatusView,
    /// Peers linked from explicit `--link ALIAS=TARGET` requests.
    pub linked: Vec<FleetLinkOutcome>,
    /// Peers linked automatically from locally registered sibling workspaces.
    pub auto_linked: Vec<FleetLinkOutcome>,
    /// Siblings skipped because they were already linked or ambiguous.
    pub skipped: Vec<FleetLinkSkipped>,
}

/// One locally registered workspace discovered through the recent registry.
pub(super) struct LocalWorkspace {
    pub(super) path: String,
    pub(super) workspace_id: String,
}

fn discover_local_workspaces() -> Vec<LocalWorkspace> {
    feanorfs_client::list_recent_workspaces()
        .map(|result| {
            result
                .workspaces
                .into_iter()
                .map(|entry| LocalWorkspace {
                    path: entry.path,
                    workspace_id: entry.workspace_id,
                })
                .collect()
        })
        .unwrap_or_default()
}

fn link_outcome(entry: &PeerEntry) -> FleetLinkOutcome {
    FleetLinkOutcome {
        alias: entry.alias.clone(),
        workspace: entry.workspace.clone(),
    }
}

/// Links explicitly requested siblings, rejecting a conflicting alias instead
/// of silently overwriting it.
pub(super) fn apply_explicit_links(
    state: &Path,
    requests: &[LinkRequest],
) -> Result<(Vec<FleetLinkOutcome>, Vec<FleetLinkSkipped>)> {
    let mut registry = list_peers(state)?;
    let mut linked = Vec::new();
    let mut skipped = Vec::new();
    for request in requests {
        let connection = connection_from_target(&request.target, Vec::new(), Vec::new())
            .with_context(|| format!("resolve --link target {:?}", request.target))?;
        let workspace = connection.workspace_id().to_string();
        if let Some(existing) = registry
            .peers
            .iter()
            .find(|peer| peer.alias == request.alias)
        {
            if existing.workspace == workspace {
                skipped.push(FleetLinkSkipped {
                    alias: request.alias.clone(),
                    reason: "already linked".to_string(),
                });
                continue;
            }
            bail!(
                "--link alias {:?} is already linked to workspace {}; run `feanorfs peer remove {}` before relinking it to {}",
                request.alias,
                existing.workspace,
                request.alias,
                workspace
            );
        }
        if let Some(existing) = registry
            .peers
            .iter()
            .find(|peer| peer.workspace == workspace)
        {
            skipped.push(FleetLinkSkipped {
                alias: request.alias.clone(),
                reason: format!("workspace already linked as {:?}", existing.alias),
            });
            continue;
        }
        let (entry, updated) =
            link_connection(state, &request.alias, connection, DirectionArg::Peer)?;
        registry = updated;
        linked.push(link_outcome(&entry));
    }
    Ok((linked, skipped))
}

/// Auto-links manifest siblings that resolve to locally registered workspaces.
///
/// Existing aliases or workspaces are skipped, never overwritten. A stale or
/// unusable local workspace is reported as skipped instead of failing the join.
pub(super) fn auto_link_siblings(
    state: &Path,
    manifest: &FleetManifest,
    current_workspace: Option<&str>,
    local_workspaces: &[LocalWorkspace],
) -> Result<(Vec<FleetLinkOutcome>, Vec<FleetLinkSkipped>)> {
    let mut registry = list_peers(state)?;
    let mut auto_linked = Vec::new();
    let mut skipped = Vec::new();
    for service in &manifest.services {
        if current_workspace == Some(service.workspace.as_str()) {
            continue;
        }
        let Some(local) = local_workspaces
            .iter()
            .find(|workspace| workspace.workspace_id == service.workspace)
        else {
            continue;
        };
        if let Some(existing) = registry
            .peers
            .iter()
            .find(|peer| peer.alias == service.alias)
        {
            let reason = if existing.workspace == service.workspace {
                "already linked".to_string()
            } else {
                format!(
                    "alias already linked to a different workspace ({})",
                    existing.workspace
                )
            };
            skipped.push(FleetLinkSkipped {
                alias: service.alias.clone(),
                reason,
            });
            continue;
        }
        if let Some(existing) = registry
            .peers
            .iter()
            .find(|peer| peer.workspace == service.workspace)
        {
            skipped.push(FleetLinkSkipped {
                alias: service.alias.clone(),
                reason: format!("workspace already linked as {:?}", existing.alias),
            });
            continue;
        }
        match link_peer(
            state,
            &service.alias,
            &local.path,
            DirectionArg::Peer,
            Vec::new(),
            Vec::new(),
        ) {
            Ok((entry, updated)) => {
                registry = updated;
                auto_linked.push(link_outcome(&entry));
            }
            Err(error) => skipped.push(FleetLinkSkipped {
                alias: service.alias.clone(),
                reason: format!("could not link: {error:#}"),
            }),
        }
    }
    Ok((auto_linked, skipped))
}

fn upsert_service(manifest: &mut FleetManifest, service: FleetService) {
    match manifest
        .services
        .iter_mut()
        .find(|existing| existing.alias == service.alias)
    {
        Some(existing) => *existing = service,
        None => manifest.services.push(service),
    }
    manifest
        .services
        .sort_by(|left, right| left.alias.cmp(&right.alias));
}

/// Splits manifest services into materialized and virtual aliases.
pub(super) fn classify_services(
    manifest: &FleetManifest,
    local_workspace: Option<&str>,
    requested: &[String],
) -> (Vec<String>, Vec<String>) {
    let mut materialized = Vec::new();
    let mut virtual_services = Vec::new();
    for service in &manifest.services {
        let local = local_workspace == Some(service.workspace.as_str());
        if local || requested.iter().any(|alias| alias == &service.alias) {
            materialized.push(service.alias.clone());
        } else {
            virtual_services.push(service.alias.clone());
        }
    }
    (materialized, virtual_services)
}

fn fleet_status_view(
    manifest: &FleetManifest,
    local_workspace: Option<&str>,
    requested: &[String],
) -> FleetStatusView {
    let (materialized, virtual_services) = classify_services(manifest, local_workspace, requested);
    FleetStatusView {
        services: manifest
            .services
            .iter()
            .map(|service| FleetServiceView {
                alias: service.alias.clone(),
                workspace: service.workspace.clone(),
                materialized: materialized.contains(&service.alias),
            })
            .collect(),
        materialized,
        virtual_services,
    }
}

fn print_fleet_status(view: &FleetStatusView) {
    if view.services.is_empty() {
        println!("No fleet services. Run `feanorfs fleet init <fleet-id>` first.");
        return;
    }
    for service in &view.services {
        println!(
            "{}{}: workspace {}",
            service.alias,
            if service.materialized {
                " (materialized)"
            } else {
                " (virtual)"
            },
            service.workspace
        );
    }
}

fn print_join_links(result: &FleetJoinResult) {
    if !result.linked.is_empty() {
        println!(
            "Linked: {}",
            result
                .linked
                .iter()
                .map(|link| link.alias.as_str())
                .collect::<Vec<_>>()
                .join(", ")
        );
    }
    if !result.auto_linked.is_empty() {
        println!(
            "Auto-linked: {}",
            result
                .auto_linked
                .iter()
                .map(|link| link.alias.as_str())
                .collect::<Vec<_>>()
                .join(", ")
        );
    }
    for skip in &result.skipped {
        println!("Skipped {}: {}", skip.alias, skip.reason);
    }
}

fn read_manifest(manifest_file: &Path) -> Result<FleetManifest> {
    let bytes = std::fs::read(manifest_file)
        .with_context(|| format!("read fleet manifest {}", manifest_file.display()))?;
    ensure!(
        bytes.len() as u64 <= MAX_MANIFEST_FILE_BYTES,
        "fleet manifest exceeds {MAX_MANIFEST_FILE_BYTES} bytes"
    );
    serde_json::from_slice(&bytes).context("parse fleet manifest")
}

/// Dispatches one `feanorfs fleet` action.
pub async fn run_fleet(current_dir: &Path, action: FleetAction, json: bool) -> Result<()> {
    let state = fleet_state()?;
    match action {
        FleetAction::Init {
            fleet_id,
            signal_workspace,
        } => {
            let local = crate::cli::agent::control_workspace_root(current_dir)?;
            let config = load_config(&local).with_context(|| {
                format!(
                    "read workspace config under {} before initializing a fleet",
                    local.display()
                )
            })?;
            let mut manifest = load_fleet_manifest(&state)?;
            let existing = manifest
                .services
                .iter()
                .find(|service| service.alias == fleet_id)
                .cloned();
            let mut peers = existing
                .as_ref()
                .map(|service| service.peers.clone())
                .unwrap_or_default();
            if let Some(signal_workspace) = signal_workspace.as_deref() {
                ensure!(
                    is_valid_workspace_ref(signal_workspace),
                    "--signal-workspace is not a bounded opaque workspace reference"
                );
                upsert_service(
                    &mut manifest,
                    FleetService {
                        alias: SIGNAL_SERVICE_ALIAS.to_string(),
                        workspace: signal_workspace.to_string(),
                        capabilities: Vec::new(),
                        scope: Vec::new(),
                        peers: Vec::new(),
                    },
                );
                if !peers.iter().any(|peer| peer == SIGNAL_SERVICE_ALIAS) {
                    peers.push(SIGNAL_SERVICE_ALIAS.to_string());
                    peers.sort();
                }
            }
            upsert_service(
                &mut manifest,
                FleetService {
                    alias: fleet_id.clone(),
                    workspace: config.workspace_id.clone(),
                    capabilities: existing
                        .as_ref()
                        .map(|service| service.capabilities.clone())
                        .unwrap_or_default(),
                    scope: existing.map(|service| service.scope).unwrap_or_default(),
                    peers,
                },
            );
            save_fleet_manifest(&state, &manifest)?;
            record_peer_event(
                &state,
                PeerEventKind::ManifestUpdated,
                Some(&fleet_id),
                Some("fleet initialized"),
                now_ms(),
            )?;
            let view = fleet_status_view(&manifest, Some(&config.workspace_id), &[]);
            if json {
                return super::output_json(&view);
            }
            println!(
                "Fleet service {fleet_id} -> workspace {}.",
                config.workspace_id
            );
            print_fleet_status(&view);
            Ok(())
        }
        FleetAction::Join {
            manifest_file,
            materialize,
            link,
        } => {
            let manifest = read_manifest(&manifest_file)?;
            for alias in &materialize {
                ensure!(
                    manifest
                        .services
                        .iter()
                        .any(|service| &service.alias == alias),
                    "manifest has no service named {alias:?}"
                );
            }
            let requests = parse_links(&link)?;
            let (linked, mut skipped) = apply_explicit_links(&state, &requests)?;
            save_fleet_manifest(&state, &manifest)?;
            record_peer_event(
                &state,
                PeerEventKind::ManifestUpdated,
                None,
                Some("fleet manifest joined"),
                now_ms(),
            )?;
            let local = crate::cli::agent::control_workspace_root(current_dir)?;
            let local_workspace = load_config(&local).ok().map(|config| config.workspace_id);
            let local_workspaces = discover_local_workspaces();
            let (auto_linked, auto_skipped) = auto_link_siblings(
                &state,
                &manifest,
                local_workspace.as_deref(),
                &local_workspaces,
            )?;
            skipped.extend(auto_skipped);
            let result = FleetJoinResult {
                view: fleet_status_view(&manifest, local_workspace.as_deref(), &materialize),
                linked,
                auto_linked,
                skipped,
            };
            if json {
                return super::output_json(&result);
            }
            println!(
                "Imported {} fleet service(s); {} materialized, {} virtual.",
                manifest.services.len(),
                result.view.materialized.len(),
                result.view.virtual_services.len()
            );
            print_fleet_status(&result.view);
            print_join_links(&result);
            Ok(())
        }
        FleetAction::Status => {
            let manifest = load_fleet_manifest(&state)?;
            let local = crate::cli::agent::control_workspace_root(current_dir)?;
            let local_workspace = load_config(&local).ok().map(|config| config.workspace_id);
            let view = fleet_status_view(&manifest, local_workspace.as_deref(), &[]);
            if json {
                return super::output_json(&view);
            }
            print_fleet_status(&view);
            Ok(())
        }
    }
}
