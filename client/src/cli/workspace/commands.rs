use anyhow::Context as _;
use feanorfs_client::{
    list_recent_workspaces, load_config, load_global_config, save_global_config_secure, summary,
    unregister_workspace, ApiClient, GlobalConfig,
};
use serde::{Deserialize, Serialize};
use std::collections::BTreeSet;
use std::net::IpAddr;
use std::path::{Path, PathBuf};

use super::super::util::{
    acquire_token, copy_to_clipboard, initialize_local_mirror, initialize_new_mirror,
    invite_from_config, join_from_invite, link_existing_mirror, output_json, print_invite,
    probe_server_auth, read_password_hidden, resolve_server_url, truncate_password_for_display,
    HubConnection,
};

#[derive(Debug, Serialize)]
struct RetireResult {
    tombstone: Option<feanorfs_agent_core::workspace_state_registry::TombstoneRecord>,
    sweep: feanorfs_agent_core::workspace_state_registry::RetirementSweep,
}

pub(super) fn run_retire(
    path: Option<&str>,
    grace: Option<u64>,
    sweep: bool,
    json: bool,
) -> anyhow::Result<()> {
    if path.is_none() && !sweep {
        anyhow::bail!("a folder path or --sweep is required");
    }
    let tombstone = match path {
        Some(path) => {
            let grace_seconds = grace.unwrap_or(
                feanorfs_agent_core::workspace_state_registry::DEFAULT_RETIRE_GRACE_SECS,
            );
            Some(
                feanorfs_agent_core::workspace_state_registry::retire_workspace_state(
                    Path::new(path),
                    std::time::Duration::from_secs(grace_seconds),
                )?,
            )
        }
        None => None,
    };
    let sweep = feanorfs_agent_core::workspace_state_registry::sweep_retired_state()?;
    let result = RetireResult { tombstone, sweep };
    if json {
        println!("{}", serde_json::to_string(&result)?);
        return Ok(());
    }
    if let Some(tombstone) = &result.tombstone {
        if tombstone.quarantined {
            println!(
                "Retired workspace state slot {} and quarantined it immediately.",
                tombstone.slot
            );
        } else {
            println!(
                "Retired workspace state slot {} ({}s grace before quarantine).",
                tombstone.slot, tombstone.grace_seconds
            );
        }
    }
    if result.sweep.quarantined.is_empty()
        && result.sweep.deleted.is_empty()
        && result.sweep.retained.is_empty()
    {
        return Ok(());
    }
    for slot in &result.sweep.quarantined {
        println!("Quarantined expired retired state slot {slot}.");
    }
    for slot in &result.sweep.deleted {
        println!("Deleted verified retired state slot {slot}.");
    }
    for slot in &result.sweep.retained {
        println!("Retained state slot {slot} (held by live processes or unverified).");
    }
    Ok(())
}

#[derive(Debug, Serialize)]
struct IgnoreRulesResult {
    workspace: String,
    patterns: Vec<String>,
}

pub(super) async fn run_ignore(
    current_dir: &Path,
    pattern: Option<&str>,
    remove: bool,
    clear: bool,
    json: bool,
) -> anyhow::Result<()> {
    load_config(current_dir).context("open this command inside a mirrored folder")?;
    if clear && pattern.is_some() {
        anyhow::bail!("PATTERN cannot be used with --clear");
    }
    let policy = feanorfs_client::join_preflight::read_ignore_policy(current_dir)?;
    let mut patterns = policy
        .lines()
        .map(str::trim)
        .filter(|line| !line.is_empty() && !line.starts_with('#'))
        .map(ToOwned::to_owned)
        .collect::<BTreeSet<_>>();

    if clear {
        patterns.clear();
    } else if let Some(pattern) = pattern {
        let pattern = pattern.trim();
        if pattern.is_empty() || pattern.contains(['\r', '\n', '\0']) {
            anyhow::bail!("ignore pattern must be one non-empty text line");
        }
        if remove {
            patterns.remove(pattern);
        } else {
            patterns.insert(pattern.to_owned());
        }
    } else if remove {
        anyhow::bail!("--remove requires PATTERN");
    }

    if pattern.is_some() || clear {
        let mut content = patterns.iter().cloned().collect::<Vec<_>>().join("\n");
        if !content.is_empty() {
            content.push('\n');
        }
        feanorfs_client::join_preflight::write_ignore_policy(current_dir, &content).await?;
    }

    let result = IgnoreRulesResult {
        workspace: current_dir.display().to_string(),
        patterns: patterns.into_iter().collect(),
    };
    if json {
        return output_json(&result);
    }
    if result.patterns.is_empty() {
        println!("No custom ignore rules. FeanorFS still excludes its metadata and VCS internals.");
    } else {
        println!("Custom ignore rules for this folder:");
        for pattern in &result.patterns {
            println!("  {pattern}");
        }
    }
    println!("Rules are stored under ~/.feanorfs, outside the project.");
    Ok(())
}

#[derive(Debug, Serialize)]
struct StopResult {
    workspace: String,
    mirroring: bool,
    tray_registered: bool,
    files_preserved: bool,
    setup_preserved: bool,
    hub_preserved: bool,
}

pub(super) fn run_stop(
    current_dir: &Path,
    folder: Option<&Path>,
    json: bool,
) -> anyhow::Result<()> {
    let workspace = folder
        .unwrap_or(current_dir)
        .canonicalize()
        .with_context(|| {
            format!(
                "Workspace folder does not exist: {}",
                folder.unwrap_or(current_dir).display()
            )
        })?;
    load_config(&workspace).with_context(|| {
        format!(
            "{} is not a FeanorFS workspace; choose a mirrored folder",
            workspace.display()
        )
    })?;
    super::super::service::uninstall_for_workspace_stop(&workspace)?;
    unregister_workspace(&workspace)?;

    let result = StopResult {
        workspace: workspace.display().to_string(),
        mirroring: false,
        tray_registered: false,
        files_preserved: true,
        setup_preserved: true,
        hub_preserved: true,
    };
    if json {
        return output_json(&result);
    }

    println!("Stopped mirroring {}.", workspace.display());
    println!("Your files and encrypted FeanorFS setup were kept.");
    println!("Open this folder and run `feanorfs start` to resume.");
    println!("Remote encrypted snapshots and any private hub were left unchanged.");
    Ok(())
}

pub(super) async fn run_setup(
    current_dir: &Path,
    workspace: String,
    server_url: Option<String>,
    encryption_key: Option<String>,
    server_token: Option<String>,
    lan: bool,
    local: bool,
) -> anyhow::Result<()> {
    if local {
        return initialize_local_mirror(current_dir, workspace, encryption_key).await;
    }
    let url = match server_url {
        Some(u) if u.starts_with("http://") || u.starts_with("https://") => u,
        Some(u) => format!("https://{u}"),
        None => resolve_server_url(None, lan)?,
    };
    let final_token = acquire_token(&url, server_token).await?;
    initialize_new_mirror(
        current_dir,
        workspace,
        encryption_key,
        HubConnection {
            url,
            token: final_token,
            tls_ca_pem: None,
            relay: None,
            mesh: None,
        },
        true,
        false,
    )
    .await
}

pub(super) async fn run_attach(
    current_dir: &Path,
    workspace: String,
    encryption_key: String,
    server_url: Option<String>,
    server_token: Option<String>,
    lan: bool,
) -> anyhow::Result<()> {
    let url = match server_url {
        Some(u) if u.starts_with("http://") || u.starts_with("https://") => u,
        Some(u) => format!("https://{u}"),
        None => resolve_server_url(None, lan)?,
    };
    link_existing_mirror(
        current_dir,
        workspace,
        encryption_key,
        HubConnection {
            url,
            token: server_token,
            tls_ca_pem: None,
            relay: None,
            mesh: None,
        },
        false,
        false,
    )
    .await
}

pub(super) async fn run_connect(
    url: Option<String>,
    token: Option<String>,
    lan: bool,
) -> anyhow::Result<()> {
    let server_url = resolve_server_url(url, lan)?;
    let final_token = match token {
        Some(t) => Some(t),
        None => match probe_server_auth(&server_url).await {
            Ok(true) => Some(read_password_hidden("Server requires a token: ")?),
            Ok(false) => None,
            Err(e) => {
                tracing::warn!(
                    "Server auth probe failed for {}: {:?}. Saving without token.",
                    server_url,
                    e
                );
                None
            }
        },
    };
    let global = GlobalConfig {
        server_url: server_url.clone(),
        server_password: final_token.clone(),
        tls_ca_pem: None,
        relay: None,
        mesh: None,
    };
    save_global_config_secure(&global)?;
    println!("Connected to FeanorFS server at {server_url}");
    if final_token.is_some() {
        println!("  Server token: saved");
    }
    println!("\nNow run: feanorfs start");
    Ok(())
}

pub(super) async fn run_join_interactive(current_dir: &Path, lan: bool) -> anyhow::Result<()> {
    use std::io::{IsTerminal, Write};
    if !std::io::stdin().is_terminal() {
        anyhow::bail!("No invite provided. Pass fnr1-… or run: feanorfs start fnr1-…");
    }
    if lan {
        let url = resolve_server_url(None, true)?;
        println!("Discovered server at {url}. Paste an fnr1-… invite from the host machine.");
    } else {
        println!("Paste the fnr1-… invite from the host machine.");
        println!("For LAN discovery, re-run with: feanorfs start --lan");
    }
    print!("Invite: ");
    std::io::stdout().flush()?;
    let mut line = String::new();
    std::io::stdin().read_line(&mut line)?;
    let token = line.trim();
    if token.is_empty() {
        anyhow::bail!("No invite provided.");
    }
    join_from_invite(current_dir, token, true, false).await
}

pub(super) fn run_config(current_dir: &Path, show_key: bool) -> anyhow::Result<()> {
    if show_key {
        return run_show_key(current_dir);
    }
    match load_global_config() {
        Ok(g) => {
            println!("Global connection (~/.feanorfs/global.json):");
            println!("  Server:        {}", g.server_url);
            println!(
                "  Transport:     {}",
                transport_label(&g.server_url, g.tls_ca_pem.is_some())
            );
            println!(
                "  Server auth:   {}",
                if g.server_password.is_some() {
                    "enabled"
                } else {
                    "disabled"
                }
            );
            if g.relay.is_some() {
                println!("  Reachability:  opaque relay (inner TLS)");
            }
        }
        Err(_) => {
            println!("Global connection: not configured");
        }
    }
    println!();
    match load_config(current_dir) {
        Ok(c) => {
            println!("Workspace (private state under ~/.feanorfs):");
            println!("  Server:        {}", c.server_url);
            println!(
                "  Transport:     {}",
                transport_label(&c.server_url, c.tls_ca_pem.is_some())
            );
            println!("  Workspace ID:  {}", c.workspace_id);
            let e2ee_status = if c.encryption_password.is_some() {
                "enabled"
            } else {
                "disabled"
            };
            println!("  E2EE:          {e2ee_status}");
            if let Some(ref p) = c.encryption_password {
                println!("  E2EE key:      {}", truncate_password_for_display(p));
            }
            println!(
                "  Server auth:   {}",
                if c.server_password.is_some() {
                    "enabled"
                } else {
                    "disabled"
                }
            );
            if c.relay.is_some() {
                println!("  Reachability:  opaque relay (inner TLS)");
            }
            println!("\nFull key + invite: feanorfs config --key");
        }
        Err(_) => {
            println!("Workspace: not mirrored yet (run `feanorfs start` in this directory)");
        }
    }
    Ok(())
}

fn transport_label(server_url: &str, private_ca: bool) -> &'static str {
    if server_url.starts_with("https://") && private_ca {
        "HTTPS (private hub CA verified)"
    } else if server_url.starts_with("https://") {
        "HTTPS (system CA verified)"
    } else if server_url == feanorfs_client::LOCAL_HUB_URL {
        "in-process local hub"
    } else {
        "HTTP (not encrypted; use only behind TLS/VPN)"
    }
}

fn run_show_key(current_dir: &Path) -> anyhow::Result<()> {
    let config = load_config(current_dir)?;
    match config.encryption_password {
        Some(ref key) => {
            println!("{key}");
            copy_to_clipboard(key);
            eprintln!("\nCopied to clipboard.");
            if config.is_local_hub() {
                let hub_dir = config.hub_data_dir(current_dir)?;
                eprintln!(
                    "\nEmbedded local hub — invites are not portable. Run \
                     `feanorfs serve --data-dir {}` to share on the network.",
                    hub_dir.display()
                );
            } else if let Some(invite) = invite_from_config(&config) {
                print_invite(&invite)?;
            } else {
                eprintln!("\nOn another machine:");
                eprintln!(
                    "  feanorfs start --workspace {} --encryption-key {}",
                    config.workspace_id, key
                );
            }
        }
        None => {
            println!("No encryption key set for this workspace.");
        }
    }
    Ok(())
}

#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize)]
#[serde(rename_all = "snake_case")]
pub(super) enum DoctorCheckStatus {
    Ok,
    Info,
    Warning,
    Failure,
}

#[derive(Debug, Serialize)]
pub(super) struct DoctorCheck {
    name: &'static str,
    pub(super) status: DoctorCheckStatus,
    message: String,
    #[serde(skip_serializing_if = "Option::is_none")]
    action: Option<String>,
}

#[derive(Debug, Serialize)]
pub(super) struct DoctorResult {
    pub(super) ok: bool,
    pub(super) checks: Vec<DoctorCheck>,
}

impl DoctorResult {
    pub(super) fn new() -> Self {
        Self {
            ok: true,
            checks: Vec::new(),
        }
    }

    pub(super) fn add(
        &mut self,
        name: &'static str,
        status: DoctorCheckStatus,
        message: impl Into<String>,
        action: Option<&str>,
    ) {
        if status == DoctorCheckStatus::Failure {
            self.ok = false;
        }
        self.checks.push(DoctorCheck {
            name,
            status,
            message: message.into(),
            action: action.map(str::to_owned),
        });
    }
}

fn doctor_label(name: &str) -> &str {
    match name {
        "global_config" => "Global connection",
        "workspace_config" => "Workspace config",
        "e2ee" => "Encryption",
        "workspace_format" => "Workspace format",
        "automatic_sync" => "Automatic sync",
        "tray_registration" => "System tray",
        "private_hub" => "Private hub",
        "relay" => "Opaque relay",
        "server" => "Mirror connection",
        "remote_workspace" => "Remote workspace",
        "local_state" => "Local sync state",
        "executable_version" => "Executable version",
        "update_available" => "Release awareness",
        "live_reconciliation" => "Live agent reconciliation",
        "ipv6_reachable" => "IPv6 reachability",
        "upnp_mapping" => "NAT port mapping",
        "udp_punch_capable" => "UDP hole punch",
        _ => name,
    }
}

async fn run_mesh_checks(result: &mut DoctorResult) {
    let has_global_ipv6 = if_addrs::get_if_addrs().is_ok_and(|interfaces| {
        interfaces.iter().any(|interface| {
            matches!(
                interface.ip(),
                IpAddr::V6(address)
                    if !address.is_loopback()
                        && !address.is_unspecified()
                        && !address.is_unicast_link_local()
                        && address.segments()[0] & 0xfe00 != 0xfc00
            )
        })
    });
    if has_global_ipv6 {
        result.add(
            "ipv6_reachable",
            DoctorCheckStatus::Ok,
            "a global IPv6 address is available for direct candidates",
            None,
        );
    } else {
        result.add(
            "ipv6_reachable",
            DoctorCheckStatus::Info,
            "no global IPv6 address; direct IPv6 mesh candidates are unavailable",
            None,
        );
    }

    let lan = if_addrs::get_if_addrs().ok().and_then(|interfaces| {
        interfaces
            .iter()
            .find_map(|interface| match interface.ip() {
                IpAddr::V4(address)
                    if !address.is_loopback()
                        && !address.is_unspecified()
                        && address.is_private() =>
                {
                    Some(address)
                }
                _ => None,
            })
    });
    match lan {
        Some(lan) => {
            let probe_listener = tokio::net::TcpListener::bind("0.0.0.0:0").await.ok();
            let mapped = match probe_listener
                .as_ref()
                .map(tokio::net::TcpListener::local_addr)
            {
                Some(Ok(probe)) => {
                    let result = feanorfs_agent_core::mesh::map_tcp_port(
                        IpAddr::V4(lan),
                        probe.port(),
                        None,
                    )
                    .await;
                    if let Ok(candidate) = &result {
                        let _ =
                            feanorfs_agent_core::mesh::release_tcp_port(candidate.address().port())
                                .await;
                    }
                    result.is_ok()
                }
                _ => false,
            };
            drop(probe_listener);
            if mapped {
                result.add(
                    "upnp_mapping",
                    DoctorCheckStatus::Ok,
                    "the local gateway grants NAT port mappings",
                    None,
                );
            } else {
                result.add(
                    "upnp_mapping",
                    DoctorCheckStatus::Info,
                    "the gateway does not grant UPnP IGD mappings; punched paths still work when available",
                    None,
                );
            }
        }
        None => result.add(
            "upnp_mapping",
            DoctorCheckStatus::Info,
            "no private LAN interface is available for a NAT mapping probe",
            None,
        ),
    }

    match feanorfs_agent_core::mesh::discover_reflexive(None).await {
        Ok(_) => result.add(
            "udp_punch_capable",
            DoctorCheckStatus::Ok,
            "UDP traffic reaches the public internet; coordinated hole punching is possible",
            None,
        ),
        Err(_) => result.add(
            "udp_punch_capable",
            DoctorCheckStatus::Info,
            "STUN discovery failed; UDP hole punching is unavailable on this network",
            None,
        ),
    }
}

fn render_doctor(result: &DoctorResult) {
    println!("Running diagnostics...\n");
    for check in &result.checks {
        let prefix = match check.status {
            DoctorCheckStatus::Ok => "[OK]  ",
            DoctorCheckStatus::Info => "[INFO]",
            DoctorCheckStatus::Warning => "[WARN]",
            DoctorCheckStatus::Failure => "[FAIL]",
        };
        println!("{prefix} {}: {}", doctor_label(check.name), check.message);
        if let Some(action) = &check.action {
            println!("       Next: {action}");
        }
    }
    println!();
    if result.ok {
        println!("All essential checks passed.");
    } else {
        println!("FeanorFS needs attention. These checks did not change your working files.");
    }
}

fn global_config_is_present() -> bool {
    feanorfs_agent_core::global_state_root().is_ok_and(|root| root.join("global.json").is_file())
}

fn legacy_format_version() -> u32 {
    1
}

#[derive(Debug, Deserialize)]
struct WorkspaceFormatProbe {
    #[serde(default = "legacy_format_version")]
    format_version: u32,
}

#[derive(Debug, Serialize)]
pub(super) struct MigrationReport {
    pub(super) report_version: u32,
    pub(super) workspaces_checked: usize,
    pub(super) format_v1: usize,
    pub(super) format_v2: usize,
    pub(super) format_v3: usize,
    pub(super) unsupported_format: usize,
    pub(super) unreadable_or_missing: usize,
    pub(super) recent_registry_readable: bool,
    pub(super) legacy_xor_retirement_ready: bool,
}

impl Default for MigrationReport {
    fn default() -> Self {
        Self {
            report_version: 1,
            workspaces_checked: 0,
            format_v1: 0,
            format_v2: 0,
            format_v3: 0,
            unsupported_format: 0,
            unreadable_or_missing: 0,
            recent_registry_readable: false,
            legacy_xor_retirement_ready: false,
        }
    }
}

impl MigrationReport {
    fn observe(&mut self, workspace: &Path) {
        self.workspaces_checked += 1;
        let Ok(config_path) = feanorfs_agent_core::ensure_workspace_state(workspace)
            .map(|state| state.join("config.json"))
        else {
            self.unreadable_or_missing += 1;
            return;
        };
        let Ok(content) = std::fs::read_to_string(config_path) else {
            self.unreadable_or_missing += 1;
            return;
        };
        let Ok(probe) = serde_json::from_str::<WorkspaceFormatProbe>(&content) else {
            self.unreadable_or_missing += 1;
            return;
        };
        match probe.format_version {
            1 => self.format_v1 += 1,
            2 => self.format_v2 += 1,
            3 => self.format_v3 += 1,
            _ => self.unsupported_format += 1,
        }
    }

    fn finish(&mut self) {
        self.legacy_xor_retirement_ready = self.recent_registry_readable
            && self.workspaces_checked > 0
            && self.format_v1 == 0
            && self.unsupported_format == 0
            && self.unreadable_or_missing == 0;
    }
}

fn normalized_workspace_path(path: &Path) -> PathBuf {
    path.canonicalize().unwrap_or_else(|_| path.to_path_buf())
}

pub(super) fn collect_migration_report_from(
    current_dir: &Path,
    recent: Option<&feanorfs_client::RecentWorkspacesResult>,
    recent_registry_readable: bool,
) -> MigrationReport {
    let mut workspaces = BTreeSet::new();
    if let Some(recent) = recent {
        workspaces.extend(
            recent
                .workspaces
                .iter()
                .map(|entry| normalized_workspace_path(Path::new(&entry.path))),
        );
    }
    if feanorfs_agent_core::workspace_is_configured(current_dir) {
        workspaces.insert(normalized_workspace_path(current_dir));
    }

    let mut report = MigrationReport {
        recent_registry_readable,
        ..MigrationReport::default()
    };
    for workspace in workspaces {
        report.observe(&workspace);
    }
    report.finish();
    report
}

fn collect_migration_report(current_dir: &Path) -> MigrationReport {
    match list_recent_workspaces() {
        Ok(recent) => collect_migration_report_from(current_dir, Some(&recent), true),
        Err(_) => collect_migration_report_from(current_dir, None, false),
    }
}

fn render_migration_report(report: &MigrationReport) {
    println!("Migration report (aggregate only; no workspace details):\n");
    println!("Workspaces checked:          {}", report.workspaces_checked);
    println!("Format v1:                  {}", report.format_v1);
    println!("Format v2:                  {}", report.format_v2);
    println!("Format v3:                  {}", report.format_v3);
    println!("Unsupported format:         {}", report.unsupported_format);
    println!(
        "Unreadable or missing:      {}",
        report.unreadable_or_missing
    );
    println!(
        "Recent registry readable:  {}",
        if report.recent_registry_readable {
            "yes"
        } else {
            "no"
        }
    );
    println!();
    if report.legacy_xor_retirement_ready {
        println!("This local profile is ready to contribute legacy-XOR retirement evidence.");
    } else if report.workspaces_checked == 0 {
        println!("No configured workspace evidence was found on this profile.");
    } else {
        println!("This local profile is not ready for legacy-XOR retirement.");
        println!(
            "Run `feanorfs migrate` in legacy workspaces. Reconnect offline folders, or use Remove Unavailable Folders… in the tray for entries you intentionally removed, then rerun this report."
        );
    }
    println!(
        "Removing legacy decryption still requires aggregate field evidence across deployments."
    );
}

pub(super) fn run_migration_report(current_dir: &Path, json: bool) -> anyhow::Result<()> {
    let report = collect_migration_report(current_dir);
    if json {
        output_json(&report)
    } else {
        render_migration_report(&report);
        Ok(())
    }
}

fn registered_program_paths(_current_dir: &Path) -> Vec<std::path::PathBuf> {
    // The single supervisor job is the only registered background executable
    // in the new model; per-workspace/hub/tray markers are legacy artifacts
    // removed by migration and must never influence the version check.
    let mut paths = Vec::new();
    if let Ok(root) = feanorfs_agent_core::global_state_root() {
        paths.extend(
            super::super::util::read_service_identity(&root.join("supervisor-service-program"))
                .into_iter()
                .map(std::path::PathBuf::from),
        );
    }
    paths
}

const EXECUTABLE_VERSION_TIMEOUT: std::time::Duration = std::time::Duration::from_secs(3);

pub(super) async fn executable_version_with_timeout(
    program: &std::path::Path,
    timeout: std::time::Duration,
) -> Option<semver::Version> {
    let mut command = tokio::process::Command::new(program);
    command.arg("--version").kill_on_drop(true);
    let output = tokio::time::timeout(timeout, command.output())
        .await
        .ok()?
        .ok()?;
    if !output.status.success() {
        return None;
    }
    let stdout = String::from_utf8_lossy(&output.stdout);
    let token = stdout.split_whitespace().nth(1)?;
    semver::Version::parse(token).ok()
}

pub(super) async fn executable_version(program: &std::path::Path) -> Option<semver::Version> {
    executable_version_with_timeout(program, EXECUTABLE_VERSION_TIMEOUT).await
}

async fn check_executable_versions(result: &mut DoctorResult, current_dir: &Path) {
    let programs = registered_program_paths(current_dir);
    if programs.is_empty() {
        result.add(
            "executable_version",
            DoctorCheckStatus::Info,
            "no background jobs registered; nothing to compare",
            None,
        );
        return;
    }
    let own = env!("CARGO_PKG_VERSION");
    let mut divergent = Vec::new();
    for program in programs {
        match executable_version(&program).await {
            Some(version) if version.to_string() != own => {
                divergent.push(format!("{} runs {}", program.display(), version));
            }
            Some(_) => {}
            None => divergent.push(format!(
                "{} does not report a version within {} seconds",
                program.display(),
                EXECUTABLE_VERSION_TIMEOUT.as_secs()
            )),
        }
    }
    if divergent.is_empty() {
        result.add(
            "executable_version",
            DoctorCheckStatus::Ok,
            format!("all registered background-job executables report this version ({own})"),
            None,
        );
    } else {
        result.add(
            "executable_version",
            DoctorCheckStatus::Failure,
            format!(
                "registered background-job executables report mixed versions: {}",
                divergent.join("; ")
            ),
            Some("Run `feanorfs start <folder>` (or `feanorfs service refresh-installation`) to move every login job and running process to one executable version."),
        );
    }
}

/// Surfaces the last throttled update check without making a network request.
fn check_release_awareness(result: &mut DoctorResult) {
    match super::super::update::last_periodic_result() {
        Some(check) => match check.status {
            super::super::update::UpdateStatus::UpdateAvailable => result.add(
                "update_available",
                DoctorCheckStatus::Warning,
                format!(
                    "FeanorFS {} is available; this computer has {}",
                    check.latest_version, check.current_version
                ),
                Some("Run `feanorfs update` or open the verified release page."),
            ),
            _ => result.add(
                "update_available",
                DoctorCheckStatus::Ok,
                format!(
                    "FeanorFS {} is the latest checked stable release",
                    check.current_version
                ),
                None,
            ),
        },
        None => result.add(
            "update_available",
            DoctorCheckStatus::Info,
            "no periodic release check has completed on this machine yet",
            None,
        ),
    }
}

pub(super) async fn run_doctor(current_dir: &Path, json: bool) -> anyhow::Result<()> {
    use super::super::service::BackgroundStatus;

    let mut result = DoctorResult::new();
    check_release_awareness(&mut result);
    run_mesh_checks(&mut result).await;
    if global_config_is_present() {
        match load_global_config() {
            Ok(global) => result.add(
                "global_config",
                DoctorCheckStatus::Ok,
                format!("default mirror is {}", global.server_url),
                None,
            ),
            Err(error) => result.add(
                "global_config",
                DoctorCheckStatus::Failure,
                format!("saved connection settings could not be read ({error})"),
                Some("Run `feanorfs start <server-or-invite> <folder>` to repair the saved connection."),
            ),
        }
    } else {
        result.add(
            "global_config",
            DoctorCheckStatus::Info,
            "no default mirror is saved; workspace-specific settings can still work",
            None,
        );
    }

    let config = match load_config(current_dir) {
        Ok(config) => config,
        Err(error) => {
            let config_exists = feanorfs_agent_core::workspace_is_configured(current_dir);
            result.add(
                "workspace_config",
                DoctorCheckStatus::Failure,
                if config_exists {
                    format!("saved workspace settings could not be read ({error})")
                } else {
                    "this folder is not being mirrored".into()
                },
                Some("Run `feanorfs start` in the folder. Existing files will be kept."),
            );
            if json {
                return output_json(&result);
            }
            render_doctor(&result);
            return Ok(());
        }
    };

    result.add(
        "workspace_config",
        DoctorCheckStatus::Ok,
        format!(
            "workspace {} is configured for {}",
            config.workspace_id, config.server_url
        ),
        None,
    );
    if config.encryption_password.is_some() {
        result.add(
            "e2ee",
            DoctorCheckStatus::Ok,
            "end-to-end encryption is enabled",
            None,
        );
    } else {
        result.add(
            "e2ee",
            DoctorCheckStatus::Failure,
            "no workspace encryption key is available; do not sync this folder",
            Some("Re-link the folder with its invite or explicit encryption key."),
        );
    }
    if config.format_version >= 3 {
        result.add(
            "workspace_format",
            DoctorCheckStatus::Ok,
            "encrypted Merkle snapshots are enabled",
            None,
        );
    } else {
        result.add(
            "workspace_format",
            DoctorCheckStatus::Warning,
            format!("legacy format {} is still in use", config.format_version),
            Some("Run `feanorfs migrate` before using an untrusted mirror."),
        );
    }

    match super::super::service::status_for_workspace(current_dir) {
        Ok(BackgroundStatus::Running) => result.add(
            "automatic_sync",
            DoctorCheckStatus::Ok,
            "running and configured to restart at login",
            None,
        ),
        Ok(BackgroundStatus::Stopped) => result.add(
            "automatic_sync",
            DoctorCheckStatus::Failure,
            "stopped; local files and encrypted setup are unchanged",
            Some("Run `feanorfs start` to resume automatic mirroring."),
        ),
        Ok(BackgroundStatus::NotInstalled) => result.add(
            "automatic_sync",
            DoctorCheckStatus::Failure,
            "not installed; one-shot syncs work, but changes will not follow you automatically",
            Some("Run `feanorfs start` to enable automatic mirroring."),
        ),
        Err(error) => result.add(
            "automatic_sync",
            DoctorCheckStatus::Failure,
            format!("status could not be read ({error})"),
            Some("Run `feanorfs start`; if this persists, check user service permissions."),
        ),
    }

    match list_recent_workspaces() {
        Ok(recent) => {
            let canonical = current_dir
                .canonicalize()
                .unwrap_or_else(|_| current_dir.to_path_buf())
                .to_string_lossy()
                .into_owned();
            if recent
                .workspaces
                .iter()
                .any(|workspace| workspace.path == canonical)
            {
                result.add(
                    "tray_registration",
                    DoctorCheckStatus::Ok,
                    "this folder is available in the workspace switcher",
                    None,
                );
            } else {
                result.add(
                    "tray_registration",
                    DoctorCheckStatus::Warning,
                    "this folder is not listed in the system tray",
                    Some("Run `feanorfs start` to register it again."),
                );
            }
        }
        Err(error) => result.add(
            "tray_registration",
            DoctorCheckStatus::Warning,
            format!("recent workspace state could not be read ({error})"),
            Some("Back up and repair `~/.feanorfs/recent.json`, then run `feanorfs start`."),
        ),
    }

    check_executable_versions(&mut result, current_dir).await;

    match super::super::hub_service::status_for_workspace(&config) {
        Ok(Some(super::super::hub_service::HubStatus::Running)) => result.add(
            "private_hub",
            DoctorCheckStatus::Ok,
            "running and configured to restart at login",
            None,
        ),
        Ok(Some(super::super::hub_service::HubStatus::Stopped)) => result.add(
            "private_hub",
            DoctorCheckStatus::Failure,
            "stopped; local files and encrypted hub data are unchanged",
            Some("Run `feanorfs start --host` to restart the private hub."),
        ),
        Ok(Some(super::super::hub_service::HubStatus::NotInstalled)) => result.add(
            "private_hub",
            DoctorCheckStatus::Failure,
            "not installed at login; other computers cannot rely on this host",
            Some("Run `feanorfs start --host` to restore the private hub service."),
        ),
        Ok(None) if config.is_local_hub() => result.add(
            "private_hub",
            DoctorCheckStatus::Info,
            "this workspace uses an embedded local-only hub",
            None,
        ),
        Ok(None) => result.add(
            "private_hub",
            DoctorCheckStatus::Info,
            "this computer does not own the workspace hub",
            None,
        ),
        Err(error) => result.add(
            "private_hub",
            DoctorCheckStatus::Failure,
            format!("lifecycle status could not be read ({error})"),
            Some("Run `feanorfs start --host`; existing encrypted hub data will be reused."),
        ),
    }

    if config.relay.is_some() {
        match probe_opaque_relay(current_dir, &config).await {
            Ok(()) => result.add(
                "relay",
                DoctorCheckStatus::Ok,
                "reachable with hub authentication protected inside inner TLS",
                None,
            ),
            Err(error) => result.add(
                "relay",
                DoctorCheckStatus::Failure,
                format!("the inner-TLS tunnel could not reach the hub ({error})"),
                Some("Check the relay service, then run `feanorfs start --relay <URL>` on the hub computer."),
            ),
        }
    }

    match crate::open_api_client(current_dir, &config).await {
        Ok(api) => match api.get_workspaces().await {
            Ok(workspaces) => {
                result.add(
                    "server",
                    DoctorCheckStatus::Ok,
                    "the encrypted mirror is reachable and authenticated",
                    None,
                );
                if workspaces.contains(&config.workspace_id) {
                    result.add(
                        "remote_workspace",
                        DoctorCheckStatus::Ok,
                        "the workspace is present on the mirror",
                        None,
                    );
                } else {
                    result.add(
                        "remote_workspace",
                        DoctorCheckStatus::Info,
                        "the workspace has not published legacy file rows; format-v3 heads may still be healthy",
                        Some("Run `feanorfs status` for the authoritative encrypted-tree comparison."),
                    );
                }
            }
            Err(error) => result.add(
                "server",
                DoctorCheckStatus::Failure,
                format!("the encrypted mirror could not be reached ({error}); local files were not changed"),
                Some("Check the network, then run `feanorfs start` to retry and repair lifecycle services."),
            ),
        },
        Err(error) => result.add(
            "server",
            DoctorCheckStatus::Failure,
            format!("secure connection settings could not be opened ({error}); local files were not changed"),
            Some("Re-link with the original invite so TLS trust and credentials can be restored."),
        ),
    }

    // Fixed, secret-free live-reconciliation health: aggregate the bounded
    // controller status files; never scan worktree contents.
    match super::super::agent_live::live_reconciliation_health(current_dir) {
        Ok(health) if health.agents_live > 0 => {
            if health.agents_attention > 0 {
                result.add(
                    "live_reconciliation",
                    DoctorCheckStatus::Warning,
                    format!(
                        "{} active agent(s) need attention; {} settled",
                        health.agents_attention,
                        health.agents_live.saturating_sub(health.agents_attention)
                    ),
                    Some("Run `feanorfs agent status <name>` and resolve conflicts explicitly with `feanorfs conflicts keep`."),
                );
            } else if health.agents_offline > 0 {
                result.add(
                    "live_reconciliation",
                    DoctorCheckStatus::Warning,
                    format!(
                        "{} active agent(s) are retryably offline with local work preserved",
                        health.agents_offline
                    ),
                    None,
                );
            } else {
                result.add(
                    "live_reconciliation",
                    DoctorCheckStatus::Ok,
                    format!(
                        "{} active agent(s) are continuously reconciled",
                        health.agents_live
                    ),
                    None,
                );
            }
        }
        _ => {
            result.add(
                "live_reconciliation",
                DoctorCheckStatus::Info,
                "no active agents are being continuously reconciled",
                Some("Launch one with `feanorfs agent run <name> -- <command>` or enable its configured runner."),
            );
        }
    }

    match crate::open_client_db(current_dir).await {
        Ok(_) => result.add(
            "local_state",
            DoctorCheckStatus::Ok,
            "local sync state is readable",
            None,
        ),
        Err(error) => result.add(
            "local_state",
            DoctorCheckStatus::Failure,
            format!(
                "local sync state could not be opened ({error}); working files were not changed"
            ),
            Some("Back up the folder and repair `.feanorfs` permissions before syncing."),
        ),
    }

    if json {
        output_json(&result)
    } else {
        render_doctor(&result);
        Ok(())
    }
}

async fn probe_opaque_relay(
    current_dir: &Path,
    config: &feanorfs_client::Config,
) -> anyhow::Result<()> {
    let relay = config
        .relay
        .as_ref()
        .context("workspace relay configuration is missing")?;
    feanorfs_agent_core::tunnel::validate_config(relay)?;
    let mut probe = config.clone();
    if super::super::hub_service::owns_workspace(config) {
        let invite = invite_from_config(config).context("workspace has no E2EE key")?;
        probe.server_url = super::super::hub_service::portable_invite(invite).server_url;
    }
    let api = feanorfs_client::open_relay_api_client(current_dir, &probe).await?;
    tokio::time::timeout(std::time::Duration::from_secs(6), api.get_workspaces())
        .await
        .context("opaque relay probe timed out")??;
    Ok(())
}

pub(super) async fn run_workspaces(
    current_dir: &Path,
    json: bool,
    server_url: Option<String>,
) -> anyhow::Result<()> {
    let (url, srv_pass) = if let Some(u) = server_url {
        (u, None)
    } else {
        let config = load_config(current_dir)?;
        (config.server_url, config.server_password)
    };
    let api = ApiClient::new(&url, srv_pass.as_deref());
    if !json {
        println!("Querying workspaces from server at {url}...");
    }
    let workspaces = api.get_workspaces().await?;
    if json {
        output_json(&workspaces)?;
    } else if workspaces.is_empty() {
        println!("No active workspaces found on the server.");
    } else {
        println!("\nActive Workspaces:");
        for w in workspaces {
            println!("  * {w}");
        }
    }
    Ok(())
}

pub(super) async fn run_summary(
    current_dir: &Path,
    json: bool,
    summarize: bool,
    no_remember: bool,
) -> anyhow::Result<()> {
    let password = load_config(current_dir)
        .ok()
        .and_then(|c| c.encryption_password);
    let db = crate::open_client_db(current_dir).await?;
    let result = summary::diff_since_last_session(current_dir, &db, password.as_deref()).await?;
    if !no_remember {
        summary::commit_session_marker(current_dir, &db, password.as_deref()).await?;
    }
    if json {
        output_json(&result)?;
    } else if summarize {
        let rendered = summary::render_via_summary_tool(&result)?;
        println!("{rendered}");
    } else {
        let rendered = summary::render_via_summary_tool(&result);
        match rendered {
            Ok(s) => println!("{s}"),
            Err(e) => {
                eprintln!("Summary tool error: {e}");
                output_json(&result)?;
            }
        }
    }
    Ok(())
}
