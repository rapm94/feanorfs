//! Agent-host integration: MCP registration, the shipped collaboration skill,
//! and optional coordination hooks for Claude Code, Codex, Gemini, OpenCode,
//! and Cursor.
//!
//! `hosts` owns detection and MCP/skill installation; `hooks` owns the
//! guard/claim/done hook files and the fleet context they inject.

mod hooks;
mod hosts;

#[cfg(test)]
mod tests;

use anyhow::{bail, Context, Result};
use clap::{Parser, Subcommand};
use serde::Serialize;
use std::io::Write as _;
use std::path::{Path, PathBuf};

use hooks::{hook_settings_path, install_guard_hook, remove_guard_hook};
use hosts::{
    check_mcp_registered, check_skill_installed, install_host_integration, is_root_context,
    resolve_feanorfs_executable, uninstall_host_integration, HostPaths,
};

pub(crate) use hooks::format_fleet_hook_context;

#[derive(Parser)]
pub struct IntegrateCli {
    #[command(subcommand)]
    action: Option<IntegrateSubcommand>,

    /// Host to target (claude, cursor, gemini, opencode, codex; all detected when omitted)
    #[arg(long, global = true)]
    host: Option<String>,

    /// Configure for explicit project/workspace scope instead of global user scope.
    #[arg(long, global = true, value_name = "PATH")]
    project: Option<PathBuf>,

    /// Overwrite conflicting user-owned entries instead of skipping them.
    #[arg(long, global = true)]
    force: bool,

    /// Also register `feanorfs agent guard --hook` as a PreToolUse hook so
    /// edits inside another agent's accepted scope are blocked before they
    /// happen (Claude Code and Codex; opt-in).
    #[arg(long, global = true)]
    guard_hook: bool,

    /// Like `--guard-hook`, but the hook also claims scope before each new
    /// path and a Stop hook finishes the work, so agents spend no turns on
    /// coordination. Needs a coordinator (`feanorfs agent coordinate`).
    #[arg(long, global = true)]
    auto_claim: bool,
}

#[derive(Subcommand, Clone, Copy, PartialEq, Eq)]
enum IntegrateSubcommand {
    /// Detect supported hosts and install FeanorFS MCP + skill (default action)
    Install,
    /// List supported hosts, detection state, and configuration status
    Status,
    /// Remove FeanorFS MCP registration and installed skills
    Uninstall,
}

#[derive(Clone, Copy, Serialize)]
#[serde(rename_all = "snake_case")]
enum HostKind {
    Claude,
    Cursor,
    Gemini,
    OpenCode,
    Codex,
}

impl HostKind {
    const ALL: &'static [HostKind] = &[
        HostKind::Claude,
        HostKind::Cursor,
        HostKind::Gemini,
        HostKind::OpenCode,
        HostKind::Codex,
    ];

    fn id(self) -> &'static str {
        match self {
            HostKind::Claude => "claude",
            HostKind::Cursor => "cursor",
            HostKind::Gemini => "gemini",
            HostKind::OpenCode => "opencode",
            HostKind::Codex => "codex",
        }
    }

    fn display_name(self) -> &'static str {
        match self {
            HostKind::Claude => "Claude Desktop / Code",
            HostKind::Cursor => "Cursor",
            HostKind::Gemini => "Gemini / Antigravity",
            HostKind::OpenCode => "OpenCode",
            HostKind::Codex => "Codex",
        }
    }

    fn parse(s: &str) -> Option<HostKind> {
        match s.to_ascii_lowercase().as_str() {
            "claude" | "claude-desktop" | "claude-code" => Some(HostKind::Claude),
            "cursor" => Some(HostKind::Cursor),
            "gemini" | "antigravity" => Some(HostKind::Gemini),
            "opencode" => Some(HostKind::OpenCode),
            "codex" => Some(HostKind::Codex),
            _ => None,
        }
    }
}

#[derive(Serialize)]
#[serde(rename_all = "snake_case")]
enum IntegrationStatus {
    NotDetected,
    Configured,
    PartiallyConfigured,
    NotConfigured,
    Conflict,
}

#[derive(Serialize)]
struct HostReport {
    host: HostKind,
    name: String,
    detected: bool,
    mcp_config_path: PathBuf,
    mcp_registered: bool,
    skill_path: PathBuf,
    skill_installed: bool,
    status: IntegrationStatus,
    #[serde(skip_serializing_if = "Option::is_none")]
    conflict_message: Option<String>,
}

#[derive(Serialize)]
struct IntegrationReport {
    scope: String,
    hosts: Vec<HostReport>,
    installed: Vec<String>,
    removed: Vec<String>,
    conflicts: Vec<String>,
    warnings: Vec<String>,
}

struct EnvironmentContext {
    home_dir: PathBuf,
    config_dir: PathBuf,
    #[cfg(target_os = "windows")]
    app_data_dir: PathBuf,
}

impl EnvironmentContext {
    fn real() -> Result<Self> {
        let home_dir = if let Some(custom) = std::env::var_os("FEANORFS_HOME") {
            PathBuf::from(custom)
        } else if let Some(home) =
            std::env::var_os("HOME").or_else(|| std::env::var_os("USERPROFILE"))
        {
            PathBuf::from(home)
        } else {
            bail!("could not resolve user home directory (HOME or USERPROFILE not set)");
        };

        let config_dir = std::env::var_os("XDG_CONFIG_HOME")
            .map(PathBuf::from)
            .unwrap_or_else(|| home_dir.join(".config"));

        #[cfg(target_os = "windows")]
        let app_data_dir = std::env::var_os("APPDATA")
            .map(PathBuf::from)
            .unwrap_or_else(|| home_dir.join("AppData").join("Roaming"));

        Ok(Self {
            home_dir,
            config_dir,
            #[cfg(target_os = "windows")]
            app_data_dir,
        })
    }

    #[cfg(test)]
    fn mock(root: &Path) -> Self {
        Self {
            home_dir: root.to_path_buf(),
            config_dir: root.join(".config"),
            #[cfg(target_os = "windows")]
            app_data_dir: root.join("AppData"),
        }
    }
}

pub(super) async fn run(_current_dir: &Path, cli: IntegrateCli, json: bool) -> Result<()> {
    let action = cli.action.unwrap_or(IntegrateSubcommand::Install);
    let env = EnvironmentContext::real()?;

    if cli.project.is_none() && is_root_context() && action != IntegrateSubcommand::Status {
        bail!("Refusing to configure user agent hosts from root package-manager context; run `feanorfs integrate` as an ordinary user.");
    }

    let target_hosts = if let Some(ref host_str) = cli.host {
        let Some(host) = HostKind::parse(host_str) else {
            bail!("Unsupported host '{host_str}'. Supported hosts are: claude, cursor, gemini, opencode, codex.");
        };
        vec![host]
    } else {
        HostKind::ALL.to_vec()
    };

    let exe_path = resolve_feanorfs_executable()?;
    let scope_label = if let Some(ref p) = cli.project {
        format!("project ({})", p.display())
    } else {
        "global (user)".to_string()
    };

    let mut report = IntegrationReport {
        scope: scope_label,
        hosts: Vec::new(),
        installed: Vec::new(),
        removed: Vec::new(),
        conflicts: Vec::new(),
        warnings: Vec::new(),
    };

    for host in target_hosts {
        let paths = HostPaths::for_host(host, &env, cli.project.as_deref());
        let detected = cli.project.is_some() || paths.is_detected(host);

        match action {
            IntegrateSubcommand::Status => {
                let mcp_reg_res = check_mcp_registered(&paths);
                let skill_inst = check_skill_installed(&paths);
                let (mcp_registered, conflict_msg) = match mcp_reg_res {
                    Ok(registered) => (registered, None),
                    Err(conflict) => (false, Some(conflict)),
                };

                let status = if !detected {
                    IntegrationStatus::NotDetected
                } else if conflict_msg.is_some() {
                    IntegrationStatus::Conflict
                } else if mcp_registered && skill_inst {
                    IntegrationStatus::Configured
                } else if mcp_registered || skill_inst {
                    IntegrationStatus::PartiallyConfigured
                } else {
                    IntegrationStatus::NotConfigured
                };

                report.hosts.push(HostReport {
                    host,
                    name: host.display_name().to_string(),
                    detected,
                    mcp_config_path: paths.mcp_config_path,
                    mcp_registered,
                    skill_path: paths.skill_dir.join("feanorfs-collaboration"),
                    skill_installed: skill_inst,
                    status,
                    conflict_message: conflict_msg,
                });
            }
            IntegrateSubcommand::Install => {
                if !detected && cli.host.is_none() {
                    report.hosts.push(HostReport {
                        host,
                        name: host.display_name().to_string(),
                        detected: false,
                        mcp_config_path: paths.mcp_config_path,
                        mcp_registered: false,
                        skill_path: paths.skill_dir.join("feanorfs-collaboration"),
                        skill_installed: false,
                        status: IntegrationStatus::NotDetected,
                        conflict_message: None,
                    });
                    continue;
                }

                let installed = install_host_integration(&paths, &exe_path, cli.force)
                    .await
                    .and_then(|done| {
                        let hooks = hook_settings_path(host, &env, cli.project.as_deref());
                        if let Some(hooks) = hooks.filter(|_| cli.guard_hook || cli.auto_claim) {
                            install_guard_hook(&hooks, &exe_path, cli.auto_claim)?;
                            report
                                .installed
                                .push(format!("{}: Guard hook=true", host.id()));
                        }
                        Ok(done)
                    });
                match installed {
                    Ok((mcp_done, skill_done)) => {
                        let configured_str =
                            format!("{}: MCP={}, Skill={}", host.id(), mcp_done, skill_done);
                        report.installed.push(configured_str);
                        report.hosts.push(HostReport {
                            host,
                            name: host.display_name().to_string(),
                            detected: true,
                            mcp_config_path: paths.mcp_config_path,
                            mcp_registered: true,
                            skill_path: paths.skill_dir.join("feanorfs-collaboration"),
                            skill_installed: true,
                            status: IntegrationStatus::Configured,
                            conflict_message: None,
                        });
                    }
                    Err(err) => {
                        let err_msg = err.to_string();
                        report.conflicts.push(format!("{}: {err_msg}", host.id()));
                        report.hosts.push(HostReport {
                            host,
                            name: host.display_name().to_string(),
                            detected: true,
                            mcp_config_path: paths.mcp_config_path,
                            mcp_registered: false,
                            skill_path: paths.skill_dir.join("feanorfs-collaboration"),
                            skill_installed: false,
                            status: IntegrationStatus::Conflict,
                            conflict_message: Some(err_msg),
                        });
                    }
                }
            }
            IntegrateSubcommand::Uninstall => {
                if let Some(hooks) = hook_settings_path(host, &env, cli.project.as_deref()) {
                    match remove_guard_hook(&hooks) {
                        Ok(true) => report
                            .removed
                            .push(format!("{}: Guard hook=true", host.id())),
                        Ok(false) => {}
                        Err(err) => report
                            .warnings
                            .push(format!("{}: failed to remove guard hook: {err}", host.id())),
                    }
                }
                if !detected
                    && !paths.mcp_config_path.exists()
                    && !paths.skill_dir.join("feanorfs-collaboration").exists()
                {
                    continue;
                }

                match uninstall_host_integration(&paths).await {
                    Ok((mcp_removed, skill_removed)) => {
                        if mcp_removed || skill_removed {
                            report.removed.push(format!(
                                "{}: MCP={}, Skill={}",
                                host.id(),
                                mcp_removed,
                                skill_removed
                            ));
                        }
                        report.hosts.push(HostReport {
                            host,
                            name: host.display_name().to_string(),
                            detected,
                            mcp_config_path: paths.mcp_config_path,
                            mcp_registered: false,
                            skill_path: paths.skill_dir.join("feanorfs-collaboration"),
                            skill_installed: false,
                            status: IntegrationStatus::NotConfigured,
                            conflict_message: None,
                        });
                    }
                    Err(err) => {
                        report
                            .warnings
                            .push(format!("{}: failed uninstall: {err}", host.id()));
                    }
                }
            }
        }
    }

    if json {
        println!("{}", serde_json::to_string_pretty(&report)?);
    } else {
        print_human_report(&report, action);
    }

    Ok(())
}

fn print_human_report(report: &IntegrationReport, action: IntegrateSubcommand) {
    match action {
        IntegrateSubcommand::Status => {
            println!("FeanorFS Agent Integrations ({})", report.scope);
            println!("------------------------------------------------------------");
            for h in &report.hosts {
                let status_str = match h.status {
                    IntegrationStatus::NotDetected => "not detected",
                    IntegrationStatus::Configured => "configured (MCP + skill)",
                    IntegrationStatus::PartiallyConfigured => "partially configured",
                    IntegrationStatus::NotConfigured => "detected (not configured)",
                    IntegrationStatus::Conflict => "conflict",
                };
                println!("{:<24} {:<24}", h.name, status_str);
                if let Some(ref msg) = h.conflict_message {
                    println!("  Warning: {msg}");
                }
            }
            println!("------------------------------------------------------------");
            println!("Run `feanorfs integrate` to configure all detected hosts.");
        }
        IntegrateSubcommand::Install => {
            println!("FeanorFS Integration Setup ({})", report.scope);
            if report.installed.is_empty() && report.conflicts.is_empty() {
                println!("No installed agent hosts detected on this system.");
                println!("Supported hosts: Codex, Claude, Gemini, OpenCode, Cursor.");
            } else {
                for item in &report.installed {
                    println!("  Registered {item}");
                }
                for item in &report.conflicts {
                    println!("  Conflict: {item}");
                }
            }
        }
        IntegrateSubcommand::Uninstall => {
            println!("FeanorFS Integration Removal ({})", report.scope);
            if report.removed.is_empty() {
                println!("No active FeanorFS integrations found to remove.");
            } else {
                for item in &report.removed {
                    println!("  Removed {item}");
                }
            }
        }
    }
}

pub(super) async fn install_detected_hosts_quiet() -> Result<()> {
    if is_root_context() {
        return Ok(());
    }
    let env = match EnvironmentContext::real() {
        Ok(env) => env,
        Err(_) => return Ok(()),
    };
    let exe_path = match resolve_feanorfs_executable() {
        Ok(exe) => exe,
        Err(_) => return Ok(()),
    };
    for &host in HostKind::ALL {
        let paths = HostPaths::for_host(host, &env, None);
        if paths.is_detected(host) {
            let _ = install_host_integration(&paths, &exe_path, false).await;
        }
    }
    Ok(())
}

fn atomic_write_file(path: &Path, content: &[u8]) -> Result<()> {
    let parent = path
        .parent()
        .context("integration file path has no parent directory")?;
    std::fs::create_dir_all(parent)
        .with_context(|| format!("failed to create directory {}", parent.display()))?;

    #[cfg(unix)]
    let mut file = {
        let mut options = atomic_write_file::OpenOptions::new();
        std::os::unix::fs::OpenOptionsExt::mode(&mut options, 0o600);
        atomic_write_file::unix::OpenOptionsExt::preserve_mode(&mut options, false);
        options.open(path)?
    };
    #[cfg(not(unix))]
    let mut file = atomic_write_file::AtomicWriteFile::open(path)?;

    file.write_all(content)?;
    file.commit()?;
    Ok(())
}
