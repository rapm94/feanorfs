use anyhow::{bail, Context, Result};
use std::collections::BTreeMap;
use std::path::{Path, PathBuf};

use super::atomic_write_file;
use super::{EnvironmentContext, HostKind};

pub(super) const SKILL_MD: &str =
    include_str!("../../../../skills/feanorfs-collaboration/SKILL.md");
const PROTOCOL_MD: &str =
    include_str!("../../../../skills/feanorfs-collaboration/references/protocol.md");
const OPENAI_YAML: &str =
    include_str!("../../../../skills/feanorfs-collaboration/agents/openai.yaml");

pub(super) const MANAGED_MARKER: &str = ".feanorfs-managed";

pub(super) struct HostPaths {
    pub(super) mcp_config_path: PathBuf,
    pub(super) skill_dir: PathBuf,
    detection_markers: Vec<PathBuf>,
    uses_opencode_format: bool,
}

impl HostPaths {
    pub(super) fn for_host(
        host: HostKind,
        env: &EnvironmentContext,
        project: Option<&Path>,
    ) -> Self {
        if let Some(project) = project {
            Self::for_project_scope(host, project)
        } else {
            Self::for_global_scope(host, env)
        }
    }

    fn for_project_scope(host: HostKind, project: &Path) -> Self {
        match host {
            HostKind::Claude => Self {
                mcp_config_path: project.join(".claude").join("mcp.json"),
                skill_dir: project.join(".claude").join("skills"),
                detection_markers: vec![project.join(".claude")],
                uses_opencode_format: false,
            },
            HostKind::Cursor => Self {
                mcp_config_path: project.join(".cursor").join("mcp.json"),
                skill_dir: project.join(".cursor").join("skills"),
                detection_markers: vec![project.join(".cursor")],
                uses_opencode_format: false,
            },
            HostKind::Gemini => Self {
                mcp_config_path: project.join(".gemini").join("mcp.json"),
                skill_dir: project.join(".gemini").join("skills"),
                detection_markers: vec![project.join(".gemini")],
                uses_opencode_format: false,
            },
            HostKind::OpenCode => Self {
                mcp_config_path: project.join("opencode.json"),
                skill_dir: project.join(".opencode").join("skills"),
                detection_markers: vec![project.join("opencode.json"), project.join(".opencode")],
                uses_opencode_format: true,
            },
            HostKind::Codex => Self {
                mcp_config_path: project.join(".codex").join("config.json"),
                skill_dir: project.join(".agents").join("skills"),
                detection_markers: vec![project.join(".codex")],
                uses_opencode_format: false,
            },
        }
    }

    fn for_global_scope(host: HostKind, env: &EnvironmentContext) -> Self {
        let home = &env.home_dir;
        match host {
            HostKind::Claude => {
                #[cfg(target_os = "macos")]
                let mcp_config = home
                    .join("Library")
                    .join("Application Support")
                    .join("Claude")
                    .join("claude_desktop_config.json");
                #[cfg(target_os = "windows")]
                let mcp_config = env
                    .app_data_dir
                    .clone()
                    .join("Claude")
                    .join("claude_desktop_config.json");
                #[cfg(not(any(target_os = "macos", target_os = "windows")))]
                let mcp_config = env
                    .config_dir
                    .clone()
                    .join("Claude")
                    .join("claude_desktop_config.json");

                let skill_dir = home.join(".claude").join("skills");
                #[cfg_attr(not(target_os = "macos"), allow(unused_mut))]
                let mut markers = vec![
                    home.join(".claude"),
                    mcp_config.parent().unwrap_or(home).to_path_buf(),
                ];
                #[cfg(target_os = "macos")]
                markers.push(PathBuf::from("/Applications/Claude.app"));

                Self {
                    mcp_config_path: mcp_config,
                    skill_dir,
                    detection_markers: markers,
                    uses_opencode_format: false,
                }
            }
            HostKind::Cursor => {
                #[cfg(target_os = "macos")]
                let global_storage_mcp = home
                    .join("Library")
                    .join("Application Support")
                    .join("Cursor")
                    .join("User")
                    .join("globalStorage")
                    .join("mcp.json");
                #[cfg(target_os = "windows")]
                let global_storage_mcp = env
                    .app_data_dir
                    .clone()
                    .join("Cursor")
                    .join("User")
                    .join("globalStorage")
                    .join("mcp.json");
                #[cfg(not(any(target_os = "macos", target_os = "windows")))]
                let global_storage_mcp = env
                    .config_dir
                    .clone()
                    .join("Cursor")
                    .join("User")
                    .join("globalStorage")
                    .join("mcp.json");

                let dot_cursor_mcp = home.join(".cursor").join("mcp.json");
                let mcp_config = if dot_cursor_mcp.exists() || !global_storage_mcp.exists() {
                    dot_cursor_mcp
                } else {
                    global_storage_mcp
                };

                let skill_dir = home.join(".cursor").join("skills");
                let markers = vec![
                    home.join(".cursor"),
                    home.join(".cursor").join("extensions"),
                    home.join("Library")
                        .join("Application Support")
                        .join("Cursor"),
                ];

                Self {
                    mcp_config_path: mcp_config,
                    skill_dir,
                    detection_markers: markers,
                    uses_opencode_format: false,
                }
            }
            HostKind::Gemini => {
                let mcp_config = home
                    .join(".gemini")
                    .join("antigravity-cli")
                    .join("mcp.json");
                let skill_dir = home.join(".gemini").join("skills");
                let markers = vec![
                    home.join(".gemini"),
                    home.join(".gemini").join("antigravity-cli"),
                ];

                Self {
                    mcp_config_path: mcp_config,
                    skill_dir,
                    detection_markers: markers,
                    uses_opencode_format: false,
                }
            }
            HostKind::OpenCode => {
                let config_base = env.config_dir.clone();
                let mcp_config = config_base.join("opencode").join("opencode.json");
                let skill_dir = config_base.join("opencode").join("skills");
                let markers = vec![
                    config_base.join("opencode"),
                    home.join(".opencode"),
                    home.join(".config").join("opencode"),
                ];

                Self {
                    mcp_config_path: mcp_config,
                    skill_dir,
                    detection_markers: markers,
                    uses_opencode_format: true,
                }
            }
            HostKind::Codex => {
                let mcp_config = home.join(".codex").join("config.json");
                let skill_dir = home.join(".agents").join("skills");
                let markers = vec![home.join(".codex")];

                Self {
                    mcp_config_path: mcp_config,
                    skill_dir,
                    detection_markers: markers,
                    uses_opencode_format: false,
                }
            }
        }
    }

    pub(super) fn is_detected(&self, host: HostKind) -> bool {
        self.has_host_marker() || is_binary_in_path(host.id())
    }

    pub(super) fn has_host_marker(&self) -> bool {
        self.mcp_config_path.exists() || self.detection_markers.iter().any(|marker| marker.exists())
    }
}

fn is_binary_in_path(bin_name: &str) -> bool {
    if let Some(paths) = std::env::var_os("PATH") {
        for path in std::env::split_paths(&paths) {
            let candidate = path.join(bin_name);
            if candidate.is_file() {
                return true;
            }
            #[cfg(target_os = "windows")]
            {
                let exe = path.join(format!("{bin_name}.exe"));
                let cmd = path.join(format!("{bin_name}.cmd"));
                let bat = path.join(format!("{bin_name}.bat"));
                if exe.is_file() || cmd.is_file() || bat.is_file() {
                    return true;
                }
            }
        }
    }
    false
}

#[cfg(unix)]
pub(super) fn is_root_context() -> bool {
    unsafe { libc::getuid() == 0 }
}

#[cfg(not(unix))]
pub(super) fn is_root_context() -> bool {
    false
}

pub(super) fn resolve_feanorfs_executable() -> Result<PathBuf> {
    if let Ok(override_exe) = std::env::var("FEANORFS_MCP_EXE") {
        return Ok(PathBuf::from(override_exe));
    }
    let current = std::env::current_exe()?;
    current
        .canonicalize()
        .with_context(|| format!("failed to resolve executable {}", current.display()))
}

pub(super) fn check_mcp_registered(paths: &HostPaths) -> std::result::Result<bool, String> {
    if !paths.mcp_config_path.exists() {
        return Ok(false);
    }
    let content = match std::fs::read_to_string(&paths.mcp_config_path) {
        Ok(c) => c,
        Err(e) => return Err(format!("cannot read MCP config: {e}")),
    };
    let value: serde_json::Value = match serde_json::from_str(&content) {
        Ok(v) => v,
        Err(e) => return Err(format!("invalid JSON in MCP config: {e}")),
    };

    let server_entry = if paths.uses_opencode_format {
        value
            .get("mcp")
            .and_then(|m| m.get("feanorfs"))
            .or_else(|| value.get("mcpServers").and_then(|m| m.get("feanorfs")))
    } else {
        value.get("mcpServers").and_then(|m| m.get("feanorfs"))
    };

    let Some(entry) = server_entry else {
        return Ok(false);
    };

    let cmd = entry_command(entry).map(str::to_owned);
    let Some(cmd) = cmd else {
        return Err("feanorfs MCP entry is missing 'command' field".to_string());
    };

    if is_feanorfs_command(&cmd) {
        Ok(true)
    } else {
        Err(format!(
            "existing 'feanorfs' MCP entry points to external command '{cmd}'"
        ))
    }
}

/// Installed and identical to this binary's copy: a skill left by an older
/// release still teaches the old protocol, so status asks to reinstall it.
pub(super) fn check_skill_installed(paths: &HostPaths) -> bool {
    let skill_root = paths.skill_dir.join("feanorfs-collaboration");
    let current = |path: PathBuf, expected: &str| {
        std::fs::metadata(&path).is_ok_and(|meta| meta.len() == expected.len() as u64)
            && std::fs::read(&path).is_ok_and(|bytes| bytes == expected.as_bytes())
    };
    current(skill_root.join("SKILL.md"), SKILL_MD)
        && current(
            skill_root.join("references").join("protocol.md"),
            PROTOCOL_MD,
        )
}

pub(super) async fn install_host_integration(
    paths: &HostPaths,
    exe_path: &Path,
    force: bool,
) -> Result<(bool, bool)> {
    reject_unmanaged_skill(paths, force)?;
    let mcp_done = update_mcp_config(paths, exe_path, force)?;
    let skill_done = install_skill_files(paths).await?;
    Ok((mcp_done, skill_done))
}

pub(super) async fn uninstall_host_integration(paths: &HostPaths) -> Result<(bool, bool)> {
    let mcp_done = remove_mcp_config(paths)?;
    let skill_done = remove_skill_files(paths).await?;
    Ok((mcp_done, skill_done))
}

fn update_mcp_config(paths: &HostPaths, exe_path: &Path, force: bool) -> Result<bool> {
    let config_path = &paths.mcp_config_path;
    let mut root: BTreeMap<String, serde_json::Value> = if config_path.exists() {
        let content = std::fs::read_to_string(config_path)
            .with_context(|| format!("failed to read {}", config_path.display()))?;
        serde_json::from_str(&content)
            .with_context(|| format!("invalid JSON in {}", config_path.display()))?
    } else {
        BTreeMap::new()
    };

    let exe_str = exe_path
        .to_str()
        .with_context(|| format!("executable path is not valid UTF-8: {}", exe_path.display()))?;
    let uses_opencode_entry = paths.uses_opencode_format
        && (root.contains_key("mcp") || !root.contains_key("mcpServers"));
    let config_key = if uses_opencode_entry {
        "mcp"
    } else {
        "mcpServers"
    };
    let servers = root
        .entry(config_key.to_string())
        .or_insert_with(|| serde_json::Value::Object(serde_json::Map::new()));
    let serde_json::Value::Object(map) = servers else {
        bail!(
            "'{config_key}' in {} is not a JSON object",
            config_path.display()
        );
    };
    reject_foreign_entry(map, config_path, force)?;

    let new_entry = if uses_opencode_entry {
        // opencode validates `mcp.<name>` as {type:"local"|"remote", enabled,
        // command:[argv..]}; the legacy {type:"stdio", command:<str>, args}
        // shape fails its schema check and bricks the whole config.
        serde_json::json!({
            "type": "local",
            "enabled": true,
            "command": [exe_str, "mcp"]
        })
    } else {
        serde_json::json!({ "command": exe_str, "args": ["mcp"] })
    };
    map.insert("feanorfs".to_string(), new_entry);

    let rendered = serde_json::to_string_pretty(&root)?;
    atomic_write_file(config_path, rendered.as_bytes())?;

    Ok(true)
}

pub(super) fn remove_mcp_config(paths: &HostPaths) -> Result<bool> {
    let config_path = &paths.mcp_config_path;
    if !config_path.exists() {
        return Ok(false);
    }

    let content = std::fs::read_to_string(config_path)
        .with_context(|| format!("failed to read {}", config_path.display()))?;
    let mut root: BTreeMap<String, serde_json::Value> = serde_json::from_str(&content)
        .with_context(|| format!("invalid JSON in {}", config_path.display()))?;

    let mut changed = false;

    if let Some(serde_json::Value::Object(map)) = root.get_mut("mcpServers") {
        changed |= remove_owned_entry(map, config_path)?;
    }
    if let Some(serde_json::Value::Object(map)) = root.get_mut("mcp") {
        changed |= remove_owned_entry(map, config_path)?;
    }

    if changed {
        let rendered = serde_json::to_string_pretty(&root)?;
        atomic_write_file(config_path, rendered.as_bytes())?;
    }

    Ok(changed)
}

async fn install_skill_files(paths: &HostPaths) -> Result<bool> {
    let skill_root = paths.skill_dir.join("feanorfs-collaboration");
    let references_dir = skill_root.join("references");
    let agents_dir = skill_root.join("agents");

    tokio::fs::create_dir_all(&references_dir)
        .await
        .with_context(|| format!("failed to create {}", references_dir.display()))?;
    tokio::fs::create_dir_all(&agents_dir)
        .await
        .with_context(|| format!("failed to create {}", agents_dir.display()))?;

    atomic_write_file(&skill_root.join("SKILL.md"), SKILL_MD.as_bytes())?;
    atomic_write_file(&references_dir.join("protocol.md"), PROTOCOL_MD.as_bytes())?;
    atomic_write_file(&agents_dir.join("openai.yaml"), OPENAI_YAML.as_bytes())?;
    atomic_write_file(&skill_root.join(MANAGED_MARKER), b"managed-by:feanorfs\n")?;

    Ok(true)
}

pub(super) async fn remove_skill_files(paths: &HostPaths) -> Result<bool> {
    let skill_root = paths.skill_dir.join("feanorfs-collaboration");
    if !skill_root.exists() {
        return Ok(false);
    }

    let marker = skill_root.join(MANAGED_MARKER);
    if marker.exists() {
        tokio::fs::remove_dir_all(&skill_root)
            .await
            .with_context(|| format!("failed to remove {}", skill_root.display()))?;
        return Ok(true);
    }

    Ok(false)
}

fn is_feanorfs_command(command: &str) -> bool {
    Path::new(command)
        .file_stem()
        .and_then(|stem| stem.to_str())
        .is_some_and(|stem| stem.eq_ignore_ascii_case("feanorfs"))
}

fn entry_command(entry: &serde_json::Value) -> Option<&str> {
    match entry.get("command") {
        Some(serde_json::Value::String(text)) => Some(text),
        Some(serde_json::Value::Array(items)) => items.first().and_then(|item| item.as_str()),
        _ => None,
    }
}

fn reject_foreign_entry(
    map: &serde_json::Map<String, serde_json::Value>,
    config_path: &Path,
    force: bool,
) -> Result<()> {
    let Some(existing) = map.get("feanorfs") else {
        return Ok(());
    };
    let existing_command = entry_command(existing).unwrap_or("");
    if !is_feanorfs_command(existing_command) && !force {
        bail!(
            "existing 'feanorfs' entry in {} points to '{}'; use --force to overwrite",
            config_path.display(),
            existing_command
        );
    }
    Ok(())
}

fn remove_owned_entry(
    map: &mut serde_json::Map<String, serde_json::Value>,
    config_path: &Path,
) -> Result<bool> {
    let Some(entry) = map.get("feanorfs") else {
        return Ok(false);
    };
    let command = entry_command(entry).unwrap_or("");
    if !is_feanorfs_command(command) {
        bail!(
            "existing 'feanorfs' entry in {} points to '{}'; refusing to remove it",
            config_path.display(),
            command
        );
    }
    map.remove("feanorfs");
    Ok(true)
}

fn reject_unmanaged_skill(paths: &HostPaths, force: bool) -> Result<()> {
    let skill_root = paths.skill_dir.join("feanorfs-collaboration");
    if force || !skill_root.exists() || skill_root.join(MANAGED_MARKER).exists() {
        return Ok(());
    }
    bail!(
        "existing skill directory {} is not managed by FeanorFS; use --force to overwrite",
        skill_root.display()
    )
}
