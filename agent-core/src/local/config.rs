use anyhow::{bail, Context, Result};
use serde::{Deserialize, Serialize};
use std::path::{Path, PathBuf};

use super::credentials::{self, Secrets};
use super::private_file::{create_private_dir, write_private_json};

pub use super::credentials::CredentialProtection;

fn default_format_version() -> u32 {
    1
}

#[derive(Clone, Serialize, Deserialize)]
pub struct Config {
    pub server_url: String,
    pub workspace_id: String,
    pub encryption_password: Option<String>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub server_password: Option<String>,
    /// Optional public CA certificate used to authenticate a private native-TLS hub.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub tls_ca_pem: Option<String>,
    #[serde(default = "default_format_version")]
    pub format_version: u32,
    #[serde(default)]
    pub hub_local: bool,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub relay: Option<feanorfs_common::RelayConfig>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub mesh: Option<feanorfs_common::MeshConfig>,
}

impl std::fmt::Debug for Config {
    fn fmt(&self, formatter: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        formatter
            .debug_struct("Config")
            .field("server_url", &self.server_url)
            .field("workspace_id", &self.workspace_id)
            .field(
                "encryption_password",
                &self.encryption_password.as_ref().map(|_| "<redacted>"),
            )
            .field(
                "server_password",
                &self.server_password.as_ref().map(|_| "<redacted>"),
            )
            .field("tls_ca_pem_present", &self.tls_ca_pem.is_some())
            .field("format_version", &self.format_version)
            .field("hub_local", &self.hub_local)
            .field("relay", &self.relay)
            .field("mesh", &self.mesh)
            .finish()
    }
}

impl std::fmt::Debug for GlobalConfig {
    fn fmt(&self, formatter: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        formatter
            .debug_struct("GlobalConfig")
            .field("server_url", &self.server_url)
            .field(
                "server_password",
                &self.server_password.as_ref().map(|_| "<redacted>"),
            )
            .field("tls_ca_pem_present", &self.tls_ca_pem.is_some())
            .field("relay", &self.relay)
            .finish()
    }
}

pub const LOCAL_HUB_URL: &str = "feanorfs+local://hub";

impl Config {
    #[must_use]
    pub fn is_local_hub(&self) -> bool {
        self.hub_local || self.server_url == LOCAL_HUB_URL
    }

    pub fn hub_data_dir(&self, workspace: &Path) -> Result<PathBuf> {
        Ok(crate::workspace_layout::ensure_workspace_state(workspace)?.join("hub-data"))
    }
}

#[derive(Clone, Serialize, Deserialize)]
pub struct GlobalConfig {
    pub server_url: String,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub server_password: Option<String>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub tls_ca_pem: Option<String>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub relay: Option<feanorfs_common::RelayConfig>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub mesh: Option<feanorfs_common::MeshConfig>,
}

pub fn validate_e2ee_key(key: &str, format_version: u32) -> Result<()> {
    if format_version < 2 {
        return Ok(());
    }
    if key.len() != 64 || !key.chars().all(|c| matches!(c, '0'..='9' | 'a'..='f')) {
        bail!(
            "Encryption key must be exactly 64 lowercase hex characters. \
             Use the generated recovery key; human passphrases are rejected for format-v2/v3 \
             workspaces because they can be brute-forced offline."
        );
    }
    Ok(())
}

fn read_workspace_config_at_state(state: &Path) -> Result<String> {
    std::fs::read_to_string(state.join("config.json"))
        .context("Could not read config file. Make sure you have initialized the client.")
}

fn read_workspace_config(base_path: &Path) -> Result<String> {
    let state = crate::workspace_layout::ensure_workspace_state(base_path)?;
    read_workspace_config_at_state(&state)
}

/// Load the public workspace identifier from an already-resolved private
/// workspace state directory.
///
/// The argument is deliberately a state directory, not a project path. This
/// helper performs no workspace migration or maintenance; callers that start
/// from a project path must resolve it with
/// [`ensure_workspace_state`](crate::workspace_layout::ensure_workspace_state) first.
pub fn load_workspace_id_from_state(state: &Path) -> Result<String> {
    #[derive(Deserialize)]
    struct WorkspaceIdOnly {
        workspace_id: String,
    }

    let content = read_workspace_config_at_state(state)?;
    serde_json::from_str::<WorkspaceIdOnly>(&content)
        .map(|config| config.workspace_id)
        .context("parse workspace identifier")
}

/// Load the public workspace identifier without resolving protected secrets.
///
/// Read-only status surfaces use this projection so routine polling never
/// opens the OS credential store merely to label a workspace.
pub fn load_workspace_id(base_path: &Path) -> Result<String> {
    let state = crate::workspace_layout::ensure_workspace_state(base_path)?;
    load_workspace_id_from_state(&state)
}

pub fn load_config(base_path: &Path) -> Result<Config> {
    let content = read_workspace_config(base_path)?;
    let mut config: Config = serde_json::from_str(&content).context("parse workspace config")?;
    if let Some(secrets) = credentials::load(&content)? {
        config.encryption_password = secrets.encryption_password;
        config.server_password = secrets.server_password;
    }
    Ok(config)
}

pub fn save_config(base_path: &Path, config: &Config) -> Result<()> {
    let fs_dir = crate::workspace_layout::ensure_workspace_state(base_path)?;
    create_private_dir(&fs_dir)?;
    let path = fs_dir.join("config.json");
    if config_uses_os_store(&path)? {
        credentials::save(
            &path,
            serde_json::to_value(config)?,
            Secrets::new(
                config.encryption_password.clone(),
                config.server_password.clone(),
            ),
            true,
        )?;
        return Ok(());
    }
    if credentials::existing_value_unchanged(&path, &serde_json::to_value(config)?) {
        return Ok(());
    }
    let content = serde_json::to_string_pretty(config)?;
    write_private_json(&path, &content)
}

pub fn save_config_secure(base_path: &Path, config: &Config) -> Result<CredentialProtection> {
    let fs_dir = crate::workspace_layout::ensure_workspace_state(base_path)?;
    create_private_dir(&fs_dir)?;
    let path = fs_dir.join("config.json");
    let require_existing = config_uses_os_store(&path)?;
    credentials::save(
        &path,
        serde_json::to_value(config)?,
        Secrets::new(
            config.encryption_password.clone(),
            config.server_password.clone(),
        ),
        require_existing,
    )
}

fn global_config_dir() -> Result<PathBuf> {
    crate::workspace_layout::global_state_root()
}

pub fn load_global_config() -> Result<GlobalConfig> {
    let path = global_config_dir()?.join("global.json");
    let content = std::fs::read_to_string(&path).context(
        "No server connection found. Run 'feanorfs connect <URL>' first, or pass the URL directly to 'init'.",
    )?;
    let mut config: GlobalConfig = serde_json::from_str(&content).context("parse global config")?;
    if let Some(secrets) = credentials::load(&content)? {
        config.server_password = secrets.server_password;
    }
    Ok(config)
}

pub fn save_global_config(config: &GlobalConfig) -> Result<()> {
    let dir = global_config_dir()?;
    create_private_dir(&dir)?;
    let path = dir.join("global.json");
    if config_uses_os_store(&path)? {
        credentials::save(
            &path,
            serde_json::to_value(config)?,
            Secrets::new(None, config.server_password.clone()),
            true,
        )?;
        return Ok(());
    }
    let content = serde_json::to_string_pretty(config)?;
    write_private_json(&path, &content)
}

pub fn save_global_config_secure(config: &GlobalConfig) -> Result<CredentialProtection> {
    let dir = global_config_dir()?;
    create_private_dir(&dir)?;
    let path = dir.join("global.json");
    let require_existing = config_uses_os_store(&path)?;
    credentials::save(
        &path,
        serde_json::to_value(config)?,
        Secrets::new(None, config.server_password.clone()),
        require_existing,
    )
}

fn config_uses_os_store(path: &Path) -> Result<bool> {
    match std::fs::read_to_string(path) {
        Ok(content) => credentials::has_marker(&content),
        Err(error) if error.kind() == std::io::ErrorKind::NotFound => Ok(false),
        Err(error) => Err(error).context("read existing FeanorFS config"),
    }
}
