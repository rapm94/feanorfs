mod access;
mod cache;
mod config;
mod conflicts;
mod credential_platform;
mod credentials;
mod node_credentials;
mod private_file;
mod scan;
mod walker;

#[cfg(test)]
mod tests;

use crate::state::DurableState;

pub use config::{
    load_config, load_global_config, load_workspace_id, load_workspace_id_from_state, save_config,
    save_config_secure, save_global_config, save_global_config_secure, validate_e2ee_key, Config,
    CredentialProtection, GlobalConfig, LOCAL_HUB_URL,
};
pub(crate) use node_credentials::{
    load_node_signing_key, save_node_signing_key, save_node_signing_key_private,
};
pub(crate) use private_file::create_private_dir;
pub use scan::{
    scan_local_directory, scan_local_directory_with_opts, scan_local_directory_with_policy,
    scan_local_directory_with_symlinks,
};
pub use walker::{
    build_workspace_walker, build_workspace_walker_with_ignore_policy, is_always_excluded,
    normalize_path_nfc, IgnoreRules, DEFAULT_IGNORES,
};
pub(crate) use walker::{
    has_valid_cachedir_tag, is_linked_git_worktree, linked_git_dir, portable_rel_path,
};

#[derive(Debug, Clone)]
pub struct CacheEntry {
    pub path: String,
    pub plaintext_hash: String,
    pub encrypted_hash: String,
    pub size: u64,
    pub mtime: i64,
    pub server_mtime: i64,
    pub mode: u32,
    pub hydrated: bool,
    pub deleted_at: Option<i64>,
}

#[derive(Debug)]
pub struct ClientDb {
    state: DurableState,
}
