mod candidate;
mod check;
pub mod continuous;
mod diff;
mod land;
mod proposal;
mod refresh;
mod runner;
mod runtime;
mod scope;
mod spawn;

#[cfg(test)]
mod tests;

use anyhow::{Context, Result};
use serde::{Deserialize, Serialize};
use std::io::Read as _;
use std::path::Path;
use std::time::{Duration, SystemTime};
use tokio::fs;

use crate::api::ApiClient;
use crate::local::ClientDb;
use crate::paths::{agent_base_ref, agent_dir, agent_root, agents_dir, validate_name};
pub use candidate::{VerificationAccess, VerificationCandidate};
pub use check::check_agent;
pub use continuous::{
    bounded_detail, build_status, classify_continuous_error, land_agent_continuous,
    land_agent_guarded, land_agent_runner_owned, live_continuous_status,
    live_reconciliation_health, probe_agent_state, read_continuous_status,
    refresh_agent_continuous, refresh_agent_runner_owned, verify_agent_worktree,
    write_continuous_status, ContinuousErrorClass, ContinuousOwnerLock, ContinuousProbe,
    LiveReconciliationHealth,
};
pub use land::land_agent;
pub use refresh::{refresh_agent, refresh_agent_guarded, refresh_agent_with_options};
pub use runner::{
    remove_configured, runner_process_metadata, runner_status, RunnerAdmission, RunnerAttention,
    RunnerConfig, RunnerExecutionMode, RunnerExecutionSession, RunnerInvocation, RunnerLaunch,
    RunnerOwnership, RunnerPhase, RunnerProcessMetadata, RunnerScopeMode, RunnerStatus,
    RunnerStore, RunnerWorkWait, RunnerWorkWaitKind, ScopeChangePublishState,
    ScopeChangeRequestKey, WorkerCatalog,
};
#[cfg(feature = "coordination")]
pub use scope::resolve_request_admission;
pub use scope::{
    partition_agent_scope, validate_accepted_work, AcceptedWorkDescriptor, AgentScopePartition,
    RunnerAdmissionReject, ACCEPTED_WORK_SCHEMA_VERSION,
};
pub use spawn::spawn_agent;

/// Controls whether refresh preserves or replaces agent-local edits.
#[derive(Debug, Clone, Copy, Default)]
pub struct RefreshOptions {
    /// Replace the complete agent worktree while retaining its pre-operation snapshot.
    pub replace: bool,
}

pub async fn commit_agent(
    base: &Path,
    db: &ClientDb,
    api: &ApiClient,
    name: &str,
) -> Result<feanorfs_common::AgentCommitResult> {
    let land = land_agent(base, db, api, name, false, false).await?;
    Ok(feanorfs_common::AgentCommitResult {
        agent_name: land.agent_name,
        our_changes: land.our_changes,
        their_changes: land.their_changes,
        conflicts: land.conflicts,
    })
}

pub async fn list_agents(base: &Path) -> Result<Vec<String>> {
    let mut visible = Vec::new();
    let mut entries = match fs::read_dir(agents_dir(base)?).await {
        Ok(entries) => entries,
        Err(error) if error.kind() == std::io::ErrorKind::NotFound => return Ok(visible),
        Err(error) => return Err(error.into()),
    };
    while let Some(entry) = entries.next_entry().await? {
        let Ok(name) = entry.file_name().into_string() else {
            continue;
        };
        if validate_name(&name).is_err() {
            continue;
        }
        if entry.file_type().await?.is_dir() && agent_base_ref(base, &name)?.is_file() {
            visible.push(name);
        }
    }
    visible.sort();
    Ok(visible)
}

pub async fn clean_agent(base: &Path, _db: &ClientDb, name: &str) -> Result<()> {
    validate_name(name)?;
    let lifecycle = runner::RunnerLifecycleLock::acquire_async(base).await?;
    if crate::paths::agent_state_dir(base, name)?.try_exists()? {
        // The lifecycle lock excludes new owners until cleanup finishes.
        // Close the probe inside the directory before removing it on Windows.
        ContinuousOwnerLock::try_acquire_locked(base, name, &lifecycle)?
            .context("stop the active agent before cleanup")?;
    }
    clean_agent_locked(base, name).await
}

pub(crate) async fn clean_agent_with_runner_guard(
    base: &Path,
    name: &str,
    _runner_guard: &runner::RunnerOperationGuard,
) -> Result<()> {
    validate_name(name)?;
    clean_agent_locked(base, name).await
}

async fn clean_agent_locked(base: &Path, name: &str) -> Result<()> {
    if runner::runner_status(base)?.is_some_and(|status| status.agent == name) {
        anyhow::bail!(
            "agent workspace '{name}' has a configured runner; runner removal is required before cleanup"
        );
    }
    let target = agent_root(base, name)?;
    if target.exists() {
        fs::remove_dir_all(target).await?;
    }
    Ok(())
}

/// Outcome of stripping regeneratable artifacts from one dormant worktree.
#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct HibernateResult {
    pub agent: String,
    pub dirs_removed: usize,
    pub bytes_freed: u64,
}

const HIBERNATE_MAX_DEPTH: usize = 16;
/// Same signature the workspace walker validates before pruning a subtree.
const CACHEDIR_TAG_SIGNATURE: &[u8] = b"Signature: 8a477f597d28d172789f06886806bc55\n";

/// Deletes only regeneratable artifact directories inside a dormant agent
/// worktree, preserving every source file and the agent base ref.
///
/// Refuses while a runner or a continuous owner can still write the worktree.
pub async fn hibernate_agent(base: &Path, name: &str) -> Result<HibernateResult> {
    validate_name(name)?;
    if runner::runner_status(base)?.is_some_and(|status| status.agent == name) {
        anyhow::bail!(
            "agent workspace '{name}' has a configured runner; stop the runner before hibernating"
        );
    }
    continuous::verify_agent_worktree(base, name)?;
    let _owner = continuous::ContinuousOwnerLock::try_acquire(base, name)?.context(
        "agent workspace is owned by a live continuous process; stop it before hibernating",
    )?;
    let worktree = agent_dir(base, name)?;
    let matcher = regeneratable_matcher(&worktree);
    let mut totals = (0_usize, 0_u64);
    strip_regeneratable_dirs(&worktree, &worktree, 0, &matcher, &mut totals)?;
    Ok(HibernateResult {
        agent: name.to_string(),
        dirs_removed: totals.0,
        bytes_freed: totals.1,
    })
}

/// Hibernates every agent whose newest activity is older than `max_idle`.
///
/// Per-agent failures stay warnings so one unreadable worktree does not block
/// the rest of the sweep.
pub async fn prune_idle_agents(base: &Path, max_idle: Duration) -> Result<Vec<HibernateResult>> {
    ClientDb::new(crate::workspace_layout::ensure_workspace_state(base)?).await?;
    let mut pruned = Vec::new();
    for name in list_agents(base).await? {
        let idle = match agent_last_activity(base, &name) {
            Ok(last) => SystemTime::now().duration_since(last).unwrap_or_default(),
            Err(error) => {
                tracing::warn!("cannot read activity for agent '{name}': {error}");
                continue;
            }
        };
        if idle < max_idle {
            continue;
        }
        match hibernate_agent(base, &name).await {
            Ok(result) => pruned.push(result),
            Err(error) => tracing::warn!("cannot hibernate idle agent '{name}': {error}"),
        }
    }
    Ok(pruned)
}

fn agent_last_activity(base: &Path, name: &str) -> Result<SystemTime> {
    let root = agent_root(base, name)?;
    let mut newest = SystemTime::UNIX_EPOCH;
    for path in [
        root.join("worktree"),
        root.join("state/base-snapshot"),
        root.join("state/runtime"),
        root.join("state/continuous-status.json"),
    ] {
        if let Ok(modified) = std::fs::metadata(&path).and_then(|metadata| metadata.modified()) {
            if modified > newest {
                newest = modified;
            }
        }
    }
    Ok(newest)
}

fn regeneratable_matcher(root: &Path) -> Option<ignore::gitignore::Gitignore> {
    let mut builder = ignore::gitignore::GitignoreBuilder::new(root);
    for pattern in crate::local::DEFAULT_IGNORES {
        let _ = builder.add_line(None, pattern);
    }
    builder.build().ok()
}

fn strip_regeneratable_dirs(
    root: &Path,
    dir: &Path,
    depth: usize,
    matcher: &Option<ignore::gitignore::Gitignore>,
    totals: &mut (usize, u64),
) -> Result<()> {
    if depth > HIBERNATE_MAX_DEPTH {
        return Ok(());
    }
    let entries = match std::fs::read_dir(dir) {
        Ok(entries) => entries,
        Err(error) if error.kind() == std::io::ErrorKind::NotFound => return Ok(()),
        Err(error) => {
            return Err(error).with_context(|| format!("read agent worktree {}", dir.display()));
        }
    };
    let mut children = Vec::new();
    for entry in entries {
        let path = entry?.path();
        let Ok(metadata) = std::fs::symlink_metadata(&path) else {
            continue;
        };
        if !metadata.is_dir() {
            continue;
        }
        if is_regeneratable_dir(root, &path, matcher) {
            let bytes = directory_bytes(&path);
            match std::fs::remove_dir_all(&path) {
                Ok(()) => {
                    totals.0 += 1;
                    totals.1 = totals.1.saturating_add(bytes);
                }
                Err(error) if error.kind() == std::io::ErrorKind::NotFound => {}
                Err(error) => {
                    return Err(error).with_context(|| {
                        format!("remove regeneratable directory {}", path.display())
                    });
                }
            }
        } else {
            children.push(path);
        }
    }
    for child in children {
        strip_regeneratable_dirs(root, &child, depth + 1, matcher, totals)?;
    }
    Ok(())
}

fn is_regeneratable_dir(
    root: &Path,
    dir: &Path,
    matcher: &Option<ignore::gitignore::Gitignore>,
) -> bool {
    let Ok(relative) = dir.strip_prefix(root) else {
        return false;
    };
    if relative.as_os_str().is_empty() {
        return false;
    }
    let by_rule = matcher.as_ref().is_some_and(|matcher| {
        matcher
            .matched_path_or_any_parents(relative, true)
            .is_ignore()
    });
    by_rule || has_cachedir_tag(dir)
}

fn has_cachedir_tag(dir: &Path) -> bool {
    let tag = dir.join("CACHEDIR.TAG");
    let Ok(metadata) = std::fs::symlink_metadata(&tag) else {
        return false;
    };
    if !metadata.is_file() {
        return false;
    }
    let Ok(mut file) = std::fs::File::open(&tag) else {
        return false;
    };
    let mut prefix = [0_u8; CACHEDIR_TAG_SIGNATURE.len()];
    file.read_exact(&mut prefix).is_ok() && prefix == CACHEDIR_TAG_SIGNATURE
}

fn directory_bytes(dir: &Path) -> u64 {
    let mut total = 0_u64;
    let mut stack = vec![(dir.to_path_buf(), 0_usize)];
    while let Some((current, depth)) = stack.pop() {
        if depth > HIBERNATE_MAX_DEPTH {
            continue;
        }
        let Ok(entries) = std::fs::read_dir(&current) else {
            continue;
        };
        for entry in entries.flatten() {
            let path = entry.path();
            let Ok(metadata) = std::fs::symlink_metadata(&path) else {
                continue;
            };
            if metadata.is_dir() {
                stack.push((path, depth + 1));
            } else if metadata.is_file() {
                total = total.saturating_add(metadata.len());
            }
        }
    }
    total
}

#[cfg(test)]
mod hibernate_tests {
    use super::*;

    fn configured_base() -> tempfile::TempDir {
        let base = tempfile::tempdir().unwrap();
        crate::local::save_config(
            base.path(),
            &crate::local::Config {
                server_url: "http://127.0.0.1:1".into(),
                workspace_id: "hibernate-test".into(),
                encryption_password: Some("e".repeat(64)),
                server_password: None,
                tls_ca_pem: None,
                format_version: 3,
                hub_local: false,
                relay: None,
                mesh: None,
            },
        )
        .unwrap();
        base
    }

    fn agent_fixture(base: &Path, name: &str) -> std::path::PathBuf {
        let root = agent_root(base, name).unwrap();
        std::fs::create_dir_all(root.join("worktree/src")).unwrap();
        std::fs::create_dir_all(root.join("state")).unwrap();
        std::fs::write(root.join("worktree/src/main.rs"), b"fn main() {}").unwrap();
        std::fs::write(
            root.join("state/base-snapshot"),
            feanorfs_common::hash_bytes(b"base"),
        )
        .unwrap();
        root
    }

    #[tokio::test]
    async fn hibernation_removes_only_regeneratable_dirs() {
        let base = configured_base();
        let root = agent_fixture(base.path(), "worker");
        let worktree = root.join("worktree");
        std::fs::create_dir_all(worktree.join("target/debug")).unwrap();
        std::fs::write(worktree.join("target/debug/app"), [b'x'; 64]).unwrap();
        std::fs::create_dir_all(worktree.join("node_modules/pkg")).unwrap();
        std::fs::write(worktree.join("node_modules/pkg/index.js"), b"module").unwrap();
        let cached = worktree.join("generated");
        std::fs::create_dir_all(&cached).unwrap();
        std::fs::write(cached.join("CACHEDIR.TAG"), CACHEDIR_TAG_SIGNATURE).unwrap();
        std::fs::write(cached.join("blob"), [b'y'; 32]).unwrap();
        std::fs::create_dir_all(worktree.join("custom")).unwrap();
        std::fs::write(worktree.join("custom/keep.txt"), b"keep").unwrap();

        let result = hibernate_agent(base.path(), "worker").await.unwrap();

        assert_eq!(result.agent, "worker");
        assert_eq!(result.dirs_removed, 3);
        assert_eq!(
            result.bytes_freed,
            64 + 6 + 32 + CACHEDIR_TAG_SIGNATURE.len() as u64
        );
        assert!(worktree.join("src/main.rs").exists());
        assert!(worktree.join("custom/keep.txt").exists());
        assert!(!worktree.join("target").exists());
        assert!(!worktree.join("node_modules").exists());
        assert!(!cached.exists());
    }

    #[tokio::test]
    async fn hibernation_refuses_a_live_continuous_owner() {
        let base = configured_base();
        let root = agent_fixture(base.path(), "worker");
        std::fs::create_dir_all(root.join("worktree/target")).unwrap();
        let _owner = ContinuousOwnerLock::try_acquire(base.path(), "worker")
            .unwrap()
            .unwrap();

        let error = hibernate_agent(base.path(), "worker").await.unwrap_err();

        assert!(error.to_string().contains("continuous"));
        assert!(root.join("worktree/target").exists());
    }

    #[tokio::test]
    async fn idle_pruning_hibernates_every_listed_agent() {
        let base = configured_base();
        let root = agent_fixture(base.path(), "worker");
        std::fs::create_dir_all(root.join("worktree/target")).unwrap();

        let pruned = prune_idle_agents(base.path(), Duration::ZERO)
            .await
            .unwrap();

        assert_eq!(pruned.len(), 1);
        assert_eq!(pruned[0].agent, "worker");
        assert!(!root.join("worktree/target").exists());
    }
}
