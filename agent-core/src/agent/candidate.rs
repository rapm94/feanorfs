//! A disposable projection of a single encrypted snapshot. Never registers
//! the checkout as a mirror, changes an agent base, or uploads command output.

use crate::workspace_read::WorkspaceReadRoot;
use crate::{is_peer_secret_path, SnapshotEngine, SyncCtx};
use anyhow::{ensure, Context, Result};
use feanorfs_common::{is_safe_rel_path, is_valid_hash};
use std::io::Read;
use std::path::Path;

struct Input {
    path: String,
    size: u64,
    hash: String,
    #[cfg(unix)]
    mode: u32,
}

/// Local policy for inputs to a fixed checker. No credentials are issued.
/// An empty allowlist selects all non-credential paths.
#[derive(Clone, Debug, Default, PartialEq, Eq, serde::Serialize, serde::Deserialize)]
#[serde(deny_unknown_fields)]
pub struct VerificationAccess {
    pub paths: Vec<String>,
    pub expires_at_ms: Option<i64>,
}

impl VerificationAccess {
    pub fn validate(&self) -> Result<()> {
        ensure!(
            self.paths.len() <= 128
                && self.paths.iter().all(|p| {
                    p.len() <= 4096
                        && feanorfs_common::is_valid_scope_entry(p)
                        && !is_peer_secret_path(p)
                }),
            "expected at most 128 non-credential paths or directory/** patterns"
        );
        ensure!(
            self.expires_at_ms.is_none_or(|t| t > 0),
            "invalid verification expiry"
        );
        Ok(())
    }

    pub fn permits_launch(&self) -> bool {
        self.expires_at_ms
            .is_none_or(|until| feanorfs_common::now_unix_ms() < until)
    }

    fn includes(&self, path: &str) -> bool {
        !is_peer_secret_path(path)
            && (self.paths.is_empty()
                || self.paths.iter().any(|entry| {
                    entry == path
                        || entry.strip_suffix("/**").is_some_and(|parent| {
                            path.strip_prefix(parent)
                                .is_some_and(|rest| rest.starts_with('/'))
                        })
                }))
    }
}

pub struct VerificationCandidate {
    directory: tempfile::TempDir,
    inputs: Vec<Input>,
}

impl VerificationCandidate {
    /// Build from authenticated objects rather than a live, possibly dirty
    /// working copy. A signal-only head may share the requested file tree.
    pub async fn prepare(ctx: &SyncCtx<'_>, snapshot: &str) -> Result<Self> {
        Self::prepare_with_access(ctx, snapshot, &VerificationAccess::default()).await
    }

    pub async fn prepare_with_access(
        ctx: &SyncCtx<'_>,
        snapshot: &str,
        access: &VerificationAccess,
    ) -> Result<Self> {
        access.validate()?;
        ensure!(
            access.permits_launch(),
            "verification authorization expired"
        );
        ensure!(
            ctx.format_version() == 3 && is_valid_hash(snapshot),
            "expected a format-v3 snapshot"
        );
        let engine = SnapshotEngine::new(ctx);
        let head = ctx
            .api
            .get_head(ctx.workspace_id())
            .await?
            .context("no workspace head")?;
        ensure!(
            Self::same_tree(ctx, snapshot, &head).await?,
            "verification request is stale"
        );
        let state = engine.load_state(snapshot).await?;
        ensure!(
            state.conflicts.is_empty(),
            "resolve pending conflicts before verification"
        );
        let directory = tempfile::Builder::new()
            .prefix("verify-")
            .tempdir_in(ctx.state_dir()?)?;
        let mut inputs = Vec::new();
        for (path, file) in state.files {
            ensure!(
                path == file.path && is_safe_rel_path(&path) && !file.deleted,
                "invalid verification path"
            );
            if !access.includes(&path) {
                continue;
            }
            let target = directory.path().join(&path);
            // Reject case/normalization aliases on the materializing filesystem.
            ensure!(!target.try_exists()?, "verification path collision");
            let info =
                crate::large_file::materialize_to(ctx, &path, &file.hash, file.size, &target)
                    .await?;
            ensure!(info.size == file.size, "verification size mismatch");
            crate::fs_util::apply_executable_mode(&target, file.mode).await?;
            #[cfg(unix)]
            crate::fs_util::set_readonly(&target, true).await?;
            inputs.push(Input {
                path,
                size: info.size,
                hash: info.plaintext_hash,
                #[cfg(unix)]
                mode: file.mode,
            });
        }
        ensure!(
            access.paths.is_empty() || !inputs.is_empty(),
            "verification selection matched no inputs"
        );
        ensure!(
            access.permits_launch(),
            "verification authorization expired"
        );
        Ok(Self { directory, inputs })
    }

    pub fn path(&self) -> &Path {
        self.directory.path()
    }

    /// Check the exact input set again after execution. Generated build
    /// products are disposable. A replaced, deleted, or altered input fails.
    pub fn check_inputs(&self) -> Result<()> {
        let root = WorkspaceReadRoot::open(self.path())?;
        for input in &self.inputs {
            let file = root.open_regular(&input.path)?;
            let metadata = file.metadata()?;
            ensure!(
                metadata.len() == input.size,
                "verification input size changed"
            );
            #[cfg(unix)]
            {
                use std::os::unix::fs::PermissionsExt;
                let executable = metadata.permissions().mode() & 0o111 != 0;
                ensure!(
                    executable == (input.mode == feanorfs_common::EXECUTABLE_MODE),
                    "verification input mode changed"
                );
            }
            let mut hasher = blake3::Hasher::new();
            let read = std::io::copy(&mut file.take(input.size.saturating_add(1)), &mut hasher)?;
            ensure!(
                read == input.size && hasher.finalize().to_hex().as_str() == input.hash,
                "verification input changed"
            );
        }
        Ok(())
    }

    /// Compare the file trees, including conflict metadata, before a guarded
    /// publication. The caller must CAS against the same observed head.
    pub async fn same_tree(ctx: &SyncCtx<'_>, snapshot: &str, head: &str) -> Result<bool> {
        let engine = SnapshotEngine::new(ctx);
        Ok(engine.load_snapshot(snapshot).await?.root == engine.load_snapshot(head).await?.root)
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn selection_is_component_bounded_denies_credentials_and_expires() {
        let mut policy = VerificationAccess {
            paths: vec!["src/**".into(), "Cargo.toml".into()],
            expires_at_ms: Some(1),
        };
        policy.validate().unwrap();
        assert!(!policy.permits_launch());
        assert!(policy.includes("src/lib.rs"));
        assert!(policy.includes("Cargo.toml"));
        for path in [
            "src2/lib.rs",
            "Cargo.toml.bak",
            "src/.env.local",
            "src/x.KEY",
        ] {
            assert!(!policy.includes(path));
        }
        for path in ["../secret", "private.pem", "src/../other", "/abs"] {
            policy.paths = vec![path.into()];
            assert!(policy.validate().is_err(), "{path}");
        }
    }
}
