use super::{core, Blocked, Check, SyncCtx};
use anyhow::{ensure, Context, Result};
use core::agent::{VerificationAccess, VerificationCandidate};
use core::{ObjectStore, SnapshotEngine};
use sha2::{Digest, Sha256};
use std::process::Stdio;
use std::time::Duration;

pub(super) async fn source_tree(ctx: &SyncCtx<'_>, id: &str) -> Result<String> {
    let snapshot = SnapshotEngine::new(ctx).load_snapshot(id).await?;
    let entry = ObjectStore::new(ctx)
        .resolve_path(&snapshot.root, "source")
        .await?
        .filter(|e| e.is_dir())
        .context("no synchronized source/ directory")?;
    Ok(entry.hash)
}

fn validate_cases(bytes: &[u8]) -> Result<usize> {
    let text = std::str::from_utf8(bytes)?;
    ensure!(!text.is_empty(), "no path cases");
    for line in text.lines() {
        let (expected, path) = line.split_once('\t').context("bad case")?;
        ensure!(
            matches!(expected, "1" | "0")
                && feanorfs_common::is_safe_rel_path(path) == (expected == "1"),
            "path expectation failed"
        );
    }
    Ok(text.lines().count())
}

pub(super) async fn paths(ctx: &SyncCtx<'_>, id: &str) -> Result<String> {
    let snapshot = SnapshotEngine::new(ctx).load_snapshot(id).await?;
    let store = ObjectStore::new(ctx);
    let entry = store
        .resolve_path(&snapshot.root, "paths.tsv")
        .await?
        .context(Blocked("Missing paths.tsv"))?;
    let bytes = store.read_entry_bytes(&entry, "paths.tsv", 65536).await?;
    let count = validate_cases(&bytes).context(Blocked("Rust path expectations failed"))?;
    use std::fmt::Write as _;
    let mut digest = String::new();
    for byte in Sha256::digest(&bytes) {
        write!(digest, "{byte:02x}")?;
    }
    Ok(format!(
        "Rust path validation passed for {count} cases in paths.tsv sha256={digest}"
    ))
}

pub(super) async fn test(ctx: &SyncCtx<'_>, id: &str, check: &Check) -> Result<String> {
    ensure!(
        source_tree(ctx, id).await? == check.tree,
        Blocked(
            "Source changed since local review. Approve the new source tree before running tests."
        )
    );
    let access = VerificationAccess {
        paths: vec!["source/**".into()],
        expires_at_ms: None,
    };
    let candidate = VerificationCandidate::prepare_with_access(ctx, id, &access)
        .await
        .context(Blocked(
            "Request tree is stale or conflicted. Check the current source before testing.",
        ))?;
    let dir = ctx.state_dir()?.join("native-worker");
    std::fs::create_dir_all(&dir)?;
    let log = core::fs_util::open_private_persistent(&dir.join("last-common.log"))?;
    log.set_len(0)?;
    let mut command = tokio::process::Command::new(&check.cargo);
    super::super::agent_live::checker_environment(&mut command);
    let tools = check.cargo.parent().context("missing Cargo bin")?;
    let path = std::env::join_paths(std::iter::once(tools.to_path_buf()).chain(
        std::env::split_paths(&std::env::var_os("PATH").unwrap_or_default()),
    ))?;
    command
        .current_dir(&dir)
        .env("PATH", path)
        .env("CARGO_HOME", &check.cargo_home)
        .env("CARGO_TARGET_DIR", dir.join("target"))
        .env("CARGO_PROFILE_DEV_DEBUG", "0")
        .env("CARGO_PROFILE_TEST_DEBUG", "0")
        // No debug info was requested. Skip the redundant objcopy pass,
        // which also assumes rustup's dynamic loader environment on macOS.
        .env("CARGO_PROFILE_DEV_STRIP", "none")
        .env("CARGO_PROFILE_TEST_STRIP", "none")
        .env("CARGO_INCREMENTAL", "0")
        .args(["test", "--offline", "--locked", "--manifest-path"])
        .arg(candidate.path().join("source/Cargo.toml"))
        .args(["-p", "feanorfs-common"])
        .stdin(Stdio::null())
        .stdout(log.try_clone()?)
        .stderr(log)
        .kill_on_drop(true);
    let status = tokio::time::timeout(Duration::from_secs(300), command.status()).await??;
    ensure!(
        status.success(),
        Blocked(
            "Rust tests failed. Inspect native-worker/last-common.log in local workspace state."
        )
    );
    candidate.check_inputs()?;
    let head = ctx
        .api
        .get_head(ctx.workspace_id())
        .await?
        .context("missing head")?;
    ensure!(
        VerificationCandidate::same_tree(ctx, id, &head).await?,
        Blocked("Files changed during verification")
    );
    Ok(format!(
        "cargo test --locked --offline -p feanorfs-common passed. source={}",
        check.tree
    ))
}

#[cfg(test)]
mod tests {
    #[test]
    fn path_checks_use_the_portable_predicate() {
        assert_eq!(
            super::validate_cases(b"1\tsrc/main.rs\n0\t../outside\n").unwrap(),
            2
        );
        assert!(super::validate_cases(b"1\t../outside").is_err());
    }
}
