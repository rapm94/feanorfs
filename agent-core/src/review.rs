//! A draft is inert data in the encrypted mirror. Only an explicit local
//! decision can publish the proposed files and remove the draft in one CAS.
use crate::{
    queue::load_offer,
    snapshot::SnapshotInput,
    workers::JobState,
    workspace_read::{CandidateOpenError, WorkspaceReadRoot},
    FileState, SnapshotEngine, SwapHeadResult, SyncCtx,
};
use anyhow::{ensure, Context, Result};
use feanorfs_common::{hash_bytes, is_safe_rel_path, is_valid_hash};
use serde::{Deserialize, Serialize};
use std::collections::{BTreeMap, HashMap};

pub const MAX_FILE: usize = 256 * 1024;
const MAX_DRAFT: usize = 2 * 1024 * 1024;

#[derive(Debug, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct Draft {
    pub request: String,
    pub files: BTreeMap<String, String>,
}

pub fn draft_name(request: &str) -> Result<String> {
    ensure!(is_valid_hash(request), "expected a full request ID");
    Ok(format!("review-{request}.ffdraft"))
}

pub fn validate_targets(paths: &[String]) -> Result<()> {
    ensure!((1..=4).contains(&paths.len()), "request one to four files");
    for (i, path) in paths.iter().enumerate() {
        let key = path.to_lowercase();
        ensure!(
            path.len() <= 1024
                && is_safe_rel_path(path)
                && !crate::is_peer_secret_path(path)
                && !key.ends_with(".ffdraft")
                && key
                    .split('/')
                    .all(|c| !c.starts_with('.') && c != "cachedir.tag")
                && !paths[..i].iter().any(|other| collides(path, other)),
            "expected distinct portable non-credential file paths"
        );
    }
    Ok(())
}

#[derive(Clone, Debug, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct ReviewInput {
    pub request: String,
    pub apply: Option<String>,
    pub reject: Option<String>,
}

#[derive(Debug, Serialize)]
pub struct ReviewReport {
    pub request: String,
    pub digest: String,
    pub paths: Vec<String>,
    pub stale: bool,
    pub decision: Option<&'static str>,
    pub snapshot: Option<String>,
    #[serde(skip_serializing_if = "Vec::is_empty")]
    pub diffs: Vec<String>,
}

fn same(a: Option<&FileState>, b: Option<&FileState>) -> bool {
    a.map(|f| (&f.hash, f.mode)) == b.map(|f| (&f.hash, f.mode))
}

async fn local_matches(
    root: &WorkspaceReadRoot,
    path: &str,
    before: Option<&FileState>,
    password: &str,
) -> Result<bool> {
    let Some(before) = before else {
        return Ok(match root.open_regular(path) {
            Ok(_) => false,
            Err(error)
                if matches!(
                    error.downcast_ref::<CandidateOpenError>(),
                    Some(CandidateOpenError::NotFound(_))
                ) =>
            {
                true
            }
            Err(error) => return Err(error),
        });
    };
    let (data, meta) = root.read_regular_stable(path, MAX_FILE as u64).await?;
    Ok(crate::crypto::seal(&data, password, path)?.0 == before.hash
        && crate::snapshot::portable_file_mode(&meta) == before.mode)
}

async fn text(ctx: &SyncCtx<'_>, file: &FileState, limit: usize) -> Result<String> {
    ensure!(file.size <= limit as u64, "review file too large");
    let bytes = crate::large_file::read_bytes(ctx, &file.path, &file.hash, file.size).await?;
    ensure!(
        bytes.len() <= limit && !bytes.contains(&0),
        "expected bounded text"
    );
    Ok(String::from_utf8(bytes)?)
}

/// Fetch the exact source at submission. The worker keeps these bytes local.
pub async fn originals(
    ctx: &SyncCtx<'_>,
    request: &str,
    paths: &[String],
) -> Result<BTreeMap<String, Option<String>>> {
    validate_targets(paths)?;
    let (message, spec) = load_offer(ctx, request).await?;
    ensure!(
        spec.paths == paths && matches!(spec.task.as_str(), "edit" | "code"),
        "request paths changed"
    );
    let snapshot = SnapshotEngine::new(ctx)
        .load_state(&message.about_snapshot)
        .await?;
    ensure!(
        snapshot.conflicts.is_empty(),
        "resolve conflicts before drafting"
    );
    original_text(ctx, &spec, &snapshot.files).await
}

// Reject file/directory conflicts and case aliases before spending a model call.
// Two paths can share a directory only if the spelling agrees on both hosts.
fn collides(path: &str, other: &str) -> bool {
    let mut a = path.split('/');
    let mut b = other.split('/');
    loop {
        match (a.next(), b.next()) {
            (Some(left), Some(right)) if left == right => continue,
            (Some(left), Some(right)) => return left.to_lowercase() == right.to_lowercase(),
            _ => return true,
        }
    }
}

async fn original_text(
    ctx: &SyncCtx<'_>,
    spec: &feanorfs_common::queue_contract::TaskSpec,
    base: &HashMap<String, FileState>,
) -> Result<BTreeMap<String, Option<String>>> {
    ensure!(
        matches!(spec.task.as_str(), "edit" | "code"),
        "expected code or edit"
    );
    let mut files = BTreeMap::new();
    for path in &spec.paths {
        let old = match base.get(path) {
            Some(file) => Some(text(ctx, file, MAX_FILE).await?),
            None => {
                ensure!(
                    !base.keys().any(|other| collides(path, other)),
                    "target collides with an existing path"
                );
                None
            }
        };
        ensure!(
            old.is_some() == (spec.task == "edit"),
            "use edit for existing files and code for new files"
        );
        files.insert(path.clone(), old);
    }
    Ok(files)
}

/// Review against the submitted snapshot, never a later tree chosen by the author.
pub async fn review(ctx: &SyncCtx<'_>, args: ReviewInput) -> Result<ReviewReport> {
    ensure!(
        args.apply.is_none() || args.reject.is_none(),
        "choose one review decision"
    );
    ensure!(
        ctx.format_version() == 3,
        "review requires a format-v3 mirror"
    );
    let name = draft_name(&args.request)?;
    let (message, spec) = load_offer(ctx, &args.request).await?;
    validate_targets(&spec.paths)?;
    let _guard =
        crate::lock::try_acquire_sync_lock(ctx.base, std::time::Duration::from_secs(5)).await?;
    let window = crate::messages::queue_window(ctx, Some(&args.request)).await?;
    let job = crate::workers::job(&message, &window.messages);
    ensure!(
        !window.cursor_reset && job.state == JobState::Result,
        "review requires a unique completed queue result"
    );
    let engine = SnapshotEngine::new(ctx);
    let mut head = engine.load_state(&window.cursor).await?;
    ensure!(head.conflicts.is_empty(), "resolve conflicts before review");
    let artifact = head
        .files
        .remove(&name)
        .context("no pending draft for this request")?;
    let published = engine
        .load_files(
            job.about_snapshot
                .as_deref()
                .context("missing result snapshot")?,
        )
        .await?;
    ensure!(
        same(Some(&artifact), published.get(&name)),
        "draft changed after publication"
    );
    let encoded = text(ctx, &artifact, MAX_DRAFT).await?;
    let draft: Draft = serde_json::from_str(&encoded)?;
    ensure!(
        draft.request == args.request && draft.files.keys().eq(spec.paths.iter()),
        "draft does not match the queue request"
    );
    let digest = hash_bytes(encoded.as_bytes());
    if let Some(token) = args.apply.as_ref().or(args.reject.as_ref()) {
        ensure!(
            token == &digest,
            "review digest mismatch, inspect the draft again"
        );
    }
    let base = engine.load_files(&message.about_snapshot).await?;
    let original = original_text(ctx, &spec, &base).await?;
    let mut stale = false;
    let mut diffs = Vec::new();
    for (path, after) in &draft.files {
        ensure!(
            after.len() <= MAX_FILE && !after.contains('\0'),
            "invalid draft text"
        );
        let before = original[path].as_deref().unwrap_or_default();
        ensure!(before != after, "draft has no changes for {path}");
        stale |= !same(base.get(path), head.files.get(path))
            || (!base.contains_key(path) && head.files.keys().any(|other| collides(path, other)));
        let patch = diffy::create_patch(before, after);
        diffs.push(patch.to_string());
    }
    let mut report = ReviewReport {
        request: args.request,
        digest,
        paths: spec.paths,
        stale,
        decision: None,
        snapshot: None,
        diffs,
    };
    if args.apply.is_none() && args.reject.is_none() {
        return Ok(report);
    }
    if args.apply.is_some() {
        ensure!(
            !stale,
            "source changed since submission, request a new draft"
        );
        let root = WorkspaceReadRoot::open(ctx.base)?;
        for (path, after) in &draft.files {
            let (hash, encrypted) =
                crate::crypto::seal(after.as_bytes(), ctx.password_str(), path)?;
            ctx.api
                .upload_object(ctx.workspace_id(), &hash, encrypted)
                .await?;
            let file = FileState {
                path: path.clone(),
                hash,
                size: after.len() as u64,
                mtime: 0,
                deleted: false,
                mode: base.get(path).map_or(0, |f| f.mode),
            };
            ensure!(
                text(ctx, &file, MAX_FILE).await? == *after,
                "uploaded draft failed verification"
            );
            head.files.insert(path.clone(), file);
        }
        for path in &report.paths {
            ensure!(
                local_matches(&root, path, base.get(path), ctx.password_str()).await?,
                "local file changed or not hydrated, inspect {path}"
            );
        }
    }
    let id = engine
        .write(SnapshotInput {
            files: &head.files,
            conflicts: &[],
            parents: vec![window.cursor.clone()],
            author: &crate::agent_identity(None),
            message: None,
        })
        .await?;
    ensure!(
        matches!(
            ctx.api
                .swap_head(ctx.workspace_id(), Some(&window.cursor), &id)
                .await?,
            SwapHeadResult::Swapped
        ),
        "workspace head changed, review again"
    );
    report.decision = Some(if args.apply.is_some() {
        "applied"
    } else {
        "rejected"
    });
    report.snapshot = Some(id);
    report.diffs.clear();
    Ok(report)
}

#[cfg(test)]
mod tests {
    use super::*;
    #[test]
    fn only_distinct_ordinary_targets() {
        for bad in [
            "../escape",
            ".git/config",
            "sub/.env",
            "private.key",
            "foo.ffdraft",
            "d/CACHEDIR.TAG",
        ] {
            assert!(validate_targets(&[bad.into()]).is_err());
        }
        for other in ["src", "SRC/LIB.RS", "src/lib.rs/child", "SRC/other.rs"] {
            assert!(validate_targets(&["src/lib.rs".into(), other.into()]).is_err());
        }
        assert!(validate_targets(&["src/main.rs".into(), "tests/demo.ts".into()]).is_ok());
    }
}
