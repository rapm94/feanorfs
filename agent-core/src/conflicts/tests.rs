use super::registry::ours_missing_label;
use super::*;
use crate::api::ApiClient;
use crate::conflict_artifacts::{write_new_durable, ArtifactRole};
use crate::ctx::SyncCtx;
use crate::head::SwapHeadResult;
use crate::hub::LocalHub;
use crate::local::ClientDb;
use crate::snapshot::{SnapshotEngine, SnapshotInput};
use feanorfs_common::{
    classify_conflict_kind, detect_concurrent_edits, hash_bytes, ConcurrentEdit, ConflictKind,
    FileState, SyncResponse,
};
use std::collections::{HashMap, HashSet};
use std::path::PathBuf;

fn st(path: &str, hash: &str, deleted: bool) -> FileState {
    FileState {
        path: path.into(),
        hash: hash.into(),
        size: 1,
        mtime: 1,
        deleted,
        mode: 0,
    }
}

#[test]
fn classify_edit_edit() {
    let base = st("f", "b", false);
    let ours = st("f", "o", false);
    let theirs = st("f", "t", false);
    assert_eq!(
        classify_conflict_kind(&base, Some(&ours), Some(&theirs), false),
        ConflictKind::EditEdit
    );
}

#[test]
fn classify_edit_delete() {
    let base = st("f", "b", false);
    let ours = st("f", "o", false);
    assert_eq!(
        classify_conflict_kind(&base, Some(&ours), None, true),
        ConflictKind::EditDelete
    );
}

#[test]
fn concurrent_delete_not_a_conflict() {
    let base = st("f", "b", false);
    let mut local = HashMap::new();
    local.insert("f".into(), st("f", "b", true));
    let mut their_deleted = HashSet::new();
    their_deleted.insert("f".into());
    let base_map = HashMap::from([("f".into(), base.clone())]);
    let edits = detect_concurrent_edits(
        &base_map,
        &local,
        &HashMap::new(),
        &their_deleted,
        vec!["f".into()],
        &HashSet::new(),
    );
    assert!(edits.is_empty());
}

#[test]
fn missing_local_delete_uses_the_deleted_locally_artifact_label() {
    assert_eq!(
        ours_missing_label(&ConflictKind::DeleteEdit),
        "deleted-locally"
    );
}

#[test]
fn filter_blocked_paths_strips_all_buckets() {
    let mut resp = SyncResponse {
        upload_required: vec!["a".into()],
        download_required: vec![st("b", "h", false)],
        delete_local: vec!["c".into()],
    };
    let blocked = HashSet::from(["a".into(), "b".into(), "c".into()]);
    filter_blocked_paths(&mut resp, &blocked);
    assert!(resp.upload_required.is_empty());
    assert!(resp.download_required.is_empty());
    assert!(resp.delete_local.is_empty());
}

#[test]
fn conflicts_pending_uses_db_only() {
    assert!(!conflicts_pending(None));
    assert!(!conflicts_pending(Some(&HashSet::new())));
    assert!(conflicts_pending(Some(&HashSet::from(["x".into()]))));
}

#[tokio::test]
async fn manual_resolution_refuses_a_held_sync_lock_before_reading_state() {
    let dir = tempfile::tempdir().unwrap();
    let base = dir.path().join("ws");
    std::fs::create_dir_all(&base).unwrap();
    let state = crate::workspace_layout::ensure_workspace_state(&base).unwrap();
    let hub = LocalHub::open(dir.path().join("hub-data"), None)
        .await
        .unwrap();
    let api = ApiClient::local(hub, None);
    let db = ClientDb::new(state).await.unwrap();
    let ctx = SyncCtx::new(
        &api,
        &db,
        &base,
        "test-ws",
        Some("test-password"),
        feanorfs_common::LegacyPolicy::Reject,
    );
    let _held = crate::lock::SyncLock::acquire(&base).unwrap();

    let single = resolve_conflict(&ctx, "file.txt", ResolveKeep::Cloud, None)
        .await
        .unwrap_err();
    assert!(single.to_string().contains("another sync is running"));
    let bulk = resolve_all_cloud_conflicts(&ctx).await.unwrap_err();
    assert!(bulk.to_string().contains("another sync is running"));
}

#[test]
fn allocator_refuses_case_folded_occupied_names() {
    let base = tempfile::tempdir().unwrap();
    let occupied = HashSet::from(["Foo (conflicted copy 1)".to_string()]);
    let name = allocate_conflict_copy_name(base.path(), "foo", &occupied).unwrap();
    assert_eq!(name, "foo (conflicted copy 2)");
}

#[test]
fn allocator_refuses_ascii_case_folded_occupied_names_across_numbers() {
    let base = tempfile::tempdir().unwrap();
    let occupied = HashSet::from([
        "FOO (conflicted copy 1)".to_string(),
        "Foo (conflicted copy 2)".to_string(),
    ]);
    let name = allocate_conflict_copy_name(base.path(), "foo", &occupied).unwrap();
    assert_eq!(name, "foo (conflicted copy 3)");
}

#[test]
fn allocator_refuses_nfc_normalized_occupied_names() {
    // The occupied set holds the NFD form ("Cafe\u{301}") while the
    // candidate is NFC ("Café"): both normalize-equal, so the candidate
    // must be refused even though the raw strings differ.
    let base = tempfile::tempdir().unwrap();
    let occupied = HashSet::from(["Cafe\u{301} (conflicted copy 1)".to_string()]);
    let name = allocate_conflict_copy_name(base.path(), "Café", &occupied).unwrap();
    assert_eq!(name, "Café (conflicted copy 2)");
}

#[test]
fn allocator_refuses_nfc_normalized_occupied_names_reverse_direction() {
    // The occupied set holds the NFC form; the input path itself is NFD
    // and can never produce a portable (NFC-canonical) candidate, so the
    // allocator fails closed instead of emitting a normalize-equal name.
    let base = tempfile::tempdir().unwrap();
    let occupied = HashSet::from(["Café (conflicted copy 1)".to_string()]);
    let error = allocate_conflict_copy_name(base.path(), "Cafe\u{301}", &occupied)
        .expect_err("an NFD input must fail closed");
    assert!(
        error.to_string().contains("no portable conflict-copy name"),
        "unexpected error: {error:#}"
    );
}

#[test]
fn allocator_skips_live_filesystem_claims() {
    let base = tempfile::tempdir().unwrap();
    std::fs::write(base.path().join("doc.txt (conflicted copy 1)"), b"claimed").unwrap();
    let occupied = HashSet::new();
    let name = allocate_conflict_copy_name(base.path(), "doc.txt", &occupied).unwrap();
    assert_eq!(name, "doc.txt (conflicted copy 2)");
}

#[tokio::test]
async fn concurrent_materialization_does_not_replace_another_conflicts_copy() {
    let base = tempfile::tempdir().unwrap();
    let occupied = HashSet::new();
    let name = allocate_conflict_copy_name(base.path(), "shared.txt", &occupied).unwrap();
    assert_eq!(name, "shared.txt (conflicted copy 1)");

    // A concurrent materializer claims the allocated name first; the
    // create-new write must fail closed instead of replacing the copy.
    let claimed = base.path().join(&name);
    std::fs::write(&claimed, b"other conflict's copy").unwrap();
    let error = write_new_durable(&claimed, b"replacement")
        .await
        .expect_err("create-new write must refuse an existing copy");
    assert!(
        error.chain().any(|cause| {
            cause
                .downcast_ref::<std::io::Error>()
                .is_some_and(|io| io.kind() == std::io::ErrorKind::AlreadyExists)
        }),
        "unexpected error: {error:#}"
    );
    assert_eq!(
        std::fs::read(&claimed).unwrap(),
        b"other conflict's copy",
        "the refused write must leave the concurrent copy untouched"
    );

    // The allocator now skips the claimed name on a fresh allocation.
    let next = allocate_conflict_copy_name(base.path(), "shared.txt", &occupied).unwrap();
    assert_eq!(next, "shared.txt (conflicted copy 2)");
}

// ---- Fingerprinted manual keep: guarded publication after CAS loss ----

const BASE_CONTENT: &[u8] = b"base-content";
const OURS_CONTENT: &[u8] = b"ours-content";
const THEIRS_CONTENT: &[u8] = b"theirs-content";
const CHANGED_THEIRS_CONTENT: &[u8] = b"changed-theirs";
const MANUAL_PATH: &str = "conflict.txt";

struct ManualKeepHarness {
    _hub_data: tempfile::TempDir,
    base: tempfile::TempDir,
    api: ApiClient,
    db: crate::local::ClientDb,
}

async fn manual_keep_harness() -> ManualKeepHarness {
    let hub_data = tempfile::tempdir().unwrap();
    let base = tempfile::tempdir().unwrap();
    let hub = crate::hub::LocalHub::open(hub_data.path().to_path_buf(), None)
        .await
        .unwrap();
    let api = ApiClient::local(std::sync::Arc::clone(&hub), None);
    let state = crate::workspace_layout::ensure_workspace_state(base.path()).unwrap();
    let db = crate::local::ClientDb::new(&state).await.unwrap();
    ManualKeepHarness {
        _hub_data: hub_data,
        base,
        api,
        db,
    }
}

impl ManualKeepHarness {
    fn ctx(&self) -> SyncCtx<'_> {
        SyncCtx::with_format_version(
            &self.api,
            &self.db,
            self.base.path(),
            "workspace",
            Some("shared-key"),
            feanorfs_common::LegacyPolicy::Reject,
            3,
        )
    }
}

fn manual_keep_state(path: &str, content: &[u8], mode: u32) -> FileState {
    FileState {
        path: path.to_string(),
        hash: hash_bytes(content),
        size: content.len() as u64,
        mtime: 1,
        deleted: false,
        mode,
    }
}

fn manual_keep_edit(path: &str) -> ConcurrentEdit {
    ConcurrentEdit::new(
        path.to_string(),
        Some(manual_keep_state(path, BASE_CONTENT, 0)),
        Some(manual_keep_state(path, OURS_CONTENT, 0)),
        Some(manual_keep_state(path, THEIRS_CONTENT, 0)),
    )
}

async fn publish_manual_keep_conflict_head(ctx: &SyncCtx<'_>, edit: &ConcurrentEdit) -> String {
    let id = write_manual_keep_conflict_head(ctx, edit).await;
    let expected = ctx.api.get_head(ctx.workspace_id()).await.unwrap();
    match ctx
        .api
        .swap_head(ctx.workspace_id(), expected.as_deref(), &id)
        .await
        .unwrap()
    {
        SwapHeadResult::Swapped => id,
        _ => panic!("head must swap"),
    }
}

/// Writes a conflict head snapshot WITHOUT swapping it in: the lost-CAS
/// injector swaps it into place during the CAS window.
async fn write_manual_keep_conflict_head(ctx: &SyncCtx<'_>, edit: &ConcurrentEdit) -> String {
    let engine = SnapshotEngine::new(ctx);
    engine
        .write(SnapshotInput {
            files: &HashMap::new(),
            conflicts: std::slice::from_ref(edit),
            parents: vec![],
            author: "test",
            message: None,
        })
        .await
        .unwrap()
}

async fn upload_manual_keep_legs(ctx: &SyncCtx<'_>) {
    for content in [
        BASE_CONTENT,
        OURS_CONTENT,
        THEIRS_CONTENT,
        CHANGED_THEIRS_CONTENT,
    ] {
        ctx.api
            .upload_object(ctx.workspace_id(), &hash_bytes(content), content.to_vec())
            .await
            .unwrap();
    }
}

/// Registers the conflict at `head` as a fingerprinted pending record and
/// materializes the cloud artifact (`keep --cloud` reads it).
async fn register_manual_keep_conflict(
    ctx: &SyncCtx<'_>,
    head: &str,
    edit: &ConcurrentEdit,
) -> PathBuf {
    let engine = SnapshotEngine::new(ctx);
    let snapshot = engine.load_snapshot(head).await.unwrap();
    let identity = crate::conflict_artifacts::conflict_identity_from_edit(
        ctx.workspace_id(),
        head,
        head,
        &snapshot.root,
        edit,
        ConflictKind::EditEdit,
        &crate::conflict_artifacts::IdentityBinding::default(),
    );
    let fingerprint = feanorfs_common::compute_conflict_identity_fingerprint(&identity);
    let dir = ctx.state_dir().unwrap().join("conflicts/manual-keep");
    std::fs::create_dir_all(&dir).unwrap();
    let cloud_dest =
        crate::conflict_artifacts::resolve_artifact(&dir, &edit.path, ArtifactRole::Cloud);
    std::fs::write(&cloud_dest, THEIRS_CONTENT).unwrap();
    ctx.db
        .upsert_conflict_fingerprinted(
            &edit.path,
            &ConflictKind::EditEdit,
            &dir.to_string_lossy(),
            1,
            &identity,
            &fingerprint,
        )
        .await
        .unwrap();
    dir
}

/// Lost CAS with an UNCHANGED conflict: the plan is discarded, ALL
/// validation restarts from the new head, and the manual keep publishes
/// on the fresh pass — never degrading to path-only publication.
#[tokio::test]
async fn manual_keep_lost_cas_restarts_validation_and_succeeds() {
    let h = manual_keep_harness().await;
    let ctx = h.ctx();
    upload_manual_keep_legs(&ctx).await;
    let head = publish_manual_keep_conflict_head(&ctx, &manual_keep_edit(MANUAL_PATH)).await;
    register_manual_keep_conflict(&ctx, &head, &manual_keep_edit(MANUAL_PATH)).await;

    crate::snapshot::inject_lost_cas(1, None);
    resolve_conflict(&ctx, MANUAL_PATH, ResolveKeep::Cloud, None)
        .await
        .expect("manual keep must publish after a lost-CAS restart");

    // The conflict is gone from the new head and the registry.
    let new_head = ctx.api.get_head(ctx.workspace_id()).await.unwrap().unwrap();
    assert_ne!(new_head, head);
    let state = SnapshotEngine::new(&ctx)
        .load_state(&new_head)
        .await
        .unwrap();
    assert!(state
        .conflicts
        .iter()
        .all(|conflict| conflict.path != MANUAL_PATH));
    assert!(ctx
        .db
        .get_conflict_record(MANUAL_PATH)
        .await
        .unwrap()
        .is_none());
    // The resolved bytes were written to the worktree.
    assert_eq!(
        std::fs::read(ctx.base.join(MANUAL_PATH)).unwrap(),
        THEIRS_CONTENT
    );
}

/// Lost CAS followed by a CHANGED conflict: revalidation from the new
/// head detects the identity change, publication fails closed with a
/// typed error, and the conflict + registry record survive for manual
/// action — there is NO fallback to path-only publication.
#[tokio::test]
async fn manual_keep_lost_cas_then_changed_conflict_fails_closed() {
    let h = manual_keep_harness().await;
    let ctx = h.ctx();
    upload_manual_keep_legs(&ctx).await;
    let head = publish_manual_keep_conflict_head(&ctx, &manual_keep_edit(MANUAL_PATH)).await;
    register_manual_keep_conflict(&ctx, &head, &manual_keep_edit(MANUAL_PATH)).await;

    // The conflict changes DURING the CAS window (new theirs leg): the
    // changed head is written but not swapped; the lost-CAS injector
    // swaps it into place while the manual keep is publishing.
    let mut changed_edit = manual_keep_edit(MANUAL_PATH);
    changed_edit.theirs = Some(manual_keep_state(MANUAL_PATH, CHANGED_THEIRS_CONTENT, 0));
    let changed_head = write_manual_keep_conflict_head(&ctx, &changed_edit).await;
    crate::snapshot::inject_lost_cas(1, Some(changed_head.clone()));

    let error = resolve_conflict(&ctx, MANUAL_PATH, ResolveKeep::Cloud, None)
        .await
        .expect_err("a changed conflict must fail closed");
    assert!(
        error
            .to_string()
            .contains("changed after the manual choice"),
        "unexpected error: {error:#}"
    );

    // The changed conflict survives on the new head (no path-only
    // publication happened) and the registry record is preserved.
    assert_eq!(
        ctx.api.get_head(ctx.workspace_id()).await.unwrap().unwrap(),
        changed_head
    );
    let state = SnapshotEngine::new(&ctx)
        .load_state(&changed_head)
        .await
        .unwrap();
    assert!(
        state
            .conflicts
            .iter()
            .any(|conflict| conflict.path == MANUAL_PATH),
        "the changed conflict must survive on the head"
    );
    let record = ctx
        .db
        .get_conflict_record(MANUAL_PATH)
        .await
        .unwrap()
        .expect("registry record must be preserved");
    assert_eq!(record.status, "pending");
    assert!(ctx.db.is_conflict_fingerprinted(MANUAL_PATH).await.unwrap());
}

/// Lost CAS followed by the conflict DISAPPEARING: revalidation fails
/// closed and the registry record is preserved for manual action.
#[tokio::test]
async fn manual_keep_lost_cas_then_conflict_disappears_fails_closed() {
    let h = manual_keep_harness().await;
    let ctx = h.ctx();
    upload_manual_keep_legs(&ctx).await;
    let head = publish_manual_keep_conflict_head(&ctx, &manual_keep_edit(MANUAL_PATH)).await;
    register_manual_keep_conflict(&ctx, &head, &manual_keep_edit(MANUAL_PATH)).await;

    // The conflict is resolved away DURING the CAS window: a bare head
    // with no conflicts at all is written but not swapped; the lost-CAS
    // injector swaps it into place while the manual keep is publishing.
    let engine = SnapshotEngine::new(&ctx);
    let bare_head = engine
        .write(SnapshotInput {
            files: &HashMap::new(),
            conflicts: &[],
            parents: vec![],
            author: "test",
            message: None,
        })
        .await
        .unwrap();
    crate::snapshot::inject_lost_cas(1, Some(bare_head.clone()));

    let error = resolve_conflict(&ctx, MANUAL_PATH, ResolveKeep::Cloud, None)
        .await
        .expect_err("a disappeared conflict must fail closed");
    assert!(
        error.to_string().contains("no longer exists"),
        "unexpected error: {error:#}"
    );
    assert!(ctx
        .db
        .get_conflict_record(MANUAL_PATH)
        .await
        .unwrap()
        .is_some());
}
