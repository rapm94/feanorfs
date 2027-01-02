use super::store::{
    history_trim_is_due, ReachabilityLimits, ReachabilityWalk, HISTORY_TRIM_STAMP,
    REACHABILITY_LIMITS,
};
use super::*;
use crate::api::ApiClient;
use crate::ctx::SyncCtx;
use crate::hub::LocalHub;
use crate::local::ClientDb;
use feanorfs_common::{ConcurrentEdit, FileState, Snapshot, TreeChangeKind, TreeEntry};
use std::collections::{HashMap, HashSet};
use std::io::{Seek as _, Write as _};

const TEST_PASSWORD: &str = "unit-test-password";

#[tokio::test]
async fn conflict_tree_roundtrip_preserves_visible_and_hidden_modes() {
    let dir = tempfile::tempdir().unwrap();
    let base = dir.path().join("ws");
    std::fs::create_dir_all(&base).unwrap();
    let state_dir = crate::workspace_layout::ensure_workspace_state(&base).unwrap();
    let hub = LocalHub::open(dir.path().join("hub-data"), None)
        .await
        .unwrap();
    let api = ApiClient::local(hub, None);
    let db = ClientDb::new(state_dir).await.unwrap();
    let ctx = SyncCtx::new(
        &api,
        &db,
        &base,
        "test-ws",
        Some(TEST_PASSWORD),
        feanorfs_common::LegacyPolicy::Reject,
    );
    let ordinary = FileState {
        path: "run.sh".into(),
        hash: feanorfs_common::hash_bytes(b"ordinary"),
        size: 8,
        mtime: 0,
        deleted: false,
        mode: 0,
    };
    let executable = FileState {
        hash: feanorfs_common::hash_bytes(b"executable"),
        size: 10,
        mode: feanorfs_common::EXECUTABLE_MODE,
        ..ordinary.clone()
    };
    let visible = FileState {
        hash: feanorfs_common::hash_bytes(b"visible"),
        size: 7,
        ..ordinary.clone()
    };
    let conflict = ConcurrentEdit::new(
        "run.sh".into(),
        Some(ordinary),
        Some(executable),
        Some(visible),
    );
    let bundle =
        feanorfs_common::flat_to_tree_with_conflicts(&HashMap::new(), &[conflict]).unwrap();
    let objects = ObjectStore::new(&ctx);
    let root = objects.put_bundle(&bundle).await.unwrap();
    let loaded = objects.shared_tree_state(&root).await.unwrap();
    let mut editable = objects.get_tree_state(&root).await.unwrap();
    editable.files.clear();
    editable.conflicts.clear();

    assert_eq!(loaded.files["run.sh"].mode, 0);
    assert_eq!(loaded.conflicts.len(), 1);
    let conflict = &loaded.conflicts[0];
    assert_eq!(conflict.base.as_ref().unwrap().mode, 0);
    assert_eq!(
        conflict.ours.as_ref().unwrap().mode,
        feanorfs_common::EXECUTABLE_MODE
    );
    assert_eq!(conflict.theirs.as_ref().unwrap().mode, 0);
}

async fn hidden_chunked_conflict(ctx: &SyncCtx<'_>) -> (String, String) {
    const SIZE: u64 = 65 * 1024 * 1024 + 5;

    // Chunked file with a deterministic first chunk.
    let path = ctx.base.join("large.bin");
    let mut file = std::fs::File::create(&path).unwrap();
    file.set_len(SIZE).unwrap();
    file.seek(std::io::SeekFrom::Start(0)).unwrap();
    file.write_all(b"A-LARGEMK").unwrap();
    file.sync_all().unwrap();
    drop(file);
    let fingerprint = crate::large_file::fingerprint(ctx.base, TEST_PASSWORD, "large.bin").unwrap();
    crate::large_file::upload(ctx, "large.bin", &fingerprint.encrypted_hash)
        .await
        .unwrap();

    // Visible leg = theirs (small); hidden leg = ours (the chunked file).
    let small_hash = feanorfs_common::hash_bytes(b"tiny");
    let conflict = ConcurrentEdit::new(
        "large.bin".to_string(),
        None,
        Some(FileState {
            path: "large.bin".into(),
            hash: fingerprint.encrypted_hash.clone(),
            size: SIZE,
            mtime: 0,
            deleted: false,
            mode: 0,
        }),
        Some(FileState {
            path: "large.bin".into(),
            hash: small_hash,
            size: 4,
            mtime: 0,
            deleted: false,
            mode: 0,
        }),
    );
    let bundle =
        feanorfs_common::flat_to_tree_with_conflicts(&HashMap::new(), &[conflict]).unwrap();
    let objects = ObjectStore::new(ctx);
    let root = objects.put_bundle(&bundle).await.unwrap();
    let id = objects
        .put_snapshot(&Snapshot {
            root,
            parents: Vec::new(),
            author: "test".into(),
            created_at_ms: 0,
            message: None,
        })
        .await
        .unwrap();
    (id, fingerprint.encrypted_hash)
}

/// A conflict entry's hidden (non-visible) leg may be a chunked file while
/// the visible leg is small. Its chunk hashes must still be included in
/// snapshot reachability or server GC can delete them.
#[tokio::test]
async fn reachability_expands_hidden_chunked_conflict_leg() {
    const CHUNK_BYTES: usize = crate::large_file::CHUNK_BYTES;
    let harness = PrunedHistory::new().await;
    let ctx = harness.ctx();
    let objects = ObjectStore::new(&ctx);
    let (id, _) = hidden_chunked_conflict(&ctx).await;
    let hashes = objects.snapshot_reachability(&id, true).await.unwrap();

    // Chunk 0 of the hidden leg, sealed exactly like the engine seals it.
    let mut chunk0 = vec![0_u8; CHUNK_BYTES];
    chunk0[..9].copy_from_slice(b"A-LARGEMK");
    let sealed0 = feanorfs_common::pack_bytes(
        &chunk0,
        TEST_PASSWORD,
        &format!("feanorfs-file-chunk-v1\0large.bin\0{index}", index = 0),
    )
    .unwrap();
    let chunk0_hash = feanorfs_common::hash_bytes(&sealed0);
    assert!(
        hashes.contains(&chunk0_hash),
        "hidden chunked conflict leg chunks must be reachable"
    );
    let mut incomplete = hashes;
    incomplete.retain(|id| id != &chunk0_hash);
    assert!(objects.trim_history(&id, &incomplete, 0).await.is_err());
}

/// The visible leg keeps its fast path: a small visible leg is not fetched
/// for chunk expansion, and a chunked visible leg still expands.
#[tokio::test]
async fn reachability_visible_leg_chunk_expansion_uses_stored_size() {
    const SIZE: u64 = 65 * 1024 * 1024 + 5;
    const CHUNK_BYTES: usize = crate::large_file::CHUNK_BYTES;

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
        Some(TEST_PASSWORD),
        feanorfs_common::LegacyPolicy::Reject,
    );

    let path = base.join("large.bin");
    let mut file = std::fs::File::create(&path).unwrap();
    file.set_len(SIZE).unwrap();
    file.seek(std::io::SeekFrom::Start(0)).unwrap();
    file.write_all(b"B-LARGEMK").unwrap();
    file.sync_all().unwrap();
    drop(file);
    let fingerprint = crate::large_file::fingerprint(&base, TEST_PASSWORD, "large.bin").unwrap();
    crate::large_file::upload(&ctx, "large.bin", &fingerprint.encrypted_hash)
        .await
        .unwrap();

    // Visible leg = theirs = the chunked file itself.
    let conflict = ConcurrentEdit::new(
        "large.bin".to_string(),
        None,
        Some(FileState {
            path: "large.bin".into(),
            hash: fingerprint.encrypted_hash.clone(),
            size: SIZE,
            mtime: 0,
            deleted: false,
            mode: 0,
        }),
        Some(FileState {
            path: "large.bin".into(),
            hash: fingerprint.encrypted_hash.clone(),
            size: SIZE,
            mtime: 0,
            deleted: false,
            mode: 0,
        }),
    );
    let bundle =
        feanorfs_common::flat_to_tree_with_conflicts(&HashMap::new(), &[conflict]).unwrap();
    let objects = ObjectStore::new(&ctx);
    let root = objects.put_bundle(&bundle).await.unwrap();
    let id = objects
        .put_snapshot(&Snapshot {
            root,
            parents: Vec::new(),
            author: "test".into(),
            created_at_ms: 0,
            message: None,
        })
        .await
        .unwrap();
    let hashes = objects.snapshot_reachability(&id, true).await.unwrap();

    let mut chunk0 = vec![0_u8; CHUNK_BYTES];
    chunk0[..9].copy_from_slice(b"B-LARGEMK");
    let sealed0 = feanorfs_common::pack_bytes(
        &chunk0,
        TEST_PASSWORD,
        &format!("feanorfs-file-chunk-v1\0large.bin\0{index}", index = 0),
    )
    .unwrap();
    let chunk0_hash = feanorfs_common::hash_bytes(&sealed0);
    assert!(hashes.contains(&chunk0_hash));
}

#[tokio::test]
async fn reachability_includes_parent_snapshots_and_repairs_cached_missing_objects() {
    let dir = tempfile::tempdir().unwrap();
    let base = dir.path().join("ws");
    std::fs::create_dir_all(&base).unwrap();
    let state = crate::workspace_layout::ensure_workspace_state(&base).unwrap();
    let hub_data = dir.path().join("hub-data");
    let hub = LocalHub::open(hub_data.clone(), None).await.unwrap();
    let api = ApiClient::local(hub, None);
    let db = ClientDb::new(state).await.unwrap();
    let ctx = SyncCtx::new(
        &api,
        &db,
        &base,
        "test-ws",
        Some(TEST_PASSWORD),
        feanorfs_common::LegacyPolicy::Reject,
    );
    let objects = ObjectStore::new(&ctx);
    let bundle = feanorfs_common::flat_to_tree_with_conflicts(&HashMap::new(), &[]).unwrap();
    let parent_root = objects.put_bundle(&bundle).await.unwrap();
    let parent_id = objects
        .put_snapshot(&Snapshot {
            root: parent_root.clone(),
            parents: Vec::new(),
            author: "parent".into(),
            created_at_ms: 1,
            message: None,
        })
        .await
        .unwrap();
    let child_id = objects
        .put_snapshot(&Snapshot {
            root: parent_root.clone(),
            parents: vec![parent_id.clone()],
            author: "child".into(),
            created_at_ms: 2,
            message: None,
        })
        .await
        .unwrap();

    let hashes = objects
        .snapshot_reachability(&child_id, true)
        .await
        .unwrap();
    assert!(hashes.contains(&child_id));
    assert!(hashes.contains(&parent_id));
    assert!(hashes.contains(&parent_root));

    tokio::fs::remove_file(hub_data.join("blobs").join(&parent_id))
        .await
        .unwrap();
    objects.publish_manifest(&child_id, &hashes).await.unwrap();
    assert!(hub_data.join("blobs").join(parent_id).is_file());
}

struct PrunedHistory {
    _dir: tempfile::TempDir,
    base: std::path::PathBuf,
    hub_data: std::path::PathBuf,
    api: ApiClient,
    db: ClientDb,
}

impl PrunedHistory {
    async fn new() -> Self {
        let dir = tempfile::tempdir().unwrap();
        let base = dir.path().join("ws");
        std::fs::create_dir_all(&base).unwrap();
        let state = crate::workspace_layout::ensure_workspace_state(&base).unwrap();
        let hub_data = dir.path().join("hub-data");
        let hub = LocalHub::open(hub_data.clone(), None).await.unwrap();
        Self {
            _dir: dir,
            base,
            hub_data,
            api: ApiClient::local(hub, None),
            db: ClientDb::new(state).await.unwrap(),
        }
    }

    fn ctx(&self) -> SyncCtx<'_> {
        SyncCtx::new(
            &self.api,
            &self.db,
            &self.base,
            "test-ws",
            Some(TEST_PASSWORD),
            feanorfs_common::LegacyPolicy::Reject,
        )
    }

    fn forget(&self, ctx: &SyncCtx<'_>, hash: &str) {
        let _ = std::fs::remove_file(self.hub_data.join("blobs").join(hash));
        let _ = std::fs::remove_file(ctx.state_dir().unwrap().join("objects").join(hash));
    }
}

async fn file_blob(ctx: &SyncCtx<'_>, content: &[u8]) -> String {
    let hash = feanorfs_common::hash_bytes(content);
    ctx.api
        .upload_object(ctx.workspace_id(), &hash, content.to_vec())
        .await
        .unwrap();
    hash
}

async fn snapshot_with(
    objects: &ObjectStore<'_, '_>,
    files: &[(&str, &str)],
    parents: Vec<String>,
) -> (String, String) {
    let files = files
        .iter()
        .map(|(path, hash)| {
            (
                (*path).to_string(),
                FileState {
                    path: (*path).to_string(),
                    hash: (*hash).to_string(),
                    size: 4,
                    mtime: 0,
                    deleted: false,
                    mode: 0,
                },
            )
        })
        .collect::<HashMap<_, _>>();
    let bundle = feanorfs_common::flat_to_tree_with_conflicts(&files, &[]).unwrap();
    let root = objects.put_bundle(&bundle).await.unwrap();
    let id = objects
        .put_snapshot(&Snapshot {
            root: root.clone(),
            parents,
            author: "test".into(),
            created_at_ms: 0,
            message: None,
        })
        .await
        .unwrap();
    (id, root)
}

#[tokio::test]
async fn reachability_ends_at_pruned_ancestors_but_requires_the_start_snapshot() {
    let harness = PrunedHistory::new().await;
    let ctx = harness.ctx();
    let objects = ObjectStore::new(&ctx);
    let old = file_blob(&ctx, b"old!").await;
    let (grandparent, _) = snapshot_with(&objects, &[("a.txt", &old)], vec![]).await;
    let (parent, _) = snapshot_with(&objects, &[], vec![grandparent.clone()]).await;
    let (child, _) = snapshot_with(&objects, &[], vec![parent.clone()]).await;
    harness.forget(&ctx, &grandparent);

    let hashes = objects.snapshot_reachability(&child, true).await.unwrap();
    assert!(hashes.contains(&child) && hashes.contains(&parent));
    assert!(!hashes.contains(&grandparent) && !hashes.contains(&old));

    harness.forget(&ctx, &child);
    assert!(objects.snapshot_reachability(&child, true).await.is_err());
}

#[tokio::test]
async fn rejected_history_is_cut_at_the_parents_and_remembered() {
    let harness = PrunedHistory::new().await;
    let ctx = harness.ctx();
    let objects = ObjectStore::new(&ctx);
    let old = file_blob(&ctx, b"old!").await;
    let new = file_blob(&ctx, b"new!").await;
    let (grandparent, _) = snapshot_with(&objects, &[("a.txt", &old)], vec![]).await;
    let (parent, parent_root) =
        snapshot_with(&objects, &[("a.txt", &new)], vec![grandparent.clone()]).await;
    objects.publish_reachability(&parent).await.unwrap();
    let (child, _) = snapshot_with(&objects, &[("a.txt", &new)], vec![parent.clone()]).await;
    // Hub GC under the old per-snapshot manifests dropped the old file
    // version; the ancestor trees themselves are still cached locally.
    harness.forget(&ctx, &old);

    let accepted = objects.publish_reachability(&child).await.unwrap();
    for kept in [&child, &parent, &parent_root, &new] {
        assert!(accepted.contains(kept));
    }
    assert!(!accepted.contains(&grandparent) && !accepted.contains(&old));
    assert_eq!(
        objects.snapshot_reachability(&child, true).await.unwrap(),
        accepted
    );

    // A floor already covering the parents does not hide a missing
    // current blob: the rejection surfaces instead of cutting further.
    harness.forget(&ctx, &new);
    let error = objects.publish_reachability(&child).await.unwrap_err();
    assert_eq!(
        crate::api::api_failure_kind(&error),
        Some(crate::api::ApiFailureKind::ManifestReferencesMissingBlob)
    );
}

async fn publish(objects: &ObjectStore<'_, '_>, id: &str) -> Vec<String> {
    let hashes = objects.publish_reachability(id).await.unwrap();
    objects.cache_manifest(id, &hashes, true).await.unwrap();
    hashes
}

async fn full_walk(objects: &ObjectStore<'_, '_>, id: &str) -> Vec<String> {
    let floor = HashSet::new();
    let walk = ReachabilityWalk {
        expand_chunked_files: true,
        floor: &floor,
        limits: REACHABILITY_LIMITS,
        ancestor_entries: REACHABILITY_LIMITS.entries,
        reuse_accepted: false,
    };
    objects.walk_reachability(id, walk).await.unwrap().unwrap()
}

/// Pruning at known ids is only sound while every listed tree has all its
/// children listed too.
async fn assert_tree_closed(objects: &ObjectStore<'_, '_>, hashes: &[String]) {
    for id in hashes {
        let Ok(tree) = objects.get_tree(id).await else {
            continue;
        };
        for entry in tree.entries {
            assert!(hashes.contains(&entry.hash), "{id} lost {}", entry.name);
        }
    }
}

/// One wide folder where every commit changes one file.
async fn wide_commit(
    ctx: &SyncCtx<'_>,
    objects: &ObjectStore<'_, '_>,
    edit: usize,
    parents: Vec<String>,
) -> (String, String) {
    const WIDTH: usize = 12;
    let mut files = Vec::new();
    for index in 0..WIDTH {
        let last_edit = if index == edit % WIDTH { edit } else { 0 };
        let content = format!("file {index} edit {last_edit}");
        files.push((
            format!("wide/{index}.txt"),
            file_blob(ctx, content.as_bytes()).await,
        ));
    }
    let files = files
        .iter()
        .map(|(path, hash)| (path.as_str(), hash.as_str()))
        .collect::<Vec<_>>();
    snapshot_with(objects, &files, parents).await
}

#[tokio::test]
async fn accepted_closures_are_extended_without_walking_older_history() {
    let harness = PrunedHistory::new().await;
    let ctx = harness.ctx();
    let objects = ObjectStore::new(&ctx);
    let (grandparent, old_root) = wide_commit(&ctx, &objects, 1, vec![]).await;
    publish(&objects, &grandparent).await;
    let (parent, _) = wide_commit(&ctx, &objects, 2, vec![grandparent.clone()]).await;
    let accepted = publish(&objects, &parent).await;
    assert_eq!(accepted, full_walk(&objects, &parent).await);

    let (child, _) = wide_commit(&ctx, &objects, 3, vec![parent.clone()]).await;
    let complete = full_walk(&objects, &child).await;
    // Older history is not read again: it stays listed with its objects gone.
    harness.forget(&ctx, &grandparent);
    harness.forget(&ctx, &old_root);
    let extended = objects.snapshot_reachability(&child, true).await.unwrap();
    assert_eq!(extended, complete);

    // A signal shares its parent's tree and adds nothing but itself.
    let root = objects.get_snapshot(&child).await.unwrap().root;
    objects
        .cache_manifest(&child, &extended, true)
        .await
        .unwrap();
    let signal = objects
        .put_snapshot(&Snapshot {
            root,
            parents: vec![child.clone()],
            author: "agent".into(),
            created_at_ms: 1,
            message: None,
        })
        .await
        .unwrap();
    let signalled = objects.snapshot_reachability(&signal, true).await.unwrap();
    assert_eq!(signalled.len(), extended.len() + 1);
}

#[tokio::test]
async fn only_intact_published_closures_are_extended() {
    let harness = PrunedHistory::new().await;
    let ctx = harness.ctx();
    let objects = ObjectStore::new(&ctx);
    let (id, _) = wide_commit(&ctx, &objects, 1, vec![]).await;
    let hashes = full_walk(&objects, &id).await;

    assert_eq!(objects.accepted_closure(&id).await.unwrap(), None);
    // Local-only lists and lists from older releases carry no marker.
    objects.cache_manifest(&id, &hashes, false).await.unwrap();
    assert_eq!(objects.accepted_closure(&id).await.unwrap(), None);
    objects.cache_manifest(&id, &hashes, true).await.unwrap();
    assert_eq!(
        objects.accepted_closure(&id).await.unwrap(),
        Some(hashes.clone())
    );

    let path = ctx.state_dir().unwrap().join("manifests").join(&id);
    let stored = std::fs::read_to_string(&path).unwrap();
    let shortened = stored.trim_end().rsplit_once('\n').unwrap().0;
    std::fs::write(&path, format!("{shortened}\n")).unwrap();
    assert_eq!(objects.accepted_closure(&id).await.unwrap(), None);
    // A list stored for one snapshot never stands in for another.
    let other = feanorfs_common::hash_bytes(b"other");
    std::fs::write(path.with_file_name(&other), &stored).unwrap();
    assert_eq!(objects.accepted_closure(&other).await.unwrap(), None);
}

#[tokio::test]
async fn impossible_accepted_closures_cannot_displace_the_head_or_hide_its_parents() {
    let harness = PrunedHistory::new().await;
    let ctx = harness.ctx();
    let objects = ObjectStore::new(&ctx);
    let (left, _) = wide_commit(&ctx, &objects, 1, vec![]).await;
    let (right, _) = wide_commit(&ctx, &objects, 2, vec![]).await;
    let parents = [left.clone(), right.clone()];
    let (head, _) = wide_commit(&ctx, &objects, 3, parents.to_vec()).await;

    // The checksums are good, but no ancestor can include its descendant.
    // Filtering this list would select the uncached parent's tree as head.
    objects
        .cache_manifest(&left, &[left.clone(), head.clone()], true)
        .await
        .unwrap();
    assert!(objects.snapshot_reachability(&head, true).await.is_err());

    // Each cached parent purports to supersede the other's closure.
    for parent in &parents {
        objects
            .cache_manifest(parent, &parents, true)
            .await
            .unwrap();
    }
    assert!(objects.snapshot_reachability(&head, true).await.is_err());

    // An independent cached branch must not mask a cycle elsewhere.
    let (other, _) = wide_commit(&ctx, &objects, 4, vec![]).await;
    let complete = objects.snapshot_reachability(&other, true).await.unwrap();
    objects
        .cache_manifest(&other, &complete, true)
        .await
        .unwrap();
    let (merge, _) = wide_commit(&ctx, &objects, 5, vec![head, other.clone()]).await;
    assert!(objects.snapshot_reachability(&merge, true).await.is_err());

    // The newer left closure supersedes right, and right supersedes other.
    // Left intentionally omits the oldest list, so it must stay omitted.
    objects
        .cache_manifest(&right, &[right.clone(), other.clone()], true)
        .await
        .unwrap();
    let kept = objects.snapshot_reachability(&merge, true).await.unwrap();
    assert!(kept.contains(&left) && kept.contains(&right) && !kept.contains(&other));
}

/// Editing one file in a wide folder used to stop publishing for good once
/// all historical folder listings together passed the walk limits.
#[tokio::test]
async fn repeated_edits_in_a_wide_folder_keep_publishing_whole_history() {
    let harness = PrunedHistory::new().await;
    let ctx = harness.ctx();
    let objects = ObjectStore::new(&ctx);
    let floor = HashSet::new();
    // Room for about three full tree walks; history grows to 30.
    let limits = ReachabilityLimits {
        work_items: 50,
        ..REACHABILITY_LIMITS
    };
    let mut parents = Vec::new();
    for edit in 1..=30 {
        let (id, _) = wide_commit(&ctx, &objects, edit, parents).await;
        let hashes = objects
            .reachability_within(&id, true, &floor, limits)
            .await
            .unwrap();
        objects.cache_manifest(&id, &hashes, true).await.unwrap();
        assert_eq!(hashes, full_walk(&objects, &id).await);
        parents = vec![id];
    }
}

#[tokio::test]
async fn unpublished_history_over_the_limits_keeps_the_newest_snapshots() {
    let harness = PrunedHistory::new().await;
    let ctx = harness.ctx();
    let objects = ObjectStore::new(&ctx);
    let mut commits = Vec::new();
    for edit in 1..=10 {
        let parents = commits
            .last()
            .map(|(id, _): &(String, String)| vec![id.clone()])
            .unwrap_or_default();
        commits.push(wide_commit(&ctx, &objects, edit, parents).await);
    }
    let (head, head_root) = commits.last().unwrap();
    let limits = ReachabilityLimits {
        work_items: 65,
        ..REACHABILITY_LIMITS
    };
    let hashes = objects
        .reachability_within(head, true, &HashSet::new(), limits)
        .await
        .unwrap();
    assert!(hashes.contains(head) && hashes.contains(head_root));
    assert!(hashes.contains(&commits[8].1));
    assert!(!hashes.contains(&commits[0].1));
    for (id, _) in &commits {
        assert!(hashes.contains(id), "history must stay walkable");
    }
    assert_tree_closed(&objects, &hashes).await;

    // The starting snapshot itself is never published incomplete.
    let too_small = ReachabilityLimits {
        work_items: 12,
        ..REACHABILITY_LIMITS
    };
    assert!(objects
        .reachability_within(head, true, &HashSet::new(), too_small)
        .await
        .is_err());
}

#[tokio::test]
async fn a_full_manifest_is_rebuilt_with_room_to_grow() {
    let harness = PrunedHistory::new().await;
    let ctx = harness.ctx();
    let objects = ObjectStore::new(&ctx);
    let floor = HashSet::new();
    let limits = ReachabilityLimits {
        entries: 60,
        ..REACHABILITY_LIMITS
    };
    let mut parents = Vec::new();
    let mut previous = 0;
    let mut rebuilds = 0;
    for edit in 1..=40 {
        let (id, root) = wide_commit(&ctx, &objects, edit, parents).await;
        let hashes = objects
            .reachability_within(&id, true, &floor, limits)
            .await
            .unwrap();
        assert!(hashes.len() <= limits.entries);
        assert!(hashes.contains(&id) && hashes.contains(&root));
        assert_tree_closed(&objects, &hashes).await;
        if hashes.len() < previous {
            rebuilds += 1;
            assert!(hashes.len() <= limits.entries / 2);
        }
        previous = hashes.len();
        objects.cache_manifest(&id, &hashes, true).await.unwrap();
        parents = vec![id];
    }
    assert!((1..=6).contains(&rebuilds), "{rebuilds} rebuilds");
}

/// A 404 that the hub itself did not decide (a proxy answering while the
/// hub restarts) must fail the walk, not drop history for good.
#[tokio::test]
async fn missing_history_is_skipped_only_while_the_hub_serves_this_snapshot() {
    let harness = PrunedHistory::new().await;
    let ctx = harness.ctx();
    let objects = ObjectStore::new(&ctx);
    let (grandparent, _) = wide_commit(&ctx, &objects, 1, vec![]).await;
    let (parent, parent_root) = wide_commit(&ctx, &objects, 2, vec![grandparent.clone()]).await;
    let (child, _) = wide_commit(&ctx, &objects, 3, vec![parent.clone()]).await;
    for missing in [&grandparent, &parent_root] {
        harness.forget(&ctx, missing);
        let served = harness.hub_data.join("blobs").join(&child);
        let blob = std::fs::read(&served).unwrap();
        std::fs::remove_file(&served).unwrap();
        assert!(objects.snapshot_reachability(&child, true).await.is_err());
        std::fs::write(&served, blob).unwrap();
        assert!(objects.snapshot_reachability(&child, true).await.is_ok());
    }
}

/// An ancestor missing part of its tree must not leave a half-listed
/// folder behind: a later snapshot reusing that folder would be published
/// without the missing part.
#[tokio::test]
async fn a_partly_pruned_ancestor_contributes_only_its_id() {
    let harness = PrunedHistory::new().await;
    let ctx = harness.ctx();
    let objects = ObjectStore::new(&ctx);
    let (parent, parent_root) = wide_commit(&ctx, &objects, 1, vec![]).await;
    let folder = objects.get_tree(&parent_root).await.unwrap().entries[0]
        .hash
        .clone();
    let (child, _) = wide_commit(&ctx, &objects, 2, vec![parent.clone()]).await;
    harness.forget(&ctx, &folder);

    let hashes = objects.snapshot_reachability(&child, true).await.unwrap();
    assert!(hashes.contains(&parent));
    assert!(!hashes.contains(&parent_root) && !hashes.contains(&folder));
    assert_tree_closed(&objects, &hashes).await;
}

#[cfg(unix)]
#[tokio::test]
async fn unchanged_objects_are_not_rewritten() {
    use std::os::unix::fs::MetadataExt as _;

    let harness = PrunedHistory::new().await;
    let ctx = harness.ctx();
    let objects = ObjectStore::new(&ctx);
    let (_, root) = wide_commit(&ctx, &objects, 1, vec![]).await;
    let path = ctx.state_dir().unwrap().join("objects").join(&root);
    let written = std::fs::metadata(&path).unwrap().ino();
    wide_commit(&ctx, &objects, 1, vec![]).await;
    assert_eq!(std::fs::metadata(&path).unwrap().ino(), written);

    // A damaged entry is still replaced.
    std::fs::write(&path, b"damaged").unwrap();
    wide_commit(&ctx, &objects, 1, vec![]).await;
    assert_eq!(
        feanorfs_common::hash_bytes(&std::fs::read(&path).unwrap()),
        root
    );
}

async fn sealed_entry(ctx: &SyncCtx<'_>, path: &str, content: &[u8]) -> FileState {
    let ciphertext = feanorfs_common::pack_bytes(content, ctx.password_str(), path).unwrap();
    let hash = feanorfs_common::hash_bytes(&ciphertext);
    ctx.api
        .upload_object(ctx.workspace_id(), &hash, ciphertext)
        .await
        .unwrap();
    FileState {
        path: path.to_string(),
        hash,
        size: content.len() as u64,
        mtime: 0,
        deleted: false,
        mode: 0,
    }
}

async fn put_files(objects: &ObjectStore<'_, '_>, files: Vec<FileState>) -> String {
    let files = files
        .into_iter()
        .map(|state| (state.path.clone(), state))
        .collect::<HashMap<_, _>>();
    let bundle = feanorfs_common::flat_to_tree_with_conflicts(&files, &[]).unwrap();
    objects.put_bundle(&bundle).await.unwrap()
}

#[test]
fn peer_secret_paths_are_redacted_by_default() {
    for secret in [
        ".env",
        ".env.local",
        "config/.ENV",
        "keys/server.pem",
        "CERT.PEM",
        "deploy/app.key",
        "bundle.p12",
        "cert.pfx",
        "ssh/id_rsa",
        "ID_ED25519",
        "nested/.env.example",
    ] {
        assert!(is_peer_secret_path(secret), "{secret}");
    }
    for ordinary in [
        "env.txt",
        ".environment",
        "id_rsa.pub",
        "keyboard.rs",
        "README.md",
        "certs/cert.pem.bak",
    ] {
        assert!(!is_peer_secret_path(ordinary), "{ordinary}");
    }
}

#[tokio::test]
async fn resolve_list_and_find_walk_only_needed_subtrees() {
    let harness = PrunedHistory::new().await;
    let ctx = harness.ctx();
    let objects = ObjectStore::new(&ctx);
    let mut entries = Vec::new();
    for (path, content) in [
        ("a/b/c.txt", b"ccc".as_slice()),
        ("a/d.txt", b"ddd"),
        ("e.txt", b"eee"),
        (".env", b"SECRET=1"),
        ("keys/id_rsa", b"private"),
        ("z.txt", b"zzz"),
    ] {
        entries.push(sealed_entry(&ctx, path, content).await);
    }
    let root = put_files(&objects, entries).await;

    let resolved = objects
        .resolve_path(&root, "a/b/c.txt")
        .await
        .unwrap()
        .unwrap();
    assert_eq!(resolved.name, "c.txt");
    assert_eq!(resolved.size, 3);
    assert!(objects
        .resolve_path(&root, "a/missing")
        .await
        .unwrap()
        .is_none());
    assert!(objects
        .resolve_path(&root, "a/b/c.txt/deeper")
        .await
        .unwrap()
        .is_none());
    assert!(objects.resolve_path(&root, "").await.unwrap().is_none());
    assert!(objects.resolve_path(&root, "../escape").await.is_err());

    let names = |entries: Vec<TreeEntry>| {
        entries
            .into_iter()
            .map(|entry| entry.name)
            .collect::<Vec<_>>()
    };
    assert_eq!(
        names(objects.list_dir(&root, "a").await.unwrap()),
        vec!["b", "d.txt"]
    );
    assert_eq!(
        names(objects.list_dir(&root, "a/b").await.unwrap()),
        vec!["c.txt"]
    );
    assert_eq!(
        names(objects.list_dir(&root, "").await.unwrap()),
        vec![".env", "a", "e.txt", "keys", "z.txt"]
    );
    assert!(objects
        .list_dir(&root, "a/missing")
        .await
        .unwrap()
        .is_empty());
    assert!(objects.list_dir(&root, "e.txt").await.unwrap().is_empty());

    assert_eq!(
        objects.find_paths(&root, "*.txt", false, 10).await.unwrap(),
        vec!["a/b/c.txt", "a/d.txt", "e.txt", "z.txt"]
    );
    assert_eq!(
        objects
            .find_paths(&root, "a/**/*.txt", false, 10)
            .await
            .unwrap(),
        vec!["a/b/c.txt", "a/d.txt"]
    );
    assert_eq!(
        objects
            .find_paths(&root, "*.txt", true, 2)
            .await
            .unwrap()
            .len(),
        2
    );
    let visible = objects.find_paths(&root, "*", false, 20).await.unwrap();
    assert!(visible.contains(&".env".to_string()));
    assert!(visible.contains(&"keys/id_rsa".to_string()));
    let redacted = objects.find_paths(&root, "*", true, 20).await.unwrap();
    assert!(!redacted.contains(&".env".to_string()));
    assert!(!redacted.contains(&"keys/id_rsa".to_string()));
    assert!(objects
        .find_paths(&root, "*.rs", false, 10)
        .await
        .unwrap()
        .is_empty());
}

#[tokio::test]
async fn read_entry_bytes_reads_verified_content_with_a_cap() {
    let harness = PrunedHistory::new().await;
    let ctx = harness.ctx();
    let objects = ObjectStore::new(&ctx);
    let entry = sealed_entry(&ctx, "docs/readme.md", b"hello world\n").await;
    let root = put_files(&objects, vec![entry]).await;
    let resolved = objects
        .resolve_path(&root, "docs/readme.md")
        .await
        .unwrap()
        .unwrap();
    let bytes = objects
        .read_entry_bytes(&resolved, "docs/readme.md", 12)
        .await
        .unwrap();
    assert_eq!(bytes, b"hello world\n");
    assert!(objects
        .read_entry_bytes(&resolved, "docs/readme.md", 3)
        .await
        .is_err());
    let dir = objects.resolve_path(&root, "docs").await.unwrap().unwrap();
    assert!(objects.read_entry_bytes(&dir, "docs", 100).await.is_err());

    // The blob is authenticated to its original path.
    assert!(objects
        .read_entry_bytes(&resolved, "docs/other.md", 12)
        .await
        .is_err());
}

#[tokio::test]
async fn read_entry_bytes_reads_chunked_files_with_a_hard_cap() {
    const SIZE: u64 = 65 * 1024 * 1024 + 5;

    let harness = PrunedHistory::new().await;
    let ctx = harness.ctx();
    let objects = ObjectStore::new(&ctx);
    let path = harness.base.join("large.bin");
    let mut file = std::fs::File::create(&path).unwrap();
    file.set_len(SIZE).unwrap();
    file.seek(std::io::SeekFrom::Start(0)).unwrap();
    file.write_all(b"CHUNKED!").unwrap();
    file.sync_all().unwrap();
    drop(file);
    let fingerprint =
        crate::large_file::fingerprint(&harness.base, TEST_PASSWORD, "large.bin").unwrap();
    crate::large_file::upload(&ctx, "large.bin", &fingerprint.encrypted_hash)
        .await
        .unwrap();
    let root = put_files(
        &objects,
        vec![FileState {
            path: "large.bin".into(),
            hash: fingerprint.encrypted_hash,
            size: SIZE,
            mtime: 0,
            deleted: false,
            mode: 0,
        }],
    )
    .await;
    let resolved = objects
        .resolve_path(&root, "large.bin")
        .await
        .unwrap()
        .unwrap();

    // A known size above the cap is refused before any download.
    assert!(objects
        .read_entry_bytes(&resolved, "large.bin", usize::try_from(SIZE).unwrap() - 1)
        .await
        .is_err());
    let bytes = objects
        .read_entry_bytes(&resolved, "large.bin", usize::try_from(SIZE).unwrap())
        .await
        .unwrap();
    assert_eq!(bytes.len() as u64, SIZE);
    assert_eq!(&bytes[..8], b"CHUNKED!");
}

#[tokio::test]
async fn diff_tree_roots_skips_unchanged_subtrees_and_filters_secrets() {
    let harness = PrunedHistory::new().await;
    let ctx = harness.ctx();
    let objects = ObjectStore::new(&ctx);

    let unchanged = sealed_entry(&ctx, "unchanged/a.txt", b"same").await;
    let before_root = put_files(
        &objects,
        vec![
            unchanged,
            sealed_entry(&ctx, "changed/b.txt", b"one").await,
            sealed_entry(&ctx, ".env", b"SECRET=1").await,
        ],
    )
    .await;
    let after_root = put_files(
        &objects,
        vec![
            sealed_entry(&ctx, "unchanged/a.txt", b"same").await,
            sealed_entry(&ctx, "changed/b.txt", b"two").await,
            sealed_entry(&ctx, ".env", b"SECRET=2").await,
            sealed_entry(&ctx, "new.txt", b"new").await,
        ],
    )
    .await;

    // The untouched folder keeps one id on both sides. Removing it proves
    // the diff never descends into a subtree whose hashes already match.
    let unchanged_dir = objects
        .get_tree(&before_root)
        .await
        .unwrap()
        .entries
        .into_iter()
        .find(|entry| entry.name == "unchanged")
        .unwrap();
    harness.forget(&ctx, &unchanged_dir.hash);

    let changes = objects
        .diff_tree_roots(&before_root, &after_root, false)
        .await
        .unwrap();
    let paths = changes
        .iter()
        .map(|change| change.path.as_str())
        .collect::<Vec<_>>();
    assert_eq!(paths, vec![".env", "changed/b.txt", "new.txt"]);
    assert_eq!(changes[0].kind, TreeChangeKind::Modified);
    assert_eq!(changes[1].kind, TreeChangeKind::Modified);
    assert_eq!(changes[2].kind, TreeChangeKind::Added);
    assert!(changes[2].before.is_none());
    assert!(changes[2].after.is_some());

    let redacted = objects
        .diff_tree_roots(&before_root, &after_root, true)
        .await
        .unwrap();
    assert_eq!(
        redacted
            .iter()
            .map(|change| change.path.as_str())
            .collect::<Vec<_>>(),
        vec!["changed/b.txt", "new.txt"]
    );

    assert!(objects
        .diff_tree_roots(&before_root, &before_root, false)
        .await
        .unwrap()
        .is_empty());
}

#[tokio::test]
async fn unified_diff_path_renders_patch_and_honors_cap() {
    let harness = PrunedHistory::new().await;
    let ctx = harness.ctx();
    let objects = ObjectStore::new(&ctx);
    let before = put_files(
        &objects,
        vec![sealed_entry(&ctx, "f.txt", b"one\ntwo\n").await],
    )
    .await;
    let after = put_files(
        &objects,
        vec![sealed_entry(&ctx, "f.txt", b"one\nthree\n").await],
    )
    .await;
    let empty = put_files(&objects, Vec::new()).await;

    let patch = objects
        .unified_diff_path(&before, &after, "f.txt", 1024)
        .await
        .unwrap()
        .unwrap();
    assert!(patch.contains("-two"));
    assert!(patch.contains("+three"));

    assert!(objects
        .unified_diff_path(&before, &before, "f.txt", 1024)
        .await
        .unwrap()
        .is_none());
    assert!(objects
        .unified_diff_path(&before, &after, "f.txt", 2)
        .await
        .is_err());

    let added = objects
        .unified_diff_path(&empty, &after, "f.txt", 1024)
        .await
        .unwrap()
        .unwrap();
    assert!(added.contains("+one"));
    let deleted = objects
        .unified_diff_path(&before, &empty, "f.txt", 1024)
        .await
        .unwrap()
        .unwrap();
    assert!(deleted.contains("-two"));
    assert!(objects
        .unified_diff_path(&empty, &after, "missing.txt", 1024)
        .await
        .unwrap()
        .is_none());
}

#[tokio::test]
async fn grep_tree_respects_budgets_and_secrets() {
    let harness = PrunedHistory::new().await;
    let ctx = harness.ctx();
    let objects = ObjectStore::new(&ctx);
    let root = put_files(
        &objects,
        vec![
            sealed_entry(&ctx, "src/a.rs", b"fn main() {\n    let secret = 1;\n}\n").await,
            sealed_entry(&ctx, "src/b.rs", b"no match here\n").await,
            sealed_entry(&ctx, ".env", b"secret=1\n").await,
            sealed_entry(&ctx, "docs/c.md", b"secret docs\n").await,
        ],
    )
    .await;

    let all = objects
        .grep_tree(&root, "secret", None, true, VirtualGrepBudget::default())
        .await
        .unwrap();
    assert_eq!(all.len(), 2);
    assert_eq!(all[0].path, "docs/c.md");
    assert_eq!(all[0].line_number, 1);
    assert_eq!(all[0].line, "secret docs");
    assert_eq!(all[1].path, "src/a.rs");
    assert_eq!(all[1].line_number, 2);
    assert_eq!(all[1].line.trim(), "let secret = 1;");

    assert_eq!(
        objects
            .grep_tree(
                &root,
                "secret",
                Some("src"),
                true,
                VirtualGrepBudget::default()
            )
            .await
            .unwrap()
            .len(),
        1
    );
    assert_eq!(
        objects
            .grep_tree(
                &root,
                "secret",
                None,
                true,
                VirtualGrepBudget {
                    max_matches: 1,
                    ..VirtualGrepBudget::default()
                },
            )
            .await
            .unwrap()
            .len(),
        1
    );
    assert_eq!(
        objects
            .grep_tree(
                &root,
                "secret",
                None,
                true,
                VirtualGrepBudget {
                    max_files: 1,
                    ..VirtualGrepBudget::default()
                },
            )
            .await
            .unwrap()
            .len(),
        1
    );
    assert!(objects
        .grep_tree(
            &root,
            "secret",
            None,
            true,
            VirtualGrepBudget {
                max_bytes_scanned: 4,
                ..VirtualGrepBudget::default()
            },
        )
        .await
        .unwrap()
        .is_empty());
    assert_eq!(
        VirtualGrepBudget::default(),
        VirtualGrepBudget {
            max_matches: 100,
            max_files: 500,
            max_bytes_scanned: 16 * 1024 * 1024,
        }
    );
}

/// Ten commits of the wide folder, each published with its whole history.
/// Every file version counts four bytes, and each older snapshot adds one that
/// newer ones lack (the newest of them two).
async fn ten_wide_commits(
    ctx: &SyncCtx<'_>,
    objects: &ObjectStore<'_, '_>,
) -> Vec<(String, String)> {
    let mut commits: Vec<(String, String)> = Vec::new();
    for edit in 1..=10 {
        let parents = commits.last().map(|(id, _)| id.clone());
        let commit = wide_commit(ctx, objects, edit, parents.into_iter().collect()).await;
        publish(objects, &commit.0).await;
        commits.push(commit);
    }
    commits
}

#[tokio::test]
async fn trimming_requires_a_complete_head_and_never_introduces_new_ids() {
    let harness = PrunedHistory::new().await;
    let ctx = harness.ctx();
    let objects = ObjectStore::new(&ctx);
    let leaf = file_blob(&ctx, b"file").await;
    let (head, root) = snapshot_with(&objects, &[("src/a", &leaf)], vec![]).await;
    let child = objects.get_tree(&root).await.unwrap().entries[0]
        .hash
        .clone();
    let full = full_walk(&objects, &head).await;
    for missing in [&head, &root, &child, &leaf] {
        let mut incomplete = full.clone();
        incomplete.retain(|id| id != missing);
        assert!(
            objects.trim_history(&head, &incomplete, 0).await.is_err(),
            "accepted incomplete head missing {missing}"
        );
    }

    // Older snapshots can intentionally have just their ID retained.
    let (next, next_root) = snapshot_with(&objects, &[], vec![head.clone()]).await;
    let mut partial = vec![next.clone(), next_root, head];
    partial.sort_unstable();
    assert_eq!(
        objects.trim_history(&next, &partial, 0).await.unwrap(),
        (partial, None)
    );
}

#[tokio::test]
async fn trimming_keeps_the_newest_versions_that_fit_and_every_local_ref() {
    let harness = PrunedHistory::new().await;
    let ctx = harness.ctx();
    let objects = ObjectStore::new(&ctx);
    let commits = ten_wide_commits(&ctx, &objects).await;
    let head = &commits[9].0;
    let full = full_walk(&objects, head).await;

    let (same, dropped) = objects.trim_history(head, &full, 1_000).await.unwrap();
    assert_eq!((same, dropped), (full.clone(), None));

    let (kept, dropped) = objects.trim_history(head, &full, 12).await.unwrap();
    assert_eq!(dropped.as_ref(), Some(&commits[6].1));
    for (index, (id, root)) in commits.iter().enumerate() {
        assert!(kept.contains(id), "history must stay walkable");
        assert_eq!(kept.contains(root), index >= 7, "snapshot {index}");
    }
    assert!(kept.iter().all(|hash| full.contains(hash)));
    assert_tree_closed(&objects, &kept).await;

    // An idle agent still needs its whole base to land.
    let agent = ctx.state_dir().unwrap().join("agents/idle/state");
    std::fs::create_dir_all(&agent).unwrap();
    std::fs::write(agent.join("base-snapshot"), &commits[0].0).unwrap();
    let (kept, _) = objects.trim_history(head, &full, 0).await.unwrap();
    assert!(kept.contains(&commits[0].1) && kept.contains(&commits[9].1));
    assert!(!kept.contains(&commits[4].1));
    assert_tree_closed(&objects, &kept).await;

    // Another computer trimmed earlier and the hub deleted what it left out.
    harness.forget(&ctx, &commits[0].1);
    harness.forget(&ctx, &commits[5].1);
    let (kept, dropped) = objects.trim_history(head, &full, 1_000).await.unwrap();
    assert_eq!(dropped.as_ref(), Some(&commits[5].1));
    for (index, (_, root)) in commits.iter().enumerate() {
        assert_eq!(kept.contains(root), index >= 6, "snapshot {index}");
    }
    harness.forget(&ctx, &commits[9].1);
    assert!(objects.trim_history(head, &full, 1_000).await.is_err());
}

/// `agent land` lists the agent's base first, and its closure predates the trim.
#[tokio::test]
async fn an_older_accepted_closure_does_not_bring_trimmed_history_back() {
    let harness = PrunedHistory::new().await;
    let ctx = harness.ctx();
    let objects = ObjectStore::new(&ctx);
    let commits = ten_wide_commits(&ctx, &objects).await;
    let head = &commits[9].0;
    let full = full_walk(&objects, head).await;
    let (kept, _) = objects.trim_history(head, &full, 12).await.unwrap();
    objects.cache_manifest(head, &kept, true).await.unwrap();

    let parents = vec![commits[4].0.clone(), head.clone()];
    let (landed, landed_root) = wide_commit(&ctx, &objects, 11, parents).await;
    let hashes = objects.snapshot_reachability(&landed, true).await.unwrap();
    assert!(hashes.contains(&landed_root) && hashes.contains(&commits[7].1));
    for (_, root) in &commits[..7] {
        assert!(!hashes.contains(root));
    }
}

#[tokio::test]
async fn publishing_trims_history_over_the_limit_once_a_day() {
    const FILE_BYTES: u64 = 60 * 1024 * 1024;
    let harness = PrunedHistory::new().await;
    let ctx = harness.ctx();
    let objects = ObjectStore::new(&ctx);
    let stamp = ctx.state_dir().unwrap().join(HISTORY_TRIM_STAMP);
    let mut commits: Vec<(String, String)> = Vec::new();
    let mut accepted = Vec::new();
    for version in 0..24 {
        if version == 23 {
            // Older than a day.
            std::fs::File::options()
                .write(true)
                .open(&stamp)
                .unwrap()
                .set_modified(std::time::SystemTime::UNIX_EPOCH)
                .unwrap();
        }
        let hash = file_blob(&ctx, format!("build {version}").as_bytes()).await;
        let file = FileState {
            path: "app.bin".into(),
            hash,
            size: FILE_BYTES,
            mtime: 0,
            deleted: false,
            mode: 0,
        };
        let files = HashMap::from([(file.path.clone(), file)]);
        let bundle = feanorfs_common::flat_to_tree_with_conflicts(&files, &[]).unwrap();
        let root = objects.put_bundle(&bundle).await.unwrap();
        let id = objects
            .put_snapshot(&Snapshot {
                root: root.clone(),
                parents: commits
                    .last()
                    .map(|(id, _)| id.clone())
                    .into_iter()
                    .collect(),
                author: "test".into(),
                created_at_ms: version,
                message: None,
            })
            .await
            .unwrap();
        accepted = publish(&objects, &id).await;
        commits.push((id, root));
        assert!(!history_trim_is_due(&ctx.state_dir().unwrap(), &accepted));
    }
    // 17 older versions of 60 MiB fit in 1 GiB.
    for (index, (id, root)) in commits.iter().enumerate() {
        assert!(accepted.contains(id));
        assert_eq!(accepted.contains(root), index >= 6, "version {index}");
    }

    // A closure from before the trim is trimmed again at once.
    assert_eq!(std::fs::read_to_string(&stamp).unwrap(), commits[5].1);
    let mut stale = accepted.clone();
    stale.push(commits[5].1.clone());
    stale.sort_unstable();
    assert!(history_trim_is_due(&ctx.state_dir().unwrap(), &stale));
}

#[tokio::test]
async fn log_ends_where_the_hub_no_longer_keeps_files() {
    let harness = PrunedHistory::new().await;
    let ctx = harness.ctx();
    let objects = ObjectStore::new(&ctx);
    let commits = ten_wide_commits(&ctx, &objects).await;
    ctx.api
        .swap_head(ctx.workspace_id(), None, &commits[9].0)
        .await
        .unwrap();
    assert_eq!(
        crate::history::log(&ctx, 20).await.unwrap().entries.len(),
        10
    );

    harness.forget(&ctx, &commits[6].1);
    let entries = crate::history::log(&ctx, 20).await.unwrap().entries;
    let listed = entries.iter().map(|entry| &entry.snapshot_id);
    assert!(listed.eq([&commits[9].0, &commits[8].0]));
}
