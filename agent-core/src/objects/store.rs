use super::{LoadedTree, ObjectStore};
use crate::ctx::SyncCtx;
use crate::fs_util::atomic_write_visible;
use crate::prepared_tree::{PreparedTreeBundle, OBJECT_DOMAIN};
use anyhow::{bail, ensure, Context, Result};
use feanorfs_common::{
    canonical_manifest_hashes, hash_bytes, is_safe_rel_path, is_valid_hash, pack_bytes,
    unpack_bytes_with_policy, ConcurrentEdit, FileState, LegacyPolicy, Snapshot, Tree, TreeBundle,
    TreeEntry, TreeEntryKind, EXECUTABLE_MODE, MANIFEST_MAX_ENTRIES, MAX_CANONICAL_OBJECT_BYTES,
    MAX_ENCRYPTED_OBJECT_BYTES, MAX_TREE_DEPTH, MAX_TREE_OBJECTS, MAX_TREE_OUTPUT_PATHS,
    MAX_TREE_PATH_BYTES_TOTAL, MAX_TREE_WORK_ITEMS,
};
use futures_util::StreamExt as _;
use std::collections::{BTreeMap, BTreeSet, HashMap, HashSet, VecDeque};
use std::io::ErrorKind;
use std::sync::Arc;
use tokio::fs;

/// Same bounded concurrency as file uploads: the hub admits four protected
/// upload bodies at once. Tree objects are independent CAS writes.
const OBJECT_UPLOAD_CONCURRENCY: usize = 4;

enum TreeStateWork {
    Enter {
        id: String,
        prefix: String,
        depth: usize,
    },
    Exit(String),
}

#[derive(Clone, Copy)]
enum ObjectReadSource {
    CacheOrHub,
    CacheOnly,
}

impl<'ctx, 'a> ObjectStore<'ctx, 'a> {
    /// Binds object operations to one workspace sync context.
    #[must_use]
    pub const fn new(ctx: &'ctx SyncCtx<'a>) -> Self {
        Self { ctx }
    }

    /// Seals, caches, and uploads one canonical tree.
    ///
    /// # Errors
    /// Returns an error when encryption, local persistence, or upload fails.
    pub async fn put_tree(&self, tree: &Tree) -> Result<String> {
        tree.validate()?;
        self.put_bytes(&tree.to_canonical_bytes()).await
    }

    /// Rewrites logical directory references to encrypted object ids and uploads the bundle.
    ///
    /// # Errors
    /// Returns an error for incomplete/cyclic bundles or failed object writes.
    pub async fn put_bundle(&self, bundle: &TreeBundle) -> Result<String> {
        let prepared = PreparedTreeBundle::new(bundle, self.ctx.password_str())?;
        self.put_prepared_bundle(&prepared).await
    }

    /// Caches and uploads an already sealed tree bundle without re-encrypting.
    ///
    /// Object cache entries are verified (a damaged one is rewritten) and
    /// unknown objects upload with bounded concurrency.
    ///
    /// # Errors
    /// Returns an error when a cache write or upload fails.
    pub(crate) async fn put_prepared_bundle(
        &self,
        prepared: &PreparedTreeBundle,
    ) -> Result<String> {
        let state_dir = self.ctx.state_dir()?;
        let workspace_id = self.ctx.workspace_id();
        let work = prepared
            .trees
            .keys()
            .map(|id| {
                prepared
                    .ciphertexts
                    .get(id)
                    .with_context(|| format!("prepared tree {id} is missing its ciphertext"))
                    .map(|ciphertext| (id.clone(), Arc::clone(ciphertext)))
            })
            .collect::<Result<Vec<_>>>()?;
        let mut uploads = futures_util::stream::iter(work.into_iter().map(|(id, ciphertext)| {
            let state_dir = state_dir.clone();
            async move {
                self.put_prepared_object(&id, ciphertext.as_slice()).await?;
                if !crate::upload_registry::known(&state_dir, &id).await {
                    self.ctx
                        .api
                        .upload_object(workspace_id, &id, ciphertext.as_ref().clone())
                        .await?;
                    crate::upload_registry::remember(&state_dir, &id);
                }
                Ok::<(), anyhow::Error>(())
            }
        }))
        .buffer_unordered(OBJECT_UPLOAD_CONCURRENCY);
        while let Some(result) = uploads.next().await {
            result?;
        }
        Ok(prepared.root.clone())
    }

    /// Writes one already sealed object to the cache unless an intact copy exists.
    async fn put_prepared_object(&self, id: &str, ciphertext: &[u8]) -> Result<()> {
        if cached_object(self.ctx, id, MAX_ENCRYPTED_OBJECT_BYTES)
            .await?
            .is_none()
        {
            self.cache(id, ciphertext).await?;
        }
        Ok(())
    }

    /// Rebuilds only the ancestor directories of `dirty_paths` from
    /// `base_root`, so a small edit costs `O(k · depth)` objects instead of a
    /// whole-tree rebuild.
    ///
    /// The caller supplies every changed file path and the complete target
    /// view. An absent or tombstoned file removes only a leaf, never a subtree.
    ///
    /// Returns `Ok(None)` when the splice cannot be proven equivalent to a
    /// full canonical rebuild — empty/unsafe paths, file/directory collisions,
    /// a conflict entry in a touched directory, or a missing/corrupt ancestor —
    /// so the caller falls back to `PreparedTreeBundle::new`.
    pub(crate) async fn splice_dirty_paths(
        &self,
        base_root: &str,
        dirty_paths: &[String],
        target_files: &HashMap<String, FileState>,
    ) -> Result<Option<PreparedTreeBundle>> {
        self.splice_with_budget(base_root, dirty_paths, target_files, SpliceBudget::FULL)
            .await
    }

    async fn splice_with_budget(
        &self,
        base_root: &str,
        dirty_paths: &[String],
        target_files: &HashMap<String, FileState>,
        mut budget: SpliceBudget,
    ) -> Result<Option<PreparedTreeBundle>> {
        let mut ops = BTreeMap::new();
        for path in dirty_paths {
            if ops.contains_key(path) {
                continue;
            }
            if !is_safe_rel_path(path)
                || path.split('/').count() > MAX_TREE_DEPTH
                || ops.len() >= MAX_TREE_OUTPUT_PATHS
                || !budget.charge_path(path)
            {
                return Ok(None);
            }
            let target = target_files.get(path);
            if target.is_some_and(|state| state.path != *path) {
                return Ok(None);
            }
            ops.insert(path.clone(), target.filter(|state| !state.deleted));
        }
        if ops.is_empty() {
            return Ok(None);
        }
        // A file cannot replace an ancestor of another edit without a full
        // canonical rebuild that resolves the file/directory transition.
        let mut dirs = BTreeSet::from([String::new()]);
        for path in ops.keys() {
            for (index, _) in path.match_indices('/') {
                let ancestor = &path[..index];
                if ops.contains_key(ancestor) {
                    return Ok(None);
                }
                if !dirs.contains(ancestor) {
                    if dirs.len() >= MAX_TREE_OBJECTS || !budget.charge_path(ancestor) {
                        return Ok(None);
                    }
                    dirs.insert(ancestor.to_string());
                }
            }
        }

        // Resolve the base tree id for every touched directory. A path whose
        // ancestor is a file or conflict needs the full rebuild.
        let mut base_ids: HashMap<String, String> = HashMap::new();
        let mut base_trees: HashMap<String, Tree> = HashMap::new();
        let Ok(root_tree) = self.get_tree(base_root).await else {
            return Ok(None);
        };
        if !budget.charge_tree(&root_tree) || has_conflict(&root_tree) {
            return Ok(None);
        }
        base_ids.insert(String::new(), base_root.to_string());
        base_trees.insert(String::new(), root_tree);
        // Every parent sorts before its descendants in the path set.
        for dir in &dirs {
            if dir.is_empty() {
                continue;
            }
            let (parent, name) = parent_and_name(dir);
            let Some(parent_tree) = base_trees.get(parent) else {
                continue;
            };
            let Ok(index) = parent_tree
                .entries
                .binary_search_by(|entry| entry.name.as_str().cmp(name))
            else {
                continue;
            };
            let entry = &parent_tree.entries[index];
            match entry.kind {
                TreeEntryKind::Dir => {
                    let Ok(tree) = self.get_tree(&entry.hash).await else {
                        return Ok(None);
                    };
                    if tree.entries.is_empty() || !budget.charge_tree(&tree) || has_conflict(&tree)
                    {
                        return Ok(None);
                    }
                    base_ids.insert(dir.clone(), entry.hash.clone());
                    base_trees.insert(dir.clone(), tree);
                }
                TreeEntryKind::File | TreeEntryKind::Conflict { .. } => return Ok(None),
            }
        }

        let mut children: HashMap<String, Vec<String>> = HashMap::new();
        for dir in &dirs {
            if !dir.is_empty() {
                children
                    .entry(parent_and_name(dir).0.to_string())
                    .or_default()
                    .push(dir.clone());
            }
        }
        let mut ops_by_dir: HashMap<String, Vec<String>> = HashMap::new();
        for path in ops.keys() {
            ops_by_dir
                .entry(parent_and_name(path).0.to_string())
                .or_default()
                .push(path.clone());
        }
        let mut modified: HashMap<String, String> = HashMap::new();
        let mut pruned = HashSet::new();
        let mut trees: HashMap<String, Tree> = HashMap::new();
        let mut ciphertexts: HashMap<String, Arc<Vec<u8>>> = HashMap::new();
        for dir in dirs.iter().rev() {
            let mut entries: BTreeMap<String, TreeEntry> = base_trees
                .remove(dir)
                .map(|tree| {
                    tree.entries
                        .into_iter()
                        .map(|entry| (entry.name.clone(), entry))
                        .collect()
                })
                .unwrap_or_default();
            for child in children.get(dir).map(Vec::as_slice).unwrap_or_default() {
                let name = parent_and_name(child).1;
                if let Some(id) = modified.get(child) {
                    entries.insert(
                        name.to_string(),
                        TreeEntry {
                            name: name.to_string(),
                            kind: TreeEntryKind::Dir,
                            hash: id.clone(),
                            size: 0,
                            mode: 0,
                        },
                    );
                } else if pruned.contains(child) {
                    entries.remove(name);
                }
            }
            for path in ops_by_dir.get(dir).map(Vec::as_slice).unwrap_or_default() {
                let name = parent_and_name(path).1;
                if entries.get(name).is_some_and(TreeEntry::is_dir) {
                    return Ok(None);
                }
                match ops.get(path).context("splice operation disappeared")? {
                    Some(file) => {
                        if file.mode != 0 && file.mode != EXECUTABLE_MODE {
                            return Ok(None);
                        }
                        entries.insert(
                            name.to_string(),
                            TreeEntry {
                                name: name.to_string(),
                                kind: TreeEntryKind::File,
                                hash: file.hash.clone(),
                                size: file.size,
                                mode: file.mode,
                            },
                        );
                    }
                    None => {
                        entries.remove(name);
                    }
                }
            }
            if entries.is_empty() && !dir.is_empty() {
                pruned.insert(dir.clone());
                continue;
            }
            let tree = Tree {
                entries: entries.into_values().collect(),
            };
            if tree.validate().is_err() {
                return Ok(None);
            }
            let ciphertext = pack_bytes(
                &tree.to_canonical_bytes(),
                self.ctx.password_str(),
                OBJECT_DOMAIN,
            )?;
            let id = hash_bytes(&ciphertext);
            if base_ids.get(dir) != Some(&id) {
                trees.insert(id.clone(), tree);
                ciphertexts.insert(id.clone(), Arc::new(ciphertext));
            }
            modified.insert(dir.clone(), id);
        }
        let Some(root) = modified.remove("") else {
            return Ok(None);
        };
        if root == base_root {
            // Nothing actually changed: publish nothing and touch no objects.
            return Ok(Some(PreparedTreeBundle {
                root,
                trees: HashMap::new(),
                ciphertexts: HashMap::new(),
            }));
        }
        Ok(Some(PreparedTreeBundle {
            root,
            trees,
            ciphertexts,
        }))
    }

    /// Fetches, verifies, decrypts, and decodes one canonical tree.
    ///
    /// # Errors
    /// Returns an error for invalid ids, corrupt ciphertext, or malformed trees.
    pub async fn get_tree(&self, id: &str) -> Result<Tree> {
        self.get_tree_from(id, ObjectReadSource::CacheOrHub).await
    }

    async fn get_tree_from(&self, id: &str, source: ObjectReadSource) -> Result<Tree> {
        Tree::from_canonical_bytes(&self.get_bytes_from(id, source).await?)
            .with_context(|| format!("decode tree object {id}"))
    }
}

impl<'ctx, 'a> ObjectStore<'ctx, 'a> {
    /// Resolves an encrypted tree closure into its visible flat file view.
    ///
    /// # Errors
    /// Returns an error for corrupt objects, missing children, or cycles.
    pub async fn get_flat_tree(&self, root: &str) -> Result<HashMap<String, FileState>> {
        Ok(self.get_tree_state(root).await?.files)
    }

    pub(crate) async fn get_flat_tree_local(
        &self,
        root: &str,
    ) -> Result<HashMap<String, FileState>> {
        Ok(self
            .get_tree_state_from(root, ObjectReadSource::CacheOnly)
            .await?
            .files)
    }

    pub(crate) async fn get_tree_state(&self, root: &str) -> Result<LoadedTree> {
        Ok(Arc::unwrap_or_clone(self.shared_tree_state(root).await?))
    }

    /// Borrow immutable state across passes. Cache-only reads must still
    /// verify the local objects, even if a hub-backed view is cached.
    pub(crate) async fn shared_tree_state(&self, root: &str) -> Result<Arc<LoadedTree>> {
        if let Some(tree) = self.ctx.memoized_tree(root) {
            return Ok(tree);
        }
        let tree = Arc::new(
            self.get_tree_state_from(root, ObjectReadSource::CacheOrHub)
                .await?,
        );
        self.ctx.memoize_tree(root, Arc::clone(&tree));
        Ok(tree)
    }

    async fn get_tree_state_from(
        &self,
        root: &str,
        source: ObjectReadSource,
    ) -> Result<LoadedTree> {
        let mut state = LoadedTree::default();
        let mut pending = vec![TreeStateWork::Enter {
            id: root.to_string(),
            prefix: String::new(),
            depth: 0,
        }];
        let mut active = std::collections::HashSet::new();
        let mut objects = std::collections::HashSet::new();
        let mut work_items = 0_usize;
        let mut path_bytes = 0_usize;
        while let Some(work) = pending.pop() {
            match work {
                TreeStateWork::Exit(id) => {
                    active.remove(&id);
                }
                TreeStateWork::Enter { id, prefix, depth } => {
                    if depth > MAX_TREE_DEPTH {
                        bail!("encrypted tree exceeds supported depth");
                    }
                    if !active.insert(id.clone()) {
                        bail!("cycle in encrypted tree at {id}");
                    }
                    if objects.insert(id.clone()) && objects.len() > MAX_TREE_OBJECTS {
                        bail!("encrypted tree exceeds distinct-object limit");
                    }
                    pending.push(TreeStateWork::Exit(id.clone()));
                    let tree = self.get_tree_from(&id, source).await?;
                    work_items = work_items
                        .checked_add(tree.entries.len().saturating_add(1))
                        .context("encrypted tree work counter overflow")?;
                    if work_items > MAX_TREE_WORK_ITEMS {
                        bail!("encrypted tree exceeds traversal work limit");
                    }
                    for entry in tree.entries.into_iter().rev() {
                        let path = if prefix.is_empty() {
                            entry.name.clone()
                        } else {
                            format!("{prefix}/{}", entry.name)
                        };
                        if !is_safe_rel_path(&path) || path.split('/').count() > MAX_TREE_DEPTH {
                            bail!("encrypted tree produced an unsafe or oversized path");
                        }
                        path_bytes = path_bytes
                            .checked_add(path.len())
                            .context("encrypted tree path counter overflow")?;
                        if path_bytes > MAX_TREE_PATH_BYTES_TOTAL {
                            bail!("encrypted tree paths exceed aggregate byte limit");
                        }
                        match entry.kind {
                            TreeEntryKind::Dir => pending.push(TreeStateWork::Enter {
                                id: entry.hash,
                                prefix: path,
                                depth: depth + 1,
                            }),
                            TreeEntryKind::File => {
                                if state.files.len() >= MAX_TREE_OUTPUT_PATHS {
                                    bail!("encrypted tree exceeds flat-output limit");
                                }
                                state.files.insert(
                                    path.clone(),
                                    FileState {
                                        path,
                                        hash: entry.hash,
                                        size: entry.size,
                                        mtime: 0,
                                        deleted: false,
                                        mode: entry.mode,
                                    },
                                );
                            }
                            TreeEntryKind::Conflict {
                                base,
                                ours,
                                theirs,
                                modes,
                            } => {
                                if state.files.len() >= MAX_TREE_OUTPUT_PATHS {
                                    bail!("encrypted tree exceeds flat-output limit");
                                }
                                state.files.insert(
                                    path.clone(),
                                    FileState {
                                        path: path.clone(),
                                        hash: entry.hash,
                                        size: entry.size,
                                        mtime: 0,
                                        deleted: false,
                                        mode: entry.mode,
                                    },
                                );
                                let visible_hash = theirs
                                    .clone()
                                    .or_else(|| ours.clone())
                                    .or_else(|| base.clone());
                                let size_of = |hash: &str| {
                                    if Some(hash) == visible_hash.as_deref() {
                                        entry.size
                                    } else {
                                        0
                                    }
                                };
                                state.conflicts.push(ConcurrentEdit::new(
                                    path.clone(),
                                    base.map(|hash| {
                                        let size = size_of(&hash);
                                        conflict_leg(&path, hash, size, modes.base)
                                    }),
                                    ours.map(|hash| {
                                        let size = size_of(&hash);
                                        conflict_leg(&path, hash, size, modes.ours)
                                    }),
                                    theirs.map(|hash| {
                                        let size = size_of(&hash);
                                        conflict_leg(&path, hash, size, modes.theirs)
                                    }),
                                ));
                            }
                        }
                    }
                }
            }
        }
        Ok(state)
    }

    /// Seals, caches, and uploads one canonical snapshot.
    ///
    /// # Errors
    /// Returns an error when encryption, local persistence, or upload fails.
    pub async fn put_snapshot(&self, snapshot: &Snapshot) -> Result<String> {
        snapshot.validate()?;
        self.put_bytes(&snapshot.to_canonical_bytes()).await
    }

    /// Fetches, verifies, decrypts, and decodes one canonical snapshot.
    ///
    /// # Errors
    /// Returns an error for invalid ids, corrupt ciphertext, or malformed snapshots.
    pub async fn get_snapshot(&self, id: &str) -> Result<Snapshot> {
        self.get_snapshot_from(id, ObjectReadSource::CacheOrHub)
            .await
    }

    pub(crate) async fn get_snapshot_local(&self, id: &str) -> Result<Snapshot> {
        self.get_snapshot_from(id, ObjectReadSource::CacheOnly)
            .await
    }

    async fn get_snapshot_from(&self, id: &str, source: ObjectReadSource) -> Result<Snapshot> {
        Snapshot::from_canonical_bytes(&self.get_bytes_from(id, source).await?)
            .with_context(|| format!("decode snapshot object {id}"))
    }

    /// Every object a snapshot keeps live on the hub: itself, its tree
    /// closure, and its ancestors' closures down to the recorded history floor.
    ///
    /// An ancestor whose closure the hub already accepted contributes that
    /// stored list, so the walk costs what changed since then instead of all
    /// history. Ancestors the hub already pruned (absent from the cache and 404
    /// on the hub) are skipped instead of failing the walk, and history older
    /// than the traversal limits is left out; the starting snapshot and its own
    /// tree must still be complete.
    pub(crate) async fn snapshot_reachability(
        &self,
        id: &str,
        expand_chunked_files: bool,
    ) -> Result<Vec<String>> {
        let floor = read_history_floor(&self.ctx.state_dir()?).await?;
        self.reachability_within(id, expand_chunked_files, &floor, REACHABILITY_LIMITS)
            .await
    }

    pub(super) async fn reachability_within(
        &self,
        id: &str,
        expand_chunked_files: bool,
        floor: &HashSet<String>,
        limits: ReachabilityLimits,
    ) -> Result<Vec<String>> {
        let extend = ReachabilityWalk {
            expand_chunked_files,
            floor,
            limits,
            ancestor_entries: limits.entries,
            reuse_accepted: true,
        };
        if let Some(hashes) = self.walk_reachability(id, extend).await? {
            return Ok(hashes);
        }
        // Accepted history no longer fits beside this snapshot. Rebuild it
        // newest first into half the manifest, so later commits extend it
        // again instead of rebuilding every time.
        let rebuild = ReachabilityWalk {
            ancestor_entries: limits.entries / 2,
            reuse_accepted: false,
            ..extend
        };
        self.walk_reachability(id, rebuild)
            .await?
            .context("rebuilt snapshot reachability did not fit")
    }

    /// Returns `None` only when reused ancestor closures leave no room for the
    /// rest of the walk.
    ///
    /// Every tree and file id in the result has its complete closure in the
    /// result too: an ancestor that cannot be walked completely contributes
    /// only its snapshot id. Both the subtree pruning below and later walks
    /// that extend this closure rely on that.
    pub(super) async fn walk_reachability(
        &self,
        id: &str,
        walk: ReachabilityWalk<'_>,
    ) -> Result<Option<Vec<String>>> {
        let limits = walk.limits;
        let mut found = Reachable::new(limits);
        let mut snapshots = Vec::new();
        let mut accepted: Vec<(String, Vec<String>)> = Vec::new();
        let mut seen = HashSet::new();
        let mut pending = VecDeque::from([id.to_string()]);
        let mut trimmed = false;
        while let Some(snapshot_id) = pending.pop_front() {
            if !seen.insert(snapshot_id.clone()) {
                continue;
            }
            let required = snapshot_id == id;
            let at_floor = walk.floor.contains(&snapshot_id);
            if walk.reuse_accepted && !required && !at_floor {
                if let Some(closure) = self.accepted_closure(&snapshot_id).await? {
                    accepted.push((snapshot_id, closure));
                    continue;
                }
            }
            let mut loaded = self.get_snapshot(&snapshot_id).await;
            if !required && loaded.as_ref().is_err_and(is_pruned) {
                self.confirm_hub_serves(id).await?;
                loaded = self.get_snapshot(&snapshot_id).await;
            }
            let snapshot = match loaded {
                Ok(snapshot) => snapshot,
                Err(error) if !required && is_pruned(&error) => continue,
                Err(error) => return Err(error),
            };
            if !found.charge_work(snapshot.parents.len().saturating_add(1)) {
                trimmed = true;
                break;
            }
            if !at_floor {
                pending.extend(snapshot.parents);
            }
            snapshots.push((snapshot_id, snapshot.root));
        }

        // A closure that lists an ancestor has its history or left it out on
        // purpose. The ancestor's own, older closure (an idle agent's base)
        // would add back what the hub may have deleted since.
        for index in accepted_roots(id, &accepted)? {
            for hash in &accepted[index].1 {
                found.hashes.insert(hash.clone());
                if found.hashes.len() > limits.entries {
                    return Ok(None);
                }
            }
        }
        drop(accepted);
        snapshots.retain(|(snapshot_id, _)| !found.hashes.contains(snapshot_id));

        let reused = !found.hashes.is_empty();
        let mut snapshots = snapshots.into_iter();
        let (_, root) = snapshots
            .next()
            .context("snapshot exceeds the reachability limits")?;
        if !found.insert(id)?
            || !self
                .add_tree(&mut found, &root, walk.expand_chunked_files)
                .await?
        {
            if reused && found.is_full() {
                return Ok(None);
            }
            bail!("snapshot tree exceeds the reachability limits");
        }

        // Ancestor ids come before their trees, so history and signals stay
        // walkable when the trees of the oldest snapshots are left out.
        found.begin(walk.ancestor_entries);
        let mut roots = Vec::new();
        for (snapshot_id, root) in snapshots {
            if !found.insert(&snapshot_id)? {
                if reused {
                    return Ok(None);
                }
                trimmed = true;
                break;
            }
            roots.push(root);
        }
        for root in roots {
            found.begin(walk.ancestor_entries);
            let mut added = self
                .add_tree(&mut found, &root, walk.expand_chunked_files)
                .await;
            if added.as_ref().is_err_and(is_pruned) {
                found.roll_back();
                self.confirm_hub_serves(id).await?;
                added = self
                    .add_tree(&mut found, &root, walk.expand_chunked_files)
                    .await;
            }
            match added {
                Ok(true) => {}
                Ok(false) if reused && found.is_full() => return Ok(None),
                Ok(false) => {
                    found.roll_back();
                    trimmed = true;
                    break;
                }
                Err(error) if is_pruned(&error) => found.roll_back(),
                Err(error) => return Err(error),
            }
        }
        if trimmed {
            tracing::warn!(
                "Snapshot history exceeds the manifest limits; the oldest snapshots are no longer kept on the hub past its retention window"
            );
        }
        let mut hashes = found.hashes.into_iter().collect::<Vec<_>>();
        hashes.sort_unstable();
        Ok(Some(hashes))
    }

    /// A proxy in front of a restarting hub also answers 404, and leaving
    /// history out of a published list is permanent. An ancestor therefore
    /// counts as pruned only while the hub serves `id`, which this client has
    /// just uploaded; otherwise the walk fails and a later pass retries it.
    async fn confirm_hub_serves(&self, id: &str) -> Result<()> {
        let ciphertext = self
            .ctx
            .api
            .download_file_bounded(id, MAX_ENCRYPTED_OBJECT_BYTES)
            .await
            .context("hub does not serve the snapshot being published")?;
        ensure!(
            hash_bytes(&ciphertext) == id,
            "downloaded object hash mismatch for {id}"
        );
        Ok(())
    }

    /// Adds one tree closure, skipping every subtree and file already found.
    /// Returns `false` when a limit is reached; the caller rolls back.
    async fn add_tree(
        &self,
        found: &mut Reachable,
        root: &str,
        expand_chunked_files: bool,
    ) -> Result<bool> {
        let mut pending = vec![(root.to_string(), String::new())];
        while let Some((tree_id, prefix)) = pending.pop() {
            if found.hashes.contains(&tree_id) {
                continue;
            }
            let tree = self.get_tree(&tree_id).await?;
            if !found.charge_work(tree.entries.len().saturating_add(1))
                || !found.insert(&tree_id)?
            {
                return Ok(false);
            }
            for entry in tree.entries {
                let legs = match entry.kind {
                    TreeEntryKind::Dir => {
                        if !found.hashes.contains(&entry.hash) {
                            let Some(path) = found.child_path(&prefix, &entry.name)? else {
                                return Ok(false);
                            };
                            pending.push((entry.hash, path));
                        }
                        continue;
                    }
                    TreeEntryKind::File => vec![(entry.hash, Some(entry.size))],
                    TreeEntryKind::Conflict {
                        base, ours, theirs, ..
                    } => {
                        let mut legs = vec![entry.hash.clone()];
                        legs.extend(base);
                        legs.extend(ours);
                        legs.extend(theirs);
                        legs.sort_unstable();
                        legs.dedup();
                        legs.into_iter()
                            .map(|leg| {
                                let size = (leg == entry.hash).then_some(entry.size);
                                (leg, size)
                            })
                            .collect()
                    }
                };
                for (leg, size) in legs {
                    if found.hashes.contains(&leg) {
                        continue;
                    }
                    let Some(path) = found.child_path(&prefix, &entry.name)? else {
                        return Ok(false);
                    };
                    // Hidden conflict legs have no recorded size and count as
                    // empty; conflicts are few and short-lived.
                    if !found.insert(&leg)? || !found.charge_bytes(size.unwrap_or(0)) {
                        return Ok(false);
                    }
                    if !expand_chunked_files {
                        continue;
                    }
                    let chunks =
                        crate::large_file::reachable_chunks(self.ctx, &path, &leg, size).await?;
                    if !found.charge_work(chunks.len()) {
                        return Ok(false);
                    }
                    for chunk in &chunks {
                        if !found.insert(chunk)? {
                            return Ok(false);
                        }
                    }
                }
            }
        }
        Ok(true)
    }

    /// The complete closure the hub accepted for `id`, when this client
    /// published it and the stored copy is intact.
    pub(super) async fn accepted_closure(&self, id: &str) -> Result<Option<Vec<String>>> {
        if !is_valid_hash(id) {
            bail!("invalid snapshot id {id:?}");
        }
        let path = self.ctx.state_dir()?.join("manifests").join(id);
        let file = match fs::File::open(path).await {
            Ok(file) => file,
            Err(error) if error.kind() == ErrorKind::NotFound => return Ok(None),
            Err(error) => return Err(error).context("read accepted closure"),
        };
        let mut bytes = Vec::new();
        use tokio::io::AsyncReadExt as _;
        file.take(MAX_CLOSURE_BYTES.saturating_add(1))
            .read_to_end(&mut bytes)
            .await
            .context("read accepted closure")?;
        if bytes.len() as u64 > MAX_CLOSURE_BYTES {
            return Ok(None);
        }
        Ok(parse_accepted_closure(id, &bytes))
    }

    /// Publishes a snapshot's reachability manifest and returns the hash list
    /// the hub accepted.
    ///
    /// Histories first published under per-snapshot manifests lost older
    /// ancestor blobs to hub GC, so their full closure can never be accepted.
    /// When the hub still rejects it after `publish_manifest` re-uploaded every
    /// cached object, retry once with history cut at this snapshot's parents.
    /// Acceptance proves only that older history was missing, so the parents
    /// become the durable history floor and later walks stop there.
    pub(crate) async fn publish_reachability(&self, id: &str) -> Result<Vec<String>> {
        let mut hashes = self.snapshot_reachability(id, true).await?;
        let state = self.ctx.state_dir()?;
        if history_trim_is_due(&state, &hashes) {
            let dropped = match self.trim_history(id, &hashes, MAX_HISTORY_BYTES).await {
                Ok((trimmed, dropped)) => {
                    hashes = trimmed;
                    dropped
                }
                Err(error) => {
                    tracing::warn!("Older file versions were not trimmed: {error:#}");
                    None
                }
            };
            let stamp = dropped.unwrap_or_default();
            atomic_write_visible(&state, HISTORY_TRIM_STAMP, stamp.as_bytes()).await?;
        }
        let error = match self.publish_manifest(id, &hashes).await {
            Ok(()) => return Ok(hashes),
            Err(error) => error,
        };
        if crate::api::api_failure_kind(&error)
            != Some(crate::api::ApiFailureKind::ManifestReferencesMissingBlob)
        {
            return Err(error);
        }
        let parents = self.get_snapshot(id).await?.parents;
        let mut floor = read_history_floor(&state).await?;
        if parents.iter().all(|parent| floor.contains(parent)) {
            return Err(error);
        }
        floor.extend(parents.iter().cloned());
        let cut = ReachabilityWalk {
            expand_chunked_files: true,
            floor: &floor,
            limits: REACHABILITY_LIMITS,
            ancestor_entries: REACHABILITY_LIMITS.entries,
            reuse_accepted: false,
        };
        let shallow = self
            .walk_reachability(id, cut)
            .await?
            .context("cut snapshot reachability did not fit")?;
        // A trimmed list can omit a direct parent's tree. The fresh cut can
        // name it again, so require a separate acceptance before recording
        // the floor. Never repeat the repair loop for this cut.
        self.ctx
            .api
            .upload_manifest(self.ctx.workspace_id(), id, &shallow)
            .await
            .context("hub rejected the manifest even with history cut at the previous head")?;
        let _ = crate::upload_registry::record_many(&state, &shallow).await;
        record_history_floor(&state, &parents).await?;
        tracing::warn!(
            "Hub no longer stores part of this workspace's older history; snapshot manifests now stop at {} recorded ancestor(s)",
            parents.len()
        );
        Ok(shallow)
    }

    /// Leaves the trees of the oldest snapshots out of the closure `hashes` of
    /// `id` once file versions that are in neither `id` nor a local ref (such
    /// as an agent base) exceed `budget` bytes. Returns the smaller closure and
    /// the root of the newest snapshot left out.
    ///
    /// Snapshot ids stay listed, so history and signals stay walkable. The
    /// result is a subset of `hashes`, so the hub can never lack part of it.
    /// The hub still keeps what it accepted before for its own retention
    /// window, which is what makes a recent large deletion undoable.
    pub(super) async fn trim_history(
        &self,
        id: &str,
        hashes: &[String],
        budget: u64,
    ) -> Result<(Vec<String>, Option<String>)> {
        let known = hashes.iter().map(String::as_str).collect::<HashSet<_>>();
        ensure!(known.contains(id), "history manifest is missing its head");
        ensure!(
            known.len() <= REACHABILITY_LIMITS.entries,
            "oversized history manifest"
        );
        let mut whole = crate::object_gc::referenced_snapshots(&self.ctx.state_dir()?)?;
        whole.insert(id.to_string());
        let mut found = Reachable::new(REACHABILITY_LIMITS);
        let mut snapshots = Vec::new();
        let mut pending = VecDeque::from([id.to_string()]);
        while let Some(snapshot_id) = pending.pop_front() {
            if !known.contains(snapshot_id.as_str()) || found.hashes.contains(&snapshot_id) {
                continue;
            }
            found.insert(&snapshot_id)?;
            let snapshot = self.get_snapshot(&snapshot_id).await?;
            pending.extend(snapshot.parents);
            snapshots.push((
                whole.contains(&snapshot_id),
                snapshot.created_at_ms,
                snapshot.root,
            ));
        }
        let head_root = snapshots
            .first()
            .context("missing head snapshot")?
            .2
            .clone();
        ensure!(
            known.contains(head_root.as_str()),
            "history manifest is missing the head tree"
        );
        snapshots
            .sort_by_key(|(whole, created_at_ms, _)| std::cmp::Reverse((*whole, *created_at_ms)));

        let mut dropped = None;
        for (whole, _, root) in snapshots {
            if !known.contains(root.as_str()) {
                continue;
            }
            found.begin(REACHABILITY_LIMITS.entries);
            found.byte_limit = if whole { u64::MAX } else { budget };
            let kept = match self.add_tree(&mut found, &root, true).await {
                Ok(true) => true,
                Ok(false) => {
                    ensure!(
                        found.bytes > found.byte_limit,
                        "history exceeds the reachability walk limits"
                    );
                    false
                }
                // Another computer trimmed this tree and the hub deleted it.
                Err(error) if is_pruned(&error) && head_root != root => false,
                Err(error) => return Err(error),
            };
            if !kept {
                found.roll_back();
            }
            if whole {
                found.bytes = 0;
            } else if !kept {
                dropped = Some(root);
                break;
            }
        }
        ensure!(
            found
                .hashes
                .iter()
                .all(|hash| known.contains(hash.as_str())),
            "history trim would introduce objects outside the accepted manifest"
        );
        let mut hashes = found.hashes.into_iter().collect::<Vec<_>>();
        hashes.sort_unstable();
        Ok((hashes, dropped))
    }

    pub(crate) async fn publish_manifest(&self, id: &str, hashes: &[String]) -> Result<()> {
        let first = self
            .ctx
            .api
            .upload_manifest(self.ctx.workspace_id(), id, hashes)
            .await;
        if let Err(error) = first {
            if crate::api::api_failure_kind(&error)
                != Some(crate::api::ApiFailureKind::ManifestReferencesMissingBlob)
            {
                return Err(error);
            }

            let state_dir = self.ctx.state_dir()?;
            crate::upload_registry::clear(&state_dir).await?;
            let mut uploads =
                futures_util::stream::iter(hashes.iter().cloned().map(|hash| async move {
                    if let Some(ciphertext) =
                        cached_object(self.ctx, &hash, MAX_ENCRYPTED_OBJECT_BYTES).await?
                    {
                        self.ctx
                            .api
                            .upload_object(self.ctx.workspace_id(), &hash, ciphertext)
                            .await?;
                    }
                    Ok::<(), anyhow::Error>(())
                }))
                .buffer_unordered(OBJECT_UPLOAD_CONCURRENCY);
            while let Some(result) = uploads.next().await {
                result?;
            }
            self.ctx
                .api
                .upload_manifest(self.ctx.workspace_id(), id, hashes)
                .await?;
        }

        if let Ok(state_dir) = self.ctx.state_dir() {
            let _ = crate::upload_registry::record_many(&state_dir, hashes).await;
        }
        Ok(())
    }

    /// Stores a snapshot's object list for local GC. A list the hub accepted
    /// as a complete closure (`published`) is marked so later walks extend it;
    /// local-only lists, lists from older releases, and lists built without
    /// chunk expansion stay unmarked.
    pub(crate) async fn cache_manifest(
        &self,
        id: &str,
        hashes: &[String],
        published: bool,
    ) -> Result<()> {
        let canonical = feanorfs_common::canonical_manifest_hash_list(id, hashes)?;
        let mut manifest = canonical.join("\n");
        manifest.push('\n');
        if published && self.ctx.policy == LegacyPolicy::Reject {
            let checksum = hash_bytes(manifest.as_bytes());
            manifest.insert_str(0, &format!("{CLOSURE_HEADER}{checksum}\n"));
        }
        let state = self.ctx.state_dir()?;
        atomic_write_visible(&state, &format!("manifests/{id}"), manifest.as_bytes()).await?;
        crate::object_gc::prune(&state).await
    }

    async fn put_bytes(&self, bytes: &[u8]) -> Result<String> {
        if bytes.len() > MAX_CANONICAL_OBJECT_BYTES {
            bail!("canonical object exceeds 16 MiB limit");
        }
        let ciphertext = pack_bytes(bytes, self.ctx.password_str(), OBJECT_DOMAIN)?;
        let id = hash_bytes(&ciphertext);
        // Tree/snapshot ids are deterministic: unchanged subtrees keep their
        // id across syncs, so neither rewrite an intact cache entry nor
        // re-upload ciphertext the hub already accepted on every pass.
        if cached_object(self.ctx, &id, MAX_ENCRYPTED_OBJECT_BYTES)
            .await?
            .is_none()
        {
            self.cache(&id, &ciphertext).await?;
        }
        let state_dir = self.ctx.state_dir()?;
        if !crate::upload_registry::known(&state_dir, &id).await {
            self.ctx
                .api
                .upload_object(self.ctx.workspace_id(), &id, ciphertext)
                .await?;
            crate::upload_registry::remember(&state_dir, &id);
        }
        Ok(id)
    }

    async fn get_bytes_from(&self, id: &str, source: ObjectReadSource) -> Result<Vec<u8>> {
        if !is_valid_hash(id) {
            bail!("invalid object id {id:?}");
        }
        let ciphertext = match cached_object(self.ctx, id, MAX_ENCRYPTED_OBJECT_BYTES).await? {
            Some(bytes) => bytes,
            None => match source {
                ObjectReadSource::CacheOrHub => self.fetch_remote(id).await?,
                ObjectReadSource::CacheOnly => bail!(
                    "local snapshot state is incomplete or corrupt: object {id} is unavailable in the local cache"
                ),
            },
        };
        unpack_bytes_with_policy(
            &ciphertext,
            self.ctx.password_str(),
            OBJECT_DOMAIN,
            LegacyPolicy::Reject,
        )
        .with_context(|| format!("decrypt object {id}"))
    }

    async fn fetch_remote(&self, id: &str) -> Result<Vec<u8>> {
        let ciphertext = self
            .ctx
            .api
            .download_file_bounded(id, MAX_ENCRYPTED_OBJECT_BYTES)
            .await?;
        if ciphertext.len() > MAX_ENCRYPTED_OBJECT_BYTES {
            bail!("downloaded object exceeds ciphertext size limit");
        }
        if hash_bytes(&ciphertext) != id {
            bail!("downloaded object hash mismatch for {id}");
        }
        self.cache(id, &ciphertext).await?;
        Ok(ciphertext)
    }

    async fn cache(&self, id: &str, ciphertext: &[u8]) -> Result<()> {
        let state = self.ctx.state_dir()?;
        atomic_write_visible(&state, &format!("objects/{id}"), ciphertext)
            .await
            .with_context(|| format!("cache object {id}"))
    }
}

/// Charge paths once, but count a shared tree's entries at every touched
/// prefix. Each occurrence must be expanded and rewritten separately.
struct SpliceBudget {
    path_bytes: usize,
    work_items: usize,
}

impl SpliceBudget {
    const FULL: Self = Self {
        path_bytes: MAX_TREE_PATH_BYTES_TOTAL,
        work_items: MAX_TREE_WORK_ITEMS,
    };

    fn charge_path(&mut self, path: &str) -> bool {
        let Some(left) = self.path_bytes.checked_sub(path.len()) else {
            return false;
        };
        self.path_bytes = left;
        true
    }

    fn charge_tree(&mut self, tree: &Tree) -> bool {
        let Some(left) = self.work_items.checked_sub(tree.entries.len() + 1) else {
            return false;
        };
        self.work_items = left;
        true
    }
}

/// Splits a `/`-normalized relative path into its parent prefix and name.
fn parent_and_name(path: &str) -> (&str, &str) {
    path.rsplit_once('/').unwrap_or(("", path))
}

/// A directory carrying conflict entries cannot be spliced: the visible leg
/// would be replaced by a plain file entry.
fn has_conflict(tree: &Tree) -> bool {
    tree.entries
        .iter()
        .any(|entry| matches!(entry.kind, TreeEntryKind::Conflict { .. }))
}

/// Reads a verified ciphertext object from the local object cache when
/// present, without touching the network. Corrupt cache entries are dropped.
pub(crate) async fn cached_object(
    ctx: &SyncCtx<'_>,
    id: &str,
    max_bytes: usize,
) -> Result<Option<Vec<u8>>> {
    let cache_path = ctx.state_dir()?.join("objects").join(id);
    // One small local read; a hop to the blocking pool costs more than it.
    let file = match std::fs::File::open(&cache_path) {
        Ok(file) => file,
        Err(error) if error.kind() == ErrorKind::NotFound => return Ok(None),
        Err(error) => return Err(error).context("open cached object"),
    };
    let length = file.metadata().context("read object-cache metadata")?.len();
    let mut bytes = Vec::new();
    if length <= max_bytes as u64 {
        use std::io::Read as _;
        bytes.reserve_exact(length as usize);
        file.take(max_bytes.saturating_add(1) as u64)
            .read_to_end(&mut bytes)
            .context("read cached object")?;
    }
    if length > max_bytes as u64 || bytes.len() > max_bytes || hash_bytes(&bytes) != id {
        let _ = std::fs::remove_file(&cache_path);
        return Ok(None);
    }
    Ok(Some(bytes))
}

/// Keep only lists not covered by a more recent list. A legitimate trim may
/// omit transitive ancestors, so requiring all IDs in the union is incorrect.
/// Check the coverage graph itself for cycles before trusting any omissions.
fn accepted_roots(head: &str, lists: &[(String, Vec<String>)]) -> Result<Vec<usize>> {
    if lists.is_empty() {
        return Ok(Vec::new());
    }
    for (_, hashes) in lists {
        ensure!(
            hashes
                .binary_search_by(|hash| hash.as_str().cmp(head))
                .is_err(),
            "accepted ancestor closure contains the current head"
        );
    }
    if lists.len() == 1 {
        return Ok(vec![0]);
    }

    let index: HashMap<_, _> = lists
        .iter()
        .enumerate()
        .map(|(i, (id, _))| (id.as_str(), i))
        .collect();
    let covered = |i: usize| {
        lists[i]
            .1
            .iter()
            .filter_map(|hash| index.get(hash.as_str()).copied())
            .filter(move |&j| j != i)
    };
    let mut incoming = vec![0_usize; lists.len()];
    for i in 0..lists.len() {
        for j in covered(i) {
            incoming[j] += 1;
        }
    }
    let mut order = (0..lists.len())
        .filter(|&i| incoming[i] == 0)
        .collect::<Vec<_>>();
    let roots = order.len();
    let mut next = 0;
    while order.len() < lists.len() {
        let &i = order
            .get(next)
            .context("cyclic accepted snapshot closures")?;
        next += 1;
        for j in covered(i) {
            incoming[j] -= 1;
            if incoming[j] == 0 {
                order.push(j);
            }
        }
    }
    order.truncate(roots);
    Ok(order)
}

/// Aggregate bounds of one reachability walk.
#[derive(Clone, Copy)]
pub(super) struct ReachabilityLimits {
    pub(super) entries: usize,
    pub(super) work_items: usize,
    pub(super) path_bytes: usize,
}

/// History re-reads every old version of a folder, so its work bound is eight
/// times that of a single tree.
pub(super) const REACHABILITY_LIMITS: ReachabilityLimits = ReachabilityLimits {
    entries: MANIFEST_MAX_ENTRIES,
    work_items: 8 * MAX_TREE_WORK_ITEMS,
    path_bytes: MAX_TREE_PATH_BYTES_TOTAL,
};

#[derive(Clone, Copy)]
pub(super) struct ReachabilityWalk<'a> {
    pub(super) expand_chunked_files: bool,
    pub(super) floor: &'a HashSet<String>,
    pub(super) limits: ReachabilityLimits,
    /// Entry limit once ancestors are added; the starting snapshot may always
    /// use the whole manifest.
    pub(super) ancestor_entries: usize,
    pub(super) reuse_accepted: bool,
}

/// Object ids found so far, plus those the current snapshot added, so one that
/// cannot be walked completely is undone.
struct Reachable {
    hashes: HashSet<String>,
    added: Vec<String>,
    limits: ReachabilityLimits,
    entry_limit: usize,
    byte_limit: u64,
    bytes: u64,
    work_items: usize,
    path_bytes: usize,
}

impl Reachable {
    fn new(limits: ReachabilityLimits) -> Self {
        Self {
            hashes: HashSet::new(),
            added: Vec::new(),
            limits,
            entry_limit: limits.entries,
            byte_limit: u64::MAX,
            bytes: 0,
            work_items: 0,
            path_bytes: 0,
        }
    }

    fn begin(&mut self, entry_limit: usize) {
        self.added.clear();
        self.entry_limit = entry_limit;
    }

    fn roll_back(&mut self) {
        for hash in self.added.drain(..) {
            self.hashes.remove(&hash);
        }
    }

    fn is_full(&self) -> bool {
        self.hashes.len() >= self.entry_limit
    }

    fn insert(&mut self, hash: &str) -> Result<bool> {
        if !is_valid_hash(hash) {
            bail!("snapshot reachability contains an invalid object id");
        }
        if self.hashes.contains(hash) {
            return Ok(true);
        }
        if self.is_full() {
            return Ok(false);
        }
        self.hashes.insert(hash.to_string());
        self.added.push(hash.to_string());
        Ok(true)
    }

    fn charge_bytes(&mut self, size: u64) -> bool {
        self.bytes = self.bytes.saturating_add(size);
        self.bytes <= self.byte_limit
    }

    fn charge_work(&mut self, items: usize) -> bool {
        self.work_items = self.work_items.saturating_add(items);
        self.work_items <= self.limits.work_items
    }

    fn child_path(&mut self, prefix: &str, name: &str) -> Result<Option<String>> {
        let path = if prefix.is_empty() {
            name.to_string()
        } else {
            format!("{prefix}/{name}")
        };
        if !is_safe_rel_path(&path) || path.split('/').count() > MAX_TREE_DEPTH {
            bail!("reachable encrypted tree produced an unsafe path");
        }
        self.path_bytes = self.path_bytes.saturating_add(path.len());
        Ok((self.path_bytes <= self.limits.path_bytes).then_some(path))
    }
}

/// First line of a stored manifest that is a complete closure the hub
/// accepted: this marker plus the BLAKE3 of the list below it.
const CLOSURE_HEADER: &str = "ffclosure1:";
const MAX_CLOSURE_BYTES: u64 = (MANIFEST_MAX_ENTRIES as u64 + 2) * 65;

fn parse_accepted_closure(id: &str, bytes: &[u8]) -> Option<Vec<String>> {
    let text = std::str::from_utf8(bytes).ok()?;
    let (checksum, list) = text.strip_prefix(CLOSURE_HEADER)?.split_once('\n')?;
    if hash_bytes(list.as_bytes()) != checksum {
        return None;
    }
    canonical_manifest_hashes(id, list).ok()
}

/// File versions no longer in the folder that a published closure keeps beyond
/// the hub's own retention window. Every version is stored whole, so without
/// this bound a hub grows by every build output or log a folder ever held.
const MAX_HISTORY_BYTES: u64 = 1024 * 1024 * 1024;
/// Trimming reads every retained tree, so it runs at most daily. The file names
/// the newest root the last trim left out.
pub(super) const HISTORY_TRIM_STAMP: &str = "history-trim.stamp";
const HISTORY_TRIM_INTERVAL: std::time::Duration = std::time::Duration::from_secs(24 * 60 * 60);

/// True once a day, and whenever `hashes` lists what the last trim left out
/// again, for example after extending a closure accepted before that trim.
pub(super) fn history_trim_is_due(state: &std::path::Path, hashes: &[String]) -> bool {
    let stamp = state.join(HISTORY_TRIM_STAMP);
    let recent = std::fs::metadata(&stamp)
        .and_then(|metadata| metadata.modified())
        .is_ok_and(|modified| {
            modified
                .elapsed()
                .map_or(true, |age| age < HISTORY_TRIM_INTERVAL)
        });
    !recent
        || std::fs::read_to_string(&stamp)
            .is_ok_and(|dropped| hashes.binary_search(&dropped).is_ok())
}

/// Ancestors whose objects the hub no longer stores (404) and that are absent
/// from the local cache: history pruned under an older manifest policy.
pub(crate) fn is_pruned(error: &anyhow::Error) -> bool {
    crate::api::request_error_status(error) == Some(http::StatusCode::NOT_FOUND)
}

/// Snapshot ids whose ancestors the hub no longer retains; reachability walks
/// keep each floor snapshot's own closure but never descend past it.
const HISTORY_FLOOR: &str = "history-floor";
/// Each recorded cut adds the parents of one snapshot. Forgetting an old entry
/// only costs one more rejected manifest before the cut is re-recorded.
const MAX_HISTORY_FLOOR_IDS: usize = 256;
const MAX_HISTORY_FLOOR_BYTES: u64 = (MAX_HISTORY_FLOOR_IDS as u64) * 65;

async fn read_history_floor_lines(state: &std::path::Path) -> Result<Vec<String>> {
    let file = match fs::File::open(state.join(HISTORY_FLOOR)).await {
        Ok(file) => file,
        Err(error) if error.kind() == ErrorKind::NotFound => return Ok(Vec::new()),
        Err(error) => return Err(error).context("read history floor"),
    };
    let mut text = String::new();
    use tokio::io::AsyncReadExt as _;
    file.take(MAX_HISTORY_FLOOR_BYTES)
        .read_to_string(&mut text)
        .await
        .context("read history floor")?;
    Ok(text
        .lines()
        .filter(|line| is_valid_hash(line))
        .map(str::to_string)
        .collect())
}

async fn read_history_floor(state: &std::path::Path) -> Result<HashSet<String>> {
    Ok(read_history_floor_lines(state).await?.into_iter().collect())
}

async fn record_history_floor(state: &std::path::Path, ids: &[String]) -> Result<()> {
    let mut lines = read_history_floor_lines(state).await?;
    lines.retain(|line| !ids.contains(line));
    lines.extend(ids.iter().filter(|id| is_valid_hash(id)).cloned());
    let keep_from = lines.len().saturating_sub(MAX_HISTORY_FLOOR_IDS);
    let mut text = lines[keep_from..].join("\n");
    text.push('\n');
    crate::fs_util::atomic_write_durable(state, HISTORY_FLOOR, text.as_bytes()).await
}

fn conflict_leg(path: &str, hash: String, size: u64, mode: u32) -> FileState {
    FileState {
        path: path.to_string(),
        hash,
        size,
        mtime: 0,
        deleted: false,
        mode,
    }
}

#[cfg(test)]
mod splice_tests {
    use super::*;
    use crate::api::ApiClient;
    use crate::ctx::SyncCtx;
    use crate::hub::LocalHub;
    use crate::local::ClientDb;
    use feanorfs_common::flat_to_tree;

    const PW: &str = "splice-test-password";

    struct Fixture {
        _dir: tempfile::TempDir,
        base: std::path::PathBuf,
        api: ApiClient,
        db: ClientDb,
    }

    impl Fixture {
        async fn new() -> Self {
            let dir = tempfile::tempdir().unwrap();
            let base = dir.path().join("ws");
            std::fs::create_dir_all(&base).unwrap();
            let state = crate::workspace_layout::ensure_workspace_state(&base).unwrap();
            let hub = LocalHub::open(dir.path().join("hub-data"), None)
                .await
                .unwrap();
            Self {
                _dir: dir,
                base,
                api: ApiClient::local(hub, None),
                db: ClientDb::new(state).await.unwrap(),
            }
        }

        fn ctx(&self) -> SyncCtx<'_> {
            SyncCtx::new(
                &self.api,
                &self.db,
                &self.base,
                "splice-ws",
                Some(PW),
                LegacyPolicy::Reject,
            )
        }
    }

    fn file(path: &str, content: &str) -> FileState {
        FileState {
            path: path.to_string(),
            hash: hash_bytes(content.as_bytes()),
            size: content.len() as u64,
            mtime: 0,
            deleted: false,
            mode: 0,
        }
    }

    fn view(files: &[FileState]) -> HashMap<String, FileState> {
        files
            .iter()
            .map(|state| (state.path.clone(), state.clone()))
            .collect()
    }

    async fn base_root(store: &ObjectStore<'_, '_>, files: &[FileState]) -> String {
        store
            .put_bundle(&flat_to_tree(&view(files)).unwrap())
            .await
            .unwrap()
    }

    fn canonical_root(files: &[FileState]) -> String {
        PreparedTreeBundle::new(&flat_to_tree(&view(files)).unwrap(), PW)
            .unwrap()
            .root
    }

    async fn splice(
        store: &ObjectStore<'_, '_>,
        root: &str,
        dirty: &[&str],
        target: &[FileState],
    ) -> Option<PreparedTreeBundle> {
        let dirty = dirty
            .iter()
            .map(|path| (*path).to_string())
            .collect::<Vec<_>>();
        store
            .splice_dirty_paths(root, &dirty, &view(target))
            .await
            .unwrap()
    }

    #[tokio::test]
    async fn splice_matches_full_rebuild_for_a_modification() {
        let fixture = Fixture::new().await;
        let ctx = fixture.ctx();
        let store = ObjectStore::new(&ctx);
        let before = [
            file("a/x.txt", "one"),
            file("a/y.txt", "two"),
            file("b/z.txt", "three"),
        ];
        let root = base_root(&store, &before).await;
        let mut target = before.to_vec();
        target[0] = file("a/x.txt", "changed");

        let prepared = splice(&store, &root, &["a/x.txt"], &target).await.unwrap();
        assert_eq!(prepared.root, canonical_root(&target));
        // Only the touched ancestor chain was rebuilt: root and `a`.
        assert_eq!(prepared.trees.len(), 2, "untouched `b` subtree is reused");
    }

    #[tokio::test]
    async fn splice_matches_full_rebuild_for_an_add_in_a_nested_directory() {
        let fixture = Fixture::new().await;
        let ctx = fixture.ctx();
        let store = ObjectStore::new(&ctx);
        let before = [file("keep.txt", "keep")];
        let root = base_root(&store, &before).await;
        let mut target = before.to_vec();
        target.push(file("c/d/e.txt", "new"));

        let prepared = splice(&store, &root, &["c/d/e.txt"], &target)
            .await
            .unwrap();
        assert_eq!(prepared.root, canonical_root(&target));
        // root, `c`, and `c/d`; the new path is a file, not a directory.
        assert_eq!(prepared.trees.len(), 3);
    }

    #[tokio::test]
    async fn splice_matches_full_rebuild_when_deleting_prunes_an_empty_directory() {
        let fixture = Fixture::new().await;
        let ctx = fixture.ctx();
        let store = ObjectStore::new(&ctx);
        let before = [
            file("a/x.txt", "one"),
            file("a/y.txt", "two"),
            file("b/z.txt", "three"),
        ];
        let root = base_root(&store, &before).await;
        let target = [file("b/z.txt", "three")];

        let prepared = splice(&store, &root, &["a/x.txt", "a/y.txt"], &target)
            .await
            .unwrap();
        assert_eq!(prepared.root, canonical_root(&target));
        // `a` became empty and is pruned; only the root changed.
        assert_eq!(prepared.trees.len(), 1);
        let tree = prepared.trees.values().next().unwrap();
        assert!(tree.entries.iter().all(|entry| entry.name != "a"));
    }

    #[tokio::test]
    async fn splice_matches_full_rebuild_for_multiple_edits() {
        let fixture = Fixture::new().await;
        let ctx = fixture.ctx();
        let store = ObjectStore::new(&ctx);
        let before = [
            file("a/x.txt", "one"),
            file("a/y.txt", "two"),
            file("c/k.txt", "old"),
            file("b/z.txt", "three"),
        ];
        let root = base_root(&store, &before).await;
        let target = [
            file("a/x.txt", "changed"),
            file("b/z.txt", "three"),
            file("d/n/q.txt", "nested"),
        ];

        let prepared = splice(
            &store,
            &root,
            &["a/x.txt", "a/y.txt", "c/k.txt", "d/n/q.txt"],
            &target,
        )
        .await
        .unwrap();
        assert_eq!(prepared.root, canonical_root(&target));
    }

    #[tokio::test]
    async fn splice_falls_back_for_unsafe_or_empty_input() {
        let fixture = Fixture::new().await;
        let ctx = fixture.ctx();
        let store = ObjectStore::new(&ctx);
        let before = [file("a/x.txt", "one")];
        let root = base_root(&store, &before).await;

        assert!(splice(&store, &root, &[], &before).await.is_none());
        assert!(splice(&store, &root, &["../escape"], &before)
            .await
            .is_none());
        assert!(splice(&store, &root, &["a/"], &before).await.is_none());
    }

    #[tokio::test]
    async fn splice_never_deletes_a_directory_for_a_missing_file() {
        let fixture = Fixture::new().await;
        let ctx = fixture.ctx();
        let store = ObjectStore::new(&ctx);
        let live = [file("src/a", "a"), file("src/b", "b")];
        let root = base_root(&store, &live).await;

        // A dirty leaf that does not occur in the target is normally a delete.
        // "src" is not a leaf, so this must not drop both unchanged children.
        assert!(splice(&store, &root, &["src"], &live).await.is_none());
        let mut target = live.to_vec();
        target.push(FileState {
            deleted: true,
            ..file("src", "old")
        });
        assert!(splice(&store, &root, &["src"], &target).await.is_none());
    }

    #[tokio::test]
    async fn splice_falls_back_when_the_dirty_key_disagrees_with_its_file() {
        let fixture = Fixture::new().await;
        let ctx = fixture.ctx();
        let store = ObjectStore::new(&ctx);
        let root = base_root(&store, &[]).await;
        let target = HashMap::from([("a".to_string(), file("b", "new"))]);

        assert!(store
            .splice_dirty_paths(&root, &["a".to_string()], &target)
            .await
            .unwrap()
            .is_none());
    }

    #[tokio::test]
    async fn splice_charges_shared_trees_per_prefix_and_deduplicates_dirty_paths() {
        let fixture = Fixture::new().await;
        let ctx = fixture.ctx();
        let store = ObjectStore::new(&ctx);
        let live = [
            file("a/x", "x"),
            file("a/y", "y"),
            file("b/x", "x"),
            file("b/y", "y"),
        ];
        let target = view(&live);
        let root = base_root(&store, &live).await;
        let dirty = ["a/x", "a/y", "b/x", "a/x"].map(String::from);

        // Three directories of two entries each, despite only two distinct
        // objects. Unique paths consume 3 + 3 + 3 bytes, plus "a" and "b".
        for (work_items, path_bytes) in [(8, 11), (9, 10), (9, 11)] {
            let result = store
                .splice_with_budget(
                    &root,
                    &dirty,
                    &target,
                    SpliceBudget {
                        work_items,
                        path_bytes,
                    },
                )
                .await
                .unwrap();
            if (work_items, path_bytes) == (9, 11) {
                let unchanged = result.unwrap();
                assert_eq!(unchanged.root, root);
                assert!(unchanged.trees.is_empty() && unchanged.ciphertexts.is_empty());
            } else {
                assert!(result.is_none());
            }
        }
    }

    #[tokio::test]
    async fn splice_falls_back_for_missing_or_empty_child_trees() {
        let fixture = Fixture::new().await;
        let ctx = fixture.ctx();
        let store = ObjectStore::new(&ctx);
        let empty = store.put_tree(&Tree::default()).await.unwrap();
        for hash in [empty, "0".repeat(64)] {
            let root = store
                .put_tree(&Tree {
                    entries: vec![TreeEntry {
                        name: "src".to_string(),
                        kind: TreeEntryKind::Dir,
                        hash,
                        size: 0,
                        mode: 0,
                    }],
                })
                .await
                .unwrap();
            assert!(splice(&store, &root, &["src/a"], &[]).await.is_none());
        }
    }

    #[tokio::test]
    async fn splice_falls_back_when_an_ancestor_is_a_file() {
        let fixture = Fixture::new().await;
        let ctx = fixture.ctx();
        let store = ObjectStore::new(&ctx);
        let root = base_root(&store, &[file("a", "file")]).await;
        let target = [file("a/b.txt", "child")];

        assert!(splice(&store, &root, &["a/b.txt"], &target).await.is_none());
    }

    #[tokio::test]
    async fn splice_falls_back_when_the_base_tree_is_unavailable() {
        let fixture = Fixture::new().await;
        let ctx = fixture.ctx();
        let store = ObjectStore::new(&ctx);
        let target = [file("a/x.txt", "one")];
        let missing = "0".repeat(64);

        assert!(splice(&store, &missing, &["a/x.txt"], &target)
            .await
            .is_none());
    }

    fn conflicted_directory() -> TreeBundle {
        let ordinary = file("dir/conflicted.txt", "ours");
        let theirs = FileState {
            hash: hash_bytes(b"theirs"),
            ..ordinary.clone()
        };
        let conflict = ConcurrentEdit::new(
            ordinary.path.clone(),
            Some(ordinary.clone()),
            Some(ordinary.clone()),
            Some(theirs),
        );
        feanorfs_common::flat_to_tree_with_conflicts(
            &view(&[file("dir/other.txt", "other")]),
            &[conflict],
        )
        .unwrap()
    }

    #[tokio::test]
    async fn splice_falls_back_when_a_touched_directory_has_a_conflict() {
        let fixture = Fixture::new().await;
        let ctx = fixture.ctx();
        let store = ObjectStore::new(&ctx);
        let root = store.put_bundle(&conflicted_directory()).await.unwrap();
        let target = [
            file("dir/other.txt", "changed"),
            file("dir/conflicted.txt", "ours"),
        ];

        assert!(splice(&store, &root, &["dir/other.txt"], &target)
            .await
            .is_none());
    }
}
