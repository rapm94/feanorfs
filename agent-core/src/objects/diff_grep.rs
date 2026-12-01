use super::virtual_fs::{is_peer_secret_path, virtual_child_path};
use super::ObjectStore;
use anyhow::{bail, Result};
use feanorfs_common::{
    is_valid_hash, Tree, TreeChange, TreeChangeKind, TreeEntry, MAX_TREE_DEPTH, MAX_TREE_OBJECTS,
    MAX_TREE_OUTPUT_PATHS, MAX_TREE_WORK_ITEMS,
};
use std::collections::{BTreeMap, BTreeSet, HashSet};

/// One literal substring hit produced by [`ObjectStore::grep_tree`].
#[derive(Debug, Clone, PartialEq, Eq, serde::Serialize, serde::Deserialize)]
pub struct VirtualGrepMatch {
    pub path: String,
    pub line_number: usize,
    pub line: String,
}

/// Bounds for one [`ObjectStore::grep_tree`] pass.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct VirtualGrepBudget {
    pub max_matches: usize,
    pub max_files: usize,
    pub max_bytes_scanned: usize,
}

impl Default for VirtualGrepBudget {
    fn default() -> Self {
        Self {
            max_matches: 100,
            max_files: 500,
            max_bytes_scanned: 16 * 1024 * 1024,
        }
    }
}

impl<'ctx, 'a> ObjectStore<'ctx, 'a> {
    /// Path-level diff that skips identical subtree hashes instead of
    /// flattening both roots.
    ///
    /// # Errors
    /// Returns an error for invalid ids, cycles, corrupt trees, or diff limits.
    pub async fn diff_tree_roots(
        &self,
        before_root: &str,
        after_root: &str,
        exclude_secrets: bool,
    ) -> Result<Vec<TreeChange>> {
        let mut diff = AsyncTreeDiff::new(self);
        diff.run(before_root, after_root).await?;
        if exclude_secrets {
            diff.changes
                .retain(|change| !is_peer_secret_path(&change.path));
        }
        diff.changes
            .sort_by(|left, right| left.path.cmp(&right.path));
        Ok(diff.changes)
    }

    /// Returns a unified diff for one path between two roots, or `None` when
    /// both sides are missing or byte-identical.
    ///
    /// A missing side is treated as empty, so adds and deletes render as a
    /// patch. Non-UTF-8 content is compared lossily.
    ///
    /// # Errors
    /// Returns an error when either side is a directory, exceeds `max_bytes`,
    /// or cannot be read.
    pub async fn unified_diff_path(
        &self,
        before_root: &str,
        after_root: &str,
        rel_path: &str,
        max_bytes: usize,
    ) -> Result<Option<String>> {
        let before = self
            .read_optional_path(before_root, rel_path, max_bytes)
            .await?;
        let after = self
            .read_optional_path(after_root, rel_path, max_bytes)
            .await?;
        if before == after {
            return Ok(None);
        }
        let before_text = String::from_utf8_lossy(&before);
        let after_text = String::from_utf8_lossy(&after);
        Ok(Some(
            diffy::create_patch(&before_text, &after_text).to_string(),
        ))
    }

    async fn read_optional_path(
        &self,
        root: &str,
        rel_path: &str,
        max_bytes: usize,
    ) -> Result<Vec<u8>> {
        match self.resolve_path(root, rel_path).await? {
            Some(entry) if !entry.is_dir() => {
                self.read_entry_bytes(&entry, rel_path, max_bytes).await
            }
            _ => Ok(Vec::new()),
        }
    }

    /// Searches file contents for a literal substring under a bounded budget.
    ///
    /// Paths under `path_prefix` only, peer-secret paths skipped when
    /// `exclude_secrets` is set. Files are scanned in tree order until the
    /// match, file, or byte budgets are reached; files that are not valid
    /// UTF-8 are skipped and contribute no matches.
    ///
    /// # Errors
    /// Returns an error for an invalid root id or empty pattern, unsafe tree
    /// paths, traversal limits being exceeded, or unreadable content.
    pub async fn grep_tree(
        &self,
        root_tree_id: &str,
        pattern: &str,
        path_prefix: Option<&str>,
        exclude_secrets: bool,
        budget: VirtualGrepBudget,
    ) -> Result<Vec<VirtualGrepMatch>> {
        if !is_valid_hash(root_tree_id) {
            bail!("invalid root tree id {root_tree_id:?}");
        }
        if pattern.is_empty() {
            bail!("grep pattern must not be empty");
        }
        let prefix = path_prefix.unwrap_or("").trim_end_matches('/');
        let mut matches = Vec::new();
        let mut files = 0_usize;
        let mut bytes_scanned = 0_usize;
        let mut pending = vec![(root_tree_id.to_string(), String::new(), 0_usize)];
        let mut visited = HashSet::new();
        let mut objects = HashSet::new();
        let mut work_items = 0_usize;
        let mut path_bytes = 0_usize;
        while let Some((tree_id, dir_prefix, depth)) = pending.pop() {
            // A shared subtree is scanned under every prefix that reaches it;
            // only an exact repeat (a cycle) is skipped.
            if !visited.insert((tree_id.clone(), dir_prefix.clone())) {
                continue;
            }
            objects.insert(tree_id.clone());
            if objects.len() > MAX_TREE_OBJECTS {
                bail!("virtual grep exceeds the distinct-object limit");
            }
            let tree = self.get_tree(&tree_id).await?;
            work_items = work_items.saturating_add(tree.entries.len().saturating_add(1));
            if work_items > MAX_TREE_WORK_ITEMS {
                bail!("virtual grep exceeds the traversal work limit");
            }
            let mut children = Vec::new();
            for entry in tree.entries {
                let path =
                    virtual_child_path(&dir_prefix, &entry.name, depth + 1, &mut path_bytes)?;
                if entry.is_dir() {
                    children.push((entry.hash, path, depth + 1));
                    continue;
                }
                if exclude_secrets && is_peer_secret_path(&path) {
                    continue;
                }
                if !path_within_prefix(&path, prefix) {
                    continue;
                }
                if files >= budget.max_files {
                    return Ok(matches);
                }
                let remaining = budget.max_bytes_scanned.saturating_sub(bytes_scanned);
                if remaining == 0 || entry.size > remaining as u64 {
                    return Ok(matches);
                }
                let bytes = self.read_entry_bytes(&entry, &path, remaining).await?;
                bytes_scanned = bytes_scanned.saturating_add(bytes.len());
                if bytes_scanned > budget.max_bytes_scanned {
                    return Ok(matches);
                }
                files += 1;
                let Ok(text) = std::str::from_utf8(&bytes) else {
                    continue;
                };
                for (index, line) in text.lines().enumerate() {
                    if line.contains(pattern) {
                        matches.push(VirtualGrepMatch {
                            path: path.clone(),
                            line_number: index + 1,
                            line: line.to_string(),
                        });
                        if matches.len() >= budget.max_matches {
                            return Ok(matches);
                        }
                    }
                }
            }
            pending.extend(children.into_iter().rev());
        }
        Ok(matches)
    }
}

fn path_within_prefix(path: &str, prefix: &str) -> bool {
    prefix.is_empty()
        || path == prefix
        || path
            .strip_prefix(prefix)
            .is_some_and(|rest| rest.starts_with('/'))
}

fn tree_entries_by_name(tree: Tree) -> BTreeMap<String, TreeEntry> {
    tree.entries
        .into_iter()
        .map(|entry| (entry.name.clone(), entry))
        .collect()
}

enum AsyncDiffWork {
    Pair {
        before: String,
        after: String,
        prefix: String,
        depth: usize,
    },
    Collect {
        tree: String,
        path: String,
        added: bool,
        depth: usize,
    },
    Exit {
        tree: String,
        before: bool,
    },
}

/// Iterative async tree diff that never descends into identical subtrees.
struct AsyncTreeDiff<'s, 'ctx, 'a> {
    store: &'s ObjectStore<'ctx, 'a>,
    before_active: HashSet<String>,
    after_active: HashSet<String>,
    objects: HashSet<String>,
    work_items: usize,
    path_bytes: usize,
    changes: Vec<TreeChange>,
}

impl<'s, 'ctx, 'a> AsyncTreeDiff<'s, 'ctx, 'a> {
    fn new(store: &'s ObjectStore<'ctx, 'a>) -> Self {
        Self {
            store,
            before_active: HashSet::new(),
            after_active: HashSet::new(),
            objects: HashSet::new(),
            work_items: 0,
            path_bytes: 0,
            changes: Vec::new(),
        }
    }

    async fn run(&mut self, before: &str, after: &str) -> Result<()> {
        if before == after {
            return Ok(());
        }
        let mut pending = vec![AsyncDiffWork::Pair {
            before: before.to_string(),
            after: after.to_string(),
            prefix: String::new(),
            depth: 0,
        }];
        while let Some(work) = pending.pop() {
            match work {
                AsyncDiffWork::Pair {
                    before,
                    after,
                    prefix,
                    depth,
                } => {
                    if before == after {
                        continue;
                    }
                    self.enter(true, &before, depth)?;
                    self.enter(false, &after, depth)?;
                    let before_entries = tree_entries_by_name(self.fetch(&before, depth).await?);
                    let after_entries = tree_entries_by_name(self.fetch(&after, depth).await?);
                    let names = before_entries
                        .keys()
                        .chain(after_entries.keys())
                        .cloned()
                        .collect::<BTreeSet<_>>();
                    let mut children = Vec::new();
                    for name in names {
                        let path =
                            virtual_child_path(&prefix, &name, depth + 1, &mut self.path_bytes)?;
                        match (before_entries.get(&name), after_entries.get(&name)) {
                            (Some(left), Some(right)) if left == right => {}
                            (Some(left), Some(right)) if left.is_dir() && right.is_dir() => {
                                children.push(AsyncDiffWork::Pair {
                                    before: left.hash.clone(),
                                    after: right.hash.clone(),
                                    prefix: path,
                                    depth: depth + 1,
                                });
                            }
                            (Some(left), Some(right)) if left.is_dir() || right.is_dir() => {
                                self.collect_or_change(
                                    &mut children,
                                    left,
                                    &path,
                                    false,
                                    depth + 1,
                                )?;
                                self.collect_or_change(
                                    &mut children,
                                    right,
                                    &path,
                                    true,
                                    depth + 1,
                                )?;
                            }
                            (Some(left), Some(right)) => self.push_change(TreeChange {
                                path,
                                kind: TreeChangeKind::Modified,
                                before: Some(left.clone()),
                                after: Some(right.clone()),
                            })?,
                            (Some(left), None) => {
                                self.collect_or_change(
                                    &mut children,
                                    left,
                                    &path,
                                    false,
                                    depth + 1,
                                )?;
                            }
                            (None, Some(right)) => {
                                self.collect_or_change(
                                    &mut children,
                                    right,
                                    &path,
                                    true,
                                    depth + 1,
                                )?;
                            }
                            (None, None) => {}
                        }
                    }
                    pending.push(AsyncDiffWork::Exit {
                        tree: before,
                        before: true,
                    });
                    pending.push(AsyncDiffWork::Exit {
                        tree: after,
                        before: false,
                    });
                    pending.extend(children.into_iter().rev());
                }
                AsyncDiffWork::Collect {
                    tree,
                    path,
                    added,
                    depth,
                } => {
                    self.enter(!added, &tree, depth)?;
                    let loaded = self.fetch(&tree, depth).await?;
                    let mut children = Vec::new();
                    for entry in loaded.entries {
                        let child_path = virtual_child_path(
                            &path,
                            &entry.name,
                            depth + 1,
                            &mut self.path_bytes,
                        )?;
                        self.collect_or_change(
                            &mut children,
                            &entry,
                            &child_path,
                            added,
                            depth + 1,
                        )?;
                    }
                    pending.push(AsyncDiffWork::Exit {
                        tree,
                        before: !added,
                    });
                    pending.extend(children.into_iter().rev());
                }
                AsyncDiffWork::Exit { tree, before } => self.exit(before, &tree)?,
            }
        }
        Ok(())
    }

    async fn fetch(&mut self, id: &str, depth: usize) -> Result<Tree> {
        if self.objects.insert(id.to_string()) && self.objects.len() > MAX_TREE_OBJECTS {
            bail!("virtual tree diff exceeds the distinct-object limit");
        }
        let tree = self.store.get_tree(id).await?;
        if depth > 0 && tree.entries.is_empty() {
            bail!("encrypted tree contains a non-root empty directory");
        }
        self.work_items = self
            .work_items
            .saturating_add(tree.entries.len().saturating_add(1));
        if self.work_items > MAX_TREE_WORK_ITEMS {
            bail!("virtual tree diff exceeds the traversal work limit");
        }
        Ok(tree)
    }

    fn enter(&mut self, before: bool, id: &str, depth: usize) -> Result<()> {
        if depth > MAX_TREE_DEPTH {
            bail!("encrypted tree exceeds the supported depth");
        }
        let active = if before {
            &mut self.before_active
        } else {
            &mut self.after_active
        };
        if !active.insert(id.to_string()) {
            bail!("cycle in encrypted tree at {id}");
        }
        Ok(())
    }

    fn exit(&mut self, before: bool, id: &str) -> Result<()> {
        let active = if before {
            &mut self.before_active
        } else {
            &mut self.after_active
        };
        if !active.remove(id) {
            bail!("encrypted tree diff lost active object {id}");
        }
        Ok(())
    }

    fn collect_or_change(
        &mut self,
        children: &mut Vec<AsyncDiffWork>,
        entry: &TreeEntry,
        path: &str,
        added: bool,
        depth: usize,
    ) -> Result<()> {
        if entry.is_dir() {
            children.push(AsyncDiffWork::Collect {
                tree: entry.hash.clone(),
                path: path.to_string(),
                added,
                depth,
            });
            return Ok(());
        }
        self.push_change(TreeChange {
            path: path.to_string(),
            kind: if added {
                TreeChangeKind::Added
            } else {
                TreeChangeKind::Deleted
            },
            before: (!added).then(|| entry.clone()),
            after: added.then(|| entry.clone()),
        })
    }

    fn push_change(&mut self, change: TreeChange) -> Result<()> {
        if self.changes.len() >= MAX_TREE_OUTPUT_PATHS {
            bail!("virtual tree diff exceeds the output-path limit");
        }
        self.changes.push(change);
        Ok(())
    }
}
