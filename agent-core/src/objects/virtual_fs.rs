use super::ObjectStore;
use anyhow::{bail, Context, Result};
use feanorfs_common::{
    is_safe_rel_path, is_valid_hash, TreeEntry, MAX_TREE_DEPTH, MAX_TREE_OBJECTS,
    MAX_TREE_PATH_BYTES_TOTAL, MAX_TREE_WORK_ITEMS,
};
use std::collections::HashSet;

/// Default client-side redaction guard for peer-visible path reads.
///
/// Checkout-free reads, searches, and diffs skip paths whose final component
/// looks like a credential: `.env`, `.env.*`, `*.pem`, `*.key`, `*.p12`,
/// `*.pfx`, `id_rsa`, or `id_ed25519`, matched case-insensitively per path
/// component.
///
/// This is **not a cryptographic boundary**. Two peers that share one E2EE key
/// can decrypt the same blobs, so this filter only keeps ordinary agent reads
/// from volunteering local secrets. Multi-team isolation requires a derived,
/// filtered workspace instead.
#[must_use]
pub fn is_peer_secret_path(rel_path: &str) -> bool {
    rel_path.split(['/', '\\']).any(|component| {
        let name = component.to_ascii_lowercase();
        name == ".env"
            || name.starts_with(".env.")
            || name.ends_with(".pem")
            || name.ends_with(".key")
            || name.ends_with(".p12")
            || name.ends_with(".pfx")
            || name == "id_rsa"
            || name == "id_ed25519"
    })
}

impl<'ctx, 'a> ObjectStore<'ctx, 'a> {
    /// Resolves one relative path by reading only the tree objects on the way
    /// to it (`O(depth)` object reads), never flattening the whole tree.
    ///
    /// An empty path, a missing component, or a path that traverses a file
    /// resolves to `None`.
    ///
    /// # Errors
    /// Returns an error for an invalid root id or path, a cycle, or a corrupt
    /// tree object.
    pub async fn resolve_path(
        &self,
        root_tree_id: &str,
        rel_path: &str,
    ) -> Result<Option<TreeEntry>> {
        if !is_valid_hash(root_tree_id) {
            bail!("invalid root tree id {root_tree_id:?}");
        }
        if rel_path.is_empty() {
            return Ok(None);
        }
        if !is_safe_rel_path(rel_path) {
            bail!("virtual path must be a safe relative workspace path");
        }
        let components = rel_path.split('/').collect::<Vec<_>>();
        if components.len() > MAX_TREE_DEPTH {
            bail!("virtual path exceeds the supported tree depth");
        }
        let mut tree_id = root_tree_id.to_string();
        for (index, component) in components.iter().enumerate() {
            let tree = self.get_tree(&tree_id).await?;
            let Some(entry) = tree
                .entries
                .into_iter()
                .find(|entry| entry.name == *component)
            else {
                return Ok(None);
            };
            if index + 1 == components.len() {
                return Ok(Some(entry));
            }
            if !entry.is_dir() {
                return Ok(None);
            }
            tree_id = entry.hash;
        }
        Ok(None)
    }

    /// Lists one directory without flattening its descendants (`O(depth)`).
    ///
    /// A missing prefix, or a prefix resolving to a file, lists nothing.
    ///
    /// # Errors
    /// Returns an error for an invalid root id or path, or corrupt objects.
    pub async fn list_dir(&self, root_tree_id: &str, prefix: &str) -> Result<Vec<TreeEntry>> {
        let Some(tree_id) = self.resolve_dir_tree_id(root_tree_id, prefix).await? else {
            return Ok(Vec::new());
        };
        Ok(self.get_tree(&tree_id).await?.entries)
    }

    async fn resolve_dir_tree_id(
        &self,
        root_tree_id: &str,
        prefix: &str,
    ) -> Result<Option<String>> {
        let prefix = prefix.trim_end_matches('/');
        if prefix.is_empty() {
            if !is_valid_hash(root_tree_id) {
                bail!("invalid root tree id {root_tree_id:?}");
            }
            return Ok(Some(root_tree_id.to_string()));
        }
        match self.resolve_path(root_tree_id, prefix).await? {
            Some(entry) if entry.is_dir() => Ok(Some(entry.hash)),
            _ => Ok(None),
        }
    }

    /// Bounded glob search over every file path in a tree.
    ///
    /// A pattern without `/` matches one path component (usually the file
    /// name); otherwise it is anchored at the root, `*`/`?` stay inside a
    /// component and `**` spans directories. Results are sorted and capped at
    /// `limit`; peer-secret paths are skipped when `exclude_secrets` is set.
    ///
    /// # Errors
    /// Returns an error for an invalid root id, a malformed pattern, unsafe
    /// tree paths, or traversal limits being exceeded.
    pub async fn find_paths(
        &self,
        root_tree_id: &str,
        glob_pattern: &str,
        exclude_secrets: bool,
        limit: usize,
    ) -> Result<Vec<String>> {
        if !is_valid_hash(root_tree_id) {
            bail!("invalid root tree id {root_tree_id:?}");
        }
        if limit == 0 {
            return Ok(Vec::new());
        }
        let glob = PathGlob::new(glob_pattern)?;
        let mut found = Vec::new();
        let mut pending = vec![(root_tree_id.to_string(), String::new(), 0_usize)];
        let mut visited = HashSet::new();
        let mut objects = HashSet::new();
        let mut work_items = 0_usize;
        let mut path_bytes = 0_usize;
        while let Some((tree_id, prefix, depth)) = pending.pop() {
            // A shared subtree must be listed under every prefix that reaches
            // it; only an exact repeat (a cycle) is skipped.
            if !visited.insert((tree_id.clone(), prefix.clone())) {
                continue;
            }
            objects.insert(tree_id.clone());
            if objects.len() > MAX_TREE_OBJECTS {
                bail!("virtual tree search exceeds the distinct-object limit");
            }
            let tree = self.get_tree(&tree_id).await?;
            work_items = work_items.saturating_add(tree.entries.len().saturating_add(1));
            if work_items > MAX_TREE_WORK_ITEMS {
                bail!("virtual tree search exceeds the traversal work limit");
            }
            let mut children = Vec::new();
            for entry in tree.entries {
                let path = virtual_child_path(&prefix, &entry.name, depth + 1, &mut path_bytes)?;
                if entry.is_dir() {
                    children.push((entry.hash, path, depth + 1));
                    continue;
                }
                if exclude_secrets && is_peer_secret_path(&path) {
                    continue;
                }
                if glob.matches(&path) {
                    found.push(path);
                    if found.len() >= limit {
                        found.sort();
                        return Ok(found);
                    }
                }
            }
            pending.extend(children.into_iter().rev());
        }
        found.sort();
        Ok(found)
    }

    /// Authenticates, decrypts, and returns one file entry's bytes in memory.
    ///
    /// Regular and chunked files are both supported; conflict entries expose
    /// their visible leg. A known stored size above `max_bytes` is refused
    /// before any blob is fetched, and the decoded length is checked against
    /// the same cap (the `0` size sentinel means "unknown", so those entries
    /// are verified after the engine's bounded read).
    ///
    /// # Errors
    /// Returns an error for directories, unsafe paths, oversized entries, or
    /// failed authentication/integrity checks.
    pub async fn read_entry_bytes(
        &self,
        entry: &TreeEntry,
        rel_path: &str,
        max_bytes: usize,
    ) -> Result<Vec<u8>> {
        if entry.is_dir() {
            bail!("cannot read directory entry {rel_path} as bytes");
        }
        if !is_safe_rel_path(rel_path) {
            bail!("virtual path must be a safe relative workspace path");
        }
        if entry.size != 0 && entry.size > max_bytes as u64 {
            bail!("entry {rel_path} exceeds the {max_bytes}-byte read limit");
        }
        let bytes =
            crate::large_file::read_bytes(self.ctx, rel_path, &entry.hash, entry.size).await?;
        if bytes.len() > max_bytes {
            bail!("entry {rel_path} exceeds the {max_bytes}-byte read limit");
        }
        Ok(bytes)
    }
}

/// Joins one child path and charges it against the aggregate path-byte budget.
pub(super) fn virtual_child_path(
    prefix: &str,
    name: &str,
    depth: usize,
    path_bytes: &mut usize,
) -> Result<String> {
    let path = if prefix.is_empty() {
        name.to_string()
    } else {
        format!("{prefix}/{name}")
    };
    if depth > MAX_TREE_DEPTH || !is_safe_rel_path(&path) {
        bail!("encrypted tree produced an unsafe or oversized path");
    }
    *path_bytes = path_bytes
        .checked_add(path.len())
        .context("virtual tree path counter overflow")?;
    if *path_bytes > MAX_TREE_PATH_BYTES_TOTAL {
        bail!("encrypted tree paths exceed the aggregate byte limit");
    }
    Ok(path)
}

/// Compiled [`ObjectStore::find_paths`] pattern.
struct PathGlob {
    components: Vec<String>,
    basename_only: bool,
}

impl PathGlob {
    fn new(pattern: &str) -> Result<Self> {
        if pattern.is_empty() {
            bail!("glob pattern must not be empty");
        }
        if pattern.len() > MAX_TREE_PATH_BYTES_TOTAL || pattern.contains('\0') {
            bail!("glob pattern is not supported");
        }
        let components = pattern.split('/').map(str::to_string).collect::<Vec<_>>();
        if components.len() > MAX_TREE_DEPTH + 1 {
            bail!("glob pattern exceeds the supported tree depth");
        }
        Ok(Self {
            basename_only: !pattern.contains('/'),
            components,
        })
    }

    fn matches(&self, path: &str) -> bool {
        let components = path.split('/').collect::<Vec<_>>();
        if self.basename_only {
            return components
                .last()
                .is_some_and(|name| wildcard_match(&self.components[0], name));
        }
        let pattern = self
            .components
            .iter()
            .map(String::as_str)
            .collect::<Vec<_>>();
        glob_components_match(&pattern, &components)
    }
}

fn glob_components_match(pattern: &[&str], path: &[&str]) -> bool {
    match pattern.split_first() {
        None => path.is_empty(),
        Some((first, rest)) if *first == "**" => {
            (0..=path.len()).any(|skip| glob_components_match(rest, &path[skip..]))
        }
        Some((first, rest)) => match path.split_first() {
            Some((name, tail)) => wildcard_match(first, name) && glob_components_match(rest, tail),
            None => false,
        },
    }
}

fn wildcard_match(pattern: &str, text: &str) -> bool {
    let pattern = pattern.as_bytes();
    let text = text.as_bytes();
    let (mut p, mut t) = (0_usize, 0_usize);
    let (mut star, mut mark) = (usize::MAX, 0_usize);
    while t < text.len() {
        if p < pattern.len() && (pattern[p] == b'?' || pattern[p] == text[t]) {
            p += 1;
            t += 1;
        } else if p < pattern.len() && pattern[p] == b'*' {
            star = p;
            mark = t;
            p += 1;
        } else if star != usize::MAX {
            p = star + 1;
            mark += 1;
            t = mark;
        } else {
            return false;
        }
    }
    pattern[p.min(pattern.len())..]
        .iter()
        .all(|byte| *byte == b'*')
}
