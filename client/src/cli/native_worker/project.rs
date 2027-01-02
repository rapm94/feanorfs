//! The only project visible in the model's working directory is a disposable
//! projection of the submitted snapshot. The runner's live worktree stays apart.
use super::{core, Blocked};
use anyhow::{ensure, Context, Result};
use core::review::{validate_targets, MAX_FILE};
use core::workspace_read::WorkspaceReadRoot;
use serde_json::{json, Value};
use std::collections::BTreeMap;
use std::fs;
use std::path::{Path, PathBuf};

type Inputs = BTreeMap<String, Option<String>>;

fn check_literal(path: &str) -> Result<()> {
    // A filename must never become a permission pattern or a project configuration.
    ensure!(
        !path.contains(['[', ']', '{', '}', '$', '~'])
            && !path.split('/').any(|component| matches!(
                component.to_ascii_lowercase().as_str(),
                "opencode.json" | "opencode.jsonc" | "agents.md" | "claude.md"
            )),
        "use literal source paths, excluding agent instructions and configuration"
    );
    Ok(())
}

fn pin(path: &str, data: &[u8]) -> String {
    // Paths are canonical and cannot contain NUL. Keep the approved filenames
    // and source out of the serialized child arguments.
    let mut hasher = blake3::Hasher::new();
    hasher.update(path.as_bytes()).update(&[0]).update(data);
    hasher.finalize().to_hex().to_string()
}

pub(super) async fn approve(workspace: &Path, paths: &[String]) -> Result<Vec<String>> {
    if paths.is_empty() {
        return Ok(vec![]);
    }
    validate_targets(paths)?;
    let root = WorkspaceReadRoot::open(workspace)?;
    let mut pins = Vec::new();
    for path in paths {
        check_literal(path)?;
        let (bytes, _) = root.read_regular_stable(path, MAX_FILE as u64).await?;
        ensure!(
            !bytes.contains(&0) && std::str::from_utf8(&bytes).is_ok(),
            "expected UTF-8 text"
        );
        pins.push(pin(path, &bytes));
    }
    Ok(pins)
}

pub(super) struct Project {
    _temp: tempfile::TempDir,
    pub root: PathBuf,
    pub config: PathBuf,
    reader: WorkspaceReadRoot,
}

impl Project {
    pub fn stage(inputs: &Inputs, pins: &[String], v2: bool) -> Result<Self> {
        validate_targets(&inputs.keys().cloned().collect::<Vec<_>>())?;
        for (path, before) in inputs {
            check_literal(path)?;
            if let Some(text) = before {
                ensure!(
                    pins.contains(&pin(path, text.as_bytes())),
                    Blocked("File or version not approved. Review locally and repeat runner init with --opencode --edit-path FILE.")
                );
            }
        }
        let mut builder = tempfile::Builder::new();
        builder.prefix("feanor-edit-");
        #[cfg(unix)]
        {
            use std::os::unix::fs::PermissionsExt;
            builder.permissions(fs::Permissions::from_mode(0o700));
        }
        let temp = builder.tempdir()?;
        let base = temp.path().canonicalize()?;
        let root = base.join("project");
        fs::create_dir(&root)?;
        for (path, before) in inputs {
            let target = root.join(path);
            fs::create_dir_all(target.parent().context("missing target parent")?)?;
            if let Some(text) = before {
                fs::write(target, text)?;
            }
        }
        let reader = WorkspaceReadRoot::open(&root)?;
        let config = base.join("config");
        fs::create_dir_all(config.join("opencode"))?;
        let policy = policy(&root, inputs, v2)?;
        fs::write(
            config.join("opencode/opencode.json"),
            serde_json::to_vec(&policy)?,
        )?;
        Ok(Self {
            _temp: temp,
            root,
            config,
            reader,
        })
    }

    pub async fn collect(&self, inputs: &Inputs) -> Result<BTreeMap<String, String>> {
        // Check the entire private projection, including hidden files. Never
        // open a model-created path for content by following its name.
        let mut pending = vec![self.root.clone()];
        while let Some(dir) = pending.pop() {
            ensure!(
                dir.symlink_metadata()?.is_dir(),
                "expected project directory"
            );
            for entry in fs::read_dir(dir)? {
                let entry = entry?;
                let path = entry.path();
                let relative = path.strip_prefix(&self.root)?;
                let kind = entry.file_type()?;
                if kind.is_dir() {
                    ensure!(
                        inputs.keys().any(|key| Path::new(key).starts_with(relative)
                            && Path::new(key) != relative),
                        "unexpected project directory"
                    );
                    pending.push(path);
                } else {
                    ensure!(
                        kind.is_file() && inputs.keys().any(|key| Path::new(key) == relative),
                        "unexpected file or link"
                    );
                }
            }
        }
        let mut files = BTreeMap::new();
        for (path, before) in inputs {
            let (bytes, metadata) = self
                .reader
                .read_regular_stable(path, MAX_FILE as u64)
                .await?;
            #[cfg(unix)]
            {
                use std::os::unix::fs::MetadataExt;
                ensure!(metadata.nlink() == 1, "unexpected hard link");
            }
            #[cfg(not(unix))]
            let _ = metadata;
            let text = String::from_utf8(bytes)?;
            ensure!(
                !text.contains('\0') && !text.trim().is_empty(),
                "invalid text"
            );
            ensure!(
                before.as_ref() != Some(&text),
                Blocked("OpenCode left a requested file unchanged. No draft published.")
            );
            files.insert(path.clone(), text);
        }
        Ok(files)
    }
}

fn policy(root: &Path, inputs: &Inputs, v2: bool) -> Result<Value> {
    let mut rules = vec![json!({"action":"*","resource":"*","effect":"deny"})];
    let mut paths = json!({"*":"deny"});
    for path in inputs.keys() {
        let absolute = root.join(path);
        let absolute = absolute.to_str().context("non-UTF8 temporary directory")?;
        // OpenCode 1.x outside Git can evaluate file permissions relative
        // to the volume root. Keep that spelling literal and job-specific.
        if let Some(from_root) = absolute.strip_prefix('/') {
            paths[from_root] = json!("allow");
        }
        for resource in [path.as_str(), absolute] {
            for action in ["read", "edit"] {
                rules.push(json!({"action":action,"resource":resource,"effect":"allow"}));
            }
            paths[resource] = json!("allow");
        }
    }
    Ok(if v2 {
        json!({"permissions":rules,"snapshot":false})
    } else {
        json!({"permission":{"*":"deny","read":paths,"edit":paths},"snapshot":false,
               "lsp":false,"formatter":false})
    })
}

#[cfg(test)]
mod tests {
    use super::*;

    fn input() -> Inputs {
        [("src/lib.rs".to_string(), Some("old\n".to_string()))].into()
    }

    #[tokio::test]
    async fn stage_only_requested_versions_and_collect_real_edits() {
        let local = tempfile::tempdir().unwrap();
        fs::create_dir(local.path().join("src")).unwrap();
        let file = local.path().join("src/lib.rs");
        fs::write(&file, "old\n").unwrap();
        fs::write(local.path().join("src/other.rs"), "private").unwrap();
        let pins = approve(local.path(), &["src/lib.rs".into()]).await.unwrap();
        let inputs = input();
        let copy = Project::stage(&inputs, &pins, true).unwrap();
        assert!(!copy.root.join("src/other.rs").exists());
        assert_eq!(
            fs::read_to_string(copy.root.join("src/lib.rs")).unwrap(),
            "old\n"
        );
        assert!(copy.collect(&inputs).await.is_err());
        fs::write(copy.root.join("src/lib.rs"), "new\n").unwrap();
        assert_eq!(copy.collect(&inputs).await.unwrap()["src/lib.rs"], "new\n");
        assert_eq!(fs::read_to_string(file).unwrap(), "old\n");
        let project_path = copy.root.clone();
        drop(copy);
        assert!(!project_path.exists());
        assert!(Project::stage(&inputs, &[], true).is_err());
        for (path, text) in [("src/lib.rs", "drift"), ("src/other.rs", "old\n")] {
            let other = [(path.to_string(), Some(text.to_string()))].into();
            assert!(Project::stage(&other, &pins, false).is_err());
        }
    }

    #[tokio::test]
    async fn collect_rejects_extras_deletions_binary_data_and_oversize() {
        let inputs = input();
        let copy = Project::stage(&inputs, &[pin("src/lib.rs", b"old\n")], false).unwrap();
        let file = copy.root.join("src/lib.rs");
        fs::remove_file(&file).unwrap();
        assert!(copy.collect(&inputs).await.is_err());
        for data in [vec![0xff], b"x\0".to_vec(), vec![b'a'; MAX_FILE + 1]] {
            fs::write(&file, data).unwrap();
            assert!(copy.collect(&inputs).await.is_err());
        }
        fs::write(file, "new").unwrap();
        fs::write(copy.root.join("src/other.rs"), "extra").unwrap();
        assert!(copy.collect(&inputs).await.is_err());
    }

    #[cfg(unix)]
    #[tokio::test]
    async fn links_cannot_supply_a_draft() {
        let inputs = input();
        let copy = Project::stage(&inputs, &[pin("src/lib.rs", b"old\n")], false).unwrap();
        let file = copy.root.join("src/lib.rs");
        let outside = tempfile::NamedTempFile::new().unwrap();
        fs::write(outside.path(), "other").unwrap();
        fs::remove_file(&file).unwrap();
        std::os::unix::fs::symlink(outside.path(), &file).unwrap();
        assert!(copy.collect(&inputs).await.is_err());
        fs::remove_file(&file).unwrap();
        fs::hard_link(outside.path(), &file).unwrap();
        assert!(copy.collect(&inputs).await.is_err());
    }

    #[test]
    fn restrict_both_versions_to_literal_file_tools() {
        let root = Path::new("/private/job");
        let v2 = policy(root, &input(), true).unwrap();
        let rules = v2["permissions"].as_array().unwrap();
        assert_eq!(
            rules[0],
            json!({"effect":"deny","action":"*","resource":"*"})
        );
        for rule in &rules[1..] {
            assert!(matches!(rule["action"].as_str(), Some("read" | "edit")));
            assert!(rule["resource"].as_str().unwrap().ends_with("lib.rs"));
        }
        let v1 = policy(root, &input(), false).unwrap();
        assert_eq!(v1["permission"]["*"], "deny");
        for tool in ["read", "edit"] {
            assert_eq!(v1["permission"][tool]["*"], "deny");
            assert_eq!(v1["permission"][tool]["src/lib.rs"], "allow");
            #[cfg(unix)]
            {
                assert_eq!(v1["permission"][tool]["private/job/src/lib.rs"], "allow");
                assert!(v1["permission"][tool]["private/other/src/lib.rs"].is_null());
            }
        }
        for path in [
            "src/[ab].rs",
            "AGENTS.md",
            "opencode.json",
            "sub/Opencode.jsonc",
            ".git/config",
            "private.key",
        ] {
            assert!(Project::stage(&[(path.into(), None)].into(), &[], true).is_err());
        }
    }
}
