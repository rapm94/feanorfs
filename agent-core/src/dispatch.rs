//! Typed JSON command dispatch for core workspace operations.
//!
//! These operations need only the core engine. Coordination operations
//! (`work`, `integrator`, `resolution`, `agent next`, capabilities) live behind
//! the `coordination` feature and are dispatched elsewhere.

#[cfg(test)]
use crate::local::Config;
use crate::{LandOptions, ResolveKeep, SpawnOptions, Workspace};
use anyhow::Context as _;
use feanorfs_common::{AgentInboxQuery, AgentMessageInput, AgentMessageKind, ConflictKeepResult};
use serde::{Deserialize, Serialize};
use std::path::{Path, PathBuf};

fn default_log_limit() -> usize {
    20
}

fn default_inbox_limit() -> usize {
    feanorfs_common::agent_contract::AGENT_INBOX_DEFAULT_LIMIT
}

/// Explicit choice applied to one pending conflict through the core dispatcher.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum KeepChoice {
    Local,
    Cloud,
    Both,
    File,
}

impl From<KeepChoice> for ResolveKeep {
    fn from(choice: KeepChoice) -> Self {
        match choice {
            KeepChoice::Local => Self::Local,
            KeepChoice::Cloud => Self::Cloud,
            KeepChoice::Both => Self::Both,
            KeepChoice::File => Self::File,
        }
    }
}

/// One core (non-coordination) workspace operation.
///
/// The wire shape is internally tagged: `{"op": "agent_spawn", "name": "a"}`.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(tag = "op", rename_all = "snake_case", deny_unknown_fields)]
pub enum CoreOperation {
    AgentList,
    AgentPath(AgentPathArgs),
    AgentSpawn(AgentSpawnArgs),
    AgentStatus(AgentNameArgs),
    AgentRefresh(AgentNameArgs),
    AgentLand(AgentLandArgs),
    AgentClean(AgentNameArgs),
    ConflictsList,
    ConflictsKeep(ConflictsKeepArgs),
    WorkspaceLog(WorkspaceLogArgs),
    WorkspaceUndo(WorkspaceUndoArgs),
    AgentSend(AgentSendArgs),
    AgentInbox(AgentInboxArgs),
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct AgentPathArgs {
    pub name: String,
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct AgentNameArgs {
    pub name: String,
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct AgentSpawnArgs {
    pub name: String,
    #[serde(default)]
    pub no_sync: bool,
    #[serde(default)]
    pub replace: bool,
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct AgentLandArgs {
    pub name: String,
    #[serde(default)]
    pub clean: bool,
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct ConflictsKeepArgs {
    pub path: String,
    pub keep: KeepChoice,
    #[serde(default)]
    pub file: Option<PathBuf>,
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct WorkspaceLogArgs {
    #[serde(default = "default_log_limit")]
    pub limit: usize,
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct WorkspaceUndoArgs {
    pub snapshot_id: String,
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct AgentSendArgs {
    pub from: Option<String>,
    pub to: String,
    pub kind: AgentMessageKind,
    pub body: String,
    #[serde(default)]
    pub about_snapshot: Option<String>,
    #[serde(default)]
    pub about_workspace: Option<String>,
    #[serde(default)]
    pub reply_to: Option<String>,
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct AgentInboxArgs {
    pub recipient: String,
    #[serde(default)]
    pub after: Option<String>,
    #[serde(default = "default_inbox_limit")]
    pub limit: usize,
}

/// Executes one typed core operation and returns its JSON result.
pub async fn dispatch_core_operation(
    workspace: &Workspace,
    operation: CoreOperation,
) -> anyhow::Result<serde_json::Value> {
    Ok(match operation {
        CoreOperation::AgentList => serde_json::to_value(workspace.list()?)?,
        CoreOperation::AgentPath(args) => serde_json::to_value(workspace.agent_path(&args.name)?)?,
        CoreOperation::AgentSpawn(args) => serde_json::to_value(workspace.spawn(
            &args.name,
            SpawnOptions {
                no_sync: args.no_sync,
                replace: args.replace,
            },
        )?)?,
        CoreOperation::AgentStatus(args) => serde_json::to_value(workspace.status(&args.name)?)?,
        CoreOperation::AgentRefresh(args) => serde_json::to_value(workspace.refresh(&args.name)?)?,
        CoreOperation::AgentLand(args) => serde_json::to_value(workspace.land(
            &args.name,
            LandOptions {
                clean: args.clean,
                propose: false,
            },
        )?)?,
        CoreOperation::AgentClean(args) => serde_json::to_value(workspace.clean(&args.name)?)?,
        CoreOperation::ConflictsList => {
            serde_json::to_value(workspace.db.list_conflict_records().await?)?
        }
        CoreOperation::ConflictsKeep(args) => {
            let keep: ResolveKeep = args.keep.into();
            let file_source = file_source(workspace.root(), keep, args.file)?;
            workspace.resolve(&args.path, keep, file_source.as_deref())?;
            serde_json::to_value(ConflictKeepResult {
                resolved: args.path,
            })?
        }
        CoreOperation::WorkspaceLog(args) => serde_json::to_value(workspace.log(args.limit)?)?,
        CoreOperation::WorkspaceUndo(args) => {
            serde_json::to_value(workspace.undo(&args.snapshot_id)?)?
        }
        CoreOperation::AgentSend(args) => {
            serde_json::to_value(workspace.send_message(AgentMessageInput {
                to: args.to,
                kind: args.kind,
                body: args.body,
                about_snapshot: args.about_snapshot,
                reply_to: args.reply_to,
                from: args.from,
                about_workspace: args.about_workspace,
            })?)?
        }
        CoreOperation::AgentInbox(args) => {
            serde_json::to_value(workspace.inbox(AgentInboxQuery {
                recipient: args.recipient,
                after: args.after,
                limit: args.limit,
            })?)?
        }
    })
}

/// Parses one JSON request and dispatches the typed operation it names.
pub async fn dispatch_core_operation_json(
    workspace: &Workspace,
    request: serde_json::Value,
) -> anyhow::Result<serde_json::Value> {
    let operation: CoreOperation =
        serde_json::from_value(request).context("parse core workspace operation")?;
    dispatch_core_operation(workspace, operation).await
}

fn file_source(
    root: &Path,
    keep: ResolveKeep,
    file: Option<PathBuf>,
) -> anyhow::Result<Option<PathBuf>> {
    if !matches!(keep, ResolveKeep::File) {
        return Ok(None);
    }
    let file = file.context("conflicts_keep with keep=file requires a `file` path")?;
    Ok(Some(if file.is_absolute() {
        file
    } else {
        root.join(file)
    }))
}

// Test-only helper; `Config` is imported so the setup below mirrors the
// workspace state the CLI writes.
#[cfg(test)]
fn test_config(workspace_id: &str, key: &str) -> Config {
    Config {
        server_url: crate::local::LOCAL_HUB_URL.to_string(),
        workspace_id: workspace_id.to_string(),
        encryption_password: Some(key.to_string()),
        server_password: None,
        tls_ca_pem: None,
        format_version: 3,
        hub_local: true,
        relay: None,
        mesh: None,
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::local::save_config;
    use crate::{ensure_workspace_state, ApiClient, ClientDb, Runtime, SnapshotEngine, SyncCtx};
    use feanorfs_common::generate_password;
    use serde_json::json;
    use std::collections::HashMap;

    fn setup() -> (tempfile::TempDir, Workspace) {
        let dir = tempfile::tempdir().unwrap();
        let root = dir.path().to_path_buf();
        std::fs::write(root.join("seed.txt"), b"seed").unwrap();
        let key = generate_password().unwrap();
        let config = test_config("dispatch-core", &key);
        save_config(&root, &config).unwrap();
        let rt = Runtime::new().unwrap();
        {
            let db = rt
                .block_on(ClientDb::new(ensure_workspace_state(&root).unwrap()))
                .unwrap();
            let api = rt.block_on(ApiClient::from_config(&root, &config)).unwrap();
            let ctx = SyncCtx::from_config(&api, &db, &root, &config).unwrap();
            rt.block_on(
                SnapshotEngine::new(&ctx).publish_server_view(&HashMap::new(), "dispatch-test"),
            )
            .unwrap();
        }
        let workspace = rt.open_workspace(&root).unwrap();
        (dir, workspace)
    }

    #[test]
    fn parses_core_variants_and_rejects_unknown_fields() {
        let cases = [
            json!({"op": "agent_list"}),
            json!({"op": "agent_path", "name": "a"}),
            json!({"op": "agent_spawn", "name": "a", "no_sync": true}),
            json!({"op": "agent_status", "name": "a"}),
            json!({"op": "agent_refresh", "name": "a"}),
            json!({"op": "agent_land", "name": "a", "clean": true}),
            json!({"op": "agent_clean", "name": "a"}),
            json!({"op": "conflicts_list"}),
            json!({"op": "conflicts_keep", "path": "a.txt", "keep": "local"}),
            json!({"op": "workspace_log", "limit": 5}),
            json!({"op": "workspace_undo", "snapshot_id": "abc"}),
            json!({
                "op": "agent_send",
                "from": "human",
                "to": "worker",
                "kind": "request",
                "body": "hello"
            }),
            json!({"op": "agent_inbox", "recipient": "worker", "limit": 10}),
        ];
        for case in cases {
            serde_json::from_value::<CoreOperation>(case.clone())
                .unwrap_or_else(|error| panic!("{case} should parse: {error}"));
        }

        for case in [
            json!({"op": "workspace_log", "limit": 5, "extra": true}),
            json!({"op": "agent_spawn", "name": "a", "bogus": 1}),
            json!({"op": "agent_status", "name": "a", "extra": true}),
            json!({"op": "agent_send", "to": "worker", "kind": "request", "body": "x", "extra": 1}),
            json!({"op": "not_a_core_operation"}),
        ] {
            assert!(
                serde_json::from_value::<CoreOperation>(case.clone()).is_err(),
                "{case} must be rejected"
            );
        }
    }

    #[tokio::test]
    async fn dispatches_core_operations_end_to_end() {
        let (_dir, workspace) = setup();

        let listed = dispatch_core_operation_json(&workspace, json!({"op": "agent_list"}))
            .await
            .unwrap();
        assert_eq!(listed, json!([]));

        let spawned = dispatch_core_operation_json(
            &workspace,
            json!({"op": "agent_spawn", "name": "worker"}),
        )
        .await
        .unwrap();
        assert_eq!(spawned["agent"], json!("worker"));

        let listed = dispatch_core_operation_json(&workspace, json!({"op": "agent_list"}))
            .await
            .unwrap();
        assert_eq!(listed, json!(["worker"]));

        let path =
            dispatch_core_operation_json(&workspace, json!({"op": "agent_path", "name": "worker"}))
                .await
                .unwrap();
        assert!(path.as_str().unwrap().contains("worker"));

        dispatch_core_operation_json(
            &workspace,
            json!({
                "op": "agent_send",
                "from": "human",
                "to": "worker",
                "kind": "request",
                "body": "hello"
            }),
        )
        .await
        .unwrap();

        let inbox = dispatch_core_operation_json(
            &workspace,
            json!({"op": "agent_inbox", "recipient": "worker", "limit": 10}),
        )
        .await
        .unwrap();
        assert_eq!(inbox["messages"].as_array().unwrap().len(), 1);
        assert_eq!(inbox["messages"][0]["body"], json!("hello"));

        let log =
            dispatch_core_operation_json(&workspace, json!({"op": "workspace_log", "limit": 10}))
                .await
                .unwrap();
        assert!(!log["entries"].as_array().unwrap().is_empty());

        let conflicts = dispatch_core_operation_json(&workspace, json!({"op": "conflicts_list"}))
            .await
            .unwrap();
        assert_eq!(conflicts, json!([]));

        dispatch_core_operation_json(&workspace, json!({"op": "agent_clean", "name": "worker"}))
            .await
            .unwrap();
        let listed = dispatch_core_operation_json(&workspace, json!({"op": "agent_list"}))
            .await
            .unwrap();
        assert_eq!(listed, json!([]));
    }
}
