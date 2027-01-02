//! Fixed, opt-in runner built into the installed CLI. No shell or model-selected argv.
mod checks;
mod model;
mod project;

use anyhow::{bail, ensure, Context, Result};
use feanorfs_agent_core::{self as core, RunnerInvocation, SyncCtx, WorkerCatalog};
use feanorfs_common::{queue_contract::CodingProfile, AgentMessageInput, AgentMessageKind as Kind};
use serde::{Deserialize, Serialize};
use std::path::{Path, PathBuf};
use std::process::Command;

const MODEL: &str = "opencode-go/deepseek-v4.1-flash";

#[derive(Serialize, Deserialize)]
pub(super) struct Tools {
    opencode: Option<PathBuf>,
    v2: bool,
    rustfmt: Option<PathBuf>,
    #[serde(default)]
    edit_pins: Vec<String>,
    check: Option<Check>,
}

#[derive(Serialize, Deserialize)]
struct Check {
    tree: String,
    cargo: PathBuf,
    cargo_home: PathBuf,
}

fn trusted(workspace: &Path, path: PathBuf) -> Result<PathBuf> {
    ensure!(
        path.is_absolute()
            && path.is_file()
            && !path.starts_with(workspace)
            && !path.canonicalize()?.starts_with(workspace),
        "worker tools must be installed outside the mirror"
    );
    Ok(path)
}

// Retain the operator's local tool locations across tree approvals. Never
// inherit an old permission, model choice, or approved tree.
fn previous_tools(config: &core::RunnerConfig, exe: &Path) -> Option<Tools> {
    let [agent, runner, native, data] = config.fixed_args.as_slice() else {
        return None;
    };
    if config.program != exe || agent != "agent" || runner != "runner" || native != "native" {
        return None;
    }
    serde_json::from_str(data).ok()
}

fn rust_tool(workspace: &Path, tool: &str, previous: Option<PathBuf>) -> Result<PathBuf> {
    if let Ok(path) = which::which("rustup") {
        let output = Command::new(trusted(workspace, path)?)
            .current_dir(std::env::temp_dir())
            .args(["which", tool])
            .output()?;
        if output.status.success() {
            return trusted(
                workspace,
                PathBuf::from(String::from_utf8(output.stdout)?.trim()),
            );
        }
    }
    let path = which::which(tool)
        .ok()
        .or(previous)
        .with_context(|| format!("install {tool} before enabling this task"))?;
    trusted(workspace, path)
}

pub(super) async fn source(workspace: &Path) -> Result<String> {
    let (cfg, db, api) = crate::open_workspace(workspace).await?;
    let ctx = SyncCtx::from_config(&api, &db, workspace, &cfg)?;
    let head = api
        .get_head(ctx.workspace_id())
        .await?
        .context("no workspace head")?;
    checks::source_tree(&ctx, &head).await
}

pub(super) async fn setup(
    workspace: &Path,
    opencode: bool,
    edit_paths: &[String],
    approval: Option<String>,
    previous: Option<&core::RunnerConfig>,
) -> Result<(WorkerCatalog, Vec<String>)> {
    let exe = trusted(workspace, std::env::current_exe()?.canonicalize()?)?;
    let previous = previous.and_then(|config| previous_tools(config, &exe));
    let mut tools = Tools {
        opencode: None,
        v2: false,
        rustfmt: None,
        edit_pins: project::approve(workspace, edit_paths).await?,
        check: None,
    };
    let mut catalog = WorkerCatalog::default();
    let platform = std::env::consts::OS;
    let paths = if platform == "macos" {
        "mac-paths".to_owned()
    } else {
        format!("{platform}-paths")
    };
    catalog.capabilities = vec![platform.into(), paths, "path-check".into()];
    catalog.tasks.insert(
        "check-paths".into(),
        "Validate paths.tsv against FeanorFS portable path rules".into(),
    );
    if opencode {
        model::meter_dir(workspace)?;
        let path = trusted(
            workspace,
            which::which("opencode").context("install and sign in to OpenCode first")?,
        )?;
        let temp = tempfile::tempdir()?;
        let version = Command::new(&path)
            .current_dir(temp.path())
            .arg("--version")
            .output()?;
        ensure!(version.status.success(), "OpenCode version probe failed");
        let text = String::from_utf8(version.stdout)?;
        let major = text
            .trim()
            .trim_start_matches("opencode ")
            .trim_start_matches('v')
            .split('.')
            .next();
        ensure!(
            matches!(major, Some("1" | "2")),
            "expected OpenCode v1 or v2"
        );
        tools.v2 = major == Some("2");
        tools.opencode = Some(path);
        let last = previous.as_ref().and_then(|tools| tools.rustfmt.clone());
        tools.rustfmt = rust_tool(workspace, "rustfmt", last).ok();
        if tools.rustfmt.is_some() {
            catalog.capabilities.push("rustfmt".into());
        }
        catalog.checkpointed = true;
        let profile = CodingProfile {
            harness: "opencode".into(),
            coding_agent: "default".into(),
            model: MODEL.into(),
        };
        let code = "Draft 1-4 new text files. Give instructions and --path for each. Review before applying.";
        catalog.tasks.insert("code".into(), code.into());
        catalog
            .profiles
            .insert("code".into(), vec![profile.clone()]);
        if !tools.edit_pins.is_empty() {
            catalog.tasks.insert("edit".into(),
                "Edit approved --path files in a private copy. Describe the change in plain language. Review the diff before applying.".into());
            catalog.profiles.insert("edit".into(), vec![profile]);
        }
    }
    if let Some(tree) = approval {
        ensure!(
            feanorfs_common::is_valid_hash(&tree) && source(workspace).await? == tree,
            "review the current source tree with agent runner source"
        );
        let last = previous.and_then(|tools| tools.check);
        let cargo_home = std::env::var_os("CARGO_HOME")
            .map(PathBuf::from)
            .or_else(|| last.as_ref().map(|check| check.cargo_home.clone()))
            .or_else(|| std::env::home_dir().map(|p| p.join(".cargo")))
            .context("no cargo home")?
            .canonicalize()?;
        ensure!(
            !cargo_home.starts_with(workspace),
            "Cargo cache must stay outside the mirror"
        );
        tools.check = Some(Check {
            tree,
            cargo: rust_tool(workspace, "cargo", last.map(|check| check.cargo))?,
            cargo_home,
        });
        catalog.capabilities.push("rust".into());
        catalog.tasks.insert(
            "test-common".into(),
            "Run offline feanorfs-common tests on the locally approved source tree".into(),
        );
    }
    catalog.capabilities = feanorfs_common::normalize_capabilities(&catalog.capabilities)?;
    feanorfs_common::queue_contract::validate_profiles(&catalog.tasks, &catalog.profiles)?;
    Ok((
        catalog,
        vec![
            exe.to_str().context("non-UTF8 executable")?.into(),
            "agent".into(),
            "runner".into(),
            "native".into(),
            serde_json::to_string(&tools)?,
        ],
    ))
}

async fn send(
    ctx: &SyncCtx<'_>,
    inv: &RunnerInvocation,
    kind: Kind,
    snapshot: &str,
    body: String,
) -> Result<()> {
    core::messages::send_message(
        ctx,
        AgentMessageInput {
            from: Some(inv.agent.clone()),
            to: inv.message.from.clone(),
            kind,
            about_snapshot: Some(snapshot.into()),
            reply_to: Some(inv.message.message_id.clone()),
            about_workspace: None,
            body,
        },
    )
    .await?;
    Ok(())
}

async fn execute(
    ctx: &SyncCtx<'_>,
    inv: &RunnerInvocation,
    tools: &Tools,
) -> Result<(String, String)> {
    let id = &inv.message.about_snapshot;
    match inv.message.body.as_str() {
        "code" | "edit" if tools.opencode.is_some() => model::draft(ctx, inv, tools).await,
        _ if inv.resume => bail!("no saved draft for this request"),
        "check-paths" => Ok((id.clone(), checks::paths(ctx, id).await?)),
        "test-common" if tools.check.is_some() => Ok((
            id.clone(),
            checks::test(ctx, id, tools.check.as_ref().unwrap()).await?,
        )),
        _ => Err(Blocked("Unknown or disabled task").into()),
    }
}

pub(super) async fn run(workspace: &Path, tools: Tools) -> Result<()> {
    use std::io::Read;
    let inv: RunnerInvocation = serde_json::from_reader(std::io::stdin().take(128 * 1024))?;
    let m = &inv.message;
    ensure!(
        inv.schema_version == RunnerInvocation::SCHEMA_VERSION
            && inv.agent == std::env::var("FEANORFS_AGENT")?
            && m.to == inv.agent
            && m.kind == Kind::Request
            && m.about_workspace.is_none()
            && m.reply_to.is_none()
            && feanorfs_common::is_valid_hash(&m.message_id)
            && feanorfs_common::is_valid_hash(&m.about_snapshot)
            && std::env::current_dir()?.canonicalize()?
                == core::agent_dir(workspace, &inv.agent)?.canonicalize()?,
        "invalid local runner invocation"
    );
    let store = core::RunnerStore::open_configured(workspace)?;
    let status = store.status()?;
    ensure!(
        status.active_message_id.as_ref() == Some(&m.message_id)
            && status.active_session_id.as_ref() == Some(&inv.session_id),
        "no matching execution lease"
    );
    let (cfg, db, api) = crate::open_workspace(workspace).await?;
    let ctx = SyncCtx::from_config(&api, &db, workspace, &cfg)?;
    send(
        &ctx,
        &inv,
        Kind::Status,
        &m.about_snapshot,
        if inv.resume {
            "Checking saved draft"
        } else {
            "Request accepted"
        }
        .into(),
    )
    .await?;
    match execute(&ctx, &inv, &tools).await {
        Ok((snapshot, summary)) => send(&ctx, &inv, Kind::Result, &snapshot, summary).await,
        Err(error) => {
            // Share only fixed diagnostics. Never echo model output, command output or paths from IO errors.
            let reason = error.downcast_ref::<Blocked>().map_or(
                "Worker failed. Inspect the local runner and approved inputs.",
                |e| e.0,
            );
            send(&ctx, &inv, Kind::Blocked, &m.about_snapshot, reason.into()).await
        }
    }
}

#[derive(Debug)]
struct Blocked(&'static str);
impl std::fmt::Display for Blocked {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.write_str(self.0)
    }
}
impl std::error::Error for Blocked {}
