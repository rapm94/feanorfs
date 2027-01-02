//! Coordination adapters: next, guard, claim, done, capabilities, integrator.
//!
//! These are thin adapters over the engine's coordination surface; they keep
//! the shared `control_workspace_root` and bounded waits rather than
//! reimplementing decision logic.

use anyhow::Result;
use std::path::Path;
use std::time::Duration;

use crate::cli::coordination::{DoneArgs, GuardArgs};

pub(super) async fn next(
    current_dir: &Path,
    for_agent: Option<String>,
    wait: Option<Duration>,
    json: bool,
) -> Result<()> {
    crate::cli::coordination::run_next(current_dir, for_agent.as_deref(), wait, json).await
}

pub(super) async fn guard(current_dir: &Path, args: GuardArgs, json: bool) -> Result<()> {
    crate::cli::coordination::run_guard(current_dir, args, json).await
}

pub(super) async fn claim(
    current_dir: &Path,
    for_agent: Option<String>,
    paths: Vec<String>,
    coordinator: Option<String>,
    timeout: u64,
    json: bool,
) -> Result<()> {
    crate::cli::coordination::run_claim(
        current_dir,
        for_agent.as_deref(),
        paths,
        coordinator.as_deref(),
        feanorfs_client::bounded_wait(Some(timeout)),
        json,
    )
    .await
}

#[allow(clippy::too_many_arguments)]
pub(super) async fn done(
    current_dir: &Path,
    for_agent: Option<String>,
    summary: Option<String>,
    verification: Option<String>,
    inspected: Option<String>,
    timeout: u64,
    hook: bool,
    json: bool,
) -> Result<()> {
    let verification = verification
        .map(|value| {
            serde_json::from_value(serde_json::Value::String(value.clone()))
                .map_err(|_| anyhow::anyhow!("--verification must be passed, failed, or skipped"))
        })
        .transpose()?;
    crate::cli::coordination::run_done(
        current_dir,
        DoneArgs {
            agent: for_agent,
            summary,
            verification,
            inspected,
            wait: feanorfs_client::bounded_wait(Some(timeout)),
            hook,
        },
        json,
    )
    .await
}

pub(super) async fn coordinate(
    current_dir: &Path,
    for_agent: Option<String>,
    watch: bool,
    json: bool,
) -> Result<()> {
    crate::cli::coordination::run_coordinate(current_dir, for_agent.as_deref(), watch, json).await
}

pub(super) async fn capabilities(
    current_dir: &Path,
    for_agent: Option<String>,
    set: Vec<String>,
    json: bool,
) -> Result<()> {
    crate::cli::coordination::run_capabilities(
        current_dir,
        for_agent.as_deref(),
        (!set.is_empty()).then_some(set),
        json,
    )
    .await
}

pub(super) async fn integrator(
    current_dir: &Path,
    action: crate::cli::integrator::IntegratorAction,
    json: bool,
) -> Result<()> {
    crate::cli::integrator::run(current_dir, action, json).await
}
