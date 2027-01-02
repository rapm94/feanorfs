//! Isolated agent workspaces and encrypted agent coordination.

mod args;
mod coordination;
mod lifecycle;
mod messaging;
mod resolution;
mod status;
#[cfg(test)]
mod tests;
mod work;

use anyhow::Result;
use std::path::Path;

use crate::cli::coordination::GuardArgs;

pub(super) use super::util::{output_json, terminal_line};
pub use args::AgentAction;
#[allow(unused_imports)]
pub use args::MessageKindArg;
pub(super) use lifecycle::control_workspace_root;

pub async fn run(current_dir: &Path, action: AgentAction, json: bool) -> Result<()> {
    match action {
        // Read-only views resolve the shared root so live agents (whose cwd is
        // their worktree) can read their own status, as the skill instructs.
        AgentAction::Status { name: Some(name) } => {
            status::run_agent_check(&control_workspace_root(current_dir)?, &name, json).await?
        }
        AgentAction::Status { name: None } => {
            status::run_agent_status_list(&control_workspace_root(current_dir)?, json).await?
        }
        AgentAction::Spawn {
            name,
            no_sync,
            replace,
        } => lifecycle::spawn(current_dir, name, no_sync, replace, json).await?,
        AgentAction::Land {
            name,
            clean,
            propose,
        } => lifecycle::land(current_dir, name, clean, propose, json).await?,
        AgentAction::Refresh { name, replace } => {
            lifecycle::refresh(current_dir, name, replace, json).await?
        }
        AgentAction::Clean { name } => lifecycle::clean(current_dir, name, json).await?,
        AgentAction::Hibernate { name } => lifecycle::hibernate(current_dir, name, json).await?,
        AgentAction::Prune { idle_minutes } => {
            lifecycle::prune(current_dir, idle_minutes, json).await?
        }
        AgentAction::Run {
            name,
            capabilities,
            ephemeral,
            child_exit,
            verify,
            jail,
            readonly,
            command,
        } => {
            lifecycle::agent_run(
                current_dir,
                name,
                capabilities,
                ephemeral,
                child_exit,
                verify,
                jail,
                readonly,
                command,
                json,
            )
            .await?
        }
        AgentAction::Send {
            recipient,
            kind,
            about,
            about_workspace,
            reply_to,
            from,
            body,
        } => {
            messaging::send(
                current_dir,
                json,
                args::SendSignalArgs {
                    recipient,
                    kind,
                    about,
                    about_workspace,
                    reply_to,
                    from,
                    body,
                },
            )
            .await?
        }
        AgentAction::Notify {
            downstream,
            upstream,
            about,
            about_workspace,
            summary,
        } => {
            messaging::notify(
                current_dir,
                json,
                args::NotifyArgs {
                    downstream,
                    upstream,
                    about,
                    about_workspace,
                    summary,
                },
            )
            .await?
        }
        AgentAction::Ask {
            first,
            second,
            upstream,
            downstream,
            wait,
        } => {
            let (target, question) = match second {
                Some(question) => (Some(first), question),
                None => (None, first),
            };
            messaging::ask(
                current_dir,
                json,
                args::AskArgs {
                    target,
                    upstream,
                    downstream,
                    wait,
                    question,
                },
            )
            .await?
        }
        AgentAction::Presence { paths } => messaging::presence(current_dir, json, paths).await?,
        AgentAction::Inbox {
            for_recipient,
            after,
            limit,
        } => {
            messaging::inbox(
                current_dir,
                json,
                for_recipient.as_deref(),
                after.as_deref(),
                limit,
            )
            .await?
        }
        AgentAction::Next {
            for_agent,
            wait,
            timeout,
        } => {
            let wait = wait.then(|| std::time::Duration::from_secs(timeout));
            coordination::next(current_dir, for_agent, wait, json).await?
        }
        AgentAction::Guard {
            paths,
            for_agent,
            require_scope,
            hook,
            claim,
            claim_timeout,
        } => {
            coordination::guard(
                current_dir,
                GuardArgs {
                    paths,
                    agent: for_agent,
                    require_scope,
                    hook,
                    claim: claim.then(|| feanorfs_client::bounded_wait(Some(claim_timeout))),
                },
                json,
            )
            .await?
        }
        AgentAction::Claim {
            paths,
            for_agent,
            coordinator,
            timeout,
        } => coordination::claim(current_dir, for_agent, paths, coordinator, timeout, json).await?,
        AgentAction::Done {
            for_agent,
            summary,
            verification,
            inspected,
            timeout,
            hook,
        } => {
            coordination::done(
                current_dir,
                for_agent,
                summary,
                verification,
                inspected,
                timeout,
                hook,
                json,
            )
            .await?
        }
        AgentAction::Coordinate {
            for_agent,
            watch,
            enable,
            disable,
        } => {
            if enable || disable {
                feanorfs_agent_core::claim::set_auto_coordinate(
                    &control_workspace_root(current_dir)?,
                    enable,
                )?;
                if json {
                    output_json(&serde_json::json!({"auto_coordinate":enable}))?;
                } else if enable {
                    println!(
                        "Automatic coordination enabled while this computer watches the workspace."
                    );
                } else {
                    println!("Automatic coordination disabled on this computer.");
                }
            } else {
                coordination::coordinate(current_dir, for_agent, watch, json).await?
            }
        }
        AgentAction::Review {
            request,
            apply,
            reject,
        } => {
            crate::cli::coordination::run_review(
                current_dir,
                feanorfs_agent_core::review::ReviewInput {
                    request,
                    apply,
                    reject,
                },
                json,
            )
            .await?
        }
        AgentAction::Queue {
            for_agent,
            task,
            description,
            paths,
            target,
            require,
            harness,
            coding_agent,
            model,
            cancel,
            wait,
        } => {
            crate::cli::coordination::run_queue(
                current_dir,
                feanorfs_agent_core::queue::QueueInput {
                    agent: for_agent,
                    task,
                    description,
                    paths,
                    target,
                    require,
                    harness,
                    coding_agent,
                    model,
                    cancel,
                    wait_seconds: wait.unwrap_or_default(),
                },
                json,
            )
            .await?
        }
        AgentAction::Workers {
            for_agent,
            request,
            wait,
        } => {
            crate::cli::coordination::run_workers(
                current_dir,
                feanorfs_agent_core::workers::WorkersInput {
                    agent: for_agent,
                    request,
                    wait_seconds: wait.unwrap_or_default(),
                },
                json,
            )
            .await?
        }
        AgentAction::Capabilities { for_agent, set } => {
            coordination::capabilities(current_dir, for_agent, set, json).await?
        }
        AgentAction::Integrator { action } => {
            coordination::integrator(current_dir, action, json).await?
        }
        AgentAction::Work { action } => work::run(current_dir, action, json).await?,
        AgentAction::Resolution { action } => resolution::run(current_dir, action, json).await?,
        AgentAction::Runner { action } => lifecycle::runner(current_dir, action, json).await?,
    }
    Ok(())
}
