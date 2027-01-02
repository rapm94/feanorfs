//! Answer fresh workspace probes, even while the local command is running.
//! This shares the controller's head observer, never the admission cursor.
use feanorfs_agent_core::workers::{Availability, WorkerReply, PROBE};
use feanorfs_agent_core::{RunnerConfig, RunnerStore};
use feanorfs_client::{ClientDb, Config, SyncCtx};
use feanorfs_common::{AgentMessageInput, AgentMessageKind, AGENT_INBOX_MAX_LIMIT};
use std::path::Path;
use std::time::Duration;
use tokio::sync::watch;

pub(super) async fn serve(
    root: &Path,
    config: &Config,
    db: &ClientDb,
    runner: &RunnerConfig,
    store: &RunnerStore,
    mut generation: watch::Receiver<u64>,
) {
    if runner.capabilities.is_empty() {
        return;
    }
    let mut cursor = None;
    let mut advertised = false;
    loop {
        let result: anyhow::Result<()> = async {
            let api = feanorfs_client::open_api_client(root, config).await?;
            let ctx = SyncCtx::from_config(&api, db, root, config)?;
            if cursor.is_none() {
                cursor = Some(store.committed_cursor()?);
            }
            if !advertised {
                let body = feanorfs_common::encode_capability_announcement(&runner.capabilities)?;
                let result = publish(&ctx, runner, "*", body, None).await;
                advertised = result.is_ok()
                    || result
                        .as_ref()
                        .is_err_and(feanorfs_agent_core::messages::signal_may_have_been_sent);
                result?;
            }
            loop {
                let batch = feanorfs_agent_core::messages::signals_since(
                    &ctx,
                    cursor.as_deref(),
                    AGENT_INBOX_MAX_LIMIT,
                )
                .await?;
                // This cursor is only for optional discovery. Never touch the
                // runner's durable cursor, even when skipping old probes.
                cursor = Some(batch.cursor);
                if !batch.cursor_reset {
                    for message in batch
                        .messages
                        .iter()
                        .filter(|m| {
                            m.kind == AgentMessageKind::Status
                                && m.to == "*"
                                && m.body == PROBE
                                && m.reply_to.is_none()
                                && m.about_workspace.is_none()
                                && feanorfs_common::is_valid_agent_name(&m.from)
                                && feanorfs_common::now_unix_ms().abs_diff(m.created_at_ms)
                                    <= 60_000
                        })
                        .take(16)
                    {
                        let status = store.status()?;
                        if status.attention.is_some() {
                            return Ok(());
                        }
                        let live =
                            feanorfs_agent_core::read_continuous_status(root, &runner.agent)?;
                        let state = if live
                            .as_ref()
                            .is_none_or(|s| !s.active || s.attention.is_some())
                        {
                            Availability::NeedsAttention
                        } else if runner
                            .verification
                            .as_ref()
                            .is_some_and(|p| !p.permits_launch())
                        {
                            Availability::Expired
                        } else if status.work_wait.is_some() {
                            Availability::Waiting
                        } else if status.active_message_id.is_some() || status.pending_count > 0 {
                            Availability::Busy
                        } else {
                            Availability::Idle
                        };
                        let body = WorkerReply {
                            tasks: runner.tasks.clone(),
                            profiles: runner.profiles.clone(),
                            capabilities: runner.capabilities.clone(),
                            state,
                            pending: status.pending_count,
                            active_request: status.active_message_id,
                        }
                        .encode()?;
                        publish(
                            &ctx,
                            runner,
                            &message.from,
                            body,
                            Some(message.message_id.clone()),
                        )
                        .await?;
                    }
                }
                if generation.changed().await.is_err() {
                    return Ok(());
                }
            }
        }
        .await;
        if result.is_ok() {
            return;
        }
        tracing::debug!("worker discovery temporarily unavailable");
        tokio::time::sleep(Duration::from_secs(2)).await;
    }
}

async fn publish(
    ctx: &SyncCtx<'_>,
    runner: &RunnerConfig,
    to: &str,
    body: String,
    reply_to: Option<String>,
) -> anyhow::Result<()> {
    feanorfs_agent_core::send_message(
        ctx,
        AgentMessageInput {
            from: Some(runner.agent.clone()),
            to: to.to_owned(),
            kind: AgentMessageKind::Status,
            body,
            reply_to,
            about_snapshot: None,
            about_workspace: None,
        },
    )
    .await?;
    Ok(())
}
