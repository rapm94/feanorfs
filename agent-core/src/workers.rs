//! On-demand worker discovery over encrypted signals. A durable capability
//! announcement is useful for queueing, but is never evidence of liveness.
use crate::messages::{send_direct, signals_since};
use crate::{HeadObserver, SyncCtx};
use anyhow::{bail, ensure, Result};
use feanorfs_common::{
    is_valid_hash, normalize_capability, AgentMessage, AgentMessageInput, AgentMessageKind as Kind,
    AGENT_INBOX_MAX_LIMIT,
};
use serde::{Deserialize, Serialize};
use std::collections::BTreeMap;
use std::time::Duration;

pub use feanorfs_common::coordination_contract::{
    Availability, WorkerReply, WORKER_PROBE as PROBE,
};
const DISCOVERY_WINDOW: Duration = Duration::from_secs(3);

#[derive(Debug, Default, Deserialize, Serialize)]
#[serde(default, deny_unknown_fields)]
pub struct WorkersInput {
    pub agent: Option<String>,
    /// With a request id this is a read-only lookup, without a new probe.
    pub request: Option<String>,
    pub wait_seconds: u64,
}

#[derive(Debug, Serialize)]
pub struct Worker {
    pub agent: String,
    #[serde(flatten)]
    pub reply: WorkerReply,
}

#[derive(Serialize, Debug, PartialEq, Eq, Clone, Copy)]
#[serde(rename_all = "snake_case")]
pub enum JobState {
    Queued,
    Picked,
    Cancelled,
    Sent,
    Acknowledged,
    Result,
    Blocked,
    Ambiguous,
}

impl JobState {
    pub fn pending(self) -> bool {
        matches!(
            self,
            Self::Queued | Self::Picked | Self::Sent | Self::Acknowledged
        )
    }
}

#[derive(Debug, Serialize)]
pub struct Job {
    #[serde(skip_serializing_if = "Option::is_none")]
    pub profile: Option<feanorfs_common::queue_contract::CodingProfile>,
    pub request: String,
    pub agent: String,
    pub requested_snapshot: String,
    pub state: JobState,
    pub reply: Option<String>,
    pub about_snapshot: Option<String>,
    pub summary: Option<String>,
}

#[derive(Debug, Serialize)]
pub struct WorkersReport {
    pub probe: Option<String>,
    pub workers: Vec<Worker>,
    pub jobs: Vec<Job>,
    pub projection_incomplete: bool,
}

fn responses(messages: &[AgentMessage], sender: &str, probe: &str) -> Result<Vec<Worker>> {
    let mut replies = BTreeMap::new();
    for message in messages {
        if message.kind != Kind::Status
            || message.to != sender
            || message.reply_to.as_deref() != Some(probe)
            || message.about_workspace.is_some()
            || !feanorfs_common::is_valid_agent_name(&message.from)
        {
            continue;
        }
        if let Some(reply) = WorkerReply::parse(&message.body) {
            ensure!(
                replies.insert(message.from.clone(), reply).is_none(),
                "multiple workers replied with the same identity; check runner names"
            );
        }
    }
    Ok(replies
        .into_iter()
        .map(|(agent, reply)| Worker { agent, reply })
        .collect())
}

async fn discover(ctx: &SyncCtx<'_>, sender: &str) -> Result<(String, Vec<Worker>)> {
    let probe = send_direct(
        ctx,
        AgentMessageInput {
            from: Some(sender.to_owned()),
            to: "*".into(),
            kind: Kind::Status,
            body: PROBE.into(),
            reply_to: None,
            about_snapshot: None,
            about_workspace: None,
        },
        None,
    )
    .await?
    .message_id;
    // Give every respondent the same chance. Never route on the first reply.
    tokio::time::sleep(DISCOVERY_WINDOW).await;
    let delta = signals_since(ctx, Some(&probe), AGENT_INBOX_MAX_LIMIT).await?;
    ensure!(
        !delta.cursor_reset,
        "incomplete discovery window; no worker selected"
    );
    let workers = responses(&delta.messages, sender, &probe)?;
    Ok((probe, workers))
}

pub(crate) async fn resolve_live(ctx: &SyncCtx<'_>, sender: &str, cap: &str) -> Result<String> {
    let capability = normalize_capability(cap)?;
    let (_, workers) = discover(ctx, sender).await?;
    select(&workers, &capability)
}

fn select(workers: &[Worker], capability: &str) -> Result<String> {
    let matches: Vec<_> = workers
        .iter()
        .filter(|w| {
            w.reply.state == Availability::Idle
                && w.reply.capabilities.iter().any(|c| c == capability)
        })
        .collect();
    match matches.as_slice() {
        [one] => Ok(one.agent.clone()),
        [] => bail!("no idle worker answered for {capability}; check agent workers or address a known runner directly to queue work"),
        _ => bail!("multiple idle workers answered for {capability}; address one by name"),
    }
}

pub(crate) fn job(request: &AgentMessage, messages: &[AgentMessage]) -> Job {
    let (mut state, worker, profile) = crate::queue::offer(request)
        .map_or((JobState::Sent, request.to.as_str(), None), |spec| {
            crate::queue::assignment(request, &spec, messages)
        });
    let mut response = None;
    for m in messages {
        if m.reply_to.as_deref() != Some(&request.message_id)
            || m.from != worker
            || m.to != request.from
            || m.about_workspace.is_some()
        {
            continue;
        }
        match m.kind {
            Kind::Status if matches!(state, JobState::Sent | JobState::Picked) => {
                state = JobState::Acknowledged
            }
            Kind::Result | Kind::Blocked => {
                if matches!(state, JobState::Result | JobState::Blocked) {
                    state = JobState::Ambiguous;
                    response = None;
                    break;
                }
                state = if m.kind == Kind::Result {
                    JobState::Result
                } else {
                    JobState::Blocked
                };
            }
            _ => continue,
        }
        response = Some(m);
    }
    Job {
        profile,
        request: request.message_id.clone(),
        agent: worker.into(),
        requested_snapshot: request.about_snapshot.clone(),
        state,
        reply: response.map(|m| m.message_id.clone()),
        about_snapshot: response.map(|m| m.about_snapshot.clone()),
        summary: response.map(|m| feanorfs_common::coordination_contract::bounded_text(&m.body)),
    }
}

/// Probe running workers and show recent direct jobs, or follow a single job.
/// Waiting never resends work, including on an incomplete history window.
pub async fn workers(ctx: &SyncCtx<'_>, input: WorkersInput) -> Result<WorkersReport> {
    let sender = crate::agent_identity(input.agent.as_deref());
    crate::paths::validate_name(&sender)?;
    ensure!(input.wait_seconds <= 600, "wait exceeds 600 seconds");
    if let Some(id) = input.request {
        ensure!(is_valid_hash(&id), "expected a full request id");
        return follow(ctx, &sender, &id, Duration::from_secs(input.wait_seconds)).await;
    }
    ensure!(input.wait_seconds == 0, "wait requires a request id");
    let (probe, workers) = discover(ctx, &sender).await?;
    let signals = signals_since(ctx, None, AGENT_INBOX_MAX_LIMIT).await?;
    let jobs = signals
        .messages
        .iter()
        .filter(|m| direct_request(m, &sender))
        .take(32)
        .map(|request| job(request, &signals.messages))
        .collect();
    Ok(WorkersReport {
        probe: Some(probe),
        workers,
        jobs,
        projection_incomplete: signals.cursor_reset,
    })
}

fn direct_request(m: &AgentMessage, sender: &str) -> bool {
    m.kind == Kind::Request
        && m.from == sender
        && (m.to != "*" || crate::queue::offer(m).is_some())
        && m.about_workspace.is_none()
}

pub(crate) async fn follow(
    ctx: &SyncCtx<'_>,
    sender: &str,
    id: &str,
    wait: Duration,
) -> Result<WorkersReport> {
    // Limit traversal to the delta after the request. Older messages in a
    // busy workspace must not cause every new wait to report a cursor reset.
    let deadline = tokio::time::Instant::now() + wait;
    let mut observer = HeadObserver::new(ctx.api, ctx.workspace_id());
    let snapshot = crate::SnapshotEngine::new(ctx).load_snapshot(id).await?;
    let request = crate::messages::signal(id, &snapshot)
        .filter(|m| direct_request(m, sender))
        .ok_or_else(|| anyhow::anyhow!("expected a request from this sender; check --for"))?;
    loop {
        let delta = signals_since(ctx, Some(id), AGENT_INBOX_MAX_LIMIT).await?;
        ensure!(
            !delta.cursor_reset && !delta.cursor.is_empty(),
            "request history incomplete; inspect agent inbox before retrying"
        );
        let current = job(&request, &delta.messages);
        let remaining = deadline.saturating_duration_since(tokio::time::Instant::now());
        if remaining.is_zero() || !current.state.pending() {
            return Ok(WorkersReport {
                probe: None,
                workers: vec![],
                jobs: vec![current],
                projection_incomplete: false,
            });
        }
        observer.acknowledge(Some(delta.cursor));
        observer.observe(remaining).await?;
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    fn message(from: &str, to: &str, kind: Kind, reply: Option<&str>) -> AgentMessage {
        AgentMessage {
            message_id: "a".repeat(64),
            from: from.into(),
            to: to.into(),
            kind,
            body: "summary".into(),
            reply_to: reply.map(str::to_string),
            about_workspace: None,
            about_snapshot: "b".repeat(64),
            created_at_ms: 123,
        }
    }

    fn answer(agent: &str, state: Availability) -> AgentMessage {
        let mut answer = message(agent, "human", Kind::Status, Some("probe"));
        answer.body = WorkerReply {
            tasks: Default::default(),
            profiles: Default::default(),
            capabilities: vec!["linux".into()],
            state,
            pending: usize::from(matches!(state, Availability::Busy | Availability::Waiting)),
            active_request: None,
        }
        .encode()
        .unwrap();
        answer
    }

    #[test]
    fn only_a_unique_idle_response_to_this_probe_routes() {
        let one = answer("host", Availability::Idle);
        let mut malformed = one.clone();
        malformed.body.push(' ');
        let mut stale = one.clone();
        stale.reply_to = Some("old".into());
        let mut foreign = one.clone();
        foreign.about_workspace = Some("other".into());
        let mut wrong = one.clone();
        wrong.to = "*".into();
        let other = answer("other", Availability::Idle);
        let busy = answer("busy", Availability::Busy);
        let ignored = [
            malformed,
            stale,
            foreign,
            wrong,
            busy.clone(),
            answer("expired", Availability::Expired),
        ];
        assert!(select(&responses(&ignored, "human", "probe").unwrap(), "linux").is_err());
        let workers = responses(&[one.clone(), busy], "human", "probe").unwrap();
        assert_eq!(select(&workers, "linux").unwrap(), "host");
        assert!(select(&workers, "ios").is_err());
        assert!(select(
            &responses(&[one.clone(), other], "human", "probe").unwrap(),
            "linux"
        )
        .is_err());
        assert!(responses(&[one.clone(), one], "human", "probe").is_err());
    }

    #[test]
    fn terminals_require_both_identities_and_unique_correlation() {
        let request = message("me", "host", Kind::Request, None);
        let reply = |from, to, kind| message(from, to, kind, Some(&request.message_id));
        let unrelated = [
            reply("other", "me", Kind::Result),
            reply("host", "other", Kind::Blocked),
            message("host", "me", Kind::Result, Some("wrong")),
        ];
        assert_eq!(job(&request, &unrelated).state, JobState::Sent);
        let ack = reply("host", "me", Kind::Status);
        let result = reply("host", "me", Kind::Result);
        let blocked = reply("host", "me", Kind::Blocked);
        assert_eq!(
            job(&request, std::slice::from_ref(&ack)).state,
            JobState::Acknowledged
        );
        assert_eq!(
            job(&request, &[result.clone(), ack]).state,
            JobState::Result
        );
        assert_eq!(
            job(&request, std::slice::from_ref(&blocked)).state,
            JobState::Blocked
        );
        let ambiguous = job(&request, &[result, blocked]);
        assert_eq!(ambiguous.state, JobState::Ambiguous);
        assert!(ambiguous.reply.is_none() && ambiguous.summary.is_none());
    }
}
