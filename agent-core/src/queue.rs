//! A shared work queue over encrypted signals. A claim and a cancellation
//! compete for the same head. Never retry a swap against a new head without
//! first observing all intervening decisions.
use crate::messages::{send_direct, send_message_if_head, signal, HeadConditionalSendResult};
use crate::workers::{job, Job, JobState};
use crate::{RunnerConfig, RunnerStore, SnapshotEngine, SyncCtx};
use anyhow::{ensure, Context, Result};
use feanorfs_common::queue_contract::{CodingProfile, QueueEvent, TaskSpec};
use feanorfs_common::{
    AgentInboxResult, AgentMessage, AgentMessageInput, AgentMessageKind as Kind,
};
use serde::{Deserialize, Serialize};
use std::collections::BTreeMap;
use std::time::Duration;

#[derive(Default, Debug, Deserialize, Serialize)]
#[serde(default, deny_unknown_fields)]
pub struct QueueInput {
    pub agent: Option<String>,
    pub task: Option<String>,
    pub description: Option<String>,
    pub paths: Vec<String>,
    pub target: Option<String>,
    pub require: Option<String>,
    pub harness: Option<String>,
    pub coding_agent: Option<String>,
    pub model: Option<String>,
    pub cancel: Option<String>,
    pub wait_seconds: u64,
}

#[derive(Debug, Serialize)]
pub struct Entry {
    pub from: String,
    pub spec: TaskSpec,
    #[serde(flatten)]
    pub job: Job,
}

#[derive(Debug, Serialize)]
pub struct QueueReport {
    pub request: Option<String>,
    pub entries: Vec<Entry>,
    pub projection_incomplete: bool,
}

pub(crate) fn offer(m: &AgentMessage) -> Option<TaskSpec> {
    if m.kind != Kind::Request || m.to != "*" || m.reply_to.is_some() || m.about_workspace.is_some()
    {
        return None;
    }
    match QueueEvent::parse(&m.body)? {
        QueueEvent::Submit { spec } => Some(spec),
        _ => None,
    }
}

fn decision(m: &AgentMessage) -> Option<QueueEvent> {
    if m.kind != Kind::Status || m.to != "*" || m.reply_to.is_none() || m.about_workspace.is_some()
    {
        return None;
    }
    match QueueEvent::parse(&m.body)? {
        QueueEvent::Submit { .. } => None,
        other => Some(other),
    }
}

fn eligible(spec: &TaskSpec, worker: &RunnerConfig) -> bool {
    worker.tasks.contains_key(&spec.task)
        && spec.accepts(spec.select(&worker.profiles))
        && spec.target.as_ref().is_none_or(|a| a == &worker.agent)
        && spec
            .require
            .as_ref()
            .is_none_or(|c| worker.capabilities.contains(c))
        && !worker.scope_mode.is_enforced()
}

pub(crate) fn assignment<'a>(
    request: &'a AgentMessage,
    spec: &TaskSpec,
    messages: &'a [AgentMessage],
) -> (JobState, &'a str, Option<CodingProfile>) {
    let mut result = (JobState::Queued, "*", None);
    for m in messages.iter().filter(|m| {
        m.reply_to.as_ref() == Some(&request.message_id)
            && m.about_snapshot == request.about_snapshot
    }) {
        let next = match decision(m) {
            Some(QueueEvent::Cancel) if m.from == request.from => (JobState::Cancelled, "*", None),
            Some(QueueEvent::Pick { profile, .. }) => {
                if spec.target.as_ref().is_some_and(|a| a != &m.from)
                    || !spec.accepts(profile.as_ref())
                {
                    return (JobState::Ambiguous, "*", None);
                }
                (JobState::Picked, m.from.as_str(), profile)
            }
            _ => continue,
        };
        if result.0 != JobState::Queued {
            return (JobState::Ambiguous, "*", None);
        }
        result = next;
    }
    result
}

fn input(
    agent: &str,
    event: QueueEvent,
    request: Option<&AgentMessage>,
) -> Result<AgentMessageInput> {
    Ok(AgentMessageInput {
        from: Some(agent.into()),
        to: "*".into(),
        kind: if request.is_some() {
            Kind::Status
        } else {
            Kind::Request
        },
        body: event.encode()?,
        about_workspace: None,
        about_snapshot: request.map(|m| m.about_snapshot.clone()),
        reply_to: request.map(|m| m.message_id.clone()),
    })
}

pub(crate) async fn load_offer(ctx: &SyncCtx<'_>, id: &str) -> Result<(AgentMessage, TaskSpec)> {
    ensure!(
        feanorfs_common::is_valid_hash(id),
        "expected a full queue request id"
    );
    let snapshot = SnapshotEngine::new(ctx).load_snapshot(id).await?;
    let request = signal(id, &snapshot).context("expected a queue request")?;
    let spec = offer(&request).context("expected a queue request")?;
    Ok((request, spec))
}

/// Submit, inspect or cancel work. Following an existing ID is always read-only.
pub async fn queue(ctx: &SyncCtx<'_>, mut args: QueueInput) -> Result<QueueReport> {
    let agent = crate::agent_identity(args.agent.as_deref());
    crate::paths::validate_name(&agent)?;
    ensure!(args.wait_seconds <= 600, "wait exceeds 600 seconds");
    if let Some(task) = args.task {
        ensure!(args.cancel.is_none(), "cannot submit and cancel together");
        args.paths.sort();
        let spec = TaskSpec {
            task,
            paths: args.paths,
            description: args.description,
            target: args.target,
            require: args.require,
            harness: args.harness,
            coding_agent: args.coding_agent,
            model: args.model,
        };
        let sent = send_direct(
            ctx,
            input(&agent, QueueEvent::Submit { spec: spec.clone() }, None)?,
            None,
        )
        .await?;
        let id = sent.message_id;
        // Never lose the receipt if observation fails after a successful submit.
        let mut job = Job {
            request: id.clone(),
            profile: None,
            agent: "*".into(),
            state: JobState::Queued,
            requested_snapshot: sent.about_snapshot,
            reply: None,
            about_snapshot: None,
            summary: None,
        };
        let mut incomplete = false;
        if args.wait_seconds > 0 {
            match crate::workers::follow(ctx, &agent, &id, Duration::from_secs(args.wait_seconds))
                .await
            {
                Ok(report) => {
                    job = report
                        .jobs
                        .into_iter()
                        .next()
                        .context("missing request receipt")?
                }
                Err(_) => incomplete = true,
            }
        }
        return Ok(QueueReport {
            request: Some(id),
            entries: vec![Entry {
                from: agent,
                spec,
                job,
            }],
            projection_incomplete: incomplete,
        });
    }
    ensure!(
        args.description.is_none()
            && args.paths.is_empty()
            && args.target.is_none()
            && args.require.is_none()
            && args.harness.is_none()
            && args.coding_agent.is_none()
            && args.model.is_none()
            && args.wait_seconds == 0,
        "a task name is required for submit options"
    );
    if let Some(id) = args.cancel {
        let (request, spec) = load_offer(ctx, &id).await?;
        ensure!(
            request.from == agent,
            "only the submitting identity can cancel"
        );
        let delta = crate::messages::queue_window(ctx, Some(&id)).await?;
        ensure!(
            !delta.cursor_reset
                && assignment(&request, &spec, &delta.messages).0 == JobState::Queued,
            "pickup, cancellation or incomplete history prevents cancellation"
        );
        let sent = send_message_if_head(
            ctx,
            &delta.cursor,
            input(&agent, QueueEvent::Cancel, Some(&request))?,
        )
        .await?;
        ensure!(
            matches!(sent, HeadConditionalSendResult::Sent(_)),
            "head changed during cancellation; inspect agent queue"
        );
        let mut job = job(&request, &[]);
        job.state = JobState::Cancelled;
        return Ok(QueueReport {
            request: Some(id),
            entries: vec![Entry {
                from: agent,
                spec,
                job,
            }],
            projection_incomplete: false,
        });
    }
    let history = crate::messages::queue_window(ctx, None).await?;
    let mut entries = Vec::new();
    for m in &history.messages {
        if let Some(spec) = offer(m) {
            entries.push(Entry {
                from: m.from.clone(),
                spec,
                job: job(m, &history.messages),
            });
        }
    }
    entries.sort_by_key(|e| !e.job.state.pending());
    let projection_incomplete = history.cursor_reset || entries.len() > 100;
    entries.truncate(100);
    Ok(QueueReport {
        request: None,
        entries,
        projection_incomplete,
    })
}

/// In-memory index of unclaimed requests. The hub's immutable history is the
/// durable source. A worker only updates this index when free to take one job.
#[derive(Default)]
pub struct Picker {
    cursor: Option<String>,
    pending: BTreeMap<String, (AgentMessage, TaskSpec)>,
    // A cold scan may stop at the history bound. Confirm any offer from
    // such a window against its own cursor before acting on it.
    uncertain: std::collections::BTreeSet<String>,
}

impl Picker {
    /// Returns true to re-read the inbox after an attempted head swap.
    pub async fn pick(
        &mut self,
        ctx: &SyncCtx<'_>,
        store: &RunnerStore,
        worker: &RunnerConfig,
    ) -> Result<bool> {
        if worker.tasks.is_empty()
            || worker
                .verification
                .as_ref()
                .is_some_and(|p| !p.permits_launch())
        {
            return Ok(false);
        }
        let window = crate::messages::queue_window(ctx, self.cursor.as_deref()).await?;
        if window.cursor_reset {
            self.pending.clear();
            self.uncertain.clear();
            if self.cursor.take().is_some() {
                // A stale delta cursor needs a fresh scan from the new head.
                return Ok(true);
            }
        }
        for m in &window.messages {
            if let Some(spec) = offer(m).filter(|s| eligible(s, worker)) {
                if window.cursor_reset {
                    self.uncertain.insert(m.message_id.clone());
                }
                self.pending.insert(m.message_id.clone(), (m.clone(), spec));
            }
        }
        self.pending.retain(|_, (request, spec)| {
            assignment(request, spec, &window.messages).0 == JobState::Queued
        });
        self.cursor = Some(window.cursor.clone());
        self.uncertain.retain(|id| self.pending.contains_key(id));
        let Some((request, spec)) = self
            .pending
            .values()
            .min_by_key(|(m, _)| (m.created_at_ms, &m.message_id))
        else {
            return Ok(false);
        };
        if self.uncertain.contains(&request.message_id) {
            let id = request.message_id.clone();
            let delta = crate::messages::queue_window(ctx, Some(&id)).await?;
            if delta.cursor != window.cursor {
                return Ok(true);
            }
            self.uncertain.remove(&id);
            if delta.cursor_reset
                || assignment(request, spec, &delta.messages).0 != JobState::Queued
            {
                self.pending.remove(&id);
                return Ok(true);
            }
        }
        let ticket = store.pickup_ticket(&window.cursor, &request.message_id);
        let claim = input(
            &worker.agent,
            QueueEvent::Pick {
                ticket,
                profile: spec.select(&worker.profiles).cloned(),
            },
            Some(request),
        )?;
        // A conflict or lost response always returns through the delta scan.
        match send_message_if_head(ctx, &window.cursor, claim).await? {
            HeadConditionalSendResult::Sent(_) | HeadConditionalSendResult::Conflict(_) => Ok(true),
        }
    }
}

/// Project only this local generation's winning claims into direct requests.
/// Admission and terminal correlation use the original submitter and request
/// id. Never trust a peer-supplied name alone to authorize a restart.
pub async fn project_picks(
    ctx: &SyncCtx<'_>,
    store: &RunnerStore,
    worker: &RunnerConfig,
    batch: &mut AgentInboxResult,
) -> Result<BTreeMap<String, TaskSpec>> {
    let mut claimed = BTreeMap::new();
    if worker.tasks.is_empty() || batch.cursor_reset {
        return Ok(claimed);
    }
    let engine = SnapshotEngine::new(ctx);
    for m in &mut batch.messages {
        if m.from != worker.agent {
            continue;
        }
        let Some(QueueEvent::Pick { ticket, profile }) = decision(m) else {
            continue;
        };
        let Some(id) = m.reply_to.as_deref() else {
            continue;
        };
        let claim = engine.load_snapshot(&m.message_id).await?;
        let [parent] = claim.parents.as_slice() else {
            continue;
        };
        if store.pickup_ticket(parent, id) != ticket {
            continue;
        }
        let (mut original, mut spec) = load_offer(ctx, id).await?;
        ensure!(
            eligible(&spec, worker)
                && profile.as_ref() == spec.select(&worker.profiles)
                && original.about_snapshot == m.about_snapshot
                && !claimed.contains_key(id),
            "inconsistent queue pickup"
        );
        // The adapter gets exactly one approved tuple, even if the caller
        // only specified one field. Never forward a free-form command.
        if let Some(selected) = profile {
            spec.harness = Some(selected.harness);
            spec.coding_agent = Some(selected.coding_agent);
            spec.model = Some(selected.model);
        }
        original.to.clone_from(&worker.agent);
        original.body.clone_from(&spec.task);
        claimed.insert(id.to_owned(), spec);
        *m = original;
    }
    batch
        .messages
        .retain(|m| !(m.to == "*" && claimed.contains_key(&m.message_id)));
    Ok(claimed)
}
