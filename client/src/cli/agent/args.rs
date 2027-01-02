//! Clap surface and argument types for `feanorfs agent`.

use clap::{Subcommand, ValueEnum};
use feanorfs_client::AgentMessageKind;

#[derive(Debug, Clone, Copy, ValueEnum)]
pub enum MessageKindArg {
    Request,
    Status,
    Result,
    Blocked,
}

impl From<MessageKindArg> for AgentMessageKind {
    fn from(value: MessageKindArg) -> Self {
        match value {
            MessageKindArg::Request => AgentMessageKind::Request,
            MessageKindArg::Status => AgentMessageKind::Status,
            MessageKindArg::Result => AgentMessageKind::Result,
            MessageKindArg::Blocked => AgentMessageKind::Blocked,
        }
    }
}

pub(super) struct SendSignalArgs {
    pub(super) recipient: String,
    pub(super) kind: MessageKindArg,
    pub(super) about: Option<String>,
    pub(super) about_workspace: Option<String>,
    pub(super) reply_to: Option<String>,
    pub(super) from: Option<String>,
    pub(super) body: String,
}

pub(super) struct NotifyArgs {
    pub(super) downstream: bool,
    pub(super) upstream: bool,
    pub(super) about: Option<String>,
    pub(super) about_workspace: Option<String>,
    pub(super) summary: String,
}

pub(super) struct AskArgs {
    pub(super) target: Option<String>,
    pub(super) upstream: bool,
    pub(super) downstream: bool,
    pub(super) wait: bool,
    pub(super) question: String,
}

#[derive(Subcommand)]
pub enum AgentAction {
    /// List agents or preview one agent's changes (read-only)
    Status {
        /// Agent name. If omitted, lists all agents with a one-line summary.
        name: Option<String>,
    },
    /// Spawn a new isolated agent workspace under global FeanorFS state.
    Spawn {
        name: String,
        /// Skip pre-spawn sync (requires folder to match last synced state).
        #[arg(long)]
        no_sync: bool,
        /// Replace an existing agent with the same name.
        #[arg(long)]
        replace: bool,
    },
    /// Integrate agent work into your folder (applies clean changes, registers conflicts).
    Land {
        name: String,
        /// Remove agent workspace after a successful land.
        #[arg(long)]
        clean: bool,
        /// Deprecated: write diff3 `.proposed` artifacts (never auto-applied).
        #[arg(long)]
        propose: bool,
    },
    /// Pull cloud changes into the agent for paths the agent hasn't edited.
    Refresh {
        name: String,
        #[arg(long)]
        replace: bool,
    },
    /// Remove an agent workspace and its snapshot rows.
    Clean { name: String },
    /// Create or resume an agent workspace and run a command in it.
    Run {
        name: String,
        /// Announce a capability of this machine for the agent before the
        /// command starts (repeatable), e.g. `--capability ios-build`.
        #[arg(long = "capability", value_name = "CAPABILITY")]
        capabilities: Vec<String>,
        /// Remove the agent worktree after a clean settled run with no
        /// conflicts or unlanded edits.
        #[arg(long)]
        ephemeral: bool,
        /// Return the child exit code even if publication or claim completion is pending.
        #[arg(long)]
        child_exit: bool,
        /// Run a check on a frozen copy of settled files, excluding credential paths.
        #[arg(long)]
        verify: bool,
        /// Confine child writes to the agent worktree and temporary
        /// directories via OS write-boundary controls (macOS Seatbelt /
        /// Linux Landlock); refuses to launch on unsupported platforms.
        #[arg(long, conflicts_with = "readonly")]
        jail: bool,
        /// Deny filesystem writes in the child process via OS write-boundary
        /// controls (macOS Seatbelt / Linux Landlock); refuses to launch on
        /// unsupported platforms.
        #[arg(long, conflicts_with = "jail")]
        readonly: bool,
        #[arg(trailing_var_arg = true, allow_hyphen_values = true)]
        command: Vec<String>,
    },
    /// Remove regeneratable build artifacts from one dormant agent worktree.
    Hibernate { name: String },
    /// Hibernate agents idle for at least the given number of minutes.
    Prune {
        #[arg(long, default_value_t = 30)]
        idle_minutes: u64,
    },
    /// Send an encrypted agent signal tied to a snapshot (no file changes).
    Send {
        /// Agent name, `*` to broadcast, cap:NAME to queue, or live:NAME for one idle worker.
        recipient: String,
        /// Signal kind: request, status, result, or blocked.
        #[arg(long)]
        kind: MessageKindArg,
        /// Snapshot this signal concerns; defaults to the current workspace head.
        #[arg(long)]
        about: Option<String>,
        /// Foreign peer workspace the snapshot belongs to (bounded alias).
        #[arg(long = "about-workspace", value_name = "ALIAS")]
        about_workspace: Option<String>,
        /// Signal snapshot being answered.
        #[arg(long)]
        reply_to: Option<String>,
        /// Explicit sender for controlled automation; otherwise FEANORFS_AGENT or human.
        #[arg(long)]
        from: Option<String>,
        /// Message body (bounded at 8 KiB).
        body: String,
    },
    /// Notify upstream providers or downstream consumers of a WIP change.
    Notify {
        /// Notify downstream consumers.
        #[arg(long, conflicts_with = "upstream")]
        downstream: bool,
        /// Notify upstream providers.
        #[arg(long)]
        upstream: bool,
        /// Snapshot the change is based on.
        #[arg(long)]
        about: Option<String>,
        /// Foreign peer workspace the snapshot belongs to (bounded alias).
        #[arg(long = "about-workspace", value_name = "ALIAS")]
        about_workspace: Option<String>,
        /// One-line change summary.
        summary: String,
    },
    /// Ask one service, or every upstream/downstream peer, a bounded question.
    Ask {
        /// Target service alias (when passing two positionals), or the question
        /// itself when targeting `--upstream`/`--downstream` or broadcasting.
        #[arg(value_name = "TARGET_OR_QUESTION")]
        first: String,
        /// Question about endpoints, payloads, error codes, or business rules
        /// (when a target alias is given first).
        #[arg(value_name = "QUESTION")]
        second: Option<String>,
        /// Ask every upstream provider.
        #[arg(long, conflicts_with = "downstream")]
        upstream: bool,
        /// Ask every downstream consumer.
        #[arg(long)]
        downstream: bool,
        /// Wait up to 300 seconds for an answer.
        #[arg(long)]
        wait: bool,
    },
    /// Record this agent's active presence, or display active fleet presence.
    Presence {
        /// Workspace-relative paths this agent is touching (records presence).
        #[arg(long = "paths", value_name = "PATHS", num_args = 1..)]
        paths: Vec<String>,
    },
    /// Read encrypted agent signals addressed to you.
    Inbox {
        /// Recipient identity; defaults to FEANORFS_AGENT or human.
        #[arg(long = "for")]
        for_recipient: Option<String>,
        /// Previous inbox cursor (workspace head) to read the delta after.
        #[arg(long)]
        after: Option<String>,
        /// Bounded result count; default 50, maximum 1000.
        #[arg(long)]
        limit: Option<usize>,
    },
    /// Show what is in flight and the next command for each actor.
    ///
    /// Covers work intent, integrator assignment, and conflict resolution.
    Next {
        /// Agent identity; defaults to FEANORFS_AGENT or human.
        #[arg(long = "for")]
        for_agent: Option<String>,
        /// Block until your own next actions change (a decision arrives,
        /// your edits land), up to `--timeout` seconds. Use instead of
        /// polling when nothing is yours to do.
        #[arg(long)]
        wait: bool,
        /// Seconds to wait with `--wait` (default 300, maximum 600).
        #[arg(long, default_value_t = 300)]
        timeout: u64,
    },
    /// List shared tasks, submit one to the pool or a worker, or cancel an unclaimed task.
    Queue {
        /// Task name from `agent workers`. Omit to inspect the queue.
        task: Option<String>,
        /// One-line task instructions, passed as data to the configured handler.
        #[arg(requires = "task")]
        description: Option<String>,
        /// Wait for this specific worker even if it is offline.
        #[arg(long = "to", requires = "task")]
        target: Option<String>,
        /// Require a matching advertised capability.
        #[arg(long, requires = "task")]
        require: Option<String>,
        /// Limit pickup to this coding harness, such as opencode, claude-code or codex.
        #[arg(long, requires = "task")]
        harness: Option<String>,
        /// Select an agent within the harness, independent of the worker name.
        #[arg(long, requires = "task")]
        coding_agent: Option<String>,
        /// Require this exact model ID from agent workers.
        #[arg(long, requires = "task", visible_alias = "llm")]
        model: Option<String>,
        /// Requested relative path. Repeat for multiple paths.
        #[arg(long = "path", requires = "task")]
        paths: Vec<String>,
        #[arg(long = "for")]
        for_agent: Option<String>,
        /// Withdraw your own waiting request by full id.
        #[arg(long, conflicts_with = "task")]
        cancel: Option<String>,
        /// Follow the submitted id for up to this many seconds.
        #[arg(long, requires="task", value_parser=clap::value_parser!(u64).range(1..=600))]
        wait: Option<u64>,
    },
    /// Discover live workers and recent jobs, or follow a request without resending it.
    Workers {
        /// Sender identity (defaults to FEANORFS_AGENT or human).
        #[arg(long = "for")]
        for_agent: Option<String>,
        /// Read only this outbound request, without probing workers.
        #[arg(long)]
        request: Option<String>,
        /// Wait up to this many seconds for a result or block.
        #[arg(long, requires = "request", value_parser = clap::value_parser!(u64).range(1..=600))]
        wait: Option<u64>,
    },
    /// Show which agents advertise which capabilities, or announce this
    /// agent's complete capability set with `--set` (repeatable). Route a
    /// request to the capable agent with `agent send cap:<capability>`.
    Capabilities {
        /// Agent identity; defaults to FEANORFS_AGENT or human.
        #[arg(long = "for")]
        for_agent: Option<String>,
        /// Capability to announce (repeatable; replaces the previous set).
        #[arg(long = "set", value_name = "CAPABILITY")]
        set: Vec<String>,
    },
    /// Claim paths before you edit them.
    ///
    /// Claim scope in one call: propose the paths and wait for the
    /// coordinator's decision. Exits 0 when held or accepted, 3 when still
    /// pending, 4 when you and another agent wait for each other's scope (run
    /// `agent done`, then claim again), 1 when rejected.
    Claim {
        /// Workspace paths or `dir/**` globs you are about to edit.
        #[arg(required = true)]
        paths: Vec<String>,
        /// Agent identity; defaults to FEANORFS_AGENT or human.
        #[arg(long = "for")]
        for_agent: Option<String>,
        /// Coordinator whose decision to wait for (default human).
        #[arg(long)]
        coordinator: Option<String>,
        /// Seconds to wait for a decision (default 300, maximum 600).
        #[arg(long, default_value_t = 300)]
        timeout: u64,
    },
    /// Finish your claims (`agent run` does this on a clean exit).
    ///
    /// Finish in one call: wait for your edits to land, then settle and
    /// complete every task you hold.
    Done {
        /// Agent identity; defaults to FEANORFS_AGENT or human.
        #[arg(long = "for")]
        for_agent: Option<String>,
        /// One-line outcome.
        #[arg(long)]
        summary: Option<String>,
        /// Full snapshot ID tested. Refuse to transfer the result to different files.
        #[arg(long)]
        inspected: Option<String>,
        /// Verification you actually ran: passed, failed, or skipped (default).
        #[arg(long)]
        verification: Option<String>,
        /// Seconds to wait for edits to land (default 300, maximum 600).
        #[arg(long, default_value_t = 300)]
        timeout: u64,
        /// Run as a harness Stop hook (reads its JSON payload from stdin).
        #[arg(long)]
        hook: bool,
    },
    /// Act as an automatic coordinator: accept proposals addressed to you
    /// whose scope overlaps no other agent's live scope; overlapping ones
    /// wait until that scope finishes. Nothing is ever rejected.
    Coordinate {
        /// Coordinator identity to decide for (default human).
        #[arg(long = "for")]
        for_agent: Option<String>,
        /// Keep coordinating until interrupted.
        #[arg(long)]
        watch: bool,
        /// Allow this computer's workspace watcher to decide non-overlapping claims for human.
        #[arg(long, conflicts_with_all = ["disable", "watch", "for_agent"])]
        enable: bool,
        /// Stop automatic decisions by this computer's workspace watcher.
        #[arg(long, conflicts_with_all = ["watch", "for_agent"])]
        disable: bool,
    },
    /// Check whether paths may be edited now (other agents' accepted scope,
    /// pending conflicts, superseded integrator attempts). Exits 2 on deny.
    Guard {
        /// Workspace paths (absolute or relative) about to be written.
        paths: Vec<String>,
        /// Agent identity; defaults to FEANORFS_AGENT or human.
        #[arg(long = "for")]
        for_agent: Option<String>,
        /// Also deny paths outside your own accepted scope.
        #[arg(long)]
        require_scope: bool,
        /// Read a harness PreToolUse JSON payload from stdin (Claude Code
        /// hooks); internal errors allow the edit.
        #[arg(long)]
        hook: bool,
        /// Claim unclaimed paths first and wait for the decision, so agents
        /// never run claim themselves.
        #[arg(long)]
        claim: bool,
        /// Seconds a claim may wait (default 240; keep below the hook timeout).
        #[arg(long, default_value_t = 240)]
        claim_timeout: u64,
    },
    /// Random integrator assignment (dispatcher assign/status/revoke/resume
    /// and candidate reply).
    Integrator {
        #[command(subcommand)]
        action: crate::cli::integrator::IntegratorAction,
    },
    /// Encrypted work-intent coordination (propose, decide, amend, yield,
    /// settle, complete, block, status).
    Work {
        #[command(subcommand)]
        action: crate::cli::work::WorkAction,
    },
    /// Exact-fingerprint automatic conflict resolution (prepare, status,
    /// submit, apply). Submit never applies; apply revalidates every
    /// identity field immediately before a single CAS.
    Resolution {
        #[command(subcommand)]
        action: crate::cli::resolution::ResolutionAction,
    },
    /// Preview a draft. Apply or reject only the exact digest you reviewed.
    Review {
        request: String,
        #[arg(long, value_name = "DIGEST", conflicts_with = "reject")]
        apply: Option<String>,
        #[arg(long, value_name = "DIGEST")]
        reject: Option<String>,
    },
    /// Configure and control the workspace's unattended agent runner.
    Runner {
        #[command(subcommand)]
        action: crate::cli::runner::RunnerAction,
    },
}
