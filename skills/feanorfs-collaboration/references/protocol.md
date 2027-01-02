# FeanorFS agent signal protocol reference

Encrypted, low-volume coordination signals for coding agents sharing one FeanorFS
workspace. Signals are format-v3 snapshots with no file-tree changes; the hub
never sees plaintext routing, bodies, or workspace metadata.

For local activation rather than signal transport, use the
[Agent runner runbook](../../../docs/usage.md#agent-runner),
[local delivery sequence](../../../docs/agent-communication.md#local-runner-delivery),
and [CLI runner projection](../../../docs/agent-api.md#agent-runner-cli-only-current-projection).

## Envelope

A signal lives in `Snapshot.message` as an exact versioned discriminator
followed by canonical compact JSON:

```text
ffmsg1:{"to":"mac-test","kind":"request","body":"Run iOS simulator tests","about_snapshot":"<64-hex>","reply_to":null}
```

Fields derived from the enclosing snapshot are not duplicated in the payload:

- `message_id` = the signal snapshot ID (immutable);
- `from` = `Snapshot.author`;
- `created_at_ms` = `Snapshot.created_at_ms`.

The snapshot object, author, message, tree, and paths are encrypted. The hub
observes only ordinary ciphertext objects, sizes, manifests, head changes, and
timing.

## Message kinds

| Kind | Meaning | Expected follow-up |
|---|---|---|
| `request` | Ask another agent to perform bounded work against a snapshot | optional `status`; exactly one correlated `result` or `blocked` terminal |
| `status` | Short progress update | none |
| `result` | Final bounded outcome | requester consumes it |
| `blocked` | Final explanation of why the request cannot complete | requester decides next action |

FeanorFS validates the enum and transports the body; it never interprets
success, failure, task ownership, paths, or content semantics.

## Validation

- `from`/`to` are FeanorFS agent names; `to="*"` is the only broadcast form.
- Sender defaults to `FEANORFS_AGENT`, then `human`, unless an embedding
  supplies an explicit validated sender.
- `body` is non-empty UTF-8 after trimming, at most 8 KiB.
- `about_snapshot` defaults to the head observed when sending starts and must
  be a full reachable snapshot ID.
- `reply_to`, when present, must be a full reachable `ffmsg1` signal snapshot
  ID.
- Signal-only descendants retain their parent's file-tree root, so a newer head
  ID alone does not mean the requested files changed. A reply about a genuinely
  different inspected file tree uses that actual snapshot as `about_snapshot`,
  links the original request with `reply_to`, and names the requested and
  inspected snapshots in its body. It must not imply that an untested snapshot
  was verified.
- Unknown snapshot messages remain ordinary history messages; malformed
  `ffmsg1` payloads are ignored by typed inbox reads but stay visible in raw
  history.

## Send semantics

Sending is append-only through the workspace-head compare-and-swap. Every CAS
retry reloads the latest head and reuses that head's tree root, so a retry can
never roll back visible files. `about_snapshot` stays fixed at the caller's
choice even if the head advances concurrently. A successful send returns only
after the encrypted snapshot object, reachability manifest, and head swap
succeed.

## Inbox semantics

- Read-only and redelivery-safe; reading never publishes acknowledgements.
- Returns only messages addressed to the recipient or broadcast to `*`.
- `cursor` is the workspace head observed by the read; pass it back as `after`
  to read the graph delta (reachable snapshots not reachable from the cursor).
- Results are deduplicated by signal snapshot ID; ordering is display-only.
- Traversal scans at most 10 000 snapshots per call; an unreachable cursor,
  exhausted scan, or result-limit overflow sets `cursor_reset=true` and
  returns a bounded recent view — the caller may have missed older signals.

## Configured local runner

This is the short delivery rule, not a second lifecycle or JSON reference.

- Admit direct requests and winning `ffqueue1` pickups for registered tasks.
  Only the local winner projects a pickup as direct. Ignore ordinary
  broadcasts, duplicate requests and completed IDs.
- The queue matches all filters against one approved local profile. Keep the
  original ID through pickup, acknowledgement, terminal reply and recovery.
  On `resume: true`, verify the saved checkpoint or block without inference.
- Invoke only the operator-configured fixed local command, one request at a
  time. Require one terminal `result` or `blocked` to the requester with
  `reply_to` set to the request ID and `about_snapshot` set to the snapshot
  actually inspected; `status` is optional. This child contract is not an
  exactly-once transport guarantee.
- Observe that correlated terminal before completion. For known child or
  invocation failures, attempt a generic correlated `blocked` fallback.
- Stop for attention on `cursor_reset`, `pending_overflow`,
  `ambiguous_execution`, `delivery_unknown`, or `preparation_failed`.
  `preparation_failed` means local refresh/preparation failed before launch;
  preserve the pending request for inspection and explicit discard/reset. Do
  not replay any attention state; follow the linked operator runbook.
- Own the complete child tree: Unix/macOS uses a fresh process group with
  bounded TERM/KILL teardown; Windows creates children suspended, adopts and
  verifies a private kill-on-close Job Object, then resumes them. Timeout,
  cancellation, and direct-child exit tear down descendants. A supervised
  stop waits for a durable workspace-specific registry acknowledgement bound
  to the supervisor's exact native process identity when authority exists; a
  fresh disabled/unregistered stop with no supervisor authority skips an
  impossible acknowledgement, while stale authority fails closed.

## CLI

```text
feanorfs agent send <recipient> --kind <request|status|result|blocked> [options] <body>
  --about <snapshot-id>      Snapshot the request/result concerns; defaults to current head
  --reply-to <message-id>    Signal snapshot being answered
  --from <agent-name>        Explicit sender; otherwise FEANORFS_AGENT or human

feanorfs agent workers [--request <id> [--wait <seconds>]]
feanorfs agent queue [<task> [<description>]] [--to <worker>] [--require <capability>]
  --harness <name> --coding-agent <role> --model <id>   Optional exact filters
  --path <relative-file>     Repeat for each requested file
  --cancel <id>              Only for an unclaimed request, without a task

feanorfs agent inbox [options]
  --for <agent-name>         Recipient; defaults to FEANORFS_AGENT or human
  --after <head-id>          Previous inbox cursor
  --limit <n>                Bounded result count; default 50, maximum 1000
```

Global `--json` emits `AgentSendResult` and `AgentInboxResult`.

## MCP

`feanorfs mcp` lists 17 compact tools: `status` (sync state plus the
unified lifecycle and `next_actions`), `send`, `inbox`, the `op`-routed
`agent`, `work`, `conflicts`, `resolve`, `integrator`, and `history`, plus
read-only peer, fleet, and disk visibility (`peer_status`, `peer_ls`,
`peer_find`, `peer_grep`, `peer_cat`, `peer_diff`, `flow`, and `disk`).

- `send(from?, to, kind, body, about_snapshot?, about_workspace?, reply_to?)`
- `inbox(for?, after?, limit?)`

The legacy per-operation names (`agent_send`, `agent_inbox`, …) stay callable
through `tools/call`; `tools/list` always exposes the 17 compact tools. Tool
descriptions explain
that all workspace participants can read messages, identity is advisory, and
requests/results should carry exact snapshot context.

## Events

The NDJSON `events` stream emits one `agent_message` wakeup record per new
signal with `message_id`, `from`, `to`, `kind`, and `about_snapshot` — never
the body. Normal bounded delivery may redeliver and is deduplicated through a
bounded in-process ID cache. When cursor reset or bounded overflow may have
missed older wakeups, the stream first emits this metadata-only record before
the bounded wakeups returned by that poll:

```json
{"event":"agent_message_cursor_reset","cursor":"<observed-workspace-head>","cursor_reset":true}
```

On this event, do not infer complete delivery. Immediately reread the typed
inbox without the stale `--after` cursor, reconcile the bounded recent view,
and replace the stored cursor with the inbox result. An authorized
orchestrator also calls `agent inbox` for each ordinary wakeup's typed message.

Active agents (continuous reconciliation) also project metadata-only
lifecycle records — `agent_reconcile_started`, `agent_reconciled` (with the
settled snapshot), `agent_reconcile_deferred`, and `agent_reconcile_attention`.
Head-change wakeups ride the same bounded head observer as the watcher and
runner; on old hubs the periodic window is the recovery backstop. While
active, an agent must not run `sync`/`land`/`refresh` itself: it waits for
`agent status` to expose a settled snapshot before a terminal `result`, and
stops on `needs_attention` or cursor reset.
## Safety

- Routing is not an access-control boundary; sender attribution is not
  cryptographically signed in v1.
- Never send credentials, recovery kits, pairing codes, `.env` values, or
  secrets intended for fewer than all workspace participants.
- Signals are coordination checkpoints, not chat, token streams, or build logs.
- Signals are passive transport; use an external events/polling orchestrator
  or the explicitly configured local runner described above for activation.
  Neither a signal nor this reference wakes an inactive model or process.

## `ffint1` integrator profiles

Assignment coordination reuses the four `ffmsg1` kinds; the body carries a
versioned `ffint1:` profile. Assignment = `request`; acceptance = `status`;
terminal outcome = `result` (digest) or `blocked`.

```text
ffint1:{"type":"assignment","assignment_id":"<32-hex>","attempt":0,"selected":"agent-b","about_snapshot":"<64-hex>","roster_fingerprint":"<64-hex>","neutral_integrator":true,"task":"Integrate parser implementation and tests"}
```

```text
ffint1:{"type":"accepted","assignment_id":"<32-hex>","attempt":0,"about_snapshot":"<64-hex>"}
```

```text
ffint1:{"type":"result","assignment_id":"<32-hex>","attempt":0,"about_snapshot":"<64-hex>","digest":{"assignment_id":"<32-hex>","integrator":"agent-b","about_snapshot":"<64-hex>","inspected_snapshot":"<64-hex>","state":"completed","landed_paths":12,"resolved_conflicts":3,"remaining_conflicts":0,"verification":{"status":"passed","summary":"84 tests passed","policy_version":0,"input_hashes":[],"checks":[]},"outcome":"Integrated parser implementation and tests.","risks":[],"decision_required":null}}
```

```text
ffint1:{"type":"blocked","assignment_id":"<32-hex>","attempt":0,"about_snapshot":"<64-hex>","reason":"Missing iOS toolchain"}
```

Selection is `BLAKE3("feanorfs-integrator-selection-v1" ‖ len(workspace_id) ‖
workspace_id ‖ about_snapshot ‖ assignment_id ‖ selection_nonce ‖
roster_fingerprint ‖ len(agent_name) ‖ agent_name)` (every variable-width
value length-prefixed; ascending 32-byte score, agent-name tie-break).
`roster_fingerprint` = Blake3 of the canonical JSON array of the sorted final
pool. Only the dispatcher draws; terminal replies reference the assignment
request via `reply_to`. Unknown `ffint` versions remain ordinary message text.

Candidates never write these profiles by hand: `feanorfs agent integrator
reply accept|result|blocked` builds them from the observed offer and refuses
a superseded attempt.

## Coordination procedures

`feanorfs agent next` turns the rules below into prefilled actions; they are
listed here so an agent can reason about edge cases.

### Work intent (`ffwork1`): scope before mutation

- Propose before editing a scope others may touch (`feanorfs agent work
  propose`); paths are exact canonical paths or `dir/**` globs, sorted and
  unique. A proposal is `proposed`, never accepted, until the reducer observes
  a decision from the named coordinator (default `human`). Silence and
  timeouts never imply acceptance or yield.
- Re-propose with a higher `--sequence` after a rejection. Change accepted
  scope only through `feanorfs agent work amend`; hand overlap back with
  `feanorfs agent work yield`. Never edit outside accepted scope.
- Finish with `feanorfs agent work settle --inspected <snapshot>` (evidence
  names the snapshot actually inspected), then `feanorfs agent work complete`
  or `feanorfs agent work block`, each referencing the exact intent id.
- Ownership comes from causal references and observed decisions, never from
  clocks. A `projection_incomplete` result means acceptance is not provable.

### Integrator (`ffint1`): one temporary integrator per batch

- Act only when the newest open offer selects you. Verify the requested file
  tree, then `feanorfs agent integrator reply accept`.
- Work in an isolated agent workspace; `feanorfs conflicts materialize`
  writes encrypted legs read-only under private state without moving the head.
- Reconcile only when every leg is available, intents are compatible, and
  verification passes; apply through `feanorfs conflicts keep <path> --file
  <reconciled>` (or `--local`/`--cloud`/`--both`).
- Send exactly one terminal: `feanorfs agent integrator reply result` with the
  outcome and verification, or `feanorfs agent integrator reply blocked`.
- A newer attempt offered to another candidate supersedes you: stop. The
  guard denies your edits and the reply command refuses to publish.

### Resolution (`ffres1`): last resort after scoping

- `feanorfs agent resolution prepare <path> --reason exhausted|violated
  --detail <text>` only for a real current fingerprinted conflict whose
  prevention failed. Prepare is read-only and designates the owner. Legacy
  path-only conflicts stay on manual `feanorfs conflicts keep`.
- The owner writes the candidate only to the job's create-new destination
  (`feanorfs agent resolution put`), submits one validated result
  (`feanorfs agent resolution submit`; submission never applies), and
  publishes with `feanorfs agent resolution apply`, which revalidates every
  identity field before one compare-and-swap. A typed stale outcome means the
  conflict survived unchanged: re-inspect and re-prepare, never retry blindly.
- `requires_human` carries exactly one bounded question and one typed reason.
  Humans answer with `feanorfs agent resolution answer` (bound to the
  reviewed question generation), retry publication with `feanorfs agent
  resolution publish-answer`, or `feanorfs agent resolution defer`.
- Status (`feanorfs agent resolution status`, `feanorfs agent resolution
  protocol-status`) is metadata only: ids, states, counts. Cross-machine
  profiles are published with `feanorfs agent resolution assign`, `reply`,
  and `revoke`.
