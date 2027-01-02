# Remote offload runbook

Keep the laptop checkout clean and run parallel agent worktrees on a remote
Linux host. FeanorFS mirrors the working folder; it transports snapshots and
never merges file content, and agent workspaces isolate data, not processes.
See [threat-model.md](threat-model.md) for the security boundary.

## 1. Share the workspace

On the laptop, from the checkout you want to keep clean:

```bash
feanorfs start ~/projects/app
feanorfs pair                       # one-time join capability (fnp1-… / fnp2-…)
```

On the remote Linux host, install `feanorfs`, then join the same folder:

```bash
feanorfs start fnp1-… ~/work/app
feanorfs status                     # initial sync complete, head reachable
```

Use the long `fnp2-…` capability when the host is off the LAN. `start` keeps
the folder's workspace ID, key, refs, and history; run it from the mirror on
both machines.

## 2. Prepare an unattended runner

A one-off `agent run` creates a missing worktree automatically. For a configured
runner, prepare its worktree on the remote host first.

```bash
cd ~/work/app
feanorfs agent spawn api-fix
feanorfs agent status
```

`agent spawn` copies the shared folder into a private agent worktree. On macOS
the copy is APFS `clonefile`; on Linux/Windows it seeds top-level build caches
(`node_modules`, `.venv`, `.next`, `target`) with reflink (`FICLONE` on
Btrfs/XFS, `FSCTL_DUPLICATE_EXTENTS_TO_FILE` on ReFS). Seeding is fail-soft:
an unsupported filesystem removes the partial cache and skips it rather than
copying gigabytes. Set `FEANORFS_NO_SEED_CACHES=1` to disable it.

## 3. Announce the host capability

For a persistent worker, skip the manual announcement and configure
`--capability` in step 4. For interactive work the following command
replaces the sender's complete set.

```bash
feanorfs agent capabilities --for api-fix --set rust-build --set linux
feanorfs agent capabilities          # roster: who advertises what
```

`cap:<capability>` resolves to exactly one agent and refuses to guess when
several advertise it.

## 4. Run the work

Interactive, for a one-off command:

```bash
feanorfs agent run api-fix --verify -- cargo test --locked
```

Or configure the unattended runner once, then start it under the supervisor:

```bash
feanorfs agent runner setup api-fix --capability rust-build --capability linux --task "check=Run the locked test suite" --verify -- cargo test --locked
feanorfs agent runner start
feanorfs agent runner status
```

`--verify` runs the locally configured command on selected inputs from the
requested snapshot. It ignores the request text and reports only a generic
correlated result or block. Without this flag the command is a protocol
adapter that must read a request on stdin and send its own reply.
Use a trusted host and command. A project build can execute code as the host user.

The runner stays disabled until `setup` is followed by `start`; `start`
registers it with the workspace supervisor. `agent run` and an enabled runner
are the only activators of continuous reconciliation.

### Optional: one shared Cargo target directory

Agent builds are isolated by default. To reuse the shared checkout's
`target/` across interactive `agent run` children on a Cargo workspace:

```bash
FEANORFS_SHARED_BUILD_CACHE=1 feanorfs agent run api-fix -- cargo test
```

Only affirmative values (`1`, `true`, `yes`) count, the folder must contain
`Cargo.toml`, and an explicit `CARGO_TARGET_DIR` always wins. Leave it unset
for fully isolated agent builds.

## 5. Send work from the laptop

```bash
feanorfs agent workers
feanorfs agent send live:rust-build --kind request "Check this snapshot"
feanorfs agent workers --request <full-request-id> --wait 120
```

Discovery, dispatch, status and results travel through FeanorFS. The
requester needs no SSH session. `live:` requires one idle response within
three seconds. For delivery after a restart or reconnection, send to
`cap:rust-build` or the explicit name instead. Choose one delivery strategy
per task. When a wait expires, follow the original ID again. A request
interrupted during execution can require inspection on the worker.

The request is an encrypted `ffmsg1` signal tied to the current snapshot. It
wakes the enabled runner. Build products from a verification check are discarded.
Inspect the correlated reply and its full `about_snapshot` before using it.

### Shared queue

In the shared folder, discover the tasks that each operator enabled. Use one
submission per job. These commands illustrate independent requests.

```bash
feanorfs agent workers
feanorfs agent queue check --wait 120
feanorfs agent queue check --require linux
feanorfs agent queue check --to api-fix
feanorfs agent queue
feanorfs agent queue --cancel <waiting-request-id>
```

Workers compete for eligible tasks through the encrypted workspace head.
The first successful conditional pickup owns that request. A named target
can be offline. Until pickup the original sender can cancel. After pickup
inspect the original ID, even if a machine disappears. Check the worker's
local `agent runner status` for [recovery](usage.md#agent-runner).

For native drafts, run `feanorfs agent runner init NAME --opencode` locally
on each authorized worker, then follow the [native review workflow](usage.md#agent-runner).
For existing files, explicitly authorize sharing each reviewed version with the
remote model by adding `--edit-path FILE` to init. Use `agent queue edit` to
request changes in a private copy and `agent queue code` to draft new files.
Inspect the completed result with `feanorfs agent review ID` before applying.

For other profiles, the operator can configure a trusted adapter that
understands the [runner invocation](agent-api.md#child-invocation-and-terminal-reply).
This example assumes the adapter supports both profiles and is already
installed outside the mirror. Register only the profiles authorized here.

```bash
feanorfs agent runner setup api-fix --capability linux \
  --task "code=Implement a change in the requested files" \
  --profile code=opencode:default:opencode-go/deepseek-v4.1-flash \
  --profile code=codex:default:codex-model-id \
  -- /absolute/path/to/trusted-adapter
feanorfs agent runner start
```

Replace `codex-model-id` with a supported local model ID. A Claude Code host
could offer `--profile code=claude-code:default:sonnet` alone. Other computers
do not need that harness. An installed executable or a signed-in account alone
never advertises a profile.

```bash
feanorfs agent queue code "Write a Rust path parser" --path src/parser.rs --harness codex --wait 120
feanorfs agent queue code "Write a Rust range helper" --path src/ranges.rs --coding-agent default --model opencode-go/deepseek-v4.1-flash
```

`--to` selects the worker. `--coding-agent` selects the role inside the harness.
`--model` (alias `--llm`) is an exact ID. All supplied filters must match the
same profile. Without filters, the winning worker uses its first local profile.
No match leaves the request queued. FeanorFS never installs a missing tool,
substitutes a different model after failure, or transports provider credentials.
Use a trusted workspace. The adapter controls access to files, tools and paid
accounts. For the [Mac and Fedora trial](../eval/README.md#shared-worker-pool),
one native CLI command configures and starts each worker. Queue Rust
drafts with `--require rustfmt`. Review the changes before authorizing
`test-common` on either machine. A draft result alone says nothing about
whether Cargo passed.

## 6. Observe and resolve

```bash
feanorfs agent next                  # in-flight work and the next command
feanorfs agent status api-fix        # agent-local diff
feanorfs conflicts                   # pending overlaps, if any
```

Clean edits land automatically and untouched remote paths refresh into other
agents. Overlapping edits pause automatic mutation and surface
`.original`/`.local`/`.cloud` legs in private state. Resolve explicitly:

```bash
feanorfs conflicts keep <path> --local
# or --cloud, --both, --file <reconciled>
```

FeanorFS never auto-merges and never chooses a winner. It also does not
sandbox the child process: agent workspaces isolate data, not processes.

## 7. Clean up

```bash
feanorfs agent runner stop
feanorfs agent runner remove --discard-pending
feanorfs agent clean api-fix         # after its work is landed
```

`clean` removes the agent worktree, base ref, and runtime cache together and
refuses while that agent still has a configured runner. Retain conflicted or
unlanded worktrees until they are resolved.
