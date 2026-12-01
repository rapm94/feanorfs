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

## 2. Spawn one agent worktree per task

Worktrees live only on the remote host, so the laptop stays a normal checkout:

```bash
cd ~/work/app
feanorfs agent spawn api-fix
feanorfs agent spawn web-build
feanorfs agent status
```

`agent spawn` copies the shared folder into a private agent worktree. On macOS
the copy is APFS `clonefile`; on Linux/Windows it seeds top-level build caches
(`node_modules`, `.venv`, `.next`, `target`) with reflink (`FICLONE` on
Btrfs/XFS, `FSCTL_DUPLICATE_EXTENTS_TO_FILE` on ReFS). Seeding is fail-soft:
an unsupported filesystem removes the partial cache and skips it rather than
copying gigabytes. Set `FEANORFS_NO_SEED_CACHES=1` to disable it.

## 3. Announce the host capability

Capabilities are how the laptop routes work by role instead of hostname. The
announcement replaces the sender's complete set:

```bash
feanorfs agent capabilities --for api-fix --set rust-build --set linux
feanorfs agent capabilities          # roster: who advertises what
```

`cap:<capability>` resolves to exactly one agent and refuses to guess when
several advertise it.

## 4. Run the work

Interactive, for a one-off command:

```bash
feanorfs agent run api-fix --capability rust-build -- cargo test
```

Or configure the unattended runner once, then start it under the supervisor:

```bash
feanorfs agent runner setup api-fix -- cargo test
feanorfs agent runner start
feanorfs agent runner status
```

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
feanorfs agent send cap:rust-build --kind request \
  "Run cargo test --locked and report the failing test names"
feanorfs agent inbox --for human
feanorfs agent next --for human
```

The request is an encrypted `ffmsg1` signal tied to the current snapshot. It
wakes the runner; nothing is applied to your files until the agent's edits are
landed and the shared view advances.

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
