# Multi-agent evaluation

Measure how often agents finish shared work, preserve the expected edits
and pass acceptance tests without human intervention. Each simulated machine
uses a separate checkout and local profile on one host.

`run.py` runs each scenario three ways and prints one JSON line per run:

| Mode | Setup |
|---|---|
| `feanorfs` | Each machine gets its own `FEANORFS_HOME` and Git clone; one HTTP hub connects them; agents run under `feanorfs agent run`; the product's `agent coordinate` accepts scope for `human` when it overlaps no other agent's live scope. |
| `worktrees` | The same agents work on separate branches in Git worktrees, merged afterwards. A merge that conflicts is dropped. Baseline for comparison. |
| `worktrees-resolve` | As `worktrees`, but one more agent is asked to finish each merge that conflicts. It gets the conflicted paths, the task of the branch being merged, and the tasks already merged. A merge it leaves with conflict markers, or fails on, is dropped. |

`worktrees-resolve` is the baseline to beat: it is what someone running agents
without FeanorFS would do about a conflict. A merge that is clean but wrong
starts no resolver.

Metrics:

| Field | Meaning |
|---|---|
| `human_interruptions` | Unresolved conflicts (feanorfs); merge conflicts (worktrees); merges the resolver did not finish (worktrees-resolve) |
| `coordinator_decisions` | Scope decisions made automatically by `agent coordinate` (feanorfs) |
| `conflicts` | Pending FeanorFS conflicts after the run, or merges that conflicted, resolved or not |
| `missing_expectations` (legacy `lost_edits`) | `expect` strings missing from the final tree, plus `expect_absent` strings (an undone deletion or rename) still there |
| `tests_pass` | Scenario `verify` command in the final tree |
| `guard_blocks` | Times an agent's `agent guard` check refused a write |
| `tokens` | Summed from agent JSON output (`tokens`, or `usage.*tokens`) |
| `cost_usd` | Summed `total_cost_usd` from agent JSON output (real agents) |
| `wall_seconds` | End to end, including setup |
| `aborted_merges` | Git merges aborted by harness policy. The unmerged branch remains recoverable. |
| `converged` | All FeanorFS mirrors agree on regular file paths, executable bits and bytes before tests are added. |
| `verified_tasks` | One per scenario only if acceptance passed with convergence, no missing expectations, conflicts, failed agents or human interventions. |
| `verified_tasks_per_hour` | Verified tasks divided by elapsed hours. This is a scripted throughput measure. |

The scripted agent re-reads conditional edits after the guard returns,
including a successful guard that waited for scope. If the selected file
changes, the agent must claim that file before writing.

The semantic-conflict fixture must fail its acceptance check. A correct detection
passes the harness gate and earns zero verified tasks. A Git abort is a missing
integration in the final tree. It does not show irreversible loss of data.

## Run

```bash
cargo build --bin feanorfs
python3 -m unittest discover -s eval -p 'test_*.py'       # scoring and guard behavior
python3 eval/check_scenarios.py                            # scenarios only; no FeanorFS
python3 eval/run.py eval/scenarios/overlap.json            # one scenario, every mode, scripted
python3 eval/run.py eval/scenarios --repeat 3 --jobs 4     # all scenarios, four runs at a time
python3 eval/run.py eval/scenarios/disjoint.json --mode feanorfs --keep
python3 eval/scale.py --agents 2 4 8 16 32 --repeat 3
```

`--mode` picks one mode; repeat it for more. The default is all three. Source trials with `--dogfood` run only in FeanorFS mode.

`scale.py` generates disjoint edits with one isolated home and watcher per
agent against a single loopback hub. It checks every requested file. Record
host, binary profile, worker count and concurrent load alongside the results.
These simulated machines do not measure LAN or cross-NAT behavior.

`run.py` takes scenario files or directories. Runs happen in a fixed order
(repeat, then scenario, then mode); nothing is shuffled. With more than one
scenario or `--repeat`, a table on stderr gives, per scenario and mode, the
number of finished runs, how many missed expectations, had conflicts, failed tests, or
had a failed agent, and the median (min..max) of wall seconds, tokens, and
cost. Stdout stays one JSON object per run. A run the harness could not finish
has an `error` field, counts only under `errors`, and fails the exit status in
every mode.

`--jobs N` runs independent scenarios side by side, each with its own hub,
port, and temporary state. Runs then compete for CPU, so compare
`wall_seconds` only between runs made with `--jobs 1`.

The exit status is non-zero when any agent fails, a FeanorFS run ends with
conflicts, missing expectations, divergent mirrors or failing tests, or a run
was skipped for cost. A
`semantic_conflict` scenario is the exception: its scripted FeanorFS run must
fail its tests (and lose nothing), and a real-agent run is not gated on them.
The worktree baselines fail the run only when an agent, a resolver, or the
harness does: their conflicts and lost edits are the comparison. The scripted
resolver is the exception: it can finish every merge, so an unfinished merge or
a lost edit fails the run. In every mode real agents run side by side;
resolvers run one at a time, after them.
Main-branch CI (`agent-eval` job) runs `check_scenarios.py`, then every
scenario with scripted agents, and uploads the JSON report.

## Two-host messaging

Run `python3 -B eval/two_host.py --local --bin "$PWD/target/debug/feanorfs"`
to exercise the worker on one computer. For a second computer with Python 3,
a trusted SSH host key and the FeanorFS CLI available, use the following.

```sh
python3 -B eval/two_host.py --bin "$PWD/target/debug/feanorfs" --ssh user@host
```

By default SSH forwards a private loopback port. To test the actual network
path, add `--direct-ip "$(tailscale ip -4)"` on a host with a Tailscale IPv4
address. The temporary native TLS hub then listens only on that address.
SSH starts the fixed worker and supplies its ephemeral workspace invite over
stdin. Use `--remote-bin /absolute/path/to/feanorfs` if the noninteractive
SSH session cannot resolve the executable, and `--known-hosts PATH` for a
separate trusted host file.

Only an explicit `--ssh` run starts a worker on another host. The two private profiles
exchange synthetic files and encrypted requests.
The first request targets the worker directly. The second uses its advertised
`linux-check` capability after one input changes and another disappears.
The coordinator checks both result files, reply IDs, inbox cursors and
conflicts. The worker only computes checksums. It cannot run commands
supplied by a message. The names `mac` and `fedora` are fixture identities,
including on a single computer.

## Develop FeanorFS with FeanorFS

Use `--dogfood` with a trusted task file and a binary built from the revision under test. The mode stages the checkout, including dirty tracked files and executable intent, in a private directory. Add each reviewed new file with `--include PATH`. Git supplies names only. Ignored files, Git history, other worktrees and unselected untracked files stay out. Review tracked files and the agent's provider before starting. This selection is specific to the evaluator. Normal FeanorFS mirrors include gitignored files.

`--opencode` starts a standalone OpenCode v2 session per agent using the existing account database. It gives each session a separate configuration with literal file permissions for `scope`, the claim command and the scenario's `check_commands`. Use trusted scenarios only. The model uses provider quota. Each run must finish with at least one confirmed claim per agent. Controller JSON is in `agent-<name>.out` and OpenCode JSONL in `agent-<name>.err`. Step counters include input, output, reasoning and cache reads and writes. A zero reported price can reflect a subscription.

1. List essential inputs in `requires`. Missing files stop the run before model use. The first machine publishes the selected files through a disposable loopback hub. Every other machine starts empty. Before launching agents, the evaluator compares every file path, byte digest and executable bit with the staged origin. Check `source_files` and `untracked_excluded` against your selection.
2. Each agent runs in its own worktree. A temporary coordinator accepts disjoint claims. No login service is installed. Agents and checks run with the user's OS permissions. [Threat model](../docs/threat-model.md).
3. Use at least two machine names. List **all and only** expected changed files in `expect` or `expect_absent`. Each list contains strings to require or forbid. Supply `verify_argv` as a fixed, trusted command array instead of fixture files or shell verification. The checker runs through `agent run --verify` on a filtered snapshot after both mirrors agree. Check commands must keep generated artifacts outside the source tree.
4. Require `verified_tasks: 1` and a `verified_snapshot`. An early watcher exit fails the trial even when a final one-shot sync could catch up. Inspect the retained directory printed on stderr, including `origin/`, each `machine-*/`, agent logs and `watcher-*.out` and `watcher-*.err`. Compare with `git diff --no-index origin machine-left` in that directory. Review before applying any changes to your original checkout. Keep private profiles, hub state and logs local. The evaluator stops its own processes and never copies changes back.

## Real agents

`--agent-cmd` replaces the scripted agent with any harness; `{prompt}`,
`{name}`, `{machine}`, and `{settings}` are substituted and shell-quoted. In
`feanorfs` mode the prompt tells the agent to `agent claim` before editing
(`agent run` finishes the claim when the agent exits), and `feanorfs` on the
agent's `PATH` is the binary under test. With `--hooks`, agents instead get the bare task and a
settings file (`{settings}`) whose PreToolUse hook claims before every write
and whose Stop hook runs `agent done`, so they spend no turns on
coordination. In the `worktrees` modes the prompt is the bare task (or the merge
to finish) and `{settings}` is an empty file. For example, with Claude Code:

```bash
# Hooks: the protocol runs in Claude Code hooks, not in agent turns.
python3 eval/run.py eval/scenarios/overlap.json --timeout 900 --hooks \
  --agent-cmd "claude -p {prompt} --output-format json --settings {settings} --setting-sources project --strict-mcp-config --permission-mode acceptEdits --allowedTools 'Bash(python3 -m unittest:*)'"

# No hooks: the agent runs `agent claim`; `agent run` finishes on exit.
python3 eval/run.py eval/scenarios/overlap.json --timeout 900 \
  --agent-cmd "claude -p {prompt} --output-format json --setting-sources project --strict-mcp-config --permission-mode acceptEdits --allowedTools 'Bash(feanorfs:*)' 'Bash(python3 -m unittest:*)'"

# Codex: loopback network reaches the eval hub.
python3 eval/run.py eval/scenarios/overlap.json --timeout 900 --keep \
  --agent-cmd "codex exec --json --ephemeral --ignore-user-config --disable shell_snapshot --skip-git-repo-check -s workspace-write -c sandbox_workspace_write.network_access=true {prompt}"
```

With `--hooks`, `{codex_hooks}` expands to Codex `-c` flags that define the
same claiming guard and Stop hook for one session and trust exactly them
(Codex records trust as a sha256 of each hook's normalized identity); outside
`--hooks` and in the worktrees modes it expands to nothing:

```bash
python3 eval/run.py eval/scenarios/overlap.json --timeout 900 --hooks \
  --agent-cmd "codex exec --json --ephemeral --ignore-user-config --enable hooks --disable shell_snapshot --skip-git-repo-check -s workspace-write -c sandbox_workspace_write.network_access=true {codex_hooks} {prompt}"
```

Codex runs commands in a login shell and, with `shell_snapshot`, replays
your interactive shell's `PATH`, which can put an older installed `feanorfs`
ahead of the binary under test; `--disable shell_snapshot` prevents that.
Codex still loads your global `AGENTS.md` and user-scope skills (including an
installed `feanorfs-collaboration` copy), so refresh that copy with
`feanorfs integrate` before measuring. Codex signed in with ChatGPT reports
no price: compare `tokens` (input plus output; cached input counted once).

`--setting-sources project --strict-mcp-config` keeps your personal hooks,
command rewriters, and MCP servers out of the agents, so runs are comparable.
Keep `--allowedTools` last: it takes several values. Real runs call a model
and cost money; they are not part of CI. With `--keep`, each agent's output
stays in `agent-<name>.out`/`.err` under the kept directory.

## Claims in opposite order

Two agents that each hold a file and then claim the other's file cannot both
wait. FeanorFS tells the one whose name sorts last that its claim is
deadlocked; it runs `agent done` and claims the rest again, and the other gets
its turn. `claim-opposite-order` covers this: a run that met the cycle reports
`guard_blocks` 1. FeanorFS 0.12.1 let both wait until their claims timed out.

It works only if the agent does what the message says. A real agent under
`--hooks` reads it as the reason a write was refused, and needs permission to
run `feanorfs agent done` (`--allowedTools 'Bash(feanorfs:*)'` for Claude
Code); this has been run with scripted agents only.

## Full real-agent run

This costs money and has not been run with repeats, and `worktrees-resolve` has
never been run with a real model. Every scenario, FeanorFS against
`worktrees-resolve`, three times, is about $29: 111 agent runs a mode at the
prices in the [acceptance evidence](../docs/acceptance-evidence.md), plus about
18 resolver runs assumed to cost the same. Plain `worktrees` is left out to save
about $13: `conflicts` in `worktrees-resolve` already counts the merges it would
have dropped.

```bash
cargo build --release --bin feanorfs
python3 eval/run.py eval/scenarios --bin target/release/feanorfs \
  --mode feanorfs --mode worktrees-resolve --repeat 3 --jobs 1 --timeout 900 --hooks --keep --max-cost-usd 40 \
  --agent-cmd "claude -p {prompt} --output-format json --settings {settings} --setting-sources project --strict-mcp-config --permission-mode acceptEdits --allowedTools 'Bash(feanorfs:*)' 'Bash(python3 -m unittest:*)' 'Bash(python3 -m doctest:*)'" \
  | tee eval-real.jsonl
```

`--max-cost-usd` starts no further real-agent run once the reported total
reaches the limit and lists what was not run; runs already started finish
(up to `--jobs`). It counts what an agent reported even when its run then failed, but it
only sees reported cost: a harness that reports no price (Codex with ChatGPT
sign-in) or an agent killed before it reports counts as $0.

## Scenarios

`scenarios/*.json` define the fixture `files`, per-agent `name`, `machine`,
`scope` (claimed by scripted agents), `prompt` (real agents), and `edits`
(scripted agents), the `expect` and `expect_absent` strings, and a `verify`
command. `verify_files` are written only when `verify` runs, so agents never
see the checks. Edits are `write`, `insert_after` (an exact line), or
`replace`; `first_of` lists alternatives, and the scripted agent takes the
first that fits the files at its turn (`when` names text that must be
present), standing in for an agent that reads before it writes. That is the
only way a scripted agent adapts: it shows that a later turn *can* see the
earlier one, not that a real model will use what it sees.

The scripted resolver works the same way: it makes the branch's edits again on
top of what is already merged. So with scripted agents `worktrees-resolve` keeps
every edit by design, as FeanorFS does. That proves the harness; only real
agents can show which of the two is better.

A scripted agent claims its whole `scope` in one call, which is kinder to
FeanorFS than a real agent claiming file by file. A write outside `scope` is
claimed when it happens, and `"scope": []` claims every file at its first
write, as `--hooks` does: `claim-per-file`, `claim-opposite-order`,
`rename-callers`, `shared-registry`, and `three-way` work that way. Told that a
claim is deadlocked, it runs `agent done` and claims its remaining paths in one
call.

Add scenarios that reflect real collaboration patterns, keep each one small
enough for a real agent to finish in a few minutes, and run
`check_scenarios.py`: it proves that turns in any order pass and that
dropping any agent or edit is caught. "Expected" below is for scripted
agents; "keeps all" means no lost edit and passing tests. `worktrees-resolve`
matches the worktrees column, except that every "conflict" row keeps all.

| Scenario | Shape | Agents | Expected: worktrees | Expected: FeanorFS |
|---|---|---|---|---|
| `overlap` | adjacent inserts at one line | 2 | conflict, loses an edit | keeps all |
| `claim-per-file` | two files claimed one at a time | 2 | keeps all, cheaper | keeps all |
| `claim-opposite-order` | two files claimed in opposite order | 2 | keeps all, cheaper | keeps all, after one deadlocked claim |
| `disjoint` | two directories | 2 | keeps all, cheaper | keeps all |
| `polyrepo-flow` | DTO field through three repo slices | 3 | keeps all, cheaper | keeps all |
| `same-function` | both change one signature | 2 | conflict, loses an edit | keeps all |
| `shared-registry` | both register in one list | 2 | conflict, loses an edit | keeps all |
| `import-block` | both add imports | 2 | conflict, loses an edit | keeps all |
| `rename-callers` | rename, plus a new caller in a shared file | 2 | clean merge, **tests fail** | keeps all |
| `move-function` | move a function another agent fixes | 2 | conflict, loses the fix | keeps all |
| `semantic-units` | changed contract, new caller in another file | 2 | clean merge, **tests fail** | **tests fail too** |
| `three-way` | pairwise overlapping scopes | 3 | conflict, loses an edit | keeps all |
| `independent-modules` | nothing shared | 3 | keeps all, cheaper | keeps all |
| `large-file` | distant edits, one 30-function file | 2 | keeps all, faster | keeps all, in turns |
| `delete-vs-edit` | delete one function, fix another | 2 | keeps all, faster | keeps all, in turns |
| `docs-and-code` | README doctest plus the function | 2 | keeps all, cheaper | keeps all |
| `test-and-impl` | implementation and tests in separate files | 2 | keeps all, cheaper | keeps all |

## Shared worker pool

Use a dedicated format-v3 mirror joined on both machines. Install the same
FeanorFS build outside the mirror and run the commands below from the
mirror root. Workers and their supervisor use the CLI directly. No Python
interpreter, adapter installation or SSH session is needed to dispatch jobs.
Only use trusted participants. A workspace member can submit a task to an
enabled worker, including one that spends model quota.

### Install a worker

On Fedora run `feanorfs agent runner init fedora`. On the Mac run
`feanorfs agent runner init mac`. Each command creates a missing agent,
registers the local task catalog and starts supervision. Confirm both hosts
answer discovery. Use the same names on subsequent setup runs. A repeat
replaces the full option set on an idle worker.

For a first offline check, create a small `paths.tsv` fixture in a fresh
mirror with one expected boolean and one path per line, separated by a tab.
Wait for sync before submitting.

```sh
printf '1\tsrc/main.rs\n0\t../escape\n' > paths.tsv
feanorfs agent workers
feanorfs agent queue check-paths --to fedora --wait 60
feanorfs agent queue check-paths --require macos --wait 60
feanorfs agent queue check-paths --wait 60
```

Omit filters for the shared pool. The first successful conditional pickup
wins. If waiting expires, follow the original ID with
`feanorfs agent workers --request ID --wait 60`. Cancel unpicked work with
`feanorfs agent queue --cancel ID`. Use `feanorfs agent runner status`
on the worker for local recovery and `feanorfs agent runner stop` to pause it.

### Draft and review an edit

Install and sign in to OpenCode Go on each authorized machine and install
rustfmt for Rust tasks. Enable the claim coordinator on one mirror with
`feanorfs agent coordinate --enable`. Put a reviewed source copy at `source/`
without build outputs, credentials or VCS metadata and wait for sync.

**Remote file access requires explicit approval.** Review each file before
authorizing its contents to leave the machine. On each host register only the
paths you intend to share, using the local worker name.

```sh
feanorfs agent runner init fedora --opencode --edit-path source/common/tests/worker_discovery.rs
feanorfs agent runner init mac --opencode --edit-path source/common/tests/portable_unicode.rs
```

The `--opencode` option enables new-file drafts. Repeat `--edit-path` for up
to four literal existing paths. Each approval binds the path and the bytes
read locally. Changed contents require a fresh approval. Repeating init
without those paths withdraws the grants. Both hosts use the exact
`opencode:default:opencode-go/deepseek-v4.1-flash` profile. The limit is four
attempts per rolling hour per local account. There is no automatic retry
or model substitution.

```sh
feanorfs agent queue edit "Check leading as well as trailing whitespace in the existing parser test" \
  --path source/common/tests/worker_discovery.rs --require rustfmt --to fedora --wait 300
feanorfs agent review ID
```

OpenCode reads and edits private copies of the named files at the request
snapshot. Describe the desired change without line numbers. Use `code` for
new files. The worker checks the resulting files on disk and rejects extra
files, links, missing targets and unchanged outputs. Files must be ordinary
UTF-8 text up to 256 KiB each. Rust parsing and JSON syntax checks run
locally. A pending `review-ID.ffdraft` is inert data in the mirror.

Inspect **every** diff, then run one printed command, either
`feanorfs agent review ID --apply DIGEST` or
`feanorfs agent review ID --reject DIGEST`. Apply checks the result, digest,
current target versions and local inputs before publishing one snapshot.
A stale draft can still be rejected. Wait for sync before using the files.
For interrupted delivery inspect `agent runner status` before using
`agent runner recover ID --resume`. Resume requires a complete private
checkpoint and never calls the model again.

### Verify the reviewed Rust source on both machines

Review the synchronized source, including manifests and build scripts.
Cache locked dependencies outside the mirror. Set `CARGO_HOME` at init if
the cache is outside the normal location. Compare the authenticated tree ID
from `feanorfs agent runner source` on both hosts. Supply the reviewed ID
locally on each machine, retaining `--opencode` only if still authorized.

```sh
feanorfs agent runner init mac --opencode --approve-common TREE_ID
feanorfs agent runner init fedora --opencode --approve-common TREE_ID
```

From either mirror, submit both checks.

```sh
feanorfs agent queue test-common --to mac --wait 360
feanorfs agent queue test-common --to fedora --wait 360
```

Each worker tests a disposable snapshot with offline, locked Cargo tests
for `feanorfs-common`. The source ID must match before execution and the
inputs must stay unchanged. Compare the result ID to your approval.
Targets and `native-worker/last-common.log` stay in private workspace state.
The check runs with local OS permissions. [Threat model](../docs/threat-model.md).
Changes to `source/` require fresh review and approval.

The optional developer scripts `dogfood.py` and `check_worker.py` automate
source selection and stress tests. Production worker commands never call them.
