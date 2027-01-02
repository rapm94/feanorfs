# Acceptance evidence

[TODO.md](../TODO.md) owns outstanding work. Each record applies to its
stated build and environment. Older rows are historical, including scripts
and counts from the original 2026-08-21 matrix.

## Isolated OpenCode edits, 2027-01-02

The Mac ran OpenCode v2.6.6 and Fedora ran v1.19.6, both with
`opencode-go/deepseek-v4.1-flash` via the native FeanorFS queue. Local
operators pinned only `portable_unicode.rs` and `worker_discovery.rs` under
`source/common/tests/`. Each job staged just its requested file.

- The Mac split one combined test into separate path and Unicode tests.
  Fedora changed two regions of the existing whitespace test. Neither
  request provided line numbers. Both mirrors retained the original bytes
  until each diff was reviewed and applied.
- The first Fedora run was stopped and reported blocked after repeated
  tool denials. A loopback fixture reproduced the v1 volume-relative path
  spelling and verified that an outside read stayed denied. A fresh Fedora
  request completed after the fix.
- MCP returned metadata only and refused an apply request. After acceptance
  a request against changed bytes was blocked before inference using the
  previous local grant.

## Native worker review, 2027-01-02

The Mac and x86-64 Fedora used supervised native workers in a dedicated
format-v3 workspace. The Mac hosted the TLS hub over Tailscale. Local setup
used an administrative connection. Jobs ran through the FeanorFS queue.

- Four OpenCode Go requests used `opencode-go/deepseek-v4.1-flash`.
  The Mac drafted invalid-request-ID coverage and Fedora drafted profile
  length coverage. Review applied both existing-file edits. The Mac also
  proposed a line replacement in a disposable file. A concurrent change
  prevented application and survived rejection. Wrong digest and repeated
  approval attempts failed.
- Fedora drafted a new Rust path test. Its first approval exposed an
  incorrect missing-file check. After the fix the same draft applied without
  another model call.
- Six open path checks split five to Fedora and one to the Mac. Named and
  capability-targeted requests reached the intended hosts. All eight jobs
  produced exactly one pickup and one terminal. An unmatched task cancelled
  before pickup.
- The 596-file reviewed copy matched by path, bytes and executable intent.
  Offline `feanorfs-common` tests passed on both hosts, 235 tests apiece,
  on tree `6abfb254bfa609f382f2cecc2eb8d85f352122bc6c9e1b84574ada801d6a48e9`.

These runs measured two hosts on the same LAN. They did not exercise a
reboot or an interruption during paid inference.

## Persistent Fedora worker, 2027-01-01

Two development builds from this checkout ran on macOS and x86-64 Fedora.
The Mac hosted a dedicated TLS hub on its Tailscale address. Both machines
were on the same LAN. SSH was used for installation, inspection and fault
injection. All discovery, requests, progress, file transfers and replies in
the [persistent worker trial](../eval/README.md#shared-worker-pool)
used FeanorFS directly. Both CLI and MCP requested work.

- The Mac recorded 14 requests, each with a single matching terminal.
  Eleven returned results. Two unknown tasks and one deliberately incorrect
  path expectation returned blocks. No conflicts or pending requests remained.
- Two OpenCode Go runs used `opencode-go/deepseek-v4.1-flash` on Fedora
  with fixed synthetic prompts. Each produced ten Rust path assertions and
  completed one claim. Both computers checked all twenty assertions against
  the Rust path predicate. The repeatable run also compared input and output
  SHA-256 digests and took 16.47 seconds for the model job including the
  idle probe.
- A paused runner did not answer discovery. Live dispatch refused it.
  A capability request queued while it was paused completed once after
  the process was killed and the supervisor restarted it. The idle worker
  also recovered from a separate 25-second hub outage.
- An early discovery probe immediately after a file sync missed its deadline.
  Refresh had acknowledged a head without notifying the runner. After the
  fix all five immediate sync-and-dispatch attempts checked the updated
  data (five through nine cases) in 4.76–6.39 seconds each.

The trial did not cover a reboot, WAN latency, a crash during paid model
execution, or multiple physical workers contending for the same capability.
Uncertain execution still needs operator inspection.

## Fedora messaging and coding trial

On 2027-01-01 a Mac and a separate x86-64 Fedora computer on the same LAN
ran the [two-host exercise](../eval/README.md#two-host-messaging) with
development builds from this checkout. The Mac hosted a temporary native
TLS hub. Direct Tailscale transport took 5.27 seconds and the SSH reverse
forward took 3.76 seconds in one run each. Both runs verified two checksum
results and four cursor checks with no conflicts. The second request used
the advertised capability after an edit and a deletion. This does not
measure WAN or relay performance.

The local two-profile rehearsal took 162.3 seconds with the earlier build
and 4.8 seconds after probing the pinned numeric HTTPS address before mDNS.
The regression test separately reproduces the delay on an unadvertised
TLS listener.

## Developing FeanorFS through FeanorFS — local macOS, 2027-01-01

The source restore at `d4fdfccf` included 86 modified files and three new
source files. Two initially empty profiles received all 580 files through
a loopback hub, with identical bytes and executable intent for 25 executable
files. Two Codex coding agents ported work-scope overlap and three-way conflict
classification in separate worktrees. A third worktree integrated the planner
and evaluation changes. The trial used a debug build of the uncommitted
Rust engine, followed by a fresh release-profile build of the same engine.

The [source trial](../eval/README.md#develop-feanorfs-with-feanorfs) used
OpenCode 2.6.6 and OpenCode Go DeepSeek V4.1 Flash on one Apple Silicon Mac.
The installed build ran two agents on separate profiles with 592 source
files. Each completed one accepted claim. During editing, one agent's
syntax error surfaced in the other agent's test run. Both subsequently
passed. The two expected files converged with zero additional changes,
conflicts or missing expectations. The fixed checker verified the settled
snapshot `a93465155a571fb526047b52f0518b7a59e33b501065eb0de59cf002b2120cc0`.
Elapsed time was 91.11 seconds, including 7.971 seconds for setup. OpenCode
reported 595,808 tokens including cache traffic. No price was established.

Earlier attempts with a separate OpenCode database failed authentication.
The normal account worked. One run landed both files but failed the output
checks because of a shortened test name and a whitespace-sensitive assertion
check. The corrected trial requires both named tests to execute and counts
confirmed claims. A separate release-build run passed in 51.711 seconds.
These runs demonstrate local integration. Independent host behavior and
long-term productivity remain unmeasured.

## Autonomous development and recovery — local macOS, 2027-01-01

These checks used a development build from the 0.13.1 workspace, a loopback
hub and isolated test profiles. Each scripted machine has its own checkout,
profile and watcher on the same host. No provider credentials or paid models
were used.

| Check | Evidence | Limit |
|---|---|---|
| Completion and status | `coordination_cli` exercises first run, reuse, partial state, nonzero child exits, pinned completion, stale reports and watcher consent. `agent_runner` covers ordinary commands, modified inputs, expiry and moving heads. | A passing fixed check covers the selected inputs and the program the operator configured. It does not isolate a process from its host. |
| Preservation and recovery (AI-10) | The macOS rollback tests cover replaced destinations, retained backups and interrupted restores. All 47 `negotiation` tests passed, including edits before and after the rekey CAS, fresh-client decryption and retention of an older journal without a source binding. Snapshot tests exercise a competing writer. | Deterministic interruption points do not establish power-loss safety, every possible interleaving, Linux directory durability or Windows behavior. No independent review of these changes was performed. |
| Scripted evaluation | All 17 FeanorFS scenarios converged, with zero missing expectations, conflicts or failed agents. Sixteen passed acceptance. `semantic-units` correctly failed and earned zero credit. In the Git worktree comparison, nine scenarios passed unassisted. Six merges were aborted and eight expected strings were missing from the integrated results. | Aborted branches are recoverable. A missing string in the integration result does not demonstrate irreversible data loss. |
| Outstanding platform checks | Installed supervisor restarts, native dialog generation changes, Windows descendant cleanup and dropped uploads require the corresponding operating systems and installers. | No signed release, mixed-version field pair, physical LAN latency, cross-NAT reliability or long unattended soak is certified by these tests. |

The final single-job run recorded 16 verified FeanorFS tasks in 86.708
summed wall seconds, including setup and the intentionally unsuccessful task.
That works out to 664.30 scripted tasks per hour for this fixture mix.
Real model productivity remains unmeasured. The rename case
also passed four consecutive repeats after a guard-wait regression was fixed.
A successful guard can have waited for a peer, so the script now re-reads
the dependency before choosing which call to write.

The 32-agent workload exposed several failures during development. One
run converged with every expected edit but three pending workers. Another
received an HTTP 500 before one worker could edit. Its cause was unconfirmed.
A later run had five failed workers during migration lock contention and
manifest saturation. These runs earned zero credit. Separate regressions
exercise an actual SQLite writer lock, a permanent SQL error, ordered
publication, and a migration timeout that must remain retryable.

Another 32-worker run converged with every file but timed out waiting for
one worker to finish after an upload error. The isolated regression
`failed_refresh_upload_cannot_turn_peer_files_into_local_edits` failed before
the repair and passed afterward. It rejects the snapshot upload, checks
that no peer bytes reached the agent prematurely, retries the refresh and
checks that the only remaining local change is the agent's own edit.

The full workspace run reported 1,849 passed, 19 ignored and zero failed.
After the last refresh ordering change, 87 tests passed and four were
ignored across `continuous_agents`, `coordination_cli`,
`download_materialization` and `negotiation`. The 107 server tests and six
Python evaluator tests passed separately. These counts overlap.

### Disjoint work on one loopback hub

The host ran arm64 macOS 27.2.1. The debug build used Rust 1.100.1
and two Tokio workers per process. Each row represents one successful scenario with a separate
watcher and profile for each agent. The 2–16 rows preceded the final refresh
repair. The 32-agent rerun followed it. In all five rows every mirror
converged, the exact output test passed, and the counts for missing edits,
human interventions, failed workers and unresolved conflicts were zero.

| Agents | End to end (s) | Final sync passes (s) |
|---:|---:|---:|
| 2 | 4.198 | 0.224 |
| 4 | 7.785 | 0.357 |
| 8 | 19.180 | 1.060 |
| 16 | 46.283 | 1.527 |
| 32 | 149.825 | 3.112 |

End-to-end time includes setup and verification. The final sync column times
two explicit passes over every mirror after stopping the watchers. It cannot
establish live LAN latency or a percentile. The 32-agent result is a single
successful rerun after the failures above. Sustained reliability is unmeasured.

To reproduce the local checks, use a locked debug build and the commands below.

```bash
cargo test --workspace --all-features --locked
cargo build --locked --bin feanorfs
python3 -m unittest discover -s eval -p 'test_*.py'
python3 eval/check_scenarios.py
TOKIO_WORKER_THREADS=2 FEANORFS_EVAL_STEP_TIMEOUT=300 python3 eval/run.py eval/scenarios --jobs 1 --timeout 150
FEANORFS_EVAL_STEP_TIMEOUT=300 python3 eval/scale.py --timeout 420
FEANORFS_EVAL_STEP_TIMEOUT=300 python3 eval/scale.py --agents 32 --timeout 420
```

## AI-5 — portable workspace-state identity and retirement on CI

| Cell | Requirement | Evidence today | Command | Status |
|---|---|---|---|---|
| macOS unit/integration | same-path replacement, relocation, adoption refusal, lease contention, tombstone lifecycle | 11 tests in `agent-core/src/workspace_state_registry.rs`, 22 in `workspace_layout/`, green locally | `cargo test -p feanorfs-agent-core --locked workspace_state workspace_layout` | PASS |
| Linux runner | same matrix | ubuntu runs full suite in `.github/workflows/ci.yml` primary jobs (lines ~25-82); identity tests are not platform-gated off Linux | push to main; watch `ci.yml` | VERIFY-ON-PUSH |
| Windows runner | same matrix + standalone `windows-v2` typecheck | `cross-platform` job runs `cargo test --workspace --exclude feanorfs-tray --all-features --locked` on `windows-latest` (ci.yml:100-118) | same push | VERIFY-ON-PUSH |

## AI-2 — mixed-version protocol peers

| Cell | Requirement | Evidence today | Command / procedure | Status |
|---|---|---|---|---|
| ffwork1 reducer convergence | order-independent projection, causal dominance, bounded rebuild | 31 tests in `agent-core/src/work/`; `client/tests/work_engine.rs` CLI engine suite | `cargo test -p feanorfs-agent-core --locked work::` and `cargo test -p feanorfs-client --locked --test work_engine` | PASS |
| ffres1 assignment/result/answer | deterministic reducer, pending-order convergence, typed answers | 12 tests in `agent-core/src/resolution_protocol.rs`; `client/tests/resolution_protocol.rs`, `resolution_parity.rs` | `cargo test -p feanorfs-agent-core --locked resolution_protocol` + client suites | PASS |
| wire-shape stability | JSON contracts frozen for FFI/Node/CLI | `client/tests/contract_snapshots.rs` + tray snapshots | `cargo test -p feanorfs-client --locked contract_snapshots` | PASS |
| unknown/malformed profile rejection | older vs newer released products; unknown profiles must not alter projections (cursor bookkeeping may advance) | none against RELEASED binaries | install v(n) and v(n+1) from GitHub releases (AI-1 prerequisite), exchange one `ffwork1` intent and one `ffres1` assignment each direction, diff both `orchestrator/work-state.json` and resolution projections for equality | MISSING |
| legacy unfingerprinted conflicts stay manual-only | exercised on released pair | covered by reducer unit tests pre-release; field pair still required | same session as above | MISSING |

## AI-6 — continuous-agent field verification

| Cell | Requirement | Evidence today | Procedure | Status |
|---|---|---|---|---|
| process ownership per OS | supervisor restart during reconciliation, duplicate-owner rejection | lifecycle unit suites in `runner/` modules + `client/tests/agent_runner.rs`; OS-installer-level proof outstanding | on installed product (AI-1): start `agent run`, restart supervisor service mid-reconciliation, attempt second owner from separate terminal; expect clean takeover refusal and resumed reconciliation in `continuous-status.json` | PARTIAL |
| two-active-agent soak | zero lost updates, zero echo loops across conflict + disconnect + recovery | none instrumented | network-isolated LAN hub, two `agent run` sessions editing one path; force genuine conflict, resolve via `conflicts keep`, kill one side mid-flight, reconnect; assert identical worktrees and no repeated reconcile loops in logs | MISSING |
| LAN convergence p95 < 3 s | small-file two-client target with head-wait active | none measured | two clients, scripted 50-file edit loop on side A, poll side B mtime-to-head delta over ≥20 iterations, report p95 | MISSING |

Prerequisite for all AI-6/AI-2 field rows: AI-1 installed-product acceptance
(founder-dependent).

### AI-6 — continuous-agent product verification matrix

This is the complete product verification matrix, carried over from the retired
`prd-continuous-agent-development.md`. The local automated suite covers the
controller, HTTP/LocalHub head waiting, ownership, conflict, signal-only,
shutdown, and compatibility cases. Installed macOS/Windows/Linux ownership, a
network-isolated two-agent soak, and the LAN p95 measurement remain open under
`TODO.md` AI-6.

| Scenario | Expected result |
|---|---|
| Agent A edits `a.rs`; Agent B is idle | A reconciles automatically; B refreshes automatically |
| A edits `a.rs`; B edits `b.rs` concurrently | Both changes become reachable and both agents converge |
| A and B edit `a.rs` from one base | All legs are preserved; automatic mutation pauses for explicit resolution |
| Agent writes ten files in one burst | Events coalesce; final generation is reconciled once settled |
| File changes again during land | Stable-read/CAS logic rejects stale input and retries the newest generation |
| Remote head advances during refresh | Current pass completes safely; one rerun observes the newer head |
| Signal publishes with unchanged tree | Inbox wakes; no worktree write or outbound echo occurs |
| Signal and land publish concurrently | Both remain reachable and the latest file tree is preserved |
| Agent refresh writes remote files | Agent watcher does not republish them as new local work |
| Agent exits immediately after a final save | Final burst is drained and one bounded reconcile is attempted |
| Hub is offline during edits | Local work remains; bounded retry resumes and three-way reconciles on reconnect |
| Hub restarts during a long wait | Wait fails retryably; fallback/backoff recovers without losing the observed cursor |
| Old hub ignores wait parameters | Client detects unsupported waiting and uses bounded periodic fallback |
| Head waiter limit is exhausted | Request fails/bounds cleanly; no resource leak or global outage |
| Land CAS succeeds before client crash | Existing recovery finishes materialization and advances the agent base safely |
| Runner child was active during crash | File state is recoverable; request execution is marked ambiguous and not replayed |
| Pending workspace conflict exists | Continuous mutation pauses and reports attention |
| Same agent is launched twice | Second reconciliation owner is rejected before mutation |
| Dormant dirty agent exists during upgrade | No automatic land or file modification occurs |
| Workspace contains no `.git`/`.jj` | Full continuous scenario succeeds |
| Hub data and logs are inspected | Only existing opaque IDs, ciphertext metadata, counts, and timing are visible |

## AI-9 — local daily-workflow evidence (2026-09-12)

`scripts/acceptance-matrix.sh` now fails when a local check fails and retains
explicit skips for installed-product and real-network work.

| Local check | Evidence | Command |
|---|---|---|
| Shared status | Cached activity/time survive CLI/tray adapters; missing observations stay unknown; MCP offers read-only next steps | `cargo test -p feanorfs-client --test tray_status_engine --locked` |
| Human resolution review | Reviewed question generation is retained; stale answers refuse before staging; candidate verification runs in the engine; preserved versions refuse edits/symlinks; published notice is readable by both participants | `cargo test -p feanorfs-client --test resolution_parity --test resolution_protocol --locked` |
| Saved human answers | Injected outage leaves the exact accepted answer durable; a fresh CLI process retries it; wrong generations refuse; confirmed receipt avoids another send; the other client's reducer observes the same answer | `cargo test -p feanorfs-client --test resolution_protocol saved_human_answer_survives_outage_and_retries_without_rebinding --locked` |
| Git publication | Actual documented guard preserves staged/WIP/divergent state; valid advancement preserves untracked files; worktree indexes remain independent | `sh scripts/test-git-workflow.sh` |
| Two active agents | Two real CLI owners against a loopback hub: injected HTTP outage, preserved offline edits, conflict, explicit resolution without watcher shutdown, continued edits, controlled restart, snapshot-bound result received by requester, complete worktree byte equality | `cargo test -p feanorfs-client --test continuous_agents two_active_agents_resume_after_resolution_and_continue_work --locked -- --nocapture` |

The journey emits resolution-to-continued-work timing and intervention counts.
Its result body carries changed paths, reported verification, and a worktree
digest. The regression also exposed and fixes canonical-path event filtering
on macOS, a permanent conflict pause, and a conflict-metadata transition that
could republish the old visible leg over a resolution. A separate engine check
proves edits made after the captured conflict are not overwritten.

This is source-binary loopback evidence. It does not establish LAN p95,
installed service recovery, abrupt power-loss behavior, mixed released
versions, native dialog interaction, or Windows/Linux product acceptance.
Those field rows remain open. The user deferred real multi-device testing
on 2026-09-12; it does not block completion of this implementation.

## AI-11 — agent-first coordination surface (2026-10-01)

Local macOS evidence for branch `improvements/agent-first`. Secret-free.

### Multi-agent eval with real Claude Code agents

`python3 eval/run.py eval/scenarios/<name>.json --timeout 900 --agent-cmd
"claude -p {prompt} --output-format json --setting-sources project
--strict-mcp-config --permission-mode acceptEdits --allowedTools
'Bash(feanorfs:*)' 'Bash(python3 -m unittest:*)'"` (Claude Code 2.1.231,
two simulated machines, isolated from personal settings).

| Scenario | Mode | Human interruptions | Conflicts | Lost edits | Tests | Cost | Wall |
|---|---|---|---|---|---|---|---|
| overlap | feanorfs | 2 (scope decisions) | 0 | 0 | pass | $0.58 | 92 s |
| overlap | worktrees | 1 (merge conflict) | 1 | 1 | pass | $0.19 | 84 s |
| disjoint | feanorfs | 2 (scope decisions) | 0 | 0 | pass | $1.16 | 456 s |
| disjoint | worktrees | 0 | 0 | 0 | pass | $0.25 | 28 s |

Reading: scoped turns prevent the lost edit that parallel branches suffer
when two agents touch the same place, at roughly 3–5× the token cost of
uncoordinated work. The disjoint FeanorFS wall time is dominated by model
latency (one agent spent 428 of 441 s in API calls). Earlier runs drove two
fixes now on the branch: one-shot agents quit or polled while waiting for a
decision (`agent next --wait`, which returns at once when an action is
ready), and settle actions now carry the agent's settled snapshot. Running
eval agents with personal hooks enabled let a command-rewriting hook break
their shell calls; the harness documents the isolation flags.

### Coordination overhead after the one-call protocol (2026-10-02)

Turn-level traces (`--output-format stream-json`) showed cost tracks turns:
each turn re-sends about 35–40k cached context tokens, and 8–9 of an
agent's 11–17 tool calls were protocol bookkeeping (`next`, `propose`,
`guard`, `settle`, `complete`). After `agent claim`/`agent done`, the
automatic coordinator (`agent coordinate`), and the Claude Code hooks
(`--hooks`: claiming PreToolUse guard plus a Stop hook running `agent done`):

| Scenario | Mode | Turns per agent | Coordinator decisions | Human interruptions | Conflicts | Lost edits | Cost | vs worktrees |
|---|---|---|---|---|---|---|---|---|
| overlap | feanorfs, hooks | 4–5 | 2 | 0 | 0 | 0 | $0.24 | 1.14× |
| overlap | feanorfs, claim prompt (no hooks) | 4 | 2 | 0 | 0 | 0 | $0.22 | 1.09× |
| overlap | worktrees | — | — | 1 | 1 | 1 | $0.21 | 1× |
| disjoint | feanorfs, hooks | 4–8 | 2 | 0 | 0 | 0 | $0.27 | 1.06× |
| disjoint | feanorfs, claim prompt (no hooks) | 4–5 | 2 | 0 | 0 | 0 | $0.24 | 1.17× |
| disjoint | worktrees | — | — | 0 | 0 | 0 | $0.25 | 1× |

Without hooks, agents first also called `agent done` and took 9–10 turns
($0.37, ~1.8×); `agent run` now finishes the claim when the agent exits
cleanly, so the prompt asks only for `agent claim`. Worktree baselines in the
no-hooks runs: $0.20 (overlap, again 1 conflict and 1 lost edit) and $0.21
(disjoint). Before these changes the same scenarios cost $0.58 (overlap) and
$1.16 (disjoint) under FeanorFS. Wall time remains higher (about 65 s vs 21–35 s)
because hooks wait for decisions and for edits to land; that is waiting, not
tokens.

### Codex without hooks (2026-10-02)

codex-cli 0.154.0 (`codex exec`, ChatGPT sign-in, so no price), workspace-write
sandbox with loopback network, same claim-only prompt. Tokens count input
plus output once; "weighted" prices cached input at 0.1× and output at 8×
input.

| Scenario | Mode | Shell commands | Coordinator decisions | Conflicts | Lost edits | Tokens (uncached / cached / out) | Weighted vs worktrees |
|---|---|---|---|---|---|---|---|
| overlap | feanorfs | 18 | 2 | 0 | 0 | 63k / 394k / 1.7k | 1.67× |
| overlap | worktrees | 6 | — | 1 | 1 | 49k / 139k / 0.8k | 1× |
| disjoint | feanorfs | 15 | 2 | 0 | 0 | 49k / 261k / 1.3k | 1.32× |
| disjoint | worktrees | 7 | — | 0 | 0 | 43k / 146k / 0.9k | 1× |

With the current skill installed temporarily (the original was restored
byte-for-byte afterwards), correctness was the same and weighted tokens were
1.75× (overlap: 17 vs 9 commands, 52k / 455k / 1.7k vs 43k / 146k / 0.8k) and
1.74× (disjoint: 17 vs 8 commands, 55k / 334k / 1.4k vs 36k / 152k / 0.8k).
Each extra command re-reads the whole cached context, so cost follows command
count: agents read the skill, then followed its `agent status` and
`agent done` advice on top of the one required `agent claim`. After the skill
was revised to lead with claim → edit → exit (same procedure), runs took
14–15 commands and about 10% less input (overlap 452k vs 507k total input
tokens, disjoint 356k vs 390k; worktrees 188–189k); the remaining
FeanorFS-specific commands were reading the skill, one claim, re-reading the
claimed file, and an optional `agent done`.

Coordination itself was one `agent claim` per agent (one agent re-ran it
while waiting). The other extra commands came from the machine's global
Codex instructions and an installed `feanorfs-collaboration` skill from an
older release (18.9 KB), which sent agents to `agent inbox` and
`agent status`; `feanorfs integrate status` now reports such copies as
partially configured. The first attempt lost both edits safely: Codex's
`shell_snapshot` replayed a `PATH` whose older `feanorfs` lacked `claim`, so
the agents refused to edit unclaimed files (`--disable shell_snapshot`).

### Codex with hooks (2026-10-02)

Same scenarios with `--hooks` and the bare task prompt; `{codex_hooks}`
defined FeanorFS's claiming guard and `agent done` Stop hook for each Codex
session and trusted exactly those two (Codex's trust hash, checked against
the 10 hashes Codex had recorded for the machine's own hooks; no user config
read or written, personal hooks untrusted):

| Scenario | Mode | Shell commands | Coordinator decisions | Conflicts | Lost edits | Total tokens | vs worktrees |
|---|---|---|---|---|---|---|---|
| overlap | feanorfs, hooks | 7 | 2 | 0 | 0 | 192k | 1.02× |
| overlap | worktrees | 7 | — | 1 | 1 | 189k | 1× |
| disjoint | feanorfs, hooks | 8 | 2 | 0 | 0 | 192k | 1.02× |
| disjoint | worktrees | 7 | — | 0 | 0 | 189k | 1× |

With hooks, Codex agents spend no commands on coordination, matching Claude
Code's hooks result.

### Guard hook in real Claude Code

A scratch workspace with `linux`'s accepted scope `src/**` and `feanorfs
integrate --host claude --guard-hook --project <ws>`; `claude -p` as
`FEANORFS_AGENT=codex` asked to write `src/new.rs` and append to
`README.md`: the hook blocked `src/new.rs` with the scope reason and the
agent reported it; `README.md` was edited. In an unrelated folder the hook
exits 0 and creates no workspace state (`client/tests/coordination_cli.rs`).

### Coverage-guided fuzzing

`cargo +nightly fuzz run <target> -- -max_total_time=60` (cargo-fuzz 0.12.0):
`tree_codec` 1.11 M, `invites` 1.07 M, `signals` 0.97 M, `aead` 1.11 M
executions from empty corpora, no crashes. The stable mutation smoke
(`common/tests/parser_fuzz.rs`) runs in every `cargo test`.

On GitHub runners (`workflow_dispatch` at `3edc9f5`, 2026-10-02): Security
run 36999197690 fuzzed all four targets for 120 s each without a crash, and
CI run 36999194960 passed `Multi-agent eval (scripted)`.

### Linux → Mac capability routing and Git baseline (2026-10-02)

A Linux `feanorfs` (built with the relay builder image, Rust 1.88, Debian
bookworm, kernel 6.19 aarch64 in the Podman VM) joined a hub on the macOS host
over the container network (`host.containers.internal`). The two Git clones
sat on different commits (Mac `main@b96b487`, Linux `main@d0ddf61`, one commit
ahead with an added file):

- The Mac agent `mac-ios` announced `ios-build`; the Linux side ran
  `agent send cap:ios-build --kind request …` as `linux-dev`, and the send
  result reported `routed_to: mac-ios`.
- `agent inbox --for mac-ios` on the Mac returned that request from
  `linux-dev`, next to the `ffcap1` announcement.
- After syncing, the Mac's `status` reported
  `git_baseline_mismatch` (local `b96b487`, shared `d0ddf61`) and warned
  "this clone is on git main@b96b487 but the shared work was published on
  main@d0ddf61".

The same check on two physical machines remains a founder field step (F6).

## Multi-agent eval: 16 scripted scenarios (2026-12-22)

Scripted agents only, on one macOS host, with a debug build of 0.12.1 plus the
controller and land fixes described below. A scripted agent applies fixed
edits, so this measures how edits are transported and merged, not what a model
does. **Real-agent repeats have not been run.**

```bash
python3 eval/check_scenarios.py
python3 eval/run.py eval/scenarios --bin <feanorfs> --repeat 3 --jobs 5 --timeout 90
python3 eval/run.py eval/scenarios --bin <feanorfs> --repeat 3 --jobs 1 --timeout 90
```

`check_scenarios.py` passed for all 16: every order of agent turns keeps all
edits, and dropping any one agent or edit is caught by `expect` or `verify`.

Each count is runs out of 6: three with five runs side by side, three one at a
time. Wall times come only from the second three.

| Scenario | Worktrees: lost edits | Worktrees: failed tests | FeanorFS: lost edits | FeanorFS: failed tests | Median wall s (worktrees / FeanorFS) |
|---|---|---|---|---|---|
| claim-per-file | 0 | 0 | 0 | 0 | 0.20 / 4.9 |
| delete-vs-edit | 0 | 0 | 0 | 0 | 0.20 / 4.2 |
| disjoint | 0 | 0 | 0 | 0 | 0.30 / 4.1 |
| docs-and-code | 0 | 0 | 0 | 0 | 0.30 / 4.2 |
| import-block | 6 | 6 | 0 | 0 | 0.20 / 4.3 |
| independent-modules | 0 | 0 | 0 | 0 | 0.20 / 5.5 |
| large-file | 0 | 0 | 0 | 0 | 0.20 / 4.1 |
| move-function | 6 | 6 | 0 | 0 | 0.20 / 5.3 |
| overlap | 6 | 6 | 0 | 0 | 0.30 / 4.4 |
| polyrepo-flow | 0 | 0 | 0 | 0 | 0.30 / 5.8 |
| rename-callers | 0 | 6 | 0 | 0 | 0.20 / 4.8 |
| same-function | 6 | 6 | 0 | 0 | 0.20 / 4.3 |
| semantic-units | 0 | 6 | 0 | 6 (expected) | 0.20 / 4.0 |
| shared-registry | 6 | 6 | 0 | 0 | 0.20 / 5.8 |
| test-and-impl | 0 | 0 | 0 | 0 | 0.20 / 4.3 |
| three-way | 6 | 6 | 0 | 0 | 0.30 / 9.6 |

No FeanorFS run reported a conflict. Worktree conflicts occurred in exactly
the rows with worktree lost edits.

Reading:

- FeanorFS kept every edit in all 96 runs. It gets this result on overlapping
  work by making agents take turns: an overlapping claim waits until the
  earlier one has landed.
- A worktree "lost edit" is a merge that conflicted and was aborted by the
  harness. A person resolving the conflict would keep the edit; the count
  measures merges that need one.
- Worktrees kept every edit with passing tests on 8 of 16 scenarios, in under
  a second of harness time. Both modes fail `semantic-units`: neither reads
  what the code means.
- In the build measured here, two agents that claimed each other's files in
  opposite order waited until a claim timed out, and no scenario covered it.
  One of them is now told at once and `claim-opposite-order` covers it; see
  [eval/README.md](../eval/README.md#claims-in-opposite-order).

### What the scenarios and the review of the fixes found

On released 0.12.1, `claim-per-file` failed in all 10 of its FeanorFS runs and
`move-function` in 2 of 8. An agent holding two separate claims had only one of
them guard the automatic land, so its own other file stayed in its worktree and
never reached the shared folder. No agent overwrote another one's edit in those
runs. Every defect below except the CPU use, which was only measured, has a
regression test that fails without its fix:

| Defect | 0.12.1 | After |
|---|---|---|
| Two claims by one agent | the second file never lands | both land |
| A change outside the claim, `agent run` CPU over 20 s | 32% of a core | about 1% |
| SIGTERM while such a change is held | ignored for 20 s | exits in 0.1 s |
| SIGTERM while another machine keeps publishing | ignored for 20 s | exits in 4 to 6 s |
| Edit written just before the command exits, claim accepted within 30 s | exits at once, not landed | waits, lands |
| Unclaimed edit to a file also changed remotely, then a claimed file lands, then `agent land` | **replaces the remote edit without a conflict** (3 of 3) | keeps it and reports a conflict (3 of 3) |

The last one is data loss. It needs an agent that edits a file before claiming
it, and no other remote change; the scenarios always claim first, so only the
review found it. The replaced version stays in the snapshot history
(`feanorfs log`, `feanorfs undo`).

Old and new builds alternating, five runs each, nothing else running: median
wall time for `overlap` went from 5.4 s (4.9 to 8.1) to 4.8 s (4.3 to 5.3), and
for `disjoint` from 5.9 s (4.1 to 6.5) to 4.2 s (3.7 to 4.3).

### Baseline where an agent resolves the conflicts (2026-12-26)

The worktree baseline above drops a branch whose merge conflicts, which nobody
working with agents would do. `worktrees-resolve` hands that merge to one more
agent. Scripted agents, 17 scenarios, one run each (`python3 eval/run.py
eval/scenarios --jobs 4 --timeout 240`, macOS):

| Mode | Merges that conflicted | Runs that lost an edit | Runs that failed tests |
|---|---|---|---|
| feanorfs | 0 | 0 | 1 (`semantic-units`, expected) |
| worktrees | 6 | 6 | 8 |
| worktrees-resolve | 6, all resolved | 0 | 2 (`rename-callers`, `semantic-units`) |

- This shows that the harness works, not that models resolve conflicts well: the
  scripted resolver repeats the branch's edits on top of the merged ones.
- `rename-callers` is the one scenario where scripted FeanorFS passes and
  `worktrees-resolve` does not. Its merge is clean, so no resolver runs.
- No real model has run in this mode. Until one has, the lost edits counted
  against plain worktrees do not show that FeanorFS beats worktrees whose
  conflicts an agent resolves.

### Cost of a full real-agent run (estimate, not measured)

16 scenarios, both modes, 3 repeats. The scenarios have 35 agents, so each
mode is 105 agent runs. Per-agent prices come from the two-agent `overlap` and
`disjoint` rows above:

| Basis | FeanorFS per agent | Worktrees per agent | Total for 105 + 105 agent runs |
|---|---|---|---|
| 2026-10-02, hooks | ($0.24 + $0.27) / 4 = $0.1275 | ($0.21 + $0.25) / 4 = $0.115 | $13.39 + $12.08 = **$25.46** |
| 2026-10-01, before the one-call protocol | ($0.58 + $1.16) / 4 = $0.435 | ($0.19 + $0.25) / 4 = $0.11 | $45.68 + $11.55 = **$57.23** |

Those were single runs of two small scenarios; the cost of the others is
unmeasured. The command is in [eval/README.md](../eval/README.md); it caps
spending with `--max-cost-usd 40`.
