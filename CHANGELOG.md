# Changelog

All notable changes to FeanorFS are documented in this file.

The format is based on [Keep a Changelog](https://keepachangelog.com/en/1.1.0/),
and this project adheres to [Semantic Versioning](https://semver.org/spec/v2.0.0.html).

## [Unreleased]

## [0.13.2](https://github.com/rapm94/feanorfs/compare/v0.13.1...v0.13.2) - 2026-12-28

### Fixed

- *(client)* let existing folders adopt a new key after a rekey ([#174](https://github.com/rapm94/feanorfs/pull/174))
- *(update)* restart background services on the new version
- *(update)* find the program in published release archives

### Other

- remove dead download links and finished TODO items

### Added

- `docs/usage.md` has exact steps to
  [cut off a lost or stolen computer](https://github.com/rapm94/feanorfs/blob/main/docs/usage.md#remove-a-lost-or-stolen-computer).

### Changed

- `migrate --rekey` no longer prints the new encryption key. Run
  `feanorfs pair` to hand it to your other computers.
- `migrate --rekey` refuses to run while automatic sync is on for the folder.
  Run `feanorfs stop` there first.

- Native `edit` jobs use OpenCode file tools in a disposable copy. Repeat
  `--edit-path FILE` at setup to approve exact file versions for remote
  model access. A plain-language request can change any part of those files.
- `agent runner init NAME` starts a native worker without Python. Add
  `--opencode` for opt-in OpenCode Go drafts and `--approve-common TREE_ID`
  for offline Rust tests on a locally reviewed source tree.
- `agent review ID` previews proposed changes to existing or new files.
  Applying a reviewed digest checks for drift and publishes all paths together.
- `agent queue` distributes named tasks to a pool or a specific worker.
  Workers advertise their approved harness, coding agent and model combinations.
  A conditional pickup prevents competing runners from starting the same job.
- `agent runner recover ID` reconciles one interrupted request and preserves
  its siblings. A checkpoint-aware adapter can continue from a saved draft
  with explicit local approval.
- Runners can advertise capabilities and answer live discovery probes.
  `agent workers` shows worker availability and tracks requests by ID.
  Send to `live:NAME` for an idle responder or `cap:NAME` to queue.
- Runner inboxes wake when refresh incorporates an incoming signal and
  consume each head notification once.

- `agent run` creates missing worktrees and reports completion separately from
  child exit. Use `--child-exit` for the previous exit-code behavior.
- `agent run --verify` and `agent runner setup --verify` run a fixed check on
  a disposable projection of a pinned snapshot. Unattended checks support
  local path selection and a launch expiry.
- `status` includes local agent and runner activity. `agent coordinate --enable`
  opts the local watcher into approving non-overlapping claims.
- Refresh prepares its snapshot before installing peer files. An upload
  failure leaves the worktree and its base aligned for a safe retry.
- Unix backup recovery preserves replacements and flushes restored paths
  before removing redundant backup links. Active agents resist cleanup and replacement.
- `agent land --propose` is deprecated. Explicit resolution remains available.
- Concurrent publications stagger retries after definite head contention.
  The hub queues competing SQLite publications before they take a pooled
  connection and reports transient manifest storage contention as retryable.
- The evaluation harness checks convergence and counts verified tasks per
  hour. It reports aborted Git merges separately from missing expectations.

### Fixed

- Update the Linux D-Bus libraries used for discovery and the system keyring
  to patched releases of `zbus` and `zvariant`.
- `feanorfs update --apply` and the tray's **Install** action work again. They
  have failed on every release since 0.11.0, before changing anything, because
  they looked for the program in the wrong place in the download, and for the
  wrong file type on Windows. Versions 0.11.0 to 0.13.1 still have the broken
  updater, so install the next version by hand once.
- After `feanorfs update --apply` or the tray's **Install** action, the
  background services restart on the new version right away. Before, the hub,
  folder sync, and tray menu kept running the old one until the next sign-in.
  If the restart fails, the update stays installed and you are told what to run.
- Updating or reinstalling no longer turns automatic sync back on for a folder
  where you had stopped or removed it.
- Pairing a folder that was already set up works after `migrate --rekey` on
  another computer. It used to fail with `wrong encryption key for this
  workspace`, and trying again did not help. Files in the folder are kept, and
  any that differ from the mirror become conflicts.

## [0.13.1](https://github.com/rapm94/feanorfs/compare/v0.13.0...v0.13.1) - 2026-12-25

### Other

- build Apple Silicon releases on macos-15

### Fixed

- `agent run` no longer stops with `corrupt_state` when an agent saves, grows,
  or deletes a file while it is being synced. It retries, and the edits land.
- 0.13.0 was tagged but never published, because GitHub had retired the
  `macos-14` machines that built the Apple Silicon version. Those builds now use
  `macos-15`. Updating from 0.12.x brings in everything listed under
  [0.13.0](https://github.com/rapm94/feanorfs/blob/main/CHANGELOG.md#0130---2026-12-25),
  including its breaking changes.

## [0.13.0](https://github.com/rapm94/feanorfs/compare/v0.12.1...v0.13.0) - 2026-12-25

### Added

- *(release)* carry product changes
- [**breaking**] reduce the C and Node APIs to the core operations
- container stacks, secret bootstrap, MCP socket bridge, overview, grouped help, and docs
- fleet auto-link, module splits, feature gates, core dispatch, MCP code-mode, and CI/AI-12 hardening
- add local-state WAL, reflink CoW, fleet-signal polish, and AI-10 hardening
- add insta-sync, worktree disk relief, virtual WIP fabric, and cleanup
- sync robustness, performance, and hub hardening
- *(coordination)* one-call claim/done, auto-coordinator, claim hooks
- *(eval)* multi-agent evaluation harness
- agent-first coordination surface

### Fixed

- *(agent)* keep remote edits on land and land every claim an agent holds

### Other

- [**breaking**] remove duplicated and unused code across the workspace
- shorten the README and correct the install instructions
- bump Rust MSRV and toolchain to 1.100.1, adopt sqlx 0.9
- cut AGENTS.md to rules; guard hook leaves no state
- fuzz every untrusted-input parser
- cargo fmt pre-existing WIP files
- AI-10 review-fix batch (in progress, pre-existing working tree)

### Added

- Git worktrees and agent checkouts no longer store their own copy of identical
  build files. The background service (hourly) and `feanorfs gc` make matching
  files in `node_modules/`, `target/`, `.venv/`, and other build folders share
  disk blocks on APFS, Btrfs, and XFS. Contents, permissions, and times stay the
  same and nothing is deleted. `FEANORFS_SHARE_BUILD_FOLDERS=0` turns the
  background pass off.

### Changed

- Older file versions are kept up to 1 GiB per workspace. Beyond that, the hub
  deletes the oldest ones once they are over 30 days old and at least 50 newer
  snapshots exist. Files in the current folder are always kept. Update every
  computer that syncs the folder: an older release keeps protecting its whole
  history.
- Downloads flush the drive once per phase instead of once per file, which
  makes a first clone much faster on macOS with the same crash guarantees.
- The macOS watcher uses one recursive watch, so starting to watch a folder
  with thousands of directories takes milliseconds.
- The hub drops reachability manifests that a newer one fully covers and
  returns the freed database space to the disk.
- The local object cache is pruned at most once a minute per folder and no
  longer reads every stored manifest to do it.
- Hourly cleanup of abandoned temporary files skips ignored trees such as
  `node_modules` and no longer blocks other commands while it runs.
- Repeated `agent next` and work-status reads no longer rewrite unchanged state.
- The tray refreshes with one CLI process and rebuilds its menu only when
  something visible changed.

### Fixed

- `agent run` stops sooner after SIGTERM or Ctrl+C while other machines keep
  publishing. It lands the last edits once instead of chasing up to four newer
  versions first. Changes that did not land stay in the agent's worktree.
- `log` ends where the hub no longer keeps a snapshot's files instead of failing.
- A sync interrupted just before it replaced a file no longer blocks every later
  sync of that folder when the file already matched the download, as with a
  mode-only change or an updated `--lazy` placeholder.
- Commands no longer wait 1.5 s each time when the hub's saved LAN address is
  outdated: the first command that reaches the hub another way now saves its
  current addresses.
- Joining or cloning a folder with a few hundred files no longer fails with
  "Too many open files" under the default macOS limit.
- Changes made in a large burst while a sync is running are picked up by the
  next pass instead of waiting for the periodic full scan.

## [0.12.1](https://github.com/rapm94/feanorfs/compare/v0.12.0...v0.12.1) - 2026-09-03

### Fixed

- *(release)* carry product changes

## [0.12.0](https://github.com/rapm94/feanorfs/compare/v0.11.0...v0.12.0) - 2026-08-24

### Added

- Direct-P2P mesh transport (capability-v2 candidates, Ed25519 machine
  identity, bounded LAN/direct/UPnP/STUN dials, coordinated QUIC punch with a
  self-healing authenticated loopback bridge, keepalives and bounded idle
  timeout) with secret-free doctor/tray projections.
- Encrypted `ffwork1` work-intent coordination with deterministic reducer,
  enforcement-mode runner admission, and scope-filtered land guard.
- Two-AI cross-machine collaboration field run: scoped work proposals and
  decisions, agent-worktree authorship on both machines, deliberate same-file
  EditEdit conflict, resolution signal to the losing side; evidence in
  docs/mesh-field-evidence.md.

### Fixed

- Publication now walks the complete bounded parent-snapshot DAG into every
  reachability manifest, healing heads whose historical objects other clients
  could not fetch; one typed missing-blob repair pass re-uploads verified
  cached ciphertext before exactly one manifest retry.
- Manual single/bulk conflict resolution holds the workspace sync lock;
  tray pause is a true quiescence barrier and the watcher rechecks pause
  under the lock.
- Hub STUN discovery runs through the punch socket itself, so the reflexive
  mapping is baked for the exact punch port even while the worker owns it.
- Authenticated mDNS success replaces stale LAN mesh candidates after
  DHCP/interface moves; stale tray mesh paths project unreachable past five
  minutes.
- Linux reqwest `.local` DNS override gap in the tunneled mesh path; OpenCode
  MCP installer now emits the current local-server shape.

## [0.11.0](https://github.com/rapm94/feanorfs/compare/v0.10.1...v0.11.0) - 2026-08-22

### Added

- *(release)* carry product changes

## [0.10.1](https://github.com/rapm94/feanorfs/compare/v0.10.0...v0.10.1) - 2026-08-22

### Fixed

- *(release)* carry product changes

### Other

- *(common)* record the size-checked legacy fallback contract

## [0.10.0](https://github.com/rapm94/feanorfs/compare/v0.9.4...v0.10.0) - 2026-08-22

### Added

- *(release)* carry product changes
- *(common)* protocol contracts for work coordination, conflict identity, and sealed envelopes

### Fixed

- *(common)* pair hex bytes via as_chunks for the new clippy lint
- *(common)* refuse legacy XOR degradation when AEAD auth fails on size-checked reads

### Other

- knowledge-base refresh, release-evidence tooling, and CI policy updates

### Added

- Deterministic `ffwork1` coordination reducer: canonical-id tie handling
  converges independently of delivery order and batch boundaries, causal
  ancestry replaces the observation cache, capabilities survive every
  transition and rebuild, amendments can no longer enlarge their own grant
  without an applied coordinator approval decision, and bound exhaustion
  marks the projection incomplete (rebuild restores completeness).
- Enforced scope everywhere: the CAS-retry loop re-applies the canonical
  scope filter, runner-owned land revalidates the pinned generation before
  every automatic land, deduplication keys on (task, intent, operations,
  canonical scope), and wait/dedup state persists before the request is
  published.
- Exact conflict identity: fingerprint-keyed per-conflict sidecars, registry
  records bound to their fingerprint, collision-free case-folded and
  NFC-normalized conflict-copy allocation, create-new atomic version legs,
  and engine-proven last-resort designation with transitive causal ancestry
  and persisted `ffint1` fallback evidence.
- Cross-machine `ffres1` resolution protocol: encrypted assignment/result/
  revoke/human-answer profiles inside the existing signal stream, a pure
  deterministic reducer with durable private projection, job import by ID
  and fingerprint, authenticated leg materialization, and a harness-neutral
  typed candidate API (`put`/`materialize`/`answer`/`defer`) on every
  surface.
- Guarded publication hardening: typed candidate-open outcomes, one active
  job per fingerprint, crash-recoverable publication-uncertain state,
  per-fingerprint serialization, and engine-executed fixed-policy
  verification evidence.
- Typed human escalation: one bounded question with closed-enum reason and
  safe options; answers bind to the exact job, assignment, fingerprint, and
  question generation and re-enter the same guarded publication.
- Desktop release workflows stage artifacts only: no release polling, no
  release mutation, trusted-CI verification before packaging, and a required
  deterministic release-policy gate in CI. Product smokes assert the single
- Portable workspace-state identity and retirement: Windows identity uses the
  volume serial, 64-bit file index, and creation time of the workspace root
  (replacing silent path-only adoption), weak Unix filesystems without birth
  times now record an explicit best-effort `-weak` identity instead of
  nothing, and a legacy slot without a recorded identity is adopted exactly
  once with written provenance — only when its recorded location proves the
  exact path — instead of being silently reused or hard-failed. A crash-safe
  identity index (`~/.feanorfs/workspaces/.identity-index.json`) replaces the
  bounded O(N) moved-workspace scan with a verified O(1) lookup; the index is
  trusted only while no slot-level mutation postdates it, so duplicate
  identities still fail closed through the scan. Full-lifetime per-slot state
  leases serialize path-hash migration and retirement against every live
  process, and `feanorfs retire <folder>` tombstones workspace state with an
  authenticated identity/location binding: grace, quarantine retention, and
  exclusive-lease + identity revalidation gate every move and deletion.
  Nothing is ever deleted because of age, a missing location, registry
  absence, or a temporary-looking name.
- Agent host integrations (`feanorfs integrate [install|status|uninstall]`):
  automatic detection and atomic, idempotent, reversible registration of the
  `feanorfs mcp` server and embedded `feanorfs-collaboration` skill for detected
  agent hosts including Codex, Claude, Gemini/Antigravity, OpenCode, and Cursor.
  Supports both global user-level and explicit project-level configurations,
  preserves unrelated settings, refuses to overwrite foreign entries without
  `--force`, and enforces root-context safety by refusing to mutate user config
  from root package-manager contexts.

### Fixed

- macOS workspace identity now uses the stable filesystem volume UUID instead
  of the remount-sensitive device number, while exact legacy identities upgrade
  in place and mismatched state remains fail-closed. Linux filesystems exposing
  persistent handles, including Btrfs, use the stable filesystem ID plus a
  descriptor-anchored kernel file handle for the same reboot-safe behavior;
  unsupported filesystems retain the exact legacy identity. A workspace
  containing the global state root
  no longer mistakes that root for project-local legacy state. A verified-absent
  `pid:null` workspace watcher can no longer remain stuck in `stopping`, and
  generic tray onboarding failures no longer incorrectly blame the network.
- Every normal desktop-tray launch now claims one per-user lifetime lock before
  native UI initialization. Additional launches, including stale installed
  copies and isolated data profiles, cannot create duplicate icons. Managed
  launchers and supervisor handoff retain the exact `--managed` invocation and
  retry after an external crash, while a one-shot protected Quit marker keeps
  an explicit user Quit stopped.
- Supervisor health snapshots now anchor their lifetime to the native process
  start instead of the end of orphan cleanup, so a slow handoff cannot report
  live hub and workspace children as stopped.

## [0.9.4](https://github.com/rapm94/feanorfs/compare/v0.9.3...v0.9.4) - 2026-08-13

### Fixed

- *(release)* carry product changes

### Fixed

- Folder switching in the desktop tray no longer resolves `$HOME` against every
  workspace-state slot merely to select a log file, and tray-facing commands
  now drop a contended log record instead of delaying the UI for up to two
  seconds per attempt.

## [0.9.3](https://github.com/rapm94/feanorfs/compare/v0.9.2...v0.9.3) - 2026-08-12

### Fixed

- *(release)* carry product changes
- *(release)* make Windows desktop smoke headless

## [0.9.2](https://github.com/rapm94/feanorfs/compare/v0.9.1...v0.9.2) - 2026-08-12

### Fixed

- *(ci)* avoid stale workflow status index
- *(ci)* await Windows runner reconciliation
- *(ci)* make release gates deterministic

## [0.9.1](https://github.com/rapm94/feanorfs/compare/v0.9.0...v0.9.1) - 2026-08-12

### Other

- bound state and tray refreshes ([#60](https://github.com/rapm94/feanorfs/pull/60))

### Fixed

- The desktop tray now refreshes mirror status and recent folders through one
  bounded `tray overview` response, so polling no longer performs synchronous
  recent-workspace reads or resolves protected workspace credentials merely to
  label a folder. A fresh profile with no global state remains read-only and
  returns an empty recent-workspace projection.

### Performance

- Large `local_state.json` updates now stream deterministic, size-bounded JSON
  directly into the existing crash-safe atomic replacement instead of cloning
  the complete state and allocating a second full JSON document. Routine tray
  refreshes also hash their visible state structurally rather than serializing
  it on every polling interval.

## [0.9.0](https://github.com/rapm94/feanorfs/compare/v0.8.1...v0.9.0) - 2026-08-11

### Added

- **Optional local agent runner** — `feanorfs agent runner setup/start/stop/status/reset/remove` configures one explicit, fixed-command worker for one existing format-v3 agent workspace. It admits only direct `request` signals, supplies one bounded JSON invocation on stdin, and waits for one correlated `result` or `blocked` terminal; native process ownership tears down descendants on timeout/cancel/exit, and supervised stop waits for durable workspace reconciliation when authority exists. Cursor resets, queue overflow, ambiguous execution, unknown terminal delivery, and local preparation failures require inspect-and-discard/reset recovery and are never automatically replayed.

### Fixed

- The per-user tray instance guard now explicitly releases its operating-system
  file lock before closing the handle, so a replacement tray can acquire the
  singleton lock immediately and reliably after the prior tray exits.
- Windows materialization now flushes files through write-capable handles before
  restoring read-only attributes and avoids unsupported directory-handle flushes,
  so downloads and rollback recovery no longer fail with `Access is denied`.
- Windows rollback and crash recovery now delete only the exact verified file or
  transaction-created directory handles, preserve concurrent replacements and
  pre-existing empty parents, and restore directory-to-file transitions safely.
- Windows supervisor ownership now publishes an exact process identity beside
  its whole-file lock, so runner stop acknowledgements remain readable and
  bounded while the supervisor is active.

### Security

- Workspace and agent-worktree reads now stay beneath descriptor-anchored roots on Unix: scanners, uploads, chunked files, spawn, land/refresh, undo, conflict choices, migration, hub transfer, hydration, and `cat` reject symlink/component substitution and verify stable opened descriptors before publication. Small uploads must reproduce the scanned encrypted hash, and large uploads retain only four pending chunks.
- Release automation now pins cargo-dist-generated actions, attests CLI
  checksums/manifests, blocks manual tagging without successful CI for the exact
  main SHA, and binds desktop/relay builds plus uploads to the canonical tag's
  immutable release commit and the `prod` environment boundary.
- The Windows PowerShell installer no longer downloads ZIP payloads or executes
  historical remote installer scripts. It requires a canonical stable tag and
  native setup EXE, verifies its checksum, Authenticode signature, exact setup
  ProductVersion, optional configured signer allowlist, and installed CLI
  version, then verifies both installed executables.

## [0.8.1](https://github.com/rapm94/feanorfs/compare/v0.8.0...v0.8.1) - 2026-08-07

### Fixed

- Windows builds compile again: parsing the scheduled-task workspace held a
  borrow of a temporary `Cow` (E0716) on the `cfg(windows)` path, which
  macOS/Linux builds never caught.
- Conflict resolution history now breaks equal-millisecond timestamp ties by
  latest record first, so the most recent resolution always lists first.
- The Windows product smoke asserts the supervised lifecycle (one Agent task
  running `service supervise` plus the Tray task) instead of the removed
  per-component scheduled tasks.

## [0.8.0](https://github.com/rapm94/feanorfs/compare/v0.7.11...v0.8.0) - 2026-08-07

### Added

- **Randomized integrator assignment** for multi-agent workspaces
  (`prd-random-integrator-assignment.md`): one authorized dispatcher filters an
  explicit candidate roster by capability/availability/exclusions, prefers
  neutral candidates, and draws one temporary integrator per batch with an
  auditable OS-CSPRNG nonce and domain-separated Blake3 ranking. `ffint1`
  assignment/reply profiles travel inside existing encrypted `ffmsg1` signals
  (no new message kinds, hub endpoints, or tables); a crash-safe
  `orchestrator/integrator-state.json` state machine enforces one accepted
  integrator per batch, pre-acceptance timeout fallback, explicit revocation,
  and cursor-reset fail-closed. A selected integrator can materialize the
  encrypted `.original`/`.local`/`.cloud` conflict triple read-only on another
  computer (`conflicts materialize`) and reconcile only through the existing
  explicit `conflicts keep` operations. New surfaces: `agent integrator
  assign|status|revoke|resume`, MCP `integrator_*`/`conflict_materialize`
  tools, metadata-only `integrator_*` NDJSON wakeups, C FFI
  `ffs_integrator_*`/`ffs_conflict_materialize`, and TypeScript wrappers.
  Docs: `docs/agent-communication.md`, `docs/agent-api.md`, `docs/usage.md`,
  `docs/threat-model.md`, and the `feanorfs-collaboration` skill.

### Fixed

- The tray no longer dies when a menu/status handler panics: the event loop
  catches handler panics, writes the message and backtrace to
  `~/.feanorfs/tray-panic.log`, resets in-flight flags, and keeps running.
  Fatal `expect` calls on the status/recent serialization path were replaced
  with non-panicking fallbacks, so the tray can no longer be aborted by a
  transient state problem (for example during folder switching). The recovered
  menu/status flow was verified with real folder switches.
- The tray's "Remove unavailable folders…" action now actually removes entries
  whose folder no longer exists. It previously kept them whenever their global
  workspace state survived under `~/.feanorfs`, so deleted folders (for
  example temporary SDK demo workspaces) stayed in the tray forever.
- Downloads no longer skip updating files that already exist locally: the
  stale-local guard compared the disk mtime against the server mtime (always
  0 for format-v3 tree files), so updates were silently skipped, the stale
  copy was pushed back, and the updater's edit could be reverted. The guard now
  compares against the scan-time disk fingerprint, lazy placeholders always
  refresh, and `undo` restores files again.
- Conflict legs reloaded from a snapshot head now carry only the visible leg's
  size (other legs are size-unknown), so non-representative versions no longer
  fail size verification, and EditDelete conflicts flatten as present files to
  match the tree's visible-leg semantics.
- `log` now reports changed paths across every snapshot parent instead of only
  the first.
- Reachability manifests accepted up to 64 MiB (was 8 MiB, ~130k objects), so
  large workspaces no longer hard-fail publication.
- Sync/land/dispatcher locks held by a live process are no longer broken out
  after 10 minutes: a second sync could previously run concurrently with a
  legitimate long-running chunked upload, and tray sync state could be
  misreported. Dead-process locks are still broken immediately; a 24-hour
  guard covers PID reuse, and same-process re-acquire refreshes the lock
  timestamp.
- Predictive hydration clears the placeholder read-only bit before writing, so
  prefetch works on Windows too, and it logs failures instead of silently
  skipping.
- `summary --summarize` falls back to the plain path listing when the summary
  tool exits without reading its input, instead of failing the whole command.
- Reachability manifests keep the chunks of hidden conflict legs: a large
  chunked version behind a small visible conflict leg (for example from agent
  land) is no longer omitted, so server GC cannot delete chunks that
  `conflicts keep --cloud` later needs.
- Status-publish failures no longer kill the supervised background job:
  a failed status write (for example a full disk) is logged and the
  supervisor keeps supervising its children instead of exiting into a
  launchd restart loop.
- The Windows product smoke now validates the supervised lifecycle
  (supervisor + tray scheduled tasks with hub/workspace children verified via
  the supervisor status file) instead of the legacy per-component tasks.
- The supervised background job reaps its previous instance's orphaned
  children on startup (identity-checked), so a supervisor restart can no
  longer leave the private hub wedged by the old process's runtime lock and
  port, and it publishes an initial status snapshot so readers never see a
  stale previous instance.
- The supervised background job is cross-platform and resilient: the tray
  child is no longer spawned on Windows (which keeps its own scheduled task),
  a transient or corrupt supervisor registry no longer kills the supervisor
  and orphans its children (it logs and retries), and legacy-job migration
  now reads the correct plist argument index for the workspace path.
- The supervised background job honors the restart policy: children that
  exit cleanly with restart-on-zero disabled (for example the tray after the
  user quits it) stay stopped instead of being relaunched within half a
  second, and clean-exit children no longer spin without backoff. Status is
  published on every state change instead of only every five seconds, so
  `service install|start|stop` no longer races its own timeouts. Legacy
  per-component launchd jobs are migrated only after the supervisor job is
  proven running, so a supervisor startup failure can no longer leave the
  machine without background services.
- The supervised background job no longer kills arbitrary processes: stray
  watcher detection requires a fresh `watch.pid` marker and verifies the
  target's command line belongs to this workspace's FeanorFS watcher before
  signaling, and the supervisor takes an exclusive `supervisor.lock` so two
  instances can never race to spawn the hub and workers.
- The C ABI (`ffs_*`) rejects NULL required string arguments instead of
  dereferencing them (undefined behavior); the generated `feanorfs.h` now
  declares the agent-signal and integrator functions it was missing.
- The change watcher ignores only FeanorFS's own numeric temp-file names
  (`.feanorfs-tmp-<pid>-<seq>-<attempt>`); user files that merely share the
  prefix now trigger syncs again.

### Performance

- A durable per-workspace uploaded-object registry skips re-uploading tree,
  snapshot, chunk, and undo blobs the hub already accepts; unchanged subtrees
  no longer re-upload byte-identical ciphertext on every sync. A rejected
  manifest clears the registry and retries once with full uploads.
- Large-file reads (hydrate/cat/reachability) check the verified local object
  cache before the network, chunk uploads skip unchanged chunks and run with
  bounded concurrency, and local object-cache pruning is throttled to once per
  minute per workspace.

## [0.7.11](https://github.com/rapm94/feanorfs/compare/v0.7.10...v0.7.11) - 2026-08-04

### Fixed

- Consumer `start` now waits for a transient tray status scan to release the
  workspace lock, so stopping and immediately resuming a mirrored folder does
  not incorrectly report that another terminal is syncing it.

## [0.7.10](https://github.com/rapm94/feanorfs/compare/v0.7.9...v0.7.10) - 2026-08-04

### Fixed

- Periodic tray refreshes now coalesce while a slow workspace status scan is
  still running, leaving the managed sync worker a fair opportunity to acquire
  the workspace lock instead of reporting false concurrent-sync failures.
- macOS package upgrades now stop the previous user tray and its read-only
  status subprocess before refreshing hub and workspace login jobs, ensuring
  every running component moves to the newly installed version.
- macOS upgrades now preserve obsolete `~/.local/bin` CLI and tray copies in a
  recoverable global backup before they can shadow the native package, and the
  terminal installer no longer skips managed-service refresh while suppressing
  first-run UI.

## [0.7.9](https://github.com/rapm94/feanorfs/compare/v0.7.8...v0.7.9) - 2026-07-20

### Fixed

- The desktop tray now enforces one process per signed-in user, preventing
  duplicate tray icons when login startup and a manual launch overlap.
- Mirrored-folder paths and other dynamic tray labels now have a consistent
  width bound with middle ellipses, while native dialog copy wraps long paths
  and errors instead of expanding across the screen.
- Windows now recognizes its native lock-contention result when another tray
  already owns the singleton lock, matching the macOS and Linux behavior.

## [0.7.8](https://github.com/rapm94/feanorfs/compare/v0.7.7...v0.7.8) - 2026-07-19

### Fixed

- macOS package upgrades now hand the installed CLI and tray to the existing
  per-user service refresh path before opening the tray.
- Installation refresh skips disconnected or stale recent folders without
  deleting their encrypted state, while refreshing every available workspace,
  the private hub, and the tray.

## [0.7.7](https://github.com/rapm94/feanorfs/compare/v0.7.6...v0.7.7) - 2026-07-19

### Fixed

- Windows release checksum files now use portable LF line endings, with a
  publication-time regression check, so standard Unix `sha256sum -c` and
  `shasum -a 256 -c` verification work without rewriting release evidence.

## [0.7.6](https://github.com/rapm94/feanorfs/compare/v0.7.4...v0.7.6) - 2026-07-19

### Fixed

- The Windows product smoke now uses a verified-clean login profile so Task
  Scheduler workers resolve the same private global state as the foreground
  client, validates that projects remain free of FeanorFS metadata, and removes
  only state it proved absent before the test.
- The cross-platform tray smoke now verifies pause state through the public CLI
  and explicitly proves that pause and resume never create project-local
  metadata.

## [0.7.4](https://github.com/rapm94/feanorfs/compare/v0.7.3...v0.7.4) - 2026-07-19

### Fixed

- The macOS launchd product smoke now uses a verified-clean login account home,
  matching how background services resolve global workspace state, and removes
  only the state and launch agents it proved did not exist before the test.

## [0.7.3](https://github.com/rapm94/feanorfs/compare/v0.7.2...v0.7.3) - 2026-07-19

### Fixed

- `start` and service restarts now wait for the managed workspace worker to
  actually reach its running state before reporting success, with a bounded
  actionable failure instead of a premature tray/CLI success message.

## [0.7.2](https://github.com/rapm94/feanorfs/compare/v0.7.1...v0.7.2) - 2026-07-19

### Fixed

- Workspace rename identity now includes the directory creation time, preventing
  a deleted folder's reused filesystem inode from attaching an unrelated
  workspace state or encryption key. Filesystems without a stable creation time
  fail safe by disabling identity-based rename recovery.
- Tray availability tests use an injected workspace probe instead of requiring
  a separately installed CLI, keeping the release matrix deterministic without
  changing the tray's production CLI-backed behavior.

## [0.7.1](https://github.com/rapm94/feanorfs/compare/v0.7.0...v0.7.1) - 2026-07-19

### Added

- Zero-litter workspace state: config, credentials references, cache, refs,
  objects, manifests, agents, conflicts, locks, logs, and custom ignore rules
  now live under opaque `~/.feanorfs/workspaces/<id>/` directories.
- `feanorfs ignore [PATTERN]` lists or changes per-workspace gitignore-syntax
  rules without adding a file to the project.

### Changed

- Existing project-local state and ignore rules migrate transactionally into
  global state, including a verified cross-filesystem copy fallback,
  interrupted-migration recovery, conflict-path relocation, folder-rename
  identity tracking, and quarantine of ambiguous prior global copies.
- Agent copies now separate `worktree/` from transport `state/` under the
  global root, so agent metadata can never appear as agent-authored work.

### Fixed

- `.git/`, `.jj/`, and legacy FeanorFS metadata are hard-excluded from scans,
  watcher events, mirror state, and conflict state. Cleanup preserves every
  local byte while removing accidental encrypted copies and stale conflicts.
- macOS private hubs now register through the native DNS-SD responder, while
  clients correlate the CA-derived service instance and retain pinned-CA TLS
  hostname verification. Discovery waits through IPv6-only resolution events
  and uses Avahi's system D-Bus resolver on Linux before its pure-Rust fallback,
  remaining stable across DHCP changes without persisting a numeric address or
  changing TLS SNI.
- Local objects/manifests, recovery temporaries, logs, download staging, and
  abandoned atomic-write files have bounded retention and cleanup. Large-file
  materialization stages beside its destination to remain atomic on external
  volumes.
- Format-v3 pull-only sync never publishes a downloader's unrelated local-only
  files or manifests; it records the remote head as the last agreed state and
  keeps remaining local work pending locally.
- Cloud conflict resolution now publishes only the explicitly resolved paths
  over the current hub head, so unrelated local work is neither uploaded nor
  discarded.

### Security

- Global workspace directories are private (`0700`) and sensitive configs are
  `0600`; secrets remain in the OS credential store or protected fallback.
  Migration never silently discards divergent state.

## [0.7.0](https://github.com/rapm94/feanorfs/compare/v0.6.4...v0.7.0) - 2026-07-19

### Added

- make desktop releases product-aware
- preview non-empty joins safely

### Fixed

- publish hub blobs atomically
- make desktop recovery and folder listing reliable

## [0.6.4](https://github.com/rapm94/feanorfs/compare/v0.6.3...v0.6.4) - 2026-07-18

### Fixed

- Linux watchers ignore non-mutating access/open notifications, preventing a
  scan from triggering an endless series of zero-change scans.
- Reinstalling an updated tray service now stops the running old executable
  before replacing and starting the service definition.
- Linux service stops now wait for the watcher and sync lock to clear before
  an upgrade sync begins, removing a first-run lock race.

## [0.6.3](https://github.com/rapm94/feanorfs/compare/v0.6.2...v0.6.3) - 2026-07-18

### Added

- `feanorfs conflicts keep --all --local` resolves every pending workspace
  conflict with the current folder's versions in one bounded operation,
  records each choice, and publishes one resolution snapshot.

### Fixed

- Private hubs now publish their actual non-loopback IPv4 addresses explicitly
  and re-announce them when interfaces change. This restores discovery from
  Linux hosts while retaining DHCP resilience and CA-bound TLS names; no LAN
  address is embedded in FeanorFS configuration or release code.
- Bulk local conflict resolution preserves legacy format-v2 behavior while
  format-v3 workspaces keep encrypted snapshot publication and history.
- Workspace recovery can reach its own managed private hub when same-host mDNS
  is unavailable, but only after the local hub CA and persisted port match the
  pinned capability; TLS hostname verification and bearer authentication stay
  enabled over the loopback route.

## [0.6.2](https://github.com/rapm94/feanorfs/compare/v0.6.1...v0.6.2) - 2026-07-18

### Added

- A stable multi-folder tray switcher that shows every followed folder, keeps
  actions scoped to the selected workspace, and gives immediate native
  feedback when a folder is added.
- A fail-closed encrypted hub-transfer maintenance path that copies and
  verifies complete reachable format-v3 history, accepts only loopback HTTP,
  preserves rollback data, and resumes safely when the destination has already
  advanced from the transferred head.

### Changed

- Tray menus now stay open reliably during pointer movement, avoid unnecessary
  native menu replacement, and describe managed background sync without the
  confusing “another terminal” wording.

### Fixed

- Directory entries in `.feanorfsignore` now prune before traversal, preventing
  ignored trees such as legacy hub storage from entering snapshots.
- New-folder setup, recent-workspace selection, and migration diagnostics now
  report actionable results without hiding successful additions or naming a
  background service as an external sync owner.
- Hub transfer seeds current encrypted local objects before conflict
  continuation, tolerates bounded live-filesystem races, and never publishes a
  partial or unrelated destination history.

### Security

- Temporary compatibility hubs can bind explicitly to loopback, keeping
  plaintext maintenance endpoints off the LAN; destination objects are
  Blake3-verified before authenticated head publication and configuration
  cutover.

## [0.6.1](https://github.com/rapm94/feanorfs/compare/v0.6.0...v0.6.1) - 2026-07-18

### Fixed

- Keep the Arch clean-install smoke on the official x86-64 image while proving
  ARM64 through exact Arch package metadata/payload checks and native
  Debian/Fedora execution; Docker's official Arch image has no ARM64 manifest.

## [0.6.0](https://github.com/rapm94/feanorfs/compare/v0.5.0...v0.6.0) - 2026-07-18

### Added

- Native tray-first installers for every supported desktop family: a universal
  macOS DMG containing the exact signed package, an Inno Setup Windows EXE, and
  Arch/Manjaro `.pkg.tar.zst` packages alongside Debian `.deb` and Fedora
  `.rpm` products.
- Clean-package smoke coverage for Arch Linux and install/PATH/uninstall smoke
  coverage for the Windows installer.

### Changed

- Finder package installation and the Windows setup wizard now open the same
  public `--first-run` tray chooser used by the verified script installers.
  Start and join continue to delegate to the merged secure `feanorfs start`
  engine; installers handle no tokens, pairing capabilities, or encryption
  material.

### Security

- macOS publication now requires notarization and stapling for both the signed
  package and its DMG container. Windows publication requires Authenticode on
  the installer EXE as well as both embedded executables. Arch packages receive
  exact-payload checks, SHA-256 files, clean-container execution, and GitHub
  provenance attestations.

## [0.5.0](https://github.com/rapm94/feanorfs/compare/v0.4.0...v0.5.0) - 2026-07-18

### Added

- Seamless first-machine hosting: with no saved connection, `feanorfs start [folder]` creates a native-TLS private hub under `~/.feanorfs/hub-data`, installs a credential-free per-user hub service, syncs, installs the workspace watcher, and registers the desktop tray. `start --host` explicitly selects that path; `serve` remains the advanced foreground/server surface.
- Automatic per-workspace user services: `feanorfs start` now syncs, installs background sync at login, and returns; `service install|status|start|stop|uninstall` provides recovery controls.
- Universal macOS Installer package containing `/usr/local/bin/feanorfs` and a proper `/Applications/FeanorFS.app`; the tray registers at login and coordinates exclusive actions with managed workspace services.
- Cross-platform desktop tray for macOS, Linux, and Windows, with colocated CLI discovery, per-user login registration, native folder/dialog integration, and no duplicate sync or cryptography implementation.
- Linux x86-64/ARM64 checksummed and attested `.deb`/`.rpm` desktop packages with declared GTK/AppIndicator/libxdo/portal dependencies, application-menu launchers, exact-payload verification, and a checked tar fallback; plus fail-closed Azure Authenticode signing for the Windows x86-64 CLI/tray bundle.
- One recommended Unix installer that automatically selects the signed macOS package or verified native Linux package, delegates dependency resolution to `apt`/`dnf`/`yum`, and truthfully falls back to the tar or CLI-only path when appropriate; a PowerShell installer verifies Windows checksums, exact contents, and both executable signatures and creates a Start menu shortcut.
- Tray-first onboarding: the system tray app now stays alive without a configured workspace and offers a native **Start Mirroring a Folder…** picker that delegates to the secure `feanorfs start` flow.
- Tray-to-tray onboarding: the receiver's **Join Another Computer…** action accepts a pasted `fnp1`/`fnp2` in masked native UI, chooses a destination folder, and delegates through bounded stdin to the existing zeroizing `PairCode` and `run_start` path without Terminal.
- Reversible folder offboarding: `feanorfs stop [folder]` and the tray's confirmed **Stop Mirroring This Folder…** action uninstall automatic sync and remove the recent-workspace entry while preserving files, encrypted setup, credentials, remote snapshots, and private hubs for later resume.
- Comprehensive lifecycle diagnostics: `feanorfs doctor` now checks automatic workspace sync, tray registration, locally owned private-hub persistence, authenticated mirror reachability, E2EE, format-v3 trees, and local state; global `--json` returns stable secret-free check records for automation.
- Native tray diagnostics and repair: **Check System Health…** reads only `doctor` check names/statuses, displays generic labels without workspace identifiers or endpoints, and offers explicit **Repair Mirroring** through the existing flag-safe `start -- <folder>` lifecycle instead of requiring Terminal.
- Safe update awareness: `feanorfs update` performs a bounded HTTPS-only semantic-version check against the official stable GitHub release, rejects noncanonical metadata/URLs, and powers the tray's explicit **Check for Updates…** / **Open Release Page** flow without downloading, installing, or executing artifacts.
- Privacy-safe migration evidence: `feanorfs doctor --migration-report` reads only local workspace format versions and emits deduplicated aggregate v1/v2/v3, unsupported, and unreadable counts. It never resolves credentials, contacts a hub, or reports paths, workspace IDs, labels, endpoints, credential references, relay routes, keys, tokens, or capabilities; legacy decryption remains gated on representative field evidence.
- Recoverable tray history: unavailable workspace folders are labeled and disabled instead of failing when selected. A confirmed **Remove Unavailable Folders…** action warns about disconnected external drives and delegates one locked, atomic recent-list cleanup to the CLI without changing files, encrypted setup, credentials, services, hubs, or remote snapshots.
- Tray-first installer handoff: after every checksum, signature, architecture, and payload check succeeds, interactive macOS, Linux, and Windows desktop installs open the exact installed tray with a non-secret `--first-run` hint. An unconfigured tray immediately offers custom **Start Mirroring a Folder…**, **Join Another Computer…**, and **Not Now** buttons, routing the first two into the existing secure menu actions without receiving a capability; existing workspaces never re-prompt, and **Not Now** leaves the tray available. Root/headless sessions and `FEANORFS_NO_LAUNCH=1` remain noninteractive; CLI-only fallbacks never launch a tray. The macOS app resolves its packaged CLI at `/usr/local/bin/feanorfs` without relying on LaunchServices `PATH`.
- Opaque per-folder workspace IDs: implicit new mirrors use distinct random `fsw1-…` identifiers instead of sharing `default`; explicit `--workspace` remains available for manual linking.
- Single-use LAN pairing: `feanorfs pair` and **Pair Another Computer…** produce an `fnp1-…` code that the receiver supplies through **Join Another Computer…** or the equivalent `start`; mDNS discovery, initial sync, and background setup are automatic.
- Stable private-hub addressing: automatic hubs use a CA-derived `feanorfs-….local` hostname whose mDNS addresses follow interface and DHCP changes, removing the normal router-reservation step.
- Native Rustls HTTPS: `feanorfs serve` now creates a durable private CA by default, refreshes interface certificates, and emits an `fnh1-…` secure hub invite; `--allow-http` is explicit.
- Zero-flag hub authentication: generate and persist a private 64-hex bearer token, reuse it after restart, and rotate it with explicit `--token`.
- Secure hub/workspace capabilities carry only public CA certificates so reqwest/Rustls can verify private hubs across LAN address changes.
- Fail-closed macOS packaging: secret-free native builds are combined into universal binaries, then require Developer ID Application and Installer signatures, Apple notarization, a stapled ticket, Gatekeeper package acceptance, and published evidence before upload.
- Signed-release Keychain gate: run the Developer ID CLI against an isolated workspace, require redacted config plus a readable native credential, delete the test item, bind the result to the packaged CLI hash, and publish the smoke record with the release.
- Offline private-hub recovery: `serve recovery export|import` preserves the hub CA and bearer token in an encrypted, crash-safe bundle so restored hubs retain existing client trust.
- Offline workspace recovery: `recovery export|import` and native tray actions protect the complete portable workspace capability with Argon2id + XChaCha20-Poly1305, fail before local writes on wrong-passphrase or tamper, use atomic `0600` files, and restore through the same initial-sync/service/tray `start` path.
- Fail-closed hub trust refresh: `start fnh1-… <existing-folder>` authenticates a replacement HTTPS CA/token and existing opaque head before preserving the folder's workspace ID, E2EE key, refs, files, and encrypted history.
- Crash-safe private-hub identity rotation: `serve recovery rotate` writes a mandatory encrypted backup, replaces the stopped hub's CA and bearer token behind a durable resume fence, removes stale leaf material, and preserves all opaque storage.
- Off-LAN private-hub transport: `start --relay <URL>` persists a random 256-bit route for an owned automatic hub, whose credential-free service maintains outbound WebSocket offers. Remote clients tunnel the existing Rustls stream through a loopback bridge, preserving hub CA verification and bearer authentication end to end. `serve --relay` enables both this bounded tunnel and `fnp2` pairing; `--pair-relay` remains a compatibility alias.
- Off-LAN pairing rendezvous: `fnp2` capabilities carry a public 128-bit session ID plus the relay URL and client-only 80-bit secret; the relay forwards bounded opaque WebSocket frames while SPAKE2, AEAD, and key confirmation remain end to end. Stored private-hub relay settings are reused automatically by the tray and CLI.
- Standard `feanorfs --version` installation/support output.
- Hardened opaque-relay OCI product: trusted tags publish the existing `feanorfs serve --relay` binary for amd64/arm64 as a non-root, read-only-capable image with protected persistent identity, authenticated health checks, SBOM, and digest-bound provenance.

### Changed

- Make fresh automatic private hubs survive a local port-3030 collision by scanning a bounded stable fallback range and atomically persisting the selection; existing hubs keep their endpoint, and service arguments remain limited to the protected hub-data path.
- Make tray failure copy state the unavailable operation, reassure users when files or workspace access were preserved, and provide a concrete retry, reinstall, or `feanorfs doctor` path instead of exposing `FEANORFS_BIN`, “watcher,” or generic “feanorfs failed” messages.
- Gate native Windows desktop artifacts on a full one-command host, redacted Credential Manager persistence/reload/cleanup, Task Scheduler hub/workspace/tray, TLS, doctor, MCP, and reversible stop/resume smoke; repeat it after Authenticode verification before signed publication.
- Gate native Linux desktop publication on clean installs of the exact `.deb` and `.rpm` artifacts in digest-pinned Debian 13 and Fedora 44 containers, including an idle format-v3 encrypted one-shot workspace with private config and real snapshot objects plus tray startup against that workspace under isolated Xvfb/D-Bus sessions.
- Keep MCP `sync_status` concise: return the mirror state, local file count, actionable pending paths, conflict/offline state, rollback warning, and skipped-symlink count without serializing the complete local file map.
- Replace the low-adoption tray password-dialog dependency with a narrow platform adapter: built-in masked AppleScript and WinForms prompts on macOS/Windows, plus packaged `zenity` with `kdialog` fallback on Linux.

### Security

- Reject human passphrases, uppercase/non-hex values, and wrong-length manual E2EE keys before writing new format-v2/v3 workspace or global configuration. Generated 256-bit keys remain the canonical path; legacy format-v1 keys stay readable for migration and optional rekeying.
- Keep the automatic hub's bearer token, CA private key, workspace E2EE key, and invites out of service argv, environment variables, logs, and discovery; its supervised command receives only the protected hub data-directory path.
- Store unattended E2EE keys and server tokens in macOS Keychain for signed releases, Windows Credential Manager, or Linux Secret Service; config JSON keeps only a random reference. Unsigned macOS/source builds and unavailable stores retain the atomic private-file fallback, while migrated configs fail closed on credential-store errors.
- Protect `~/.feanorfs/recent.json` updates with a private lock and atomic replacement; malformed state now fails explicitly instead of being silently overwritten during start/stop races.
- Keep encryption keys and server tokens out of service-manager arguments, and create atomic Unix credential directories/files and their temporary replacements with `0700`/`0600` permissions.
- Protect LAN invite delivery with SPAKE2, ChaCha20-Poly1305, explicit key confirmation, three-attempt rate limiting, expiry, secret zeroization, and secret-free mDNS metadata.
- Keep mDNS outside the trust boundary: stable endpoint adoption requires normal TLS verification against the invite-pinned public CA plus a successful authenticated hub probe; forged advertisements can cause denial of service but cannot impersonate the hub.
- Hide recovery keys and capability invites from redirected output unless explicitly requested; never disable TLS certificate verification.
- Protect hub recovery bundles with Argon2id and XChaCha20-Poly1305; validate CA/key identity, require an offline runtime lock, and fence partial multi-file imports until resumed.
- Protect workspace recovery kits with Argon2id and XChaCha20-Poly1305; expose no capability metadata, refuse implicit overwrite, and keep passphrases plus decrypted invites out of argv, environment variables, and logs while the tray supplies only a bounded stdin pipe.
- Keep tray recovery passphrases confined to masked platform UI, capped captured output, zeroizing memory, and the CLI child's bounded stdin; dialog commands contain only static scripts and public labels.
- Keep receiver-side pairing capabilities out of argv, environment variables, and logs; the tray sends one bounded stdin line, and the CLI validates it before folder creation or configuration writes.
- Refuse plaintext or tokenless hub identity refreshes, and leave existing connection settings untouched when replacement TLS or authentication cannot be verified.
- Rotate compromised hub CA/token material together, require offline exclusive access and a recoverable encrypted replacement identity, and force explicit capability re-pairing on every old client.
- Keep off-LAN pairing secrets, invites, bearer tokens, and workspace metadata out of relay URLs/state/logs; require WSS outside loopback tests; bound pairing and tunnel queues, concurrency, frames, bytes, and lifetime; zeroize client pairing-capability copies; and preserve hub CA verification plus bearer authentication inside the relayed TLS stream.

### Fixed

- Wait for the LAN pairing service to be announced before showing its one-time tray/CLI code, bound automatic-hub readiness probes so slow network attempts cannot hide startup failures or outlive the user-facing deadline, preserve native Windows SQLite paths without URL parsing, reserve enough Windows main-thread stack for consumer onboarding, register Windows task executables and arguments separately so long consumer paths remain valid, use native Windows process-liveness checks for watcher and sync-lock state, document hosted-macOS multicast limitations without weakening non-hosted LAN product smoke, avoid macOS SDK-smoke broken pipes, and keep Windows product smoke state out of PowerShell's read-only automatic variables while reporting redacted lifecycle diagnostics.
- Preserve Unix parent-directory durability after atomic private writes while avoiding unsupported directory `sync_all` calls on Windows for recovery kits, automatic-hub endpoint/relay state, and private server identity files.
- Treat Windows drive paths and ordinary colon-bearing names as folders in the merged `start [target] [folder]` flow instead of misclassifying them as scheme-free servers; bare endpoints remain available for unambiguous localhost, IP, and dotted-host values with an explicit port.
- Prevent embedded local hubs from inheriting a bearer token cached for an unrelated remote hub.
- Stop `doctor` from reporting a reachable but non-persistent workspace as healthy; failures now state what was preserved and provide a concrete recovery command instead of aborting on the first connection error.
- Make macOS `service stop` unload and preserve its launchd job so `KeepAlive` cannot immediately respawn it; the tray no longer starts a shadow watcher for a stopped managed service.
- Wait for the macOS watcher process to release its sync lock after launchd unloads it, preventing package upgrades and tray-exclusive actions from racing the terminating process.
- Present tray pairing in a native, terminal-free one-time-code dialog. The CLI child retains mDNS and cryptography, emits only the expiring code and TTL through a captured pipe, keeps the code out of argv/logs, and is terminated when the dialog closes.
- Refresh and restart an automatic host's TLS leaf before LAN pairing so laptops moved between networks advertise an address covered by the server certificate.
- Replace fixed LAN-IP invites with the durable CA-bound hostname, auto-update advertised addresses, retain an IP fallback for custom loopback hubs, and recover existing numeric configurations without retrying ambiguous publication requests.
- Detect same-path binary replacements with path-plus-Blake3 service identities, then restart the managed hub, workspace watcher, and tray onto the upgraded bytes. Background `start` now coordinates with an existing managed watcher, releases its workspace handles before launching the replacement, and restores the service if the initial sync fails.
- Make an ordinary `start <existing-folder>` refresh its locally owned private-hub service after a same-path package upgrade; users do not need to rediscover or pass `--host` for lifecycle repair.
- Read the stable Windows Task Scheduler state instead of localized status text so upgrades stop active managed watchers and do not relaunch an already-running tray.
- Read the automatic private hub's actual Windows Task Scheduler state instead of treating every installed hub task as stopped, allowing `doctor` and restart decisions to distinguish running, stopped, and missing hubs correctly.
- Register the Windows tray with Task Scheduler's interactive user token so the menu is visible in the logged-in desktop session instead of allowing a background-only tray process.
- Upgrade Axum to 0.8.9, reqwest to 0.13.4, tower-http to 0.7, and add axum-server 0.8/Rustls 0.23 plus rcgen 0.14.8 for maintained native TLS.
- Upgrade the tray stack to tray-icon 0.24.1, muda 0.19.3, and tao 0.35.3; move filesystem watching to notify 8.2, AEAD to ChaCha20-Poly1305 0.11, randomness to getrandom 0.4, and interface discovery to if-addrs 0.15 while preserving Rust 1.88 support.
- Upgrade the Node SDK toolchain to napi-rs 3 (including its `create-npm-dirs` package workflow), diff rendering to diffy 0.5, and executable discovery to which 8; keep SQLx, notify, SPAKE2, Argon2, and constant-time comparison on their newest stable Rust-1.88-compatible lines, and retain tokio-tungstenite 0.29 while Axum 0.8.9 uses it so release binaries contain one WebSocket protocol stack instead of both 0.29 and 0.30.
- Refresh the Rust-1.88-compatible Linux credential stack to zbus 5.18 and its current zvariant/zbus-name patch releases.
- Exercise the expanded macOS package as a real product in CI: one-command private hosting, credential-free launchd arguments, tray startup, authenticated TLS, MCP discovery/status, and secret-protected LAN pairing readiness.
- Keep human `status` output bounded when dependency trees contain thousands of skipped symlinks; `--json` still returns the complete sorted list.

## [0.4.0](https://github.com/rapm94/feanorfs/compare/v0.3.3...v0.4.0) - 2026-07-17

### Added

- *(common)* add encrypted snapshot models

### Fixed

- *(release)* focus distribution on FeanorFS

### Other

- *(release)* defer npm publication
- document format v3 release
- harden quality and release gates ([#6](https://github.com/rapm94/feanorfs/pull/6))

## [0.3.0] - 2026-07-09

### Added

- **Tray MVP (`feanorfs-tray`):** macOS menu-bar companion shelling `feanorfs --json` — state icon, pause/resume, open folder, workspace switcher, conflict keep actions, and agent land shortcuts.
- **Tray CLI:** hidden `feanorfs tray status|pause|resume|recent|activate` commands and `TrayStatusResult` contract in `common/src/tray_contract.rs`.
- **Agent SDK:** embeddable `feanorfs-agent-core` crate with C ABI (`feanorfs-ffi`) and Node.js bindings (`@feanorfs/agent`).
- **Release attestations:** GitHub Artifact Attestations on release archives/installers.

### Changed

- Agent and conflict logic moved from client into `agent-core`; client delegates to the SDK.
- `feanorfs start` registers the workspace in `~/.feanorfs/recent.json` for the tray switcher.
- Tracing warnings route to stderr so `--json` stdout stays clean.

### Fixed

- Sync lock check ignores the current process pid (fixes false "syncing" in tray status).
- Watch loop skips sync while paused and refreshes `watch.pid` on poll so long-running watchers are not marked stale.
- P-4 JSON gaps: `conflicts show --json`, `ConflictKeepResult`, events `mirror_state` snake_case.
- Server: streamed downloads, WAL pragmas, route hardening.

## [0.2.0] - 2026-07-05

### Added

- **Single binary:** install `feanorfs` only — sync client and blob hub (`feanorfs serve`) in one executable. `feanorfs-server` remains an optional legacy server-only release artifact.
- **Agent loop (complete):** `agent check`, `agent land`, `agent refresh`. `agent commit` remains a `land` alias.
- **`conflicts keep`** — resolve with `local`, `cloud`, `both`, or `--file <reconciled>` (`conflicts resolve` aliased).
- **Conflict artifacts** use `.original` / `.local` / `.cloud` suffixes (legacy `.base`/`.ours`/`.theirs` still readable).
- **`feanorfs start`** — one-flow connect + mirror + sync + watch.
- **`feanorfs migrate`** — pull, re-seal AEAD blobs, bump workspace to format v2.
- **`feanorfs events`** — NDJSON event stream for orchestrators.
- **`feanorfs mcp`** — MCP tool server for orchestrators.
- **`conflicts show` / `conflicts open`** — terminal diff and editor compare handoff.
- **Default ignores** — built-in denylist (`target/`, `node_modules/`, …) plus `.feanorfsignore`.
- **Process sync lock** — `.feanorfs/sync.lock` serializes concurrent sync/land passes.
- **Land lock** — `.feanorfs/land.lock` serializes concurrent agent lands.
- **Server GC** — `feanorfs serve --gc-only` and `--gc-interval` periodic blob/tombstone cleanup.
- **Security:** `format_version` in config; format v2 rejects legacy XOR blobs (`LegacyPolicy::Reject`); 64-hex encryption key enforced on v2 workspaces.
- **Spawn:** pre-sync honest base, placeholder refusal, APFS `reflink` with copy fallback, `--no-sync` / `--replace` flags.
- **Placeholders:** lazy placeholders written read-only; hydrate clears the bit.
- **Unicode:** paths normalized to NFC before DB/server.
- **`FEANORFS_AGENT` / `FEANORFS_AGENT_DIR`** env vars on `agent run`.
- **Sync scope docs** — [docs/sync-scope.md](docs/sync-scope.md) records ignore policy and admission criteria.

### Changed

- **CLI consolidation:** `start` absorbs create/join/resume (URL or `fnr1-…` positional). `config --key` replaces `show-key`. `agent status` merges list + check. Bare `feanorfs agent` and `feanorfs conflicts` default to list. `conflicts show --open` replaces `open`. Removed `conflicts resolve`.
- Hidden compatibility aliases: `setup`, `init`, `join`, `attach`, `connect`, `push`, `pull`, `watch`, `show-key`, `workspaces`, `events`, `mcp`, `agent check`, `agent commit`, `conflicts open`, `conflicts history`.
- `init`/`setup`/`attach` preserve legacy semantics (setup-only / link-only, no auto-sync+watch). `start` accepts folder paths, bare `host:port`, and re-link via invite or `--encryption-key`.
- New workspaces created via `start` / hidden `setup` write `format_version: 2`.
- AEAD decrypt failure message: "wrong encryption key for this workspace".
- Agent spawn runs a full sync first and refuses when the folder has pending conflicts.

### Fixed

- **release-plz:** workspace path dependencies now include version requirements so `cargo package` manifest verification succeeds.

### Security

- Format v2 workspaces hard-fail on non-AEAD blob decrypt (closes downgrade path when migrated). Run `feanorfs migrate` on existing v1 workspaces.

## [0.1.0] - 2026-06-23

### Added

- Initial release of FeanorFS, a developer-focused zero-knowledge filesystem sync tool.
- **Client CLI** (`feanorfs`) with subcommands: `init`, `status`, `push`, `pull`, `sync`, `hydrate`, `cat`, `watch`.
- **Server** (`feanorfs-server`) — Axum-based blob storage server with SQLite metadata coordination.
- **End-to-end encryption** via Blake3 XOF symmetric XOR keystream (legacy; superseded by AEAD for new blobs).
- **Content-addressed storage**, **local cache**, **lazy hydration**, **real-time watch**.
- **Agent workspaces**, **library API**, **`--json` output**, **catch-up summary**, **predictive hydration**.

[Unreleased]: https://github.com/rapm94/feanorfs/compare/v0.6.3...HEAD
[0.3.0]: https://github.com/rapm94/feanorfs/compare/v0.2.0...v0.3.0
[0.2.0]: https://github.com/rapm94/feanorfs/compare/v0.1.0...v0.2.0
[0.1.0]: https://github.com/rapm94/feanorfs/releases/tag/v0.1.0
