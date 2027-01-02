# agent

## Purpose

Own agent workspace diffing, spawning, landing, refreshing, unattended runner lifecycle state, proposal generation, and focused validation tests. `../agent.rs` remains the public facade.

## Ownership

- `diff.rs` — three-way snapshot comparison and land candidate construction.
- `spawn.rs` — synchronized workspace copy with cleanup guard.
- `candidate.rs` — trusted fixed-check input selection, authenticated materialization, post-execution validation and local launch expiry.
- `land.rs` + `land/` — conflict-gated land orchestration, head publication, and guarded materialization.
- `refresh.rs` — preserve/replace refresh semantics.
- `runner/` (`mod.rs`, `contract.rs`, `store.rs`, `admission.rs`, `ownership.rs`, `session.rs`, `test_hooks.rs`, `tests.rs`) — durable body-free runner admission/execution state, generation-bound stores, lease-owning execution sessions, a read-only spawned-process identity for exact local orphan cleanup, configured-runner removal, and mutation guards.
- `runtime.rs` — agent-owned cache state and non-destructive legacy auxiliary-state adoption.
- `proposal.rs` — optional textual conflict proposals.
- `check.rs` and `tests.rs` — preview surface and name validation tests.

## Local Contracts

- Hold interactive ownership through claim completion and ephemeral removal. Manual replacement and cleanup probe for a live owner under the workspace lifecycle lock. Close the probe before moving the agent directory on Windows and keep the lifecycle lock through publication or rollback. Create the worktree root exclusively before arming rollback.
- Verification uses an authenticated format-v3 tree without conflicts. Skip credential-like paths, honor local input selection, preserve executable intent and recheck anchored inputs. Discard new outputs. Never register the candidate as a mirror.
- Persist the operator's ordered task profiles. Keep queue arguments out of argv. Preserve the request ID across pickup and explicit checkpoint continuation. Recovery requires the exact execution lease, ambiguous ID and original reply cursor. Preserve other pending requests.
- Persist canonical discovery capabilities with runner configuration. An absent set keeps legacy runners silent. Never infer liveness from a stored advertisement.
- Keep the ordinary command policy local and optional. Old runner records use the protocol adapter. Refuse policy changes with admitted or ambiguous work and disclose only counts and expiry in status.

- Head compare-and-swap is land commit point. Every clean landed blob is uploaded, authenticated back through the object cache, and fsynced before CAS; publication still precedes activation in the main worktree.
- Preserve `after-stage`, `after-cas`, and `after-materialize` fault boundaries. Activation uses the shared rollback/journal materializer so a retry can complete a committed land without structural partial state.
- Land validates the full canonical candidate and materialization projection before each commit path. File↔directory transitions are applied as one staged plan; concurrent ancestor/descendant shapes fail closed before CAS.
- Refresh takes land then sync locks, batches all remote additions/deletions into one structural plan, and advances the agent base only after activation succeeds.
- Supervised runner execution requires persisted `enabled=true`; explicit foreground execution requires `enabled=false`. Inbox admission and begin/spawn/terminal/delivery transitions exist only on an exact configuration-bound execution session that owns the lifetime lease. Admission validates the session mode against current enablement inside the same state update as all cursor/pending changes. Any dropped active session is ambiguous on reacquisition, and unobservable terminal delivery pins the request as `delivery_unknown` without retrying it or advancing its inbox cursor.
- Enabling and destructive reset acquire the lifecycle lock, exact-generation lifetime lease, then state lock. Disabling is intentionally asymmetric: it is a generation-checked state-only cancellation/admission-stop signal that preserves pending and active checkpoints while a supervised session finishes its current terminal transition; future supervised begin admission fails while disabled.
- Inbox failure/recovery accounting is session-bound but mode-agnostic, so the lease owner can record polling health after disable without admitting or clearing work.
- Ordinary refresh and land hold one operation guard for the full mutation: either the configured agent's nonblocking lifetime lease or the workspace lifecycle lock proving that agent cannot become configured mid-operation. Lock order is lifecycle then lifetime. Trusted runner refresh reuses the same implementation through an identity-checked execution session; unconfigured agents never gain runner state as a side effect.
- `land(clean_after=true)` rejects a configured runner before context/network/worktree activity and requires explicit runner removal. Unconfigured cleanup reuses its already-held operation lifecycle guard instead of reacquiring it.
- Runner removal holds the workspace lifecycle lock plus the nonblocking lifetime lease, requires disabled state and explicit discard for pending/active/attention state, and removes only `state/runner` so worktree, base, and runtime remain intact.
- Every configure/reconfigure persists a new random generation. All `RunnerStore` handles and lifetime leases bind that generation and fail stale after removal or replacement.
- Agent scan/materialization cache lives at `agents/<name>/state/runtime`; an agent worktree is never registered as another top-level workspace. First open copies only identity-verified legacy `local_state.json` under source/destination locks and preserves the legacy directory. `spawn --replace` rotates any existing named agent root, even when its worktree is missing, through the rollback guard so failure restores worktree/base/runtime together and success starts with a fresh runtime cache. A failed rollback reports and preserves the original backup; backup deletion begins only after the new worktree and base ref are published. `clean_agent` removes the owned worktree, base ref, and runtime state together.
- Spawn copies only from descriptor-anchored sources: `fclonefileat` on macOS for files without file flags, otherwise a create-new byte copy (unhydrated `--lazy` placeholders stay unhydrated); any clone failure falls back. Top-level build caches (`node_modules`, `.venv`, `.next`, `target`) seed fail-soft via APFS `clonefile` (`CLONE_NOOWNERCOPY`) on macOS or recursive `reflink::reflink` (`clone_directory_with`, aborting and cleaning up on the first error so cache seeding never byte-copies) on non-macOS unless `FEANORFS_NO_SEED_CACHES` is `1`/`true`/`yes`. Spawn skips per-file flushes and relies on the single `flush_worktree` barrier before `write_agent_base` publishes the base ref.
- Land and spawn run a sync pass that publishes only its own scan. If the folder differs afterwards they fail as retryable volatility instead of adopting unpublished edits as the land gate or the agent base.
- A land adds exactly its landed paths to the last-synced view. Never record a fresh folder scan there: unsynced edits would read as agreed and the next pass would replace them.
- Folder changes after land gating must divert rather than overwrite.
- Prepare refresh snapshots before materializing any path and advance the base ref only after materialization succeeds. Ordinary refreshes retain a private manifest, while explicit replacement preserves its pre-operation parent.
- Conflict content is surfaced, never auto-merged into working files.
- On a definite land CAS conflict, stagger up to eight total attempts and skip the final unused recomputation. Never retry an uncertain publication as a definite conflict.
- One scope filter (`scope.rs::filter_diff_by_scope`) guards every land diff,
  CAS-retry recomputes included. A conflict it holds back keeps the agent base
  on the local working copy: against the committed head, the agent's side would
  read as a fresh edit and replace the remote one once the path is claimed.
- After a conflict land, the agent base records its exact published local
  legs. Safe refresh refuses an unresolved shared tree, then accepts an
  explicitly resolved version only where the agent has not edited those
  legs again. Land never adopts a committed head that still carries
  unresolved shared conflicts as the agent base (it records the local
  working-copy base instead); otherwise the agent's own leg would read as a
  fresh edit after resolution and be published over it. Continuous probes include shared-tree conflicts so restart
  cannot bypass that pause.

## Work Guidance

- Keep public operations re-exported from `../agent.rs`.
- Keep land phases typed and independently reviewable.

## Verification

- `cargo test -p feanorfs-agent-core --locked`
- `cargo test -p feanorfs-client --test sync_engine --locked`

## Child DOX Index

No child DOX files.
