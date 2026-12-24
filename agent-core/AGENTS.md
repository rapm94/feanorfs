# agent-core

## Purpose

Embeddable Rust engine (`feanorfs-agent-core`) for snapshot sync, agent workspaces, and coordination over in-process or HTTP transport: encrypted objects and heads, log/undo, spawn/status/refresh/land/clean, continuous reconciliation, runner state, signals, work intent, integrator assignment, conflict resolution, capability routing, and the unified coordination view. No CLI, watcher, summary, or predictive hydration. Consumers: `feanorfs-client`, `feanorfs-ffi`, `feanorfs-agent-node`.

## Ownership

- Public blocking API: `Runtime`, `Workspace` (one method per operation), `SpawnOptions`, `LandOptions`, `RefreshOptions`. Wire types live in `feanorfs_common`; JSON shapes follow [docs/agent-api.md](../docs/agent-api.md).
- Modules:
  - `dispatch.rs` — typed `CoreOperation` JSON dispatcher (`dispatch_core_operation`, `dispatch_core_operation_json`) over core non-coordination `Workspace` operations; compiles with and without the default `coordination` feature.
  - `objects/`, `prepared_tree.rs`, `snapshot.rs`, `snapshot_diff.rs`, `traversal.rs`, `history.rs`, `object_gc.rs`, `upload_registry.rs` — encrypted CAS objects (plus `O(depth)` checkout-free `resolve_path`, `list_dir`, `find_paths`, `read_entry_bytes`, `diff_tree_roots`, `unified_diff_path`, bounded `grep_tree`, and default client-side `is_peer_secret_path` redaction), refs, bounded traversal, log/undo, local cache GC (at most once a minute per workspace across processes; keeps the newest 50 manifests plus live refs, and reads closures to evict objects only above `FEANORFS_MAX_CACHE_BYTES`, 512 MiB default), latest accepted reachability closure.
  - `sync_pass/` — sync orchestration, negotiation, verified downloads, staged materializer with rollback and crash journal.
  - `large_file.rs` — 8 MiB AEAD chunks plus authenticated manifests.
  - `local/`, `state/`, `disk.rs`, `workspace_read.rs`, `workspace_layout/`, `workspace_state_registry/` (`mod.rs`, `index.rs`, `records.rs`, `leases.rs`, `retire.rs`, `tests.rs`) — `ClientDb` over `local_state.json` + incremental `local_state.wal`, scanning, descriptor-anchored reads, `measure_disk_usage` & `deduplicate_local_blobs` (linking local/hub blobs without mutating hub blobs), workspace-state identity, leases, and retirement.
  - `agent/` — spawn, land, refresh, hibernate/idle pruning, proposals, continuous leases (`continuous.rs`), runner lifecycle (`runner/`).
  - `conflicts/`, `conflict_artifacts.rs`, `tree_reconcile.rs` — conflict gate, artifacts, identity sidecars.
  - `messages.rs`, `signal_index.rs`, `fleet.rs` — `ffmsg1` send/inbox (resolves `cap:<capability>` recipients when the default-on `coordination` feature is enabled and validates foreign `about_workspace` snapshots by shape only), cached walked snapshots (never authority), and private atomic fleet state (`peers.json`, `fleet-manifest.json`, `peer-events.json`, `presence.json` with `PathPresenceOverlap`/`check_path_presence_overlap`) plus `com.feanorfs.fleet` OS/file secret indirection (32 KiB peer secret bound).
  - Optional `coordination` feature (default-on): gates `claim.rs`, `coordination.rs`, `work/`, `integrator/`, `resolution/`, `resolution_protocol.rs` (keeping core sync, conflicts, and workspace dispatch buildable with `--no-default-features`).
  - `work/` — `ffwork1` reducer, actions, and `orchestrator/work-state.json` projection.
  - `integrator/` — `ffint1` dispatcher state machine, offers seen by candidates, typed candidate replies, owner designation, conflict materialization.
  - `resolution/`, `resolution_protocol.rs` — exact-fingerprint jobs, guarded publication, `ffres1` reducer.
  - `coordination.rs` — pure lifecycle derivation (`agent next`, `--wait`), edit guard, capability roster and `ffcap1` announcements, `agent_identity`.
  - `claim.rs` — one-call protocol: `claim_scope` (propose + wait), `finish_work` (wait for landing, settle + complete), `coordinate_pass` (auto-accept non-overlapping scope); pure policies `claim_covered`, `claim_deadlock`, and `auto_decisions`.
  - `git_baseline.rs` — read-only `.git/HEAD` baseline and `ffbase1` mismatch detection.
  - `api/`, `hub.rs` + `hub/`, `hub_state/`, `tunnel.rs`, `mesh/`, `head.rs` — transports, embedded hub, opaque relay, mesh dialing/NAT/STUN/QUIC, bounded head waits.
  - `ctx.rs`, `crypto.rs`, `fs_util.rs`, `durable.rs`, `lock.rs`, `paths.rs` — shared helpers; path helpers live in `paths.rs` to avoid agent ↔ conflicts cycles.

## Local Contracts

### Storage, sync, and state

- `Runtime::new()` owns a multi-thread Tokio runtime; public methods `block_on` and stay valid inside existing Tokio contexts.
- Land uploads blobs/objects and fsyncs landed files before head CAS; the CAS is the commit point; worktree projection follows through the rollback-capable materializer and recovers from its journal.
- Published snapshots upload every referenced blob before their manifest; only an HTTP 412 missing-blob response clears the upload registry for one forced full re-upload pass, at most once per hour per workspace (`manifest-recovery.stamp`); repeats inside that window surface as ordinary sync failures.
- Reachability manifests cover the snapshot plus every ancestor closure down to the `history-floor` state file (≤256 snapshot ids). The walk stops at any ancestor whose hub-accepted closure is stored in `manifests/<id>` (`ffclosure1:<blake3>` first line; only published, chunk-expanded lists are marked; unmarked, damaged, and floor entries are walked) and extends it, so a commit costs its change, not the history.
- Every tree and file id in a closure has its whole closure listed: an ancestor that cannot be walked completely contributes only its snapshot id. Ancestor objects that are absent from the cache and 404 on the hub are skipped only while the hub serves the snapshot being published; otherwise the walk fails and is retried. The starting snapshot's own closure must be complete. When history passes the entry/work/path limits (work is eight times a single tree's) the trees of the oldest snapshots are left out with a warning while their ids stay listed; a stored closure that no longer fits is rebuilt newest first into half the manifest.
- `publish_reachability` runs `trim_history` once a day per computer (`history-trim.stamp`), and at once when a closure lists the root named in that stamp again. The head and every local ref (agent bases, `last-synced`) stay whole and uncounted; other trees are kept newest first until their extra file versions pass `MAX_HISTORY_BYTES` (1 GiB), while all snapshot ids stay listed. An older tree the hub already deleted is the cut point. The result is always a subset of the untrimmed closure, a failed trim publishes untrimmed, and hub retention decides when blobs go. An accepted closure that another accepted closure covers is never unioned back in, or `agent land` on an old base would name deleted blobs.
- When a manifest is still rejected after the cached-object re-upload, `publish_reachability` retries once with history cut at the snapshot's parents and records them as the floor only if the hub accepts that cut closure; a floor that already covers the parents never cuts further.
- HTTP object and manifest uploads retry only status 503 and a connection dropped mid-request, with jittered delays doubling from 50 ms to 2 s, ten times (≤11.15 s); both are idempotent. Legacy file/tombstone uploads and all other requests never retry here.
- A format-v3 pass publishes exactly its own scan plus the remote changes it applied (`agreed_view`); it never scans again before publishing. Edits made meanwhile were not uploaded, and naming them gets the manifest rejected and every file re-uploaded, so they wait for the next pass. `SyncPassOutcome.head` is the head the pass agreed on.
- Immutable tree resolution shares a bounded 16-entry `(state_dir, root_id)` LRU across `SyncCtx` passes for hub-or-cache reads only; cache-only reads always verify local objects. `PreparedTreeBundle` retains sealed ciphertexts for parallel `put_prepared_bundle` uploads, and dirty-path format-v3 pushes attempt an `O(k · depth)` ancestor splice before falling back to full rebuilds. `ApiClient::ensure_workspace_format_v3` memoizes confirmed format-3 workspaces per client instance.
- `HeadObserver` learns the head from its first answer before judging wait support: hubs wait only when `after` names a head. Without a known head it reports `unsupported`, so callers keep their periodic pass.
- Downloads never clobber touched files, ancestors, deletions, or placeholders: revalidate after staging, authenticate replacements, publish through no-follow handles, keep rollback backups, commit cache changes once. On Unix each file and directory is handed to the drive with `fs_util::flush_for_batch`, and one full barrier per phase (staged, backed up, published) precedes the journal write that depends on it. The materializer records published entries by inode and holds no descriptor per file. Recovery never deletes changed, untracked, or symlink content.
- Workspace and worktree reads are descriptor-anchored (`openat`/`O_NOFOLLOW` on Unix, checked fallbacks elsewhere); small uploads must reproduce the scanned hash before any network write.
- Unix activation moves every original into the stage `backup/` before it publishes anything. Recovery relies on that order: a journaled original (`original_readonly`) without a backup was never moved or is already restored, so it stays; a destination that differs from the staged inode while its backup exists is refused.
- Object, reachability, prepared-tree, diff, and history work share bounded object/work/output/path budgets; all response and object reads are length-bounded before allocation.
- `ClientDb`: exclusive `local_state.lock` → generation-validated cache/incremental WAL reload (shared lock for reads; re-read/parse only on external inode/mtime/WAL change) → mutate → atomic commit or `local_state.wal` append (`SetServerMtimes` included) → parent sync; missing state after construction is corruption; input capped at 128 MiB; canonical serialization streams without full clones; unknown schemas are rejected; legacy `local_cache.db` requires `feanorfs migrate`.
- Access log: ≤10 000 entries, weights finite and ≥0.001, deterministic eviction.
- `atomic_write_visible`/`_durable` write a temp file in the destination directory, sync, rename, and clean up on failure; `_durable` also syncs the parent.
- Sync-lock ownership is the kernel lock, never the diagnostic PID or age. The activity probe reports any held sync lock as active except those this process holds (`SyncLock` registers itself process-locally), because Windows locks are mandatory and hide the PID from other handles.
- Exclusive workspace-state leases retry contention for at most 500 ms (a child forked by another thread briefly inherits descriptors), then fail closed.
- `ensure_workspace_state` pins its slot with a full-lifetime shared lease; read-only observers in long-lived processes use `find_workspace_state` (no lease, never creates state; finds the path-hash slot or a fresh-index relocation, otherwise reads absent) so slots they stop observing stay retirable; long-lived managers drop holds outside their roster with `release_state_leases_except`.
- `SyncCtx::state_dir` resolves once per context and never caches globally; identity mismatches, duplicate identity matches, and same-path folder replacement fail closed. Workspace state is retired only through explicit tombstone → grace → quarantine → re-verified deletion.
- Config writes are atomic; keys/tokens go to the OS credential store with a protected-file fallback and never spill back after migration. `ApiClient::new_with_tls_resolved` may change address lookup but keeps SNI, name verification, and the pinned CA.
- Rekey publishes a parentless root and retries only the recorded candidate from the recorded source head.
- `LocalHub` caches by canonical data dir plus token, serializes metadata through a locked atomic `hub_state.json`, and matches server bounds (100 MiB body, 64 MiB manifest, valid-hash paths).
- Relay routes are 256-bit lowercase hex, WSS outside loopback tests, never logged or placed in argv; inner TLS is never terminated at the relay.
- Mesh QUIC punch admission (`mesh/quic.rs`): the dialer answers a fresh 32-byte hub nonce with an Ed25519 signature plus a BLAKE3 keyed proof of the hub bearer token (`PunchPeer.token`); the token never crosses the wire, full tables refuse instead of queue, and each QUIC handshake runs in its own task. `map_tcp_port` requests UPnP IGD only; `Some(external)` renews an existing lease and `release_tcp_port` removes a probe mapping.
- `SnapshotEngine::head_is_rollback` is a bounded (64) strict-ancestor walk from `refs/last-synced`; it is advisory, never blocks a sync, `materialize_to` treats size 0 as "unknown" (legacy entries hydrated through the public `materialize`) and skips the chunk-manifest branch entirely under `AllowXorFallback`, since chunked uploads exist only in format ≥3.
- Sync snapshots carry `ffbase1:<commit>:<branch>` from `read_git_baseline(ctx.base)`, which reads only `HEAD` and the ref it names (validated `refs/` path, loose or packed). Never write `.git`; a missing or unborn baseline is `None`.

### Agents, conflicts, and coordination

- Agent workspaces isolate data, not processes; never claim sandboxing. Each agent base is one atomic `base-snapshot` ref. Agent spawn/status/land build the base `SyncCtx` from the loaded `Config`, never the legacy fallback constructor.
- Conflict identity is hash/deletion/executable-intent based; mtime never decides content changes. Executable intent is preserved per leg (FTR2 only when needed). `ResolveKeep::Cloud` on a deletion sentinel removes the local file and uploads a tombstone. Bulk resolution validates every artifact before mutation and commits once.
- Continuous agents: lease per (workspace, agent); guarded land (`clean=false, propose=false`) and refresh (never `--replace`); bounded `continuous-status.json`; activation is explicit (`agent run` or an enabled runner); manual land/refresh is refused while an owner is active.
- `ffmsg1` names ≤255 bytes, bodies ≤8 KiB, envelopes ≤64 KiB. When `about_workspace` names a foreign workspace, `about_snapshot` is required and validated by hash shape only (never walked in local history). Integrator replies must match candidate, dispatcher, kind, request, assignment/attempt, and snapshot; `integrator_reply` binds all of them from the observed offer and refuses superseded, terminal, out-of-order, or scan-truncated replies.
- `hibernate_agent` and `prune_idle_agents` strip regeneratable artifact directories (`CACHEDIR.TAG` and `DEFAULT_IGNORES`) from dormant agent worktrees while preserving source edits and refusing active continuous owners. `is_peer_secret_path` is a client-side default redaction guard only, never a cryptographic boundary when two peers share one E2EE key.
- Resolution publication embeds its broadcast status in the same CAS as the resolved tree; a prepared job may cross at most 64 single-parent signal-only snapshots with the same tree root; leg materialization reuses only byte-identical regular files. Producers emit `blake3(job_id)` (`job_id_input_hash`) while `ResolutionStore::load`/`submit`/`answer` normalize legacy raw 32-hex `job_id` verification `input_hashes` before validation.
- Work, integrator, resolution, and capability senders default to `FEANORFS_AGENT`, then `human`.
- `coordination_status` reads every projection once and fails soft: a source error becomes a warning plus `projection_incomplete`. `derive_coordination` and `evaluate_guard` stay pure and unit-tested. Items ≤64, actions ≤8, warnings ≤16, text ≤512 bytes.
- `claim_scope` never sends a signal for covered paths and reuses an identical pending proposal; `finish_work` settles only with a snapshot proven landed (controller idle or stopped after its final flush, no unlanded changes) and defaults verification to `skipped`; `agent run` calls it after a clean, settled child exit; `coordinate_pass` only accepts (never rejects or narrows) proposals addressed to its identity that overlap no other agent's live scope.
- When agents wait for each other's live scope, `claim_deadlock` picks one from the shared projection (the cycle member whose name sorts last) and its `claim_scope` returns `Deadlocked` on the next look instead of at its deadline. It never releases or yields scope: the agent runs `finish_work`, which proves its edits landed. The proposal stays queued because `ffwork1` cannot withdraw a proposed intent.
- With a live controller, a waiting claim or done looks again when `continuous-status.json` is replaced (one local read every 25 ms, 500 ms backstop without a publication); the wait holds no hub head waiter, and each publication costs one ordinary look. `finish_work` runs the worktree diff only once the controller is quiet, clean, and settled.
- Capability roster = newest `ffcap1` announcement per sender plus work-intent capabilities. `cap:` routing resolves to exactly one agent or errors; `integrator_assign` with no candidates uses the roster.
- Keep this crate free of `clap`, `notify`, and `tracing-subscriber`. New agent-facing operations land here first and on every required surface in the operation matrix (CLI and MCP; the C ABI and Node package cover core operations only).

## Work Guidance

- Unit and integration test roots link `feanorfs-test-support` once; never mutate HOME in tests.
- Prefer extending existing reducers and projections over new persisted state; derived views (like `coordination.rs`) compute on read.

## Verification

- `cargo test -p feanorfs-agent-core`, `cargo test -p feanorfs-ffi`, `cargo test -p feanorfs-client --test contract_snapshots --test tray_contract_snapshots --test coordination_cli`.
- Opt-in profiles: `cargo test -p feanorfs-agent-core --release -- --ignored --nocapture scan_profile_10k` (and `local_state_serialization_profile_100k`, `state::tests::persistence::local_state_persistence_profile_100k`).

## Child DOX Index

| Child | Purpose |
| :--- | :--- |
| [`src/agent/`](src/agent/AGENTS.md) | Agent diff, spawn, land, refresh, runner lifecycle, proposals. |
| [`src/hub/`](src/hub/AGENTS.md) | Embedded hub dispatch and routes. |
| [`src/hub_state/`](src/hub_state/AGENTS.md) | JSON hub persistence, blobs, SQLite projection. |
| [`src/local/`](src/local/AGENTS.md) | Config, `ClientDb` operations, walking, scanning. |
| [`src/state/`](src/state/AGENTS.md) | Durable local-state persistence and schema tests. |
