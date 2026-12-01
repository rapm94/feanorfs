# FeanorFS Roadmap: Performance, Streamlining, Weight Reduction, and Hardening

> **Note on doc ownership:** Per [AGENTS.md](../AGENTS.md), [TODO.md](../TODO.md) remains the **sole authoritative open-work list** for founder credentials, release control-plane locks, physical multi-device acceptance, and field evidence. This document is the active engineering execution plan for the **Performance**, **Streamlining**, **Weight Reduction**, and **Hardening** tracks (`Wave 7` and `Wave 8`).

---

## Track A — Sync & Hub Hot-Path Turbo (Wave 7)

Eliminate redundant Merkle rebuilds, double encryption, synchronous state rewrites, hub global write-lock stalls, and fixed-floor watcher waits on single-file and multi-agent edits.

- [x] **A1 — Single-pass Merkle preparation, parallel uploads, `O(k · depth)` splice & session caches:**
  - Retain `(id, ciphertext)` in `PreparedTreeBundle` ([agent-core/src/prepared_tree.rs](../agent-core/src/prepared_tree.rs)) so `ObjectStore::put_prepared_bundle` ([agent-core/src/objects/store.rs](../agent-core/src/objects/store.rs)) skips re-encryption and uploads missing tree objects in parallel via `.buffer_unordered(4)` (alongside parallel `publish_manifest` missing-blob recovery).
  - Eliminate redundant tree builds and the duplicate `get_head` round trip across `run_sync_pass_once`, `validate_final_candidate`, and `finish_sync_pass` ([agent-core/src/sync_pass/](../agent-core/src/sync_pass/), [agent-core/src/snapshot.rs](../agent-core/src/snapshot.rs)).
  - Add incremental `O(k · depth)` Merkle splice (`ObjectStore::splice_dirty_paths`) for dirty-path syncs so small edits only load, update, encrypt, and upload touched ancestor directories.
  - Cache confirmed format-v3 workspaces on `ApiClient` (`ensure_workspace_format_v3` in [agent-core/src/api/](../agent-core/src/api/)) to stop posting `/api/workspace/format` on every pass.
  - Replace the 1-slot per-pass `SyncCtx::tree_memo` ([agent-core/src/ctx.rs](../agent-core/src/ctx.rs)) with a shared bounded multi-slot immutable tree LRU keyed by `(state_dir, root_id)`.
- [x] **A2 — Complete WAL writes and add a cross-process-safe state cache:**
  - Add `WalOp::SetServerMtimes` in [agent-core/src/state/durable.rs](../agent-core/src/state/durable.rs) and route `ClientDb::set_cache_server_mtimes` ([agent-core/src/local/cache.rs](../agent-core/src/local/cache.rs)) through `local_state.wal` instead of rewriting the full `local_state.json` after every upload pass.
  - Add an in-process generation-validated cache inside `DurableState` (validated under the OS lock using base file metadata and WAL length, with incremental WAL tail replay).
- [x] **A3 — Hub publication fast paths:**
  - Update `handle_set_format` ([server/src/app/routes_publication.rs](../server/src/app/routes_publication.rs)) to inspect existing workspace format under `publication_lock.read()` before upgrading to `publication_lock.write()`, avoiding global exclusive stalls and redundant SQLite `FULL` fsyncs on every pass.
  - Update `handle_manifest` to check blob existence inside a single `tokio::task::spawn_blocking` pass instead of sequential per-hash async `try_exists` hops.
- [x] **A4 — Adaptive bounded debounce:**
  - Replace the flat `500 ms` `DEBOUNCE_INTERVAL` in [client/src/watch/](../client/src/watch/) and [client/src/cli/agent_live/controller.rs](../client/src/cli/agent_live/controller.rs) with adaptive bounded coalescing (`120 ms` quiet settle, `500 ms` max burst cap) to slash single-save latency without starving continuous writes.

---

## Track B — Streamline Supervision, Fleet & Monoliths (Wave 7 + Wave 8)

Consolidate background processes, automate linked-peer monitoring and onboarding, and split the remaining large production source files.

- [x] **B1 — Graduate multiplexed watcher (`service watch-all`) to default *(Wave 7)*:**
  - Make `FEANORFS_MULTIPLEX_WATCHER` default-on in [client/src/cli/supervisor/child.rs](../client/src/cli/supervisor/child.rs) (`0`/`false`/`no`/`off` explicit opt-out).
  - Publish secret-free per-workspace heartbeats via `watch-all-status.json` ([client/src/watch/multiplex.rs](../client/src/watch/multiplex.rs)), project `SupervisorStatus.watch_all` plus truthful per-workspace `Running`/`Backoff` states in [client/src/cli/supervisor/](../client/src/cli/supervisor/), and ensure orphan cleanup reaps only the single `watch-all` process when active.
- [x] **B2 — Background `peer watch` inside multiplexed watcher *(Wave 7)*:**
  - Run fail-soft, backoff-guarded `wait_for_head_change` → `diff_tree_roots` → glob-filtered `record_peer_event` tasks for linked peers inside `run_multiplexed_watch` so cross-repo WIP awareness is zero-config under the supervisor.
- [x] **B3 — Auto-link sibling peers on `feanorfs fleet join` *(Wave 8)*:**
  - Automatically link matching locally configured workspaces (matching manifest `workspace_id`) and accept `--link <alias=path-or-fnr1>` flags during `fleet join` while keeping `fleet-manifest.json` strictly secret-free.
- [x] **B4 — Modularize the remaining large production monoliths *(Wave 8)*:**
  - Split `client/src/cli/peer.rs`, `client/src/cli/agent.rs`, `client/src/cli/agent_live/controller.rs`, and `agent-core/src/workspace_state_registry.rs` into focused submodules without altering public CLI/API behavior.

---

## Track C — Reduce Weight, Feature-Gating & Surface Cleanup (Wave 8)

Quarantine heavy optional coordination protocols and server/legacy SQLite dependencies, and streamline the multi-surface operation matrix.

- [x] **C1 — Feature-gate `coordination` (~18.4k LOC) *(Wave 8)*:**
  - Gate `work`, `integrator`, `resolution`, and `resolution_protocol` behind a default-on `coordination` Cargo feature on `feanorfs-common` and `feanorfs-agent-core` (and verify `--no-default-features` builds cleanly).
- [x] **C2 — Feature-gate `serve` (`feanorfs-server` + `sqlx` + `migrate_sqlite/`) *(Wave 8)*:**
  - Gate `feanorfs-server`, `sqlx`, and `migrate_sqlite/` behind a default-on `serve` Cargo feature on `feanorfs-client` (`[[bin]] name = "feanorfs" required-features = ["serve"]`), allowing `cargo check -p feanorfs-client --lib --no-default-features` without compiling SQLite.
- [x] **C3 — Tier `operation_matrix.rs` & unify core JSON dispatch *(Wave 8)*:**
  - Split [client/tests/operation_matrix.rs](../client/tests/operation_matrix.rs) into explicit `CORE_OPERATIONS` vs `COORDINATION_OPERATIONS`, and introduce a shared typed `CoreOperation` JSON dispatch helper in `agent-core/src/dispatch.rs`.
- [x] **C4 — Dependency audit & post-`F5` legacy tracking *(Wave 8)*:**
  - Audit and trim removable duplicate Cargo dependencies (`Cargo.toml` / `Cargo.lock`) and document unavoidable external holds (`spake2 0.4`, `tokio-tungstenite 0.29`); keep `F5`-gated format-v1 XOR / `migrate_sqlite` deletion tracked in [TODO.md](../TODO.md).

---

## Track D — Hardening & MCP Code Mode (Wave 8)

- [x] **D1 — Optional sandboxed `feanorfs mcp --code-mode` *(Wave 8)*:**
  - Add opt-in `--code-mode` to `feanorfs mcp` backed by `psychoscript 0.1.3` (zero-FS, zero-net JS sandbox dispatching into existing compact MCP handlers with bounded steps, calls, and output size) while keeping the default 17 compact MCP tools unchanged.
- [x] **D2 — Cross-platform jail CI coverage, `AI-12` diagnostics & DOX closeout *(Wave 8)*:**
  - Ensure Linux and macOS CI workflows exercise `client/tests/agent_jail.rs`, investigate and harden `AI-12` Windows dropped-upload retry diagnostics (`agent-core/src/api/tests.rs`), and run a final DOX pass across `AGENTS.md`, crate `AGENTS.md` files, and `TODO.md`.
