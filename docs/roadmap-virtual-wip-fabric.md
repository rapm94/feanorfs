# FeanorFS Roadmap: Insta-Sync, Worktree Relief, Cleanup, and Virtual Live WIP Fabric

> **Note on doc ownership:** Per [AGENTS.md](../AGENTS.md), [TODO.md](../TODO.md) remains the **sole authoritative open-work list**. This document is a strategic plan/summary covering the four tracks discussed (closing the loop + insta-sync, worktree disk/resource relief, upstream/downstream multi-repo agent flow, and codebase/repo cleanup) so items can be promoted into `TODO.md` and executed in order.

---

## Vision & Guardrails

**Target wedge:** **Instant sync across the same project, multiple devices, multiple agents, and multiple repos** — a **virtualized live WIP fabric** for normal Git / polyrepo teams (`working tree = local Git baseline + shared FeanorFS WIP`):

- **1 repo = 1 workspace:** Never merge separate microservice/microfrontend repos into a single workspace folder. Keep Git baselines, ignore scopes, and sync sizes cleanly isolated per repo.
- **Zero new hub endpoints:** Build on existing encrypted Merkle snapshots, BLAKE3 CAS blobs, `/api/head?after=…&wait_ms=…` long-polling, `ffbase1` Git baselines, and `ffmsg1`/`ffcap1` signals.
- **Dumb storage, smart transport:** FeanorFS never parses TypeScript, OpenAPI, or SQL and never auto-merges code; it delivers instant diffs, virtual reads/search, upstream/downstream change announcements, and targeted provider/consumer Q&A grounded in exact snapshots.
- **Prove before paying the 9-surface tax:** Validate new primitives on `agent-core` + `feanorfs` CLI + compact MCP + `feanorfs integrate` hooks first. Defer `feanorfs-ffi`, `@feanorfs/agent`, tray UI, and [client/tests/operation_matrix.rs](../client/tests/operation_matrix.rs) expansion until the workflow settles in daily polyrepo use.

---

## Track 1 — Close the Loop & True Insta-Sync

Finish open correctness bugs, make incremental sync genuinely instant across devices and agents, and finish real-world distribution/field acceptance.

### 1.1 Open correctness & dependency hygiene (`TODO.md`)
- [ ] **AI-10:** Complete remaining confirmed review fixes and cross-crate acceptance (Unix materialization backup-retry/durability, locking/GC/lifecycle follow-ups, compatibility handling, final `fmt`/`clippy`/workspace tests, DOX pass).
- [x] **AI-11:** Replace `chrono` (`RUSTSEC-2026-0543`) with `std::time` across `common`, `agent-core`, `client`, and `server`, remove the advisory exception from [deny.toml](../deny.toml), and verify byte-identical stored/wire timestamps.
- [ ] **AI-12:** Diagnose why hub-dropped uploads surface as a 60 s read timeout on Windows and re-enable `uploads_retry_a_dropped_connection_but_not_an_unreachable_hub` in [agent-core/src/api/tests.rs](../agent-core/src/api/tests.rs).
- [ ] **AI-5:** Confirm portable workspace-state identity and `feanorfs retire` matrix on Linux and Windows CI runners.

### 1.2 True insta-sync hot path (`<150–300 ms` LAN / `<1 s` WAN)
- [x] **Dirty-path `O(1)` incremental sync:** Stop discarding `notify` event paths into `mpsc::channel::<()>()` in [client/src/watch/](../client/src/watch/); pass changed paths straight into incremental sync to stat/hash only modified files and update only root-to-leaf Merkle tree nodes (`O(depth)`), eliminating `O(n)` full walks and `O(n)` full-tree decryptions (snapshot-engine review **O6**, retired) except on `need_rescan()` or a long backstop timer. Landed as `WatchSignal::DirtyPaths`/`FullRescan`.
- [x] **Incremental local state storage:** Append-only, `base_hash`-bound `local_state.wal` NDJSON deltas in [agent-core/src/state/durable.rs](../agent-core/src/state/durable.rs) and [agent-core/src/local/cache.rs](../agent-core/src/local/cache.rs) avoid rewriting all of `local_state.json` on small cache edits, with torn-UTF-8-tail tolerance and auto-compaction at 256 KiB / 512 records.
- [x] **Pruned watches & opt-in multiplexed watcher daemon:** Stop registering `RecursiveMode::Recursive` inside `node_modules/`, `target/`, `.next/`, and `CACHEDIR.TAG` directories in [client/src/watch/](../client/src/watch/); one non-recursive watch per non-ignored directory now prunes ignored trees. Consolidating N per-workspace watcher processes into one multiplexed daemon also landed via `run_multiplexed_watch` and hidden `feanorfs service watch-all` behind opt-in `FEANORFS_MULTIPLEX_WATCHER=1` (preserving default per-workspace supervision).

### 1.3 Real-world distribution & field validation (`TODO.md`)
- [ ] **F1 & F4 (Founder):** Supply Apple Developer ID / App Store Connect notarization credentials and Azure Artifact Signing OIDC for Windows; lock release tags, `prod` environment, and CODEOWNERS branch rules.
- [ ] **F2 & AI-1:** Install exact signed/packaged products (`.dmg`, `.exe`, `.deb`, `.rpm`, `.pkg.tar.zst`, including CachyOS Wayland) as ordinary desktop users; verify onboarding, login persistence, updates, and uninstall.
- [ ] **F6, AI-6 & AI-7:** Run physical Linux ↔ Mac cross-machine capability routing (`cap:ios-build`) and Git-baseline checks; complete two-active-agent LAN soak (`p95 < 3 s`), process-ownership restart checks, and cross-NAT QUIC punch soak.
- [x] **UPnP shutdown release:** The supervised hub releases its IGD mapping on shutdown/stop (`release_tcp_port`), so a stopped hub never leaves a stale external port.
- [x] **Truthful framing:** Aligned [README.md](../README.md) Windows `.exe` F1 signing notice and self-hosted relay copy with what is actually published.

**Done when:** `TODO.md` open-bug/dependency backlog is cleared, small edits converge across machines/agents in `<1 s` without `O(n)` scans or `local_state.json` rewrites, multi-repo watching uses one pruned daemon, and signed/field acceptance passes.

---

## Track 2 — Worktree Disk & Resource Relief

Reclaim the 80–95% disk overhead caused by per-worktree build artifacts, zombie agent dirs, and duplicated local ciphertext caches.

### 2.1 Zero-copy CoW / OverlayFS worktrees (including `node_modules/` & `target/`)
- [x] **macOS (APFS directory CoW):** Extend `clone_opened_source` in [agent-core/src/agent/spawn.rs](../agent-core/src/agent/spawn.rs) to support directory-level `libc::clonefile` (`CLONE_NOOWNERCOPY`) for `node_modules/`, `.venv/`, `.next/cache/`, and `target/` — ~0 extra disk blocks until written, fast spawn, and full `realpath`/mutation isolation (unlike symlinks). Landed with a per-file fallback.
- [x] **Linux (`reflink` CoW fallback landed; unprivileged OverlayFS optional):** Non-macOS `clone_directory` in [agent-core/src/agent/spawn.rs](../agent-core/src/agent/spawn.rs) recursively mirrors build caches via `reflink::reflink` (`FICLONE` on Btrfs/XFS, aborting and cleaning up on the first error so it never byte-copies gigabytes); kernel/fuse `OverlayFS` mounting remains optional future work.
- [x] **Windows (`reflink` ReFS cloning landed):** Non-macOS `clone_directory` uses `reflink::reflink` (`FSCTL_DUPLICATE_EXTENTS_TO_FILE` on ReFS Dev Drives, failing soft without byte copies on NTFS).
- [x] **Shared build cache wiring:** Opt-in `FEANORFS_SHARED_BUILD_CACHE` (`1`/`true`/`yes`) in [client/src/cli/agent_live/](../client/src/cli/agent_live/) sets `CARGO_TARGET_DIR=<workspace>/target` when a Cargo workspace exists and `CARGO_TARGET_DIR` is not already overridden.

### 2.2 Fast & lazy-compatible agent spawn
- [x] **Drop per-file `fsync` in throwaway worktrees:** In [agent-core/src/agent/spawn.rs](../agent-core/src/agent/spawn.rs), skip per-file `sync_to_device` during `spawn` and rely on the single barrier `flush_worktree` before writing `state/base-snapshot`.
- [x] **Allow `--lazy` workspaces to spawn agents:** Lift the `Cannot spawn with unhydrated placeholders` refusal in [agent-core/src/agent/spawn.rs](../agent-core/src/agent/spawn.rs) so worktrees can materialize files on demand.

### 2.3 Ephemeral lifecycle & idle hibernation
- [x] **Ephemeral `agent run` mode:** Auto-land clean edits and invoke `clean_agent` ([agent-core/src/agent.rs](../agent-core/src/agent.rs)) on exit via `--ephemeral` ([client/src/cli/agent_live/](../client/src/cli/agent_live/)). Conflicts, offline/unsettled reconciliation, deferred paths, or non-zero exits retain the worktree safely for review (lightweight conflict-only snapshot eviction without retaining any tree remains optional future polish).
- [x] **Opt-in Write-Boundary Jail (`feanorfs agent run --jail` / `--readonly`):** Confines interactive child filesystem writes to `$FEANORFS_AGENT_DIR`, temp directories, and any shared `CARGO_TARGET_DIR` (or denies filesystem writes under `--readonly`) via macOS Seatbelt (`/usr/bin/sandbox-exec`) or pure-Rust Linux Landlock ABI v1+ in `pre_exec` ([client/src/cli/agent_live/jail.rs](../client/src/cli/agent_live/jail.rs)), failing closed on unsupported platforms. Defense in depth only; never replaces the data-isolation contract.
- [x] **Idle artifact stripping ("hibernate"):** Add `feanorfs agent hibernate`/`prune` and an idle-age rule that deletes only regeneratable artifact dirs (`CACHEDIR.TAG` + `DEFAULT_IGNORES` such as `target/`, `node_modules/`, `.next/`, `.venv/`, `dist/`, `build/`) inside dormant worktrees while keeping 100% of agent source edits intact; re-seed via CoW on resume. Landed as `hibernate_agent`/`prune_idle_agents` with live-owner refusal.

### 2.4 Deduplicate & budget FeanorFS's own storage
- [x] **Eliminate host triple-storage:** Deduplicate identical BLAKE3 ciphertext blobs between `~/.feanorfs/workspaces/<id>/objects/` and `~/.feanorfs/hub-data/blobs/` via hardlink/reflink or direct shared pool reads when the hub is local on the same filesystem. Landed as `deduplicate_local_blobs`.
- [x] **Hard byte budget in local object GC:** Update [agent-core/src/object_gc.rs](../agent-core/src/object_gc.rs) to enforce an explicit byte cap (LRU eviction while protecting live refs) instead of keeping `KEEP_LAST = 50` snapshots unbounded.
- [x] **Disk visibility & reclaim commands:** Add `feanorfs disk` (GB breakdown across working tree, agent worktrees, local object cache, and local hub blobs) and `feanorfs gc` (safe combined local/agent cleanup). Landed in [client/src/cli/disk.rs](../client/src/cli/disk.rs).

### 2.5 Remote offload option
- [x] **Zero-local-worktree workflow:** Documented the clean-laptop / remote-Linux workflow (`cap:<role>`, `agent runner`, capability routing) in [docs/remote-offload.md](../docs/remote-offload.md) (live two-machine acceptance remains part of F6/AI-6).

**Done when:** Spawning an agent worktree takes `<1 s` with ~0 extra SSD usage, idle worktrees stop holding stale `target/`/`node_modules/` copies, local cache + hub blobs are not double-stored, and `feanorfs disk` reports bounded local storage.

---

## Track 3 — Multi-Agent Upstream/Downstream Flow & Virtual Live WIP Fabric

Let agents across a company's microservice/microfrontend flow communicate upstream/downstream changes to providers and consumers, ask targeted questions about X/Y/Z grounded in live uncommitted code, and inspect or search sibling repos without cloning or compiling them locally.

### Phase 3A — Directed Flow Graph, One-Step Fleet Onboarding & Zero-Checkout Reads/Search
- [x] **Peer registry (`peers.json`) & shared Fleet Manifest:** Link sibling workspaces by alias (`feanorfs peer add orders ~/code/service-orders` or `feanorfs peer add orders fnr1-…`), storing peer secrets in the OS credential store or protected private store ([agent-core/src/fleet.rs](../agent-core/src/fleet.rs)) and reading remote objects checkout-free via `ObjectStore`. Persist a validated **Fleet Manifest** (`fleet-manifest.json`) declaring services in the flow, directed `upstream`/`downstream`/`peer` edges, and `exposes`/`watches` contract globs, keeping peer file trees strictly read-only.
- [x] **One-step multi-device onboarding (`feanorfs fleet init`/`join`/`status`):** Create or extend a fleet manifest from a workspace (`fleet init`), join from a manifest file picking `--materialize` services while leaving others virtual (`fleet join`), and inspect materialized vs. virtual status (`fleet status`). Note: fleet membership for virtual peers still relies on linked peer config/invites imported locally.
- [x] **Flow graph inspection (`feanorfs flow` + MCP `flow`):** Render the deterministic service graph (nodes, directed edges, and capabilities) from the local manifest and peer registry.
- [x] **Default peer secret boundary:** Exclude secret-bearing paths (`.env*`, `*.pem`, `*.key`, etc. via `is_peer_secret_path`) from peer views by default (`ls`/`find`/`grep` always redact; `cat` requires `--allow-secrets`). This is a client-side redaction default, not a cryptographic boundary when two peers share one E2EE key.
- [x] **Checkout-free `O(depth)` tree primitives in `agent-core`:**
  - `resolve_path(root_tree_id, rel_path)` and `list_dir(root_tree_id, prefix)` walking only needed path components via `ObjectStore::get_tree` ([agent-core/src/objects/](../agent-core/src/objects/)) — never decrypting the entire tree.
  - `diff_tree_roots` wired into `common/src/tree_diff.rs::diff_trees` (skipping identical subtree hashes) plus bounded unified text diffs via `diffy` (`unified_diff_path`).
  - In-memory `read_entry_bytes` (including chunked files), `find_paths`, and bounded `grep_tree` (`VirtualGrepBudget`) without touching a working directory.
- [x] **Git baseline anchor for `--wip`:** `peer diff <alias> --wip` scans recent `ffbase1` snapshot ancestors to diff uncommitted WIP since the peer's Git baseline commit ([client/src/cli/peer.rs](../client/src/cli/peer.rs)).
- [x] **6 compact read & discovery verbs (CLI + compact MCP):**
  - `feanorfs peer status` (MCP `peer_status`) — linked peers and recent peer events.
  - `feanorfs peer ls <alias> [prefix] [--at <snap>]` (MCP `peer_ls`) — list remote/uncommitted directory without checkout.
  - `feanorfs peer find <alias> <glob> [--at <snap>]` (MCP `peer_find`) — fast client-side path search over cached Merkle trees.
  - `feanorfs peer grep <alias> <pattern> [--path "src/**"] [--at <snap>]` (MCP `peer_grep`) — bounded client-side search over cached/on-demand blobs.
  - `feanorfs peer cat <alias> <path> [--at <snap>] [--allow-secrets]` (MCP `peer_cat`) — read uncommitted file bytes from CAS.
  - `feanorfs peer diff <alias> [path] [--since <snap> | --wip]` (MCP `peer_diff`) — changed paths or unified diff.

### Phase 3B — Decoupled Fleet Channel: Change Propagation, Q&A & Live Presence
- [x] **Dedicated fleet signal workspace:** `fleet init --signal-workspace <fsw1-…>` records a `fleet-signal` service entry, and `agent notify`/`ask`/`presence` automatically route transport onto that linked `fleet-signal` workspace config/base (defaulting `about_workspace` to the local workspace when `notify --about` is passed), falling back cleanly when absent.
- [x] **Workspace-qualified snapshot references:** Extend `AgentMessage` metadata with an optional `about_workspace` alongside `about_snapshot` and `reply_to` so announcements, questions, and answers pin exact `(workspace, snapshot)` pairs across repos (e.g., `--about <snap> --about-workspace <id>`). Foreign references validate the snapshot id by shape only, never against the local history.
- [x] **Upstream/downstream change notifications:** `feanorfs agent notify --downstream|--upstream [--about <snap>] "<summary>"` sends canonical `fflow1` (`notify`) signals along directed peers.
- [x] **Targeted Q&A & impact fan-out:** `feanorfs agent ask [<service> | --upstream | --downstream] "<question>" [--wait]` sends `fflow1` (`ask`) requests and optionally polls the inbox for `reply_to` answers. Offline fallback to zero-checkout `peer find`/`grep`/`cat`/`diff` stays agent/CLI driven.
- [x] **Live presence ("who's touching what"):** `feanorfs agent presence [<paths>...]` persists canonical `paths` on `PresenceEntry` and `fflow1` (`Presence`) in `presence.json` (with TTL pruning and both workspace + `check_path_presence_overlap` detection), surfaced in local CLI output and `<10 ms` `agent guard --hook` stderr injection.

### Phase 3C — Path-Filtered Watches & Passive Hook Injection
- [x] **Filtered long-poll peer watch:** `feanorfs peer watch <alias> [--timeout-secs N]` uses `agent_core::head::wait_for_head_change` (`/api/head` long-poll + polling fallback) and diffs changed paths against peer `watch`/`expose` globs, recording matching changes in local `peer-events.json`.
- [x] **Hook context injection:** `format_fleet_hook_context` ([client/src/cli/integrate/](../client/src/cli/integrate/)) reads `peer-events.json` and `presence.json` in `<10 ms` (local disk only, lease-free `find_workspace_state`) and is wired into `agent guard --hook` stderr to surface recent watched-path events and presence overlaps while keeping hook stdout strictly empty.

### Phase 3D — Company-Flow Polyrepo Benchmark
- [x] **End-to-end company-flow eval:** Add `eval/scenarios/polyrepo-flow.json` (e.g., a 3-repo chain `service-orders` → `bff-gateway` → `mfe-checkout`) exercising both upstream→downstream breaking-change propagation and consumer↔provider Q&A on real Claude Code / Codex runs via [eval/run.py](../eval/run.py), measuring turns, tokens, wall time, and correctness vs. unlinked repos. Scenario added and documented in [eval/README.md](../eval/README.md); scripted CI coverage lands first, real-agent calibration follows.

**Done when:** One `fleet join` connects an entire polyrepo team on a new device, an agent in a provider/consumer chain gets live presence + filtered contract alerts, answers X/Y/Z questions via `agent ask` or zero-checkout `peer find`/`grep`/`cat`/`diff`, and beats unlinked repos on the polyrepo eval.

---

## Track 4 — Codebase & Repository Cleanup (Cut Weight Before Scaling Up)

The codebase currently carries ~130k LOC of Rust across 8 workspace crates plus ~10k lines of markdown, including pre-1.0 migration bridges, duplicated CLI/MCP legacy surfaces, and oversized protocol modules. Trim dead/redundant weight before adding the fleet layer.

### 4.1 Retire legacy format-v1/v2 & transport shims (after `F5`)
- [ ] **Remove v1 XOR crypto fallback:** Once `F5` (`feanorfs doctor --migration-report`) confirms legacy v1 retirement, delete `LEGACY_DEFAULT_PASSWORD`, `crypt_bytes`, `LegacyPolicy::AllowXorFallback`, and the prefix-collision heuristics in [common/src/lib.rs](../common/src/lib.rs).
- [ ] **Remove v1/v2 hub & DB migration scaffolding:** Delete [server/src/app/routes_legacy.rs](../server/src/app/routes_legacy.rs) (152 lines), flat-row migration fences, legacy `local_cache.db` importers, and legacy local-HTTP upgrade shims in [client/src/cli/hub_service.rs](../client/src/cli/hub_service.rs) and [client/src/cli/start.rs](../client/src/cli/start.rs).

### 4.2 Drop deprecated CLI & MCP compatibility surfaces
- [x] **Prune hidden legacy CLI commands:** Removed hidden compatibility commands in [client/src/cli/workspace/](../client/src/cli/workspace/) (`Setup`/`init`, `Join`, `Attach`, `Connect`, `ShowKey`, `Workspaces`) and [client/src/cli/agent.rs](../client/src/cli/agent.rs) (`Check`, `List`, `commit` alias), and migrated `recovery_cli.rs`, `operation_matrix.rs`, `main.rs`, `eval/run.py`, and docs onto `start` / `config --key` / `agent status` / `agent land`.
- [x] **Drop duplicate MCP tool list:** Removed `legacy_tool_list()` and `FEANORFS_MCP_LEGACY_TOOLS` from [client/src/cli/mcp/](../client/src/cli/mcp/); `tools/list` always exposes only the 17 compact tools while legacy per-operation names remain callable via `tools/call`.

### 4.3 Decouple overbuilt single-folder protocols & split monolith files
- [ ] **Separate or freeze heavy single-folder protocols:** Freeze new features in [agent-core/src/resolution/](../agent-core/src/resolution/), [agent-core/src/integrator/](../agent-core/src/integrator/), [agent-core/src/work/](../agent-core/src/work/) (each now modularized into cohesive submodules), [agent-core/src/resolution_protocol.rs](../agent-core/src/resolution_protocol.rs) (1,394 lines), and their `common/src/*_contract.rs` counterparts (~6k LOC), or extract them out of the core sync/WIP kernel into an optional crate. Keep `agent claim` / `agent done` + hooks as the primary same-folder path.
- [x] **Break up remaining 1.9k–2.7k line files:** Modularized [tray/src/feanorfs/](../tray/src/feanorfs/), [client/src/cli/agent_live/](../client/src/cli/agent_live/), [agent-core/src/agent/runner/](../agent-core/src/agent/runner/), [agent-core/src/workspace_layout/](../agent-core/src/workspace_layout/), [client/src/cli/mcp/](../client/src/cli/mcp/), [client/src/cli/workspace/](../client/src/cli/workspace/), plus `resolution/`, `integrator/`, `work/`, `objects/`, `conflicts/`, `api/`, `integrate/`, and `watch/` into cohesive submodules; [feanorfs-ffi/src/lib.rs](../feanorfs-ffi/src/lib.rs) dropped from 2,747 to 847 lines keeping root C ABI wrappers scanned by `header_parity.rs`.
- [ ] **Relax premature 9-surface lock:** Narrow [client/tests/operation_matrix.rs](../client/tests/operation_matrix.rs) to the core stable verb set instead of forcing deprecated or experimental multi-agent verbs onto C FFI, Node bindings, tray, and docs simultaneously.

### 4.4 Prune stale docs, completed plans & redundant workflows
- [x] **Remove shipped root PRDs (~154 KB):** Delete or archive `prd-continuous-agent-development.md`, `prd-random-integrator-assignment.md`, and `prd-shared-wip-agent-messaging.md` once any durable contracts live in `docs/`.
- [x] **Delete completed `plans/` directory:** Remove `plans/001`–`005` and `plans/README.md` (all marked `DONE` or `REJECTED`).
- [x] **Consolidate review diaries:** Fold any lasting architectural invariants from `docs/code-review-sweep.md` and `docs/snapshot-engine-review.md` into `AGENTS.md` / [TODO.md](../TODO.md), then delete the diaries.
- [ ] **Retire preview release workflow:** Delete [.github/workflows/unsigned-desktop-release.yml](../.github/workflows/unsigned-desktop-release.yml) once `F1` desktop signing lands.

**Done when:** Format-v1/v2 shims, duplicate legacy CLI/MCP layers, shipped root PRDs, and completed `plans/`/`review` diaries are removed, heavy coordination state machines are decoupled from the sync kernel, and workspace CI remains green.

---

## Explicitly Deferred (Build Only After Daily Mileage)

Do **not** invest in these until Stages 1–4 run cleanly in daily multi-repo, multi-device usage:

- **Inline small-blob push over multiplexed WS/QUIC:** Piggybacking encrypted `<64 KB` blobs directly with push notifications (only build if dirty-path `O(1)` incremental sync still leaves measurable round-trip lag).
- **Cross-repo atomic checkpoints (`feanorfs fleet checkpoint`):** Saving/restoring synchronized multi-repo snapshot trios across `orders + bff + mfe`.
- **On-demand headless Q&A responder daemon:** Auto-waking a stateless agent specifically to answer `agent ask` on idle repos when normal fallback to `peer find`/`grep`/`cat`/`diff` isn't enough.
- **Multi-team company security hardening:** Per-workspace hub RBAC, separate peer-export encryption keys, and Ed25519-signed author verification ([agent-core/src/mesh/identity.rs](../agent-core/src/mesh/identity.rs)) when moving from personal devices to shared coworker/multi-team hubs.
- **Sandboxed Code Mode (`feanorfs mcp --code-mode`):** 1–2 tools over a zero-FS / zero-net embedded JavaScript or Wasm sandbox so a single LLM turn can collapse multi-repo `peer` read/grep/diff fan-outs into one scripted call. Build only after Track 3 settles and the verb surface stops moving (also kept deferred until `psychoscript` / Rust MSRV `>= 1.99.1` aligns or an explicit temporary JS engine is wanted).

---

## Recommended Execution Order

| Stage | Scope | Depends on | Exit Gate |
| :--- | :--- | :--- | :--- |
| **1. Stabilize, insta-sync & clean up** | Track 1.1 (`AI-10`, `AI-11`, `AI-12`, `AI-5`) + Track 1.2 (dirty-path `O(1)` sync, incremental state, single pruned daemon) + Track 4 (legacy removal, doc/CLI/MCP pruning, protocol decoupling) | — | Workspace CI green, `<1 s` incremental sync, legacy/dead bloat cut |
| **2. Disk & worktree relief** | Track 2.1–2.4 (CoW/OverlayFS spawn, fast lazy spawn, ephemeral/hibernate cleanup, deduplicated/capped cache, `disk`/`gc`) | Stage 1 | Spawn `<1 s`, ~0 duplicate GB per worktree, bounded local cache |
| **3. Fleet, flow graph & virtual reads/search** | Track 3A (`peers.json`, Fleet Manifest, `fleet join`, `feanorfs flow`, secret boundary, `O(depth)` reads/diffs, `peer status/ls/find/grep/cat/diff`) | Stage 1 | One `fleet join` on a second device; inspect/search sibling repos with 0 checkout |
| **4. Flow messaging, Q&A, presence & eval** | Track 3B–3D (fleet signal channel, `notify`/`ask` Q&A, live presence, `--watch` globs, `<10 ms` hook injection, `polyrepo-flow.json` eval) | Stage 3 | Real multi-repo eval proves upstream/downstream propagation, presence, and Q&A |
| **5. Product & field release** | Track 1.3 (`F1`, `F4`, `F2`, `AI-1`, `F6`, `AI-6`, `AI-7`) + Track 2.5 (remote offload validation) | Stage 1–2 (+ Founder creds) | Signed installers + multi-machine physical acceptance complete |
