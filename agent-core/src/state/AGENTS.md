# state

## Purpose

Own crash-safe local-state persistence and focused tests. `../state.rs` owns schema and migration DTOs.

## Ownership

- `durable.rs` — lock acquisition, reload, mutation, atomic JSON commit, and `local_state.wal` append/compaction.
- `tests/model.rs` — schema, deterministic serialization, and access-log bounds.
- `tests/atomic.rs` — injected pre/post-commit fault behavior.
- `tests/persistence.rs` — open/reopen, WAL replay/compaction, concurrency, corruption, and legacy guards.

## Local Contracts

- Initialize state while holding exclusive lock.
- Reads check a lock-guarded in-process generation cache (`FileSig` of `local_state.json` + `local_state.wal` with incremental tail replay; conservative reload on non-Unix) before reloading `local_state.json` plus any committed `local_state.wal` records matching its `base_hash` under shared lock.
- Writes validate under exclusive lock and commit atomically; small cache mutations (including `SetServerMtimes` upload mtimes) append compact `base_hash`-bound NDJSON delta records to `local_state.wal` (Unix `0600`) + `sync_data()` (plus post-create parent dir sync), preserving `durability_uncertain` semantics after the WAL write and auto-compacting into `local_state.json` at 256 KiB or 512 records (`with_write` also compacts and removes the WAL). Cache state updates after commit and invalidates on any fault.
- Replay splits raw WAL bytes at the last `\n` before UTF-8 decoding (tolerating one torn tail at EOF while rejecting invalid middle lines) and ignores any stale WAL whose `base_hash` no longer matches `local_state.json` (e.g., crash before post-compaction unlink).
- Missing state after construction (including WAL without `local_state.json`) is corruption, not implicit reinitialization.
- Bound `local_state.json` (and combined base + WAL bytes) at 128 MiB before reading or parsing; validate collection cardinalities before accepting or committing state. Parse the schema version without first duplicating the document into a generic JSON value.
- Preserve deterministic JSON field and vector ordering without cloning the complete state graph: serialize BTreeMaps by reference and sort only borrowed access-log and conflict-resolution entries.
- Stream canonical JSON directly into the atomic temporary file through a bounded writer; reject overflow before commit and retain the existing pre/post-commit durability semantics.

## Work Guidance

- Keep schema types separate from persistence mechanics.

## Verification

- `cargo test -p feanorfs-agent-core state::tests --locked`
- `cargo test -p feanorfs-agent-core --release 'state::tests::persistence::local_state_persistence_profile_100k' --locked -- --ignored --nocapture --exact` — opt-in streaming persistence profile; normal suites skip it.

## Child DOX Index

No child DOX files.
