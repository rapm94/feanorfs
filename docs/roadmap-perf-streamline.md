# Performance and streamlining history

[TODO.md](../TODO.md) owns open work. [Acceptance evidence](acceptance-evidence.md)
records the environments tested. Use the [evaluation guide](../eval/README.md)
to repeat the scripted workload.

## Sync and storage

- [Prepared trees](../agent-core/src/prepared_tree.rs) retain ciphertext for
  upload. [Object storage](../agent-core/src/objects/) supports incremental
  updates along changed paths and [sync passes](../agent-core/src/sync_pass/)
  bound upload concurrency.
- [Durable state](../agent-core/src/state/) journals cache changes. The
  [hub](../server/src/app/) separates publication from ordinary reads and
  bounds concurrent manifest validation before accepting bodies.
- [Watchers](../client/src/watch/) coalesce edits after 120 ms of quiet,
  with a 500 ms cap. The [continuous controller](../client/src/cli/agent_live/controller/)
  uses head changes to refresh worktrees and distinguishes signal-only heads.

## Processes and public interfaces

- The [supervisor](../client/src/cli/supervisor/) shares a watcher across
  registered workspaces. [Fleet and peer commands](usage.md) provide
  cross-workspace discovery and monitoring. Automatic claim approval is a
  separate opt-in for each workspace.
- Engine consumers can omit the `coordination` feature. Library consumers
  can omit `serve` to skip the embedded HTTP server and SQLite migration.
  The [operation matrix](../client/tests/operation_matrix.rs) distinguishes
  core SDK operations from CLI, Rust and MCP coordination operations.
- [MCP code mode](agent-api.md) and [local write restrictions](threat-model.md)
  are opt-in. The [release history](../CHANGELOG.md) records shipped changes.
