/**
 * Typed contract shapes — mirror docs/agent-api.md and common/src/agent_contract.rs
 */

export interface FileState {
  path: string
  hash: string
  size: number
  mtime: number
  deleted: boolean
  /** Portable executable intent; omitted for non-executable files. */
  mode?: 1
}

export interface SpawnResult {
  agent: string
  files_copied: number
}

export interface AgentListEntry {
  name: string
  state: string
}

export interface AgentListResult {
  agents: AgentListEntry[]
}

export interface AgentListOfflineResult {
  agents: string[]
}

export interface AgentCheckResult {
  agent_name: string
  our_changes: FileState[]
  their_changes: FileState[]
  conflicts: ConcurrentEdit[]
  conflict_risk: string[]
  /** Bounded live continuous-reconciliation projection (present only while active). */
  live?: ContinuousAgentStatus
}

export interface AgentLandResult {
  agent_name: string
  our_changes: FileState[]
  their_changes: FileState[]
  conflicts: ConcurrentEdit[]
  landed: LandedPath[]
  message: string
  readonly snapshot_id?: string
}

export interface AgentRefreshResult {
  agent_name: string
  refreshed: string[]
  deferred: string[]
}

export interface AgentCleanResult {
  cleaned: string
}

export interface LogEntry {
  readonly snapshot_id: string
  readonly parents: readonly string[]
  readonly author: string
  readonly created_at_ms: number
  readonly message: string | null
  readonly changed_paths: readonly string[]
}

export interface LogResult {
  readonly entries: readonly LogEntry[]
}

export interface UndoResult {
  readonly snapshot_id: string
  readonly restored_snapshot_id: string
  readonly changed_paths: readonly string[]
}

export type AgentMessageKind = 'request' | 'status' | 'result' | 'blocked'

export interface AgentMessageInput {
  to: string
  kind: AgentMessageKind
  body: string
  about_snapshot?: string | null
  about_workspace?: string
  reply_to?: string | null
  from?: string | null
}

export interface AgentSendResult {
  message_id: string
  about_snapshot: string
  /** Agent a `cap:<capability>` recipient resolved to. */
  routed_to?: string
}

export interface AgentMessage {
  message_id: string
  from: string
  to: string
  kind: AgentMessageKind
  body: string
  about_snapshot: string
  about_workspace?: string
  reply_to: string | null
  created_at_ms: number
}

export interface AgentInboxQuery {
  recipient: string
  after?: string | null
  limit: number
}

export interface AgentInboxResult {
  cursor: string
  cursor_reset: boolean
  messages: AgentMessage[]
}

export interface LandedPath {
  path: string
  action: string
}

export interface ConcurrentEdit {
  path: string
  base?: FileState | null
  ours?: FileState | null
  theirs?: FileState | null
  original_file?: string | null
  local_file?: string | null
  cloud_file?: string | null
  kind?: string | null
  local_available?: boolean
  cloud_available?: boolean
  is_binary?: boolean
  hint?: string | null
  proposed_file?: string | null
  proposal_clean?: boolean | null
}

export interface SpawnOptions {
  noSync?: boolean
  replace?: boolean
}

export interface LandOptions {
  clean?: boolean
  propose?: boolean
}

export type KeepChoice = 0 | 1 | 2 | 3

export declare function listAgents(root: string): Promise<AgentListOfflineResult>
export declare function spawn(
  root: string,
  name: string,
  opts?: SpawnOptions,
): Promise<SpawnResult>
export declare function agentPath(root: string, name: string): Promise<string>
export declare function status(root: string, name: string): Promise<AgentCheckResult>
export declare function refresh(root: string, name: string): Promise<AgentRefreshResult>
export declare function land(
  root: string,
  name: string,
  opts?: LandOptions,
): Promise<AgentLandResult>
export declare function clean(root: string, name: string): Promise<AgentCleanResult>
export declare function log(root: string, limit?: number): Promise<LogResult>
export declare function undo(root: string, snapshotId: string): Promise<UndoResult>
export declare function sendMessage(
  root: string,
  input: AgentMessageInput,
): Promise<AgentSendResult>
export declare function inbox(root: string, query: AgentInboxQuery): Promise<AgentInboxResult>
export declare function conflictsKeep(
  root: string,
  path: string,
  keep: KeepChoice,
  filePath?: string,
): Promise<void>

export interface ConflictMaterializeEntry {
  path: string
  kind: 'edit_edit' | 'edit_delete' | 'delete_edit'
  original_available: boolean
  local_available: boolean
  cloud_available: boolean
  is_binary: boolean
  already_materialized: boolean
}

export interface ConflictMaterializeResult {
  about_snapshot: string
  conflict_dir: string
  entries: ConflictMaterializeEntry[]
}

export type ConflictMaterializeInput =
  | { about_snapshot: string; paths: [string, ...string[]]; all?: never }
  | { about_snapshot: string; all: true; paths?: never }

export declare function conflictMaterialize(root: string, input: ConflictMaterializeInput): Promise<ConflictMaterializeResult>

export interface ContinuousAttention {
  reason: string
  detail: string
}

export interface ContinuousAgentStatus {
  schema_version: number
  agent: string
  active: boolean
  phase: 'starting' | 'idle' | 'local_dirty' | 'reconciling_local' | 'refreshing_remote' | 'offline' | 'needs_attention' | 'stopping'
  observed_head?: string
  observed_tree?: string
  settled_snapshot?: string
  pending_local: boolean
  deferred_count: number
  attention?: ContinuousAttention | null
  owner_pid?: number
  owner_start_id?: string
  updated_at_ms: number
}
