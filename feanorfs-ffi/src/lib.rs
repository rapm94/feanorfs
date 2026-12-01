//! C ABI: JSON strings in/out. See `feanorfs.h` and `docs/agent-api.md`.
#[cfg(test)]
feanorfs_test_support::isolate_test_process!();

mod agents;
mod coordination;
mod resolution;
mod strings;
#[cfg(test)]
mod tests;

use std::os::raw::c_char;

#[cfg(test)]
pub(crate) use agents::exact_path_bytes;
#[cfg(test)]
pub(crate) use strings::*;

/// Initialize the shared Tokio runtime. Call once before any other `ffs_*` function.
/// Returns `0` on success, `-1` on error (see `ffs_last_error`).
#[no_mangle]
pub extern "C" fn ffs_runtime_init() -> i32 {
    strings::imp_runtime_init()
}

/// Free a string previously returned by any `ffs_*` function (including `ffs_last_error`).
/// The allocation is tracked independently of its contents, so callers may
/// treat returned strings as immutable and deallocation never scans them.
///
/// # Safety
/// `s` must be NULL or an outstanding pointer returned by this library. Each
/// non-NULL pointer must be freed at most once.
#[no_mangle]
pub unsafe extern "C" fn ffs_string_free(s: *const c_char) {
    strings::imp_string_free(s)
}

/// Last error on **this thread** from the most recent failing `ffs_*` call.
/// Caller must free with `ffs_string_free`. Never NULL (empty string if no error).
#[no_mangle]
pub extern "C" fn ffs_last_error() -> *const c_char {
    strings::imp_last_error()
}

/// List agent workspace names. JSON: `AgentListOfflineResult`. NULL on error.
///
/// Returns an owned NUL-terminated UTF-8 string. The caller owns the
/// allocation and must release it with `ffs_string_free` (never with libc
/// `free`). NULL means an error; read `ffs_last_error` for the
/// thread-local diagnostic.
///
/// # Safety
/// Every non-NULL string input must point to valid UTF-8 readable through its terminating NUL for the duration of the call.
#[no_mangle]
pub unsafe extern "C" fn ffs_agent_list(root: *const c_char) -> *const c_char {
    agents::imp_agent_list(root)
}

/// Spawn an isolated agent workspace. JSON: `SpawnResult`. NULL on error.
///
/// Returns an owned NUL-terminated UTF-8 string. The caller owns the
/// allocation and must release it with `ffs_string_free` (never with libc
/// `free`). NULL means an error; read `ffs_last_error` for the
/// thread-local diagnostic.
///
/// # Safety
/// Every non-NULL string input must point to valid UTF-8 readable through its terminating NUL for the duration of the call.
#[no_mangle]
pub unsafe extern "C" fn ffs_agent_spawn(
    root: *const c_char,
    name: *const c_char,
    no_sync: i32,
    replace: i32,
) -> *const c_char {
    agents::imp_agent_spawn(root, name, no_sync, replace)
}

/// Return the absolute worktree path for an existing agent. NULL on error.
///
/// Returns an owned NUL-terminated UTF-8 string. The caller owns the
/// allocation and must release it with `ffs_string_free` (never with libc
/// `free`). NULL means an error; read `ffs_last_error` for the
/// thread-local diagnostic.
///
/// # Safety
/// Every non-NULL string input must point to valid UTF-8 readable through its terminating NUL for the duration of the call.
#[no_mangle]
pub unsafe extern "C" fn ffs_agent_path(root: *const c_char, name: *const c_char) -> *const c_char {
    agents::imp_agent_path(root, name)
}

/// Preview one agent's changes. JSON: `AgentCheckResult`. NULL on error.
///
/// Returns an owned NUL-terminated UTF-8 string. The caller owns the
/// allocation and must release it with `ffs_string_free` (never with libc
/// `free`). NULL means an error; read `ffs_last_error` for the
/// thread-local diagnostic.
///
/// # Safety
/// Every non-NULL string input must point to valid UTF-8 readable through its terminating NUL for the duration of the call.
#[no_mangle]
pub unsafe extern "C" fn ffs_agent_status(
    root: *const c_char,
    name: *const c_char,
) -> *const c_char {
    agents::imp_agent_status(root, name)
}

/// Pull cloud changes into the agent. JSON: `AgentRefreshResult`. NULL on error.
///
/// Returns an owned NUL-terminated UTF-8 string. The caller owns the
/// allocation and must release it with `ffs_string_free` (never with libc
/// `free`). NULL means an error; read `ffs_last_error` for the
/// thread-local diagnostic.
///
/// # Safety
/// Every non-NULL string input must point to valid UTF-8 readable through its terminating NUL for the duration of the call.
#[no_mangle]
pub unsafe extern "C" fn ffs_agent_refresh(
    root: *const c_char,
    name: *const c_char,
) -> *const c_char {
    agents::imp_agent_refresh(root, name)
}

/// Integrate agent work into the main workspace. JSON: `AgentLandResult`. NULL on error.
///
/// Returns an owned NUL-terminated UTF-8 string. The caller owns the
/// allocation and must release it with `ffs_string_free` (never with libc
/// `free`). NULL means an error; read `ffs_last_error` for the
/// thread-local diagnostic.
///
/// # Safety
/// Every non-NULL string input must point to valid UTF-8 readable through its terminating NUL for the duration of the call.
#[no_mangle]
pub unsafe extern "C" fn ffs_agent_land(
    root: *const c_char,
    name: *const c_char,
    clean: i32,
    propose: i32,
) -> *const c_char {
    agents::imp_agent_land(root, name, clean, propose)
}

/// Remove an agent workspace. JSON: `AgentCleanResult`. NULL on error.
///
/// Returns an owned NUL-terminated UTF-8 string. The caller owns the
/// allocation and must release it with `ffs_string_free` (never with libc
/// `free`). NULL means an error; read `ffs_last_error` for the
/// thread-local diagnostic.
///
/// # Safety
/// Every non-NULL string input must point to valid UTF-8 readable through its terminating NUL for the duration of the call.
#[no_mangle]
pub unsafe extern "C" fn ffs_agent_clean(
    root: *const c_char,
    name: *const c_char,
) -> *const c_char {
    agents::imp_agent_clean(root, name)
}

/// List reachable workspace history. JSON: `LogResult`. NULL on error.
///
/// Returns an owned NUL-terminated UTF-8 string. The caller owns the
/// allocation and must release it with `ffs_string_free` (never with libc
/// `free`). NULL means an error; read `ffs_last_error` for the
/// thread-local diagnostic.
///
/// # Safety
/// Every non-NULL string input must point to valid UTF-8 readable through its terminating NUL for the duration of the call.
#[no_mangle]
pub unsafe extern "C" fn ffs_log(root: *const c_char, limit: u32) -> *const c_char {
    agents::imp_log(root, limit)
}

/// Restore a reachable snapshot as a new snapshot. JSON: `UndoResult`. NULL on error.
///
/// Returns an owned NUL-terminated UTF-8 string. The caller owns the
/// allocation and must release it with `ffs_string_free` (never with libc
/// `free`). NULL means an error; read `ffs_last_error` for the
/// thread-local diagnostic.
///
/// # Safety
/// Every non-NULL string input must point to valid UTF-8 readable through its terminating NUL for the duration of the call.
#[no_mangle]
pub unsafe extern "C" fn ffs_undo(
    root: *const c_char,
    snapshot_id: *const c_char,
) -> *const c_char {
    agents::imp_undo(root, snapshot_id)
}

/// Send an encrypted agent signal. JSON in: `AgentMessageInput`; JSON out:
/// `AgentSendResult`. NULL on error.
///
/// Returns an owned NUL-terminated UTF-8 string. The caller owns the
/// allocation and must release it with `ffs_string_free` (never with libc
/// `free`). NULL means an error; read `ffs_last_error` for the
/// thread-local diagnostic.
///
/// # Safety
/// Every non-NULL string input must point to valid UTF-8 readable through its terminating NUL for the duration of the call.
#[no_mangle]
pub unsafe extern "C" fn ffs_agent_send(
    root: *const c_char,
    input_json: *const c_char,
) -> *const c_char {
    agents::imp_agent_send(root, input_json)
}

/// Read agent signals. JSON in: `AgentInboxQuery`; JSON out: `AgentInboxResult`.
/// NULL on error.
///
/// Returns an owned NUL-terminated UTF-8 string. The caller owns the
/// allocation and must release it with `ffs_string_free` (never with libc
/// `free`). NULL means an error; read `ffs_last_error` for the
/// thread-local diagnostic.
///
/// # Safety
/// Every non-NULL string input must point to valid UTF-8 readable through its terminating NUL for the duration of the call.
#[no_mangle]
pub unsafe extern "C" fn ffs_agent_inbox(
    root: *const c_char,
    query_json: *const c_char,
) -> *const c_char {
    agents::imp_agent_inbox(root, query_json)
}

/// Resolve a pending conflict. Returns `0` on success, `-1` on error.
/// `keep`: 0=local, 1=cloud, 2=both, 3=file (requires non-null `file_path`).
///
/// # Safety
/// Every non-NULL string input must point to valid UTF-8 readable through its terminating NUL for the duration of the call.
#[no_mangle]
pub unsafe extern "C" fn ffs_conflicts_keep(
    root: *const c_char,
    path: *const c_char,
    keep: i32,
    file_path: *const c_char,
) -> i32 {
    agents::imp_conflicts_keep(root, path, keep, file_path)
}

/// Assign one batch to a randomly ranked integrator. JSON in:
/// `IntegratorAssignInput`; JSON out: `IntegratorAssignResult`. NULL on error.
///
/// Returns an owned NUL-terminated UTF-8 string. The caller owns the
/// allocation and must release it with `ffs_string_free` (never with libc
/// `free`). NULL means an error; read `ffs_last_error` for the
/// thread-local diagnostic.
///
/// # Safety
/// Every non-NULL string input must point to valid UTF-8 readable through its terminating NUL for the duration of the call.
#[no_mangle]
pub unsafe extern "C" fn ffs_integrator_assign(
    root: *const c_char,
    input_json: *const c_char,
) -> *const c_char {
    coordination::imp_integrator_assign(root, input_json)
}

/// Read the active integrator assignment (or one by id). JSON out:
/// `IntegratorStatusResult`. NULL on error; pass NULL `assignment_id` for the
/// active assignment.
///
/// Returns an owned NUL-terminated UTF-8 string. The caller owns the
/// allocation and must release it with `ffs_string_free` (never with libc
/// `free`). NULL means an error; read `ffs_last_error` for the
/// thread-local diagnostic.
///
/// # Safety
/// Every non-NULL string input must point to valid UTF-8 readable through its terminating NUL for the duration of the call.
#[no_mangle]
pub unsafe extern "C" fn ffs_integrator_status(
    root: *const c_char,
    assignment_id: *const c_char,
) -> *const c_char {
    coordination::imp_integrator_status(root, assignment_id)
}

/// Unified coordination lifecycle and prefilled next actions. JSON out:
/// `CoordinationStatus`. Pass NULL `agent` for `FEANORFS_AGENT`/`human`.
///
/// Returns an owned NUL-terminated UTF-8 string. The caller owns the
/// allocation and must release it with `ffs_string_free` (never with libc
/// `free`). NULL means an error; read `ffs_last_error` for the
/// thread-local diagnostic.
///
/// # Safety
/// Every non-NULL string input must point to valid UTF-8 readable through its terminating NUL for the duration of the call.
#[no_mangle]
pub unsafe extern "C" fn ffs_coordination_status(
    root: *const c_char,
    agent: *const c_char,
) -> *const c_char {
    coordination::imp_coordination_status(root, agent)
}

/// Send one typed candidate-side integrator reply. JSON in:
/// `IntegratorReplyInput`; JSON out: `IntegratorReplyResult`. NULL on error.
///
/// Returns an owned NUL-terminated UTF-8 string. The caller owns the
/// allocation and must release it with `ffs_string_free` (never with libc
/// `free`). NULL means an error; read `ffs_last_error` for the
/// thread-local diagnostic.
///
/// # Safety
/// Every non-NULL string input must point to valid UTF-8 readable through its terminating NUL for the duration of the call.
#[no_mangle]
pub unsafe extern "C" fn ffs_integrator_reply(
    root: *const c_char,
    input_json: *const c_char,
) -> *const c_char {
    coordination::imp_integrator_reply(root, input_json)
}

/// Announce capabilities (when `announce` is set) and read the capability
/// roster. JSON in: `CapabilitiesInput`; JSON out: `CapabilityRoster`.
/// NULL on error.
///
/// Returns an owned NUL-terminated UTF-8 string. The caller owns the
/// allocation and must release it with `ffs_string_free` (never with libc
/// `free`). NULL means an error; read `ffs_last_error` for the
/// thread-local diagnostic.
///
/// # Safety
/// Every non-NULL string input must point to valid UTF-8 readable through its terminating NUL for the duration of the call.
#[no_mangle]
pub unsafe extern "C" fn ffs_capabilities(
    root: *const c_char,
    input_json: *const c_char,
) -> *const c_char {
    coordination::imp_capabilities(root, input_json)
}

/// Claim scope in one call (propose and wait for the decision). JSON in:
/// `ClaimInput`; JSON out: `ClaimResult`. NULL on error.
///
/// Returns an owned NUL-terminated UTF-8 string. The caller owns the
/// allocation and must release it with `ffs_string_free` (never with libc
/// `free`). NULL means an error; read `ffs_last_error` for the
/// thread-local diagnostic.
///
/// # Safety
/// Every non-NULL string input must point to valid UTF-8 readable through its terminating NUL for the duration of the call.
#[no_mangle]
pub unsafe extern "C" fn ffs_claim(
    root: *const c_char,
    input_json: *const c_char,
) -> *const c_char {
    coordination::imp_claim(root, input_json)
}

/// Finish in one call (wait for edits to land, settle, complete). JSON in:
/// `DoneInput`; JSON out: `DoneResult`. NULL on error.
///
/// Returns an owned NUL-terminated UTF-8 string. The caller owns the
/// allocation and must release it with `ffs_string_free` (never with libc
/// `free`). NULL means an error; read `ffs_last_error` for the
/// thread-local diagnostic.
///
/// # Safety
/// Every non-NULL string input must point to valid UTF-8 readable through its terminating NUL for the duration of the call.
#[no_mangle]
pub unsafe extern "C" fn ffs_done(root: *const c_char, input_json: *const c_char) -> *const c_char {
    coordination::imp_done(root, input_json)
}

/// Evaluate whether an agent may write workspace paths now. JSON in:
/// `GuardInput`; JSON out: `GuardResult`. NULL on error.
///
/// Returns an owned NUL-terminated UTF-8 string. The caller owns the
/// allocation and must release it with `ffs_string_free` (never with libc
/// `free`). NULL means an error; read `ffs_last_error` for the
/// thread-local diagnostic.
///
/// # Safety
/// Every non-NULL string input must point to valid UTF-8 readable through its terminating NUL for the duration of the call.
#[no_mangle]
pub unsafe extern "C" fn ffs_guard(
    root: *const c_char,
    input_json: *const c_char,
) -> *const c_char {
    coordination::imp_guard(root, input_json)
}

/// Explicitly revoke the active integrator assignment. JSON out:
/// `IntegratorStatusResult`. NULL on error.
///
/// Returns an owned NUL-terminated UTF-8 string. The caller owns the
/// allocation and must release it with `ffs_string_free` (never with libc
/// `free`). NULL means an error; read `ffs_last_error` for the
/// thread-local diagnostic.
///
/// # Safety
/// Every non-NULL string input must point to valid UTF-8 readable through its terminating NUL for the duration of the call.
#[no_mangle]
pub unsafe extern "C" fn ffs_integrator_revoke(
    root: *const c_char,
    assignment_id: *const c_char,
    reason: *const c_char,
) -> *const c_char {
    coordination::imp_integrator_revoke(root, assignment_id, reason)
}

/// Resume dispatcher observation after a restart. JSON in: object with
/// optional `ack_timeout_ms` (u64) and `fallback_on_blocked` (bool); JSON out:
/// `IntegratorObserveResult`. NULL on error; pass NULL `options_json` for
/// conservative defaults.
///
/// Returns an owned NUL-terminated UTF-8 string. The caller owns the
/// allocation and must release it with `ffs_string_free` (never with libc
/// `free`). NULL means an error; read `ffs_last_error` for the
/// thread-local diagnostic.
///
/// # Safety
/// Every non-NULL string input must point to valid UTF-8 readable through its terminating NUL for the duration of the call.
#[no_mangle]
pub unsafe extern "C" fn ffs_integrator_resume(
    root: *const c_char,
    options_json: *const c_char,
) -> *const c_char {
    coordination::imp_integrator_resume(root, options_json)
}

/// Materialize the encrypted conflict triple for a snapshot. JSON in: object
/// with required `about_snapshot` and exactly one of non-empty `paths` or
/// `all: true`; JSON out: `ConflictMaterializeResult`.
/// NULL on error.
///
/// Returns an owned NUL-terminated UTF-8 string. The caller owns the
/// allocation and must release it with `ffs_string_free` (never with libc
/// `free`). NULL means an error; read `ffs_last_error` for the
/// thread-local diagnostic.
///
/// # Safety
/// Every non-NULL string input must point to valid UTF-8 readable through its terminating NUL for the duration of the call.
#[no_mangle]
pub unsafe extern "C" fn ffs_conflict_materialize(
    root: *const c_char,
    input_json: *const c_char,
) -> *const c_char {
    agents::imp_conflict_materialize(root, input_json)
}

/// Propose one encrypted work intent. JSON in: `WorkProposeInput`; JSON out:
/// `WorkSendResult`. NULL on error.
///
/// Returns an owned NUL-terminated UTF-8 string. The caller owns the
/// allocation and must release it with `ffs_string_free` (never with libc
/// `free`). NULL means an error; read `ffs_last_error` for the
/// thread-local diagnostic.
///
/// # Safety
/// Every non-NULL string input must point to valid UTF-8 readable through its terminating NUL for the duration of the call.
#[no_mangle]
pub unsafe extern "C" fn ffs_work_propose(
    root: *const c_char,
    input_json: *const c_char,
) -> *const c_char {
    coordination::imp_work_propose(root, input_json)
}

/// Send one coordinator decision. JSON in: `WorkDecideInput`; JSON out:
/// `WorkSendResult`. NULL on error.
///
/// Returns an owned NUL-terminated UTF-8 string. The caller owns the
/// allocation and must release it with `ffs_string_free` (never with libc
/// `free`). NULL means an error; read `ffs_last_error` for the
/// thread-local diagnostic.
///
/// # Safety
/// Every non-NULL string input must point to valid UTF-8 readable through its terminating NUL for the duration of the call.
#[no_mangle]
pub unsafe extern "C" fn ffs_work_decide(
    root: *const c_char,
    input_json: *const c_char,
) -> *const c_char {
    coordination::imp_work_decide(root, input_json)
}

/// Amend an accepted intent's scope. JSON in: `WorkAmendInput`; JSON out:
/// `WorkSendResult`. NULL on error.
///
/// Returns an owned NUL-terminated UTF-8 string. The caller owns the
/// allocation and must release it with `ffs_string_free` (never with libc
/// `free`). NULL means an error; read `ffs_last_error` for the
/// thread-local diagnostic.
///
/// # Safety
/// Every non-NULL string input must point to valid UTF-8 readable through its terminating NUL for the duration of the call.
#[no_mangle]
pub unsafe extern "C" fn ffs_work_amend(
    root: *const c_char,
    input_json: *const c_char,
) -> *const c_char {
    coordination::imp_work_amend(root, input_json)
}

/// Send an explicit yield. JSON in: `WorkYieldInput`; JSON out:
/// `WorkSendResult`. NULL on error.
///
/// Returns an owned NUL-terminated UTF-8 string. The caller owns the
/// allocation and must release it with `ffs_string_free` (never with libc
/// `free`). NULL means an error; read `ffs_last_error` for the
/// thread-local diagnostic.
///
/// # Safety
/// Every non-NULL string input must point to valid UTF-8 readable through its terminating NUL for the duration of the call.
#[no_mangle]
pub unsafe extern "C" fn ffs_work_yield(
    root: *const c_char,
    input_json: *const c_char,
) -> *const c_char {
    coordination::imp_work_yield(root, input_json)
}

/// Send a settled profile with verification evidence. JSON in:
/// `WorkSettleInput`; JSON out: `WorkSendResult`. NULL on error.
///
/// Returns an owned NUL-terminated UTF-8 string. The caller owns the
/// allocation and must release it with `ffs_string_free` (never with libc
/// `free`). NULL means an error; read `ffs_last_error` for the
/// thread-local diagnostic.
///
/// # Safety
/// Every non-NULL string input must point to valid UTF-8 readable through its terminating NUL for the duration of the call.
#[no_mangle]
pub unsafe extern "C" fn ffs_work_settle(
    root: *const c_char,
    input_json: *const c_char,
) -> *const c_char {
    coordination::imp_work_settle(root, input_json)
}

/// Send a terminal completion. JSON in: `WorkCompleteInput`; JSON out:
/// `WorkSendResult`. NULL on error.
///
/// Returns an owned NUL-terminated UTF-8 string. The caller owns the
/// allocation and must release it with `ffs_string_free` (never with libc
/// `free`). NULL means an error; read `ffs_last_error` for the
/// thread-local diagnostic.
///
/// # Safety
/// Every non-NULL string input must point to valid UTF-8 readable through its terminating NUL for the duration of the call.
#[no_mangle]
pub unsafe extern "C" fn ffs_work_complete(
    root: *const c_char,
    input_json: *const c_char,
) -> *const c_char {
    coordination::imp_work_complete(root, input_json)
}

/// Send a terminal blocker. JSON in: `WorkBlockInput`; JSON out:
/// `WorkSendResult`. NULL on error.
///
/// Returns an owned NUL-terminated UTF-8 string. The caller owns the
/// allocation and must release it with `ffs_string_free` (never with libc
/// `free`). NULL means an error; read `ffs_last_error` for the
/// thread-local diagnostic.
///
/// # Safety
/// Every non-NULL string input must point to valid UTF-8 readable through its terminating NUL for the duration of the call.
#[no_mangle]
pub unsafe extern "C" fn ffs_work_block(
    root: *const c_char,
    input_json: *const c_char,
) -> *const c_char {
    coordination::imp_work_block(root, input_json)
}

/// Observe signals through the `ffwork1` reducer and report the bounded
/// projection. JSON in: `WorkStatusInput`; JSON out: `WorkStatusResult`.
/// NULL on error; pass NULL `input_json` for defaults.
///
/// Returns an owned NUL-terminated UTF-8 string. The caller owns the
/// allocation and must release it with `ffs_string_free` (never with libc
/// `free`). NULL means an error; read `ffs_last_error` for the
/// thread-local diagnostic.
///
/// # Safety
/// Every non-NULL string input must point to valid UTF-8 readable through its terminating NUL for the duration of the call.
#[no_mangle]
pub unsafe extern "C" fn ffs_work_status(
    root: *const c_char,
    input_json: *const c_char,
) -> *const c_char {
    coordination::imp_work_status(root, input_json)
}

/// Prepare one automatic resolution job for the exact current conflict.
/// JSON in: `PreventionReason` (`{"type":"exhausted"|"violated","detail":…}`);
/// JSON out: `ResolutionJob`. NULL on error.
///
/// Returns an owned NUL-terminated UTF-8 string. The caller owns the
/// allocation and must release it with `ffs_string_free` (never with libc
/// `free`). NULL means an error; read `ffs_last_error` for the
/// thread-local diagnostic.
///
/// # Safety
/// Every non-NULL string input must point to valid UTF-8 readable through its terminating NUL for the duration of the call.
#[no_mangle]
pub unsafe extern "C" fn ffs_resolution_prepare(
    root: *const c_char,
    path: *const c_char,
    prevention_json: *const c_char,
) -> *const c_char {
    resolution::imp_resolution_prepare(root, path, prevention_json)
}

/// Read the bounded resolution status projection (ids/state/counts only).
/// JSON out: `ResolutionStatusProjection`. Pass NULL `job_id` for the whole
/// store. NULL on error.
///
/// Returns an owned NUL-terminated UTF-8 string. The caller owns the
/// allocation and must release it with `ffs_string_free` (never with libc
/// `free`). NULL means an error; read `ffs_last_error` for the
/// thread-local diagnostic.
///
/// # Safety
/// Every non-NULL string input must point to valid UTF-8 readable through its terminating NUL for the duration of the call.
#[no_mangle]
pub unsafe extern "C" fn ffs_resolution_status(
    root: *const c_char,
    job_id: *const c_char,
) -> *const c_char {
    resolution::imp_resolution_status(root, job_id)
}

/// Submit one resolution result. JSON in: `ResolutionResult`; JSON out:
/// `ResolutionResult`. Submission NEVER applies: it validates and records the
/// result without mutating the worktree, registry, artifacts, or head. NULL
/// on error.
///
/// Returns an owned NUL-terminated UTF-8 string. The caller owns the
/// allocation and must release it with `ffs_string_free` (never with libc
/// `free`). NULL means an error; read `ffs_last_error` for the
/// thread-local diagnostic.
///
/// # Safety
/// Every non-NULL string input must point to valid UTF-8 readable through its terminating NUL for the duration of the call.
#[no_mangle]
pub unsafe extern "C" fn ffs_resolution_submit(
    root: *const c_char,
    job_id: *const c_char,
    result_json: *const c_char,
) -> *const c_char {
    resolution::imp_resolution_submit(root, job_id, result_json)
}

/// Apply one submitted resolution result with guarded publication. JSON out:
/// `ResolutionApplyOutcome`. NULL on error.
///
/// Returns an owned NUL-terminated UTF-8 string. The caller owns the
/// allocation and must release it with `ffs_string_free` (never with libc
/// `free`). NULL means an error; read `ffs_last_error` for the
/// thread-local diagnostic.
///
/// # Safety
/// Every non-NULL string input must point to valid UTF-8 readable through its terminating NUL for the duration of the call.
#[no_mangle]
pub unsafe extern "C" fn ffs_resolution_apply(
    root: *const c_char,
    job_id: *const c_char,
) -> *const c_char {
    resolution::imp_resolution_apply(root, job_id)
}

/// Materialize the authenticated base/ours/theirs legs of one resolution job
/// into the engine-owned job directory. JSON out: array of
/// `{"role": "original"|"local"|"cloud", "path": "<absolute-path>"}`. NULL
/// on error.
///
/// Returns an owned NUL-terminated UTF-8 string. The caller owns the
/// allocation and must release it with `ffs_string_free` (never with libc
/// `free`). NULL means an error; read `ffs_last_error` for the
/// thread-local diagnostic.
///
/// # Safety
/// Every non-NULL string input must point to valid UTF-8 readable through its terminating NUL for the duration of the call.
#[no_mangle]
pub unsafe extern "C" fn ffs_resolution_materialize(
    root: *const c_char,
    job_id: *const c_char,
) -> *const c_char {
    resolution::imp_resolution_materialize(root, job_id)
}

/// Write the immutable engine-owned candidate file for one job from bounded
/// base64 bytes (create-new, no-follow, fsync'd). JSON in: base64 string
/// (or a JSON string document); JSON out: `CandidateDescriptor`. NULL on
/// error.
///
/// Returns an owned NUL-terminated UTF-8 string. The caller owns the
/// allocation and must release it with `ffs_string_free` (never with libc
/// `free`). NULL means an error; read `ffs_last_error` for the
/// thread-local diagnostic.
///
/// # Safety
/// Every non-NULL string input must point to valid UTF-8 readable through its terminating NUL for the duration of the call.
#[no_mangle]
pub unsafe extern "C" fn ffs_resolution_put(
    root: *const c_char,
    job_id: *const c_char,
    base64_json: *const c_char,
) -> *const c_char {
    resolution::imp_resolution_put(root, job_id, base64_json)
}

/// Record one typed human answer bound to one exact escalation. JSON in:
/// `HumanResolutionAnswer`; JSON out: the recorded answer. The local engine
/// validates the full binding (job/assignment/attempt/fingerprint/question
/// generation) and, for `submit_candidate`, runs the inline verification.
/// NULL on error.
///
/// Returns an owned NUL-terminated UTF-8 string. The caller owns the
/// allocation and must release it with `ffs_string_free` (never with libc
/// `free`). NULL means an error; read `ffs_last_error` for the
/// thread-local diagnostic.
///
/// # Safety
/// Every non-NULL string input must point to valid UTF-8 readable through its terminating NUL for the duration of the call.
#[no_mangle]
pub unsafe extern "C" fn ffs_resolution_answer(
    root: *const c_char,
    answer_json: *const c_char,
) -> *const c_char {
    resolution::imp_resolution_answer(root, answer_json)
}

/// Record the terminal `Deferred` state for one assignment without any
/// publication. JSON out: `null`. NULL on error.
///
/// Returns an owned NUL-terminated UTF-8 string. The caller owns the
/// allocation and must release it with `ffs_string_free` (never with libc
/// `free`). NULL means an error; read `ffs_last_error` for the
/// thread-local diagnostic.
///
/// # Safety
/// Every non-NULL string input must point to valid UTF-8 readable through its terminating NUL for the duration of the call.
#[no_mangle]
pub unsafe extern "C" fn ffs_resolution_defer(
    root: *const c_char,
    job_id: *const c_char,
) -> *const c_char {
    resolution::imp_resolution_defer(root, job_id)
}

/// Observe the encrypted signal stream through the `ffres1` reducer and
/// report the bounded metadata-only projection. JSON in: optional `rebuild`
/// boolean (or `{"rebuild": bool}`); JSON out: `ResolutionProtocolStatus`.
/// NULL on error; pass NULL `rebuild_json` for defaults.
///
/// Returns an owned NUL-terminated UTF-8 string. The caller owns the
/// allocation and must release it with `ffs_string_free` (never with libc
/// `free`). NULL means an error; read `ffs_last_error` for the
/// thread-local diagnostic.
///
/// # Safety
/// Every non-NULL string input must point to valid UTF-8 readable through its terminating NUL for the duration of the call.
#[no_mangle]
pub unsafe extern "C" fn ffs_resolution_protocol_status(
    root: *const c_char,
    rebuild_json: *const c_char,
) -> *const c_char {
    resolution::imp_resolution_protocol_status(root, rebuild_json)
}

/// Publish the `ffres1` assignment profile (with the complete immutable job)
/// for one locally prepared job. JSON in: optional flags (pass NULL or `{}`);
/// JSON out: `{"message_id": "..."}`. NULL on error.
///
/// Returns an owned NUL-terminated UTF-8 string. The caller owns the
/// allocation and must release it with `ffs_string_free` (never with libc
/// `free`). NULL means an error; read `ffs_last_error` for the
/// thread-local diagnostic.
///
/// # Safety
/// Every non-NULL string input must point to valid UTF-8 readable through its terminating NUL for the duration of the call.
#[no_mangle]
pub unsafe extern "C" fn ffs_resolution_assign(
    root: *const c_char,
    job_id: *const c_char,
    flags_json: *const c_char,
) -> *const c_char {
    resolution::imp_resolution_assign(root, job_id, flags_json)
}

/// Publish the `ffres1` result profile for one locally submitted job.
/// JSON in: optional flags (pass NULL or `{}`); JSON out:
/// `{"message_id": "..."}`. NULL on error.
///
/// Returns an owned NUL-terminated UTF-8 string. The caller owns the
/// allocation and must release it with `ffs_string_free` (never with libc
/// `free`). NULL means an error; read `ffs_last_error` for the
/// thread-local diagnostic.
///
/// # Safety
/// Every non-NULL string input must point to valid UTF-8 readable through its terminating NUL for the duration of the call.
#[no_mangle]
pub unsafe extern "C" fn ffs_resolution_reply(
    root: *const c_char,
    job_id: *const c_char,
    flags_json: *const c_char,
) -> *const c_char {
    resolution::imp_resolution_reply(root, job_id, flags_json)
}

/// Publish the `ffres1` revoke/supersede profile for one local job.
/// JSON in: optional flags `{"superseded": bool}` (default false); JSON out:
/// `{"message_id": "..."}`. NULL on error.
///
/// Returns an owned NUL-terminated UTF-8 string. The caller owns the
/// allocation and must release it with `ffs_string_free` (never with libc
/// `free`). NULL means an error; read `ffs_last_error` for the
/// thread-local diagnostic.
///
/// # Safety
/// Every non-NULL string input must point to valid UTF-8 readable through its terminating NUL for the duration of the call.
#[no_mangle]
pub unsafe extern "C" fn ffs_resolution_revoke(
    root: *const c_char,
    job_id: *const c_char,
    flags_json: *const c_char,
) -> *const c_char {
    resolution::imp_resolution_revoke(root, job_id, flags_json)
}

/// Publish one typed human answer as an `ffres1` profile. JSON in:
/// `HumanResolutionAnswer`; JSON out: `{"message_id": "..."}`. The engine
/// validates the full answer (including `submit_candidate` verification
/// evidence) before sending. NULL on error.
///
/// Returns an owned NUL-terminated UTF-8 string. The caller owns the
/// allocation and must release it with `ffs_string_free` (never with libc
/// `free`). NULL means an error; read `ffs_last_error` for the
/// thread-local diagnostic.
///
/// # Safety
/// Every non-NULL string input must point to valid UTF-8 readable through its terminating NUL for the duration of the call.
#[no_mangle]
pub unsafe extern "C" fn ffs_resolution_publish_answer(
    root: *const c_char,
    answer_json: *const c_char,
) -> *const c_char {
    resolution::imp_resolution_publish_answer(root, answer_json)
}
