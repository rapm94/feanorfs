//! C ABI: JSON strings in/out. See `feanorfs.h` and `docs/agent-api.md`.
#[cfg(test)]
feanorfs_test_support::isolate_test_process!();

mod agents;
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
