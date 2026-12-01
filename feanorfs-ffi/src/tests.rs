use std::path::{Path, PathBuf};
use std::ptr;

use feanorfs_agent_core::sync_pass::{run_sync_pass, SyncMode};
use feanorfs_agent_core::{
    ensure_workspace_state, load_config, save_config, ApiClient, ClientDb, Config, Runtime,
    SyncCtx, LOCAL_HUB_URL,
};
use serde_json::json;
use std::ffi::{CStr, CString};
use std::fs;

use super::*;

fn cstr(ptr: *const c_char) -> String {
    unsafe {
        // Returned strings are valid UTF-8 by construction; a lossy
        // decode here would mask an ABI bug.
        let s = CStr::from_ptr(ptr).to_str().unwrap().to_string();
        ffs_string_free(ptr);
        s
    }
}

fn last_err() -> String {
    cstr(ffs_last_error())
}

#[cfg(unix)]
#[test]
fn agent_path_rejects_non_utf8_without_lossy_aliasing() {
    use std::os::unix::ffi::OsStringExt as _;

    let path = std::path::PathBuf::from(std::ffi::OsString::from_vec(vec![b'a', 0xff]));
    assert_eq!(
        exact_path_bytes(&path).unwrap_err(),
        "agent path cannot be represented exactly as UTF-8"
    );
}

#[test]
fn null_required_strings_fail_cleanly_instead_of_crashing() {
    // NULL root / name must never reach CStr::from_ptr (undefined
    // behavior); the ABI returns NULL plus a thread-local error instead.
    assert_eq!(ffs_runtime_init(), 0);
    let result = unsafe { ffs_agent_list(std::ptr::null()) };
    assert!(result.is_null());
    assert!(!last_err().is_empty());
    unsafe { ffs_string_free(result) };
}

#[test]
fn returned_strings_free_by_registered_allocation_even_after_mutation() {
    let pointer = ok_string("secret");
    assert!(!pointer.is_null());
    unsafe {
        pointer.cast_mut().write(b'x' as c_char);
        pointer.cast_mut().add(1).write(0);
        ffs_string_free(pointer);
    }
    assert!(!RETURNED_STRINGS
        .lock()
        .unwrap_or_else(std::sync::PoisonError::into_inner)
        .contains_key(&(pointer as usize)));
}

#[test]
fn last_error_is_non_null_and_sanitizes_interior_nul() {
    set_error("before\0after");
    let pointer = ffs_last_error();
    assert!(!pointer.is_null());
    assert_eq!(cstr(pointer), r"before\u{0}after");
}

#[test]
fn oversized_c_input_is_rejected_before_workspace_work() {
    let mut bytes = vec![b'a'; MAX_FFI_INPUT_BYTES + 1];
    bytes.push(0);
    let result = unsafe { ffs_agent_list(bytes.as_ptr().cast::<c_char>()) };
    assert!(result.is_null());
    assert!(last_err().contains("exceeds"));
}

#[test]
fn invalid_utf8_c_input_is_rejected_cleanly() {
    // Invalid UTF-8 must fail in `bounded_cstr` before any workspace work,
    // in every required-string slot (root and name).
    assert_eq!(ffs_runtime_init(), 0);
    let bad_root = c"bad\xff\xfe".as_ptr().cast::<c_char>();
    let result = unsafe { ffs_agent_list(bad_root) };
    assert!(result.is_null());
    let error = last_err();
    assert!(
        error.to_ascii_lowercase().contains("utf"),
        "expected a UTF-8 diagnostic, got: {error}"
    );
    let name = CString::new("x").unwrap();
    let result = unsafe { ffs_agent_spawn(bad_root, name.as_ptr(), 0, 0) };
    assert!(result.is_null());
    let bad_name = c"na\xf0\x28\x8c\x28".as_ptr().cast::<c_char>();
    let root = CString::new("/tmp/nope").unwrap();
    let result = unsafe { ffs_agent_spawn(root.as_ptr(), bad_name, 0, 0) };
    assert!(result.is_null());
    assert!(last_err().to_ascii_lowercase().contains("utf"));
}

#[test]
fn panic_inside_export_is_contained() {
    // A panic inside an exported entry point must be caught, translated to
    // NULL/-1, and surfaced as a thread-local "internal panic" error —
    // never propagated across the C ABI.
    let pointer = catch_ptr(|| -> *const c_char { panic!("boom") });
    assert!(pointer.is_null());
    assert_eq!(last_err(), "internal panic");

    let code = catch_i32(|| -> i32 { panic!("boom") });
    assert_eq!(code, -1);
    assert_eq!(last_err(), "internal panic");

    // Non-panicking closures still work after a contained panic.
    let ok = catch_ptr(|| ok_string("still works"));
    assert!(!ok.is_null());
    unsafe { ffs_string_free(ok) };
}

#[test]
fn concurrent_last_error_is_thread_local() {
    // `ffs_last_error` must be per-thread: worker failures never clobber
    // the calling thread's diagnostic and vice versa.
    set_error("main-thread error");
    let handles: Vec<_> = (0..8)
        .map(|i| {
            std::thread::spawn(move || {
                set_error(format!("worker-{i} error"));
                let seen = last_err();
                assert!(
                    seen.contains(&format!("worker-{i}")),
                    "worker-{i} saw a foreign error: {seen}"
                );
            })
        })
        .collect();
    for handle in handles {
        handle.join().unwrap();
    }
    assert_eq!(last_err(), "main-thread error");
}

#[test]
fn free_null_pointer_is_a_noop() {
    // NULL is always an acceptable `ffs_string_free` argument; it must not
    // panic, dereference, or consume an outstanding allocation.
    let pointer = ok_string("keep");
    assert!(!pointer.is_null());
    unsafe { ffs_string_free(ptr::null()) };
    assert!(RETURNED_STRINGS
        .lock()
        .unwrap_or_else(std::sync::PoisonError::into_inner)
        .contains_key(&(pointer as usize)));
    unsafe { ffs_string_free(pointer) };
}

#[test]
fn interior_nul_output_fails_closed() {
    // Returned C strings must never expose an interior NUL. serde_json
    // escapes control characters, so a literal NUL can only reach the ABI
    // allocator through a raw payload; it must fail closed with NULL plus
    // a thread-local diagnostic instead of returning a truncated string.
    let pointer = ok_string(vec![b'a', 0, b'b']);
    assert!(pointer.is_null());
    assert!(!last_err().is_empty());
}

#[test]
fn malformed_conflict_subset_does_not_broaden_to_all_paths() {
    let malformed = CString::new(r#"{"about_snapshot":"head","paths":["one",42]}"#).unwrap();
    let result = unsafe { ffs_conflict_materialize(ptr::null(), malformed.as_ptr()) };
    assert!(result.is_null());
    assert!(last_err().contains("invalid conflict_materialize input"));
}

#[test]
fn resolution_null_and_malformed_inputs_fail_cleanly() {
    assert_eq!(ffs_runtime_init(), 0);
    // NULL required args never reach CStr::from_ptr.
    let result = unsafe { ffs_resolution_prepare(ptr::null(), ptr::null(), ptr::null()) };
    assert!(result.is_null());
    assert!(!last_err().is_empty());
    // Malformed prevention JSON is rejected before workspace work.
    let malformed = CString::new(r#"{"type":"exhausted"}"#).unwrap();
    let root = CString::new("/tmp/nope").unwrap();
    let path = CString::new("src/main.rs").unwrap();
    let result =
        unsafe { ffs_resolution_prepare(root.as_ptr(), path.as_ptr(), malformed.as_ptr()) };
    assert!(result.is_null());
    assert!(last_err().contains("invalid resolution_prepare prevention"));
    // Malformed result JSON for submit is rejected the same way.
    let result = unsafe {
        ffs_resolution_submit(
            root.as_ptr(),
            CString::new("j").unwrap().as_ptr(),
            CString::new("{}").unwrap().as_ptr(),
        )
    };
    assert!(result.is_null());
    assert!(last_err().contains("invalid resolution_submit result"));
}

#[test]
fn resolution_status_roundtrips_frozen_fixture_json() {
    let (_tmp, ws) = setup_ws();
    prepare_format_v3_workspace(&ws);
    assert_eq!(ffs_runtime_init(), 0);
    let root = CString::new(ws.to_str().unwrap()).unwrap();

    // Empty store: bounded projection with the frozen schema version.
    let status = unsafe { ffs_resolution_status(root.as_ptr(), ptr::null()) };
    assert!(
        !status.is_null(),
        "resolution status failed: {}",
        last_err()
    );
    let json = cstr(status);
    let value: serde_json::Value = serde_json::from_str(&json).unwrap();
    assert_eq!(value["schema_version"], 1);
    assert_eq!(value["jobs"], json!([]));

    // Unknown job id filters to an empty projection (read-only).
    let unknown = CString::new("0123456789abcdef0123456789abcdef").unwrap();
    let status = unsafe { ffs_resolution_status(root.as_ptr(), unknown.as_ptr()) };
    assert!(!status.is_null(), "status failed: {}", last_err());
    let value: serde_json::Value = serde_json::from_str(&cstr(status)).unwrap();
    assert_eq!(value["jobs"], json!([]));

    // Apply with an unknown job fails closed with a bounded error.
    let apply = unsafe { ffs_resolution_apply(root.as_ptr(), unknown.as_ptr()) };
    assert!(apply.is_null());
    assert!(!last_err().is_empty());
}

fn setup_ws() -> (tempfile::TempDir, std::path::PathBuf) {
    let tmp = tempfile::tempdir().unwrap();
    let ws = tmp.path().join("ws");
    fs::create_dir_all(&ws).unwrap();
    let key = feanorfs_common::generate_password().unwrap();
    save_config(
        &ws,
        &Config {
            server_url: LOCAL_HUB_URL.to_string(),
            workspace_id: "ffi-test".into(),
            encryption_password: Some(key),
            server_password: None,
            tls_ca_pem: None,
            format_version: 2,
            hub_local: true,
            relay: None,
            mesh: None,
        },
    )
    .unwrap();
    fs::write(ws.join("seed.txt"), b"seed").unwrap();
    (tmp, ws)
}

#[test]
fn agent_path_rejects_absolute_and_parent_names() {
    let (_temp, workspace) = setup_ws();
    assert_eq!(ffs_runtime_init(), 0);
    let root = CString::new(workspace.to_str().unwrap()).unwrap();
    for name in ["../outside", "/tmp/outside", "nested/name"] {
        let name = CString::new(name).unwrap();
        let result = unsafe { ffs_agent_path(root.as_ptr(), name.as_ptr()) };
        assert!(result.is_null());
        assert!(last_err().to_ascii_lowercase().contains("agent name"));
    }
}

fn prepare_format_v3_workspace(ws: &Path) {
    let runtime = Runtime::new().unwrap();
    let mut config = load_config(ws).unwrap();
    config.format_version = 3;
    save_config(ws, &config).unwrap();
    let db = runtime
        .block_on(ClientDb::new(ensure_workspace_state(ws).unwrap()))
        .unwrap();
    let api = runtime
        .block_on(ApiClient::from_config(ws, &config))
        .unwrap();
    let ctx = SyncCtx::from_config(&api, &db, ws, &config).unwrap();
    runtime
        .block_on(run_sync_pass(&ctx, SyncMode::Full, false))
        .unwrap();
}

#[test]
fn ffi_calls_succeed_from_current_and_multithread_tokio_contexts() {
    let (_temp, workspace) = setup_ws();
    let root = CString::new(workspace.to_str().unwrap()).unwrap();
    assert_eq!(ffs_runtime_init(), 0);
    for multithread in [false, true] {
        let mut builder = if multithread {
            tokio::runtime::Builder::new_multi_thread()
        } else {
            tokio::runtime::Builder::new_current_thread()
        };
        let outer = builder.enable_all().build().unwrap();
        outer.block_on(async {
            assert_eq!(ffs_runtime_init(), 0);
            let result = unsafe { ffs_agent_list(root.as_ptr()) };
            assert!(!result.is_null(), "agent list failed: {}", last_err());
            let _: feanorfs_common::AgentListOfflineResult =
                serde_json::from_str(&cstr(result)).unwrap();
        });
    }
}

#[test]
fn spawn_land_local_hub() {
    let (_tmp, ws) = setup_ws();
    assert_eq!(ffs_runtime_init(), 0);

    let root = CString::new(ws.to_str().unwrap()).unwrap();
    let name = CString::new("ffi1").unwrap();

    let spawn_json = unsafe { ffs_agent_spawn(root.as_ptr(), name.as_ptr(), 0, 0) };
    assert!(!spawn_json.is_null(), "spawn failed: {}", last_err());
    assert!(cstr(spawn_json).contains("files_copied"));

    let agent_path = unsafe { ffs_agent_path(root.as_ptr(), name.as_ptr()) };
    assert!(!agent_path.is_null(), "agent path failed: {}", last_err());
    let agent_dir = PathBuf::from(cstr(agent_path));
    assert!(agent_dir.is_dir());
    assert!(!agent_dir.starts_with(&ws));
    assert!(!ws.join(".feanorfs").exists());
    fs::write(agent_dir.join("note.txt"), b"ffi edit").unwrap();

    let land_json = unsafe { ffs_agent_land(root.as_ptr(), name.as_ptr(), 0, 0) };
    assert!(!land_json.is_null(), "land failed: {}", last_err());
    let _ = cstr(land_json);

    let log_json = unsafe { ffs_log(root.as_ptr(), 10) };
    assert!(!log_json.is_null(), "log failed: {}", last_err());
    let log: feanorfs_common::LogResult = serde_json::from_str(&cstr(log_json)).unwrap();
    let target = log.entries[0].parents.last().unwrap();
    let target = CString::new(target.as_str()).unwrap();
    let undo_json = unsafe { ffs_undo(root.as_ptr(), target.as_ptr()) };
    assert!(!undo_json.is_null(), "undo failed: {}", last_err());
    let undo: feanorfs_common::UndoResult = serde_json::from_str(&cstr(undo_json)).unwrap();
    assert_eq!(undo.restored_snapshot_id, target.to_str().unwrap());

    let clean_json = unsafe { ffs_agent_clean(root.as_ptr(), name.as_ptr()) };
    assert!(!clean_json.is_null());
    let _ = cstr(clean_json);
}

#[test]
fn spawn_twice_without_replace_fails() {
    let (_tmp, ws) = setup_ws();
    assert_eq!(ffs_runtime_init(), 0);

    let root = CString::new(ws.to_str().unwrap()).unwrap();
    let name = CString::new("dup").unwrap();

    assert!(!unsafe { ffs_agent_spawn(root.as_ptr(), name.as_ptr(), 0, 0) }.is_null());
    let second = unsafe { ffs_agent_spawn(root.as_ptr(), name.as_ptr(), 0, 0) };
    assert!(second.is_null());
    assert!(!last_err().is_empty());
}

#[test]
fn conflicts_keep_invalid_keep() {
    let (_tmp, ws) = setup_ws();
    assert_eq!(ffs_runtime_init(), 0);

    let root = CString::new(ws.to_str().unwrap()).unwrap();
    let path = CString::new("missing.txt").unwrap();
    assert_eq!(
        unsafe { ffs_conflicts_keep(root.as_ptr(), path.as_ptr(), 99, ptr::null()) },
        -1
    );
    assert!(!last_err().is_empty());
}

#[test]
fn ops_before_init_fail() {
    let root = CString::new("/tmp/nope").unwrap();
    let name = CString::new("x").unwrap();
    assert!(unsafe { ffs_agent_list(root.as_ptr()) }.is_null());
    assert!(!last_err().is_empty());
    clear_error();
    assert!(unsafe { ffs_agent_spawn(root.as_ptr(), name.as_ptr(), 0, 0) }.is_null());
    assert!(!last_err().is_empty());
}

#[test]
fn agent_send_inbox_roundtrip_local_hub() {
    let (_tmp, ws) = setup_ws();
    prepare_format_v3_workspace(&ws);
    assert_eq!(ffs_runtime_init(), 0);

    let root = CString::new(ws.to_str().unwrap()).unwrap();
    let name = CString::new("ffi2").unwrap();
    assert!(!unsafe { ffs_agent_spawn(root.as_ptr(), name.as_ptr(), 0, 0) }.is_null());
    let land_json = unsafe { ffs_agent_land(root.as_ptr(), name.as_ptr(), 0, 0) };
    assert!(!land_json.is_null(), "land failed: {}", last_err());
    let _ = cstr(land_json);

    let input = serde_json::to_string(&feanorfs_common::AgentMessageInput {
        to: "mac-test".to_string(),
        kind: feanorfs_common::AgentMessageKind::Request,
        body: "Run iOS simulator tests".to_string(),
        about_snapshot: None,
        reply_to: None,
        from: Some("ffi-sender".to_string()),
        about_workspace: None,
    })
    .unwrap();
    let input = CString::new(input).unwrap();
    let send_json = unsafe { ffs_agent_send(root.as_ptr(), input.as_ptr()) };
    assert!(!send_json.is_null(), "send failed: {}", last_err());
    let send: feanorfs_common::AgentSendResult = serde_json::from_str(&cstr(send_json)).unwrap();

    let query = serde_json::to_string(&feanorfs_common::AgentInboxQuery {
        recipient: "mac-test".to_string(),
        after: None,
        limit: 50,
    })
    .unwrap();
    let query = CString::new(query).unwrap();
    let inbox_json = unsafe { ffs_agent_inbox(root.as_ptr(), query.as_ptr()) };
    assert!(!inbox_json.is_null(), "inbox failed: {}", last_err());
    let inbox: feanorfs_common::AgentInboxResult = serde_json::from_str(&cstr(inbox_json)).unwrap();
    assert_eq!(inbox.messages.len(), 1);
    assert_eq!(inbox.messages[0].message_id, send.message_id);
    assert_eq!(inbox.messages[0].from, "ffi-sender");
    assert_eq!(inbox.messages[0].body, "Run iOS simulator tests");
    assert!(!inbox.cursor_reset);

    let bad = CString::new("not json").unwrap();
    assert!(unsafe { ffs_agent_send(root.as_ptr(), bad.as_ptr()) }.is_null());
    assert!(!last_err().is_empty());
}

#[test]
fn integrator_assign_status_revoke_local_hub() {
    let (_tmp, ws) = setup_ws();
    prepare_format_v3_workspace(&ws);
    assert_eq!(ffs_runtime_init(), 0);

    let root = CString::new(ws.to_str().unwrap()).unwrap();
    let runtime = Runtime::new().unwrap();
    let config = load_config(&ws).unwrap();
    let db = runtime
        .block_on(ClientDb::new(ensure_workspace_state(&ws).unwrap()))
        .unwrap();
    let api = runtime
        .block_on(ApiClient::from_config(&ws, &config))
        .unwrap();
    let ctx = SyncCtx::from_config(&api, &db, &ws, &config).unwrap();
    let head = runtime
        .block_on(ctx.api.get_head(ctx.workspace_id()))
        .unwrap()
        .unwrap();

    let input = serde_json::json!({
        "about_snapshot": head,
        "candidates": [
            { "name": "agent-a", "capabilities": ["rust"] },
            { "name": "agent-b", "capabilities": ["rust", "ios"] }
        ],
        "required_capabilities": ["rust"],
        "task_summary": "Integrate parser implementation and tests",
        "ack_timeout_ms": 300000
    });
    let input = CString::new(serde_json::to_string(&input).unwrap()).unwrap();
    let assign_json = unsafe { ffs_integrator_assign(root.as_ptr(), input.as_ptr()) };
    assert!(
        !assign_json.is_null(),
        "integrator assign failed: {}",
        last_err()
    );
    let assign: feanorfs_common::IntegratorAssignResult =
        serde_json::from_str(&cstr(assign_json)).unwrap();
    assert_eq!(assign.attempt, 0);
    assert!(assign.fallback_order.len() == 1);
    assert_eq!(
        assign.state,
        feanorfs_common::IntegratorAssignmentState::Offered
    );

    let id = CString::new(assign.assignment_id.clone()).unwrap();
    let status_json = unsafe { ffs_integrator_status(root.as_ptr(), id.as_ptr()) };
    assert!(
        !status_json.is_null(),
        "integrator status failed: {}",
        last_err()
    );
    let status: feanorfs_common::IntegratorStatusResult =
        serde_json::from_str(&cstr(status_json)).unwrap();
    assert_eq!(status.assignment_id, assign.assignment_id);
    assert_eq!(
        status.state,
        feanorfs_common::IntegratorAssignmentState::Offered
    );

    // A second dispatcher must fail closed on the orchestration lock while
    // the first holds it only during operations, so a second assign fails
    // because an assignment is already active.
    let again = CString::new(
        serde_json::to_string(&serde_json::json!({
            "about_snapshot": head,
            "candidates": [{ "name": "agent-c", "capabilities": [] }],
            "task_summary": "second batch"
        }))
        .unwrap(),
    )
    .unwrap();
    assert!(unsafe { ffs_integrator_assign(root.as_ptr(), again.as_ptr()) }.is_null());

    let reason = CString::new("integrator went quiet").unwrap();
    let revoke_json = unsafe { ffs_integrator_revoke(root.as_ptr(), id.as_ptr(), reason.as_ptr()) };
    assert!(
        !revoke_json.is_null(),
        "integrator revoke failed: {}",
        last_err()
    );
    let revoked: feanorfs_common::IntegratorStatusResult =
        serde_json::from_str(&cstr(revoke_json)).unwrap();
    assert_eq!(
        revoked.state,
        feanorfs_common::IntegratorAssignmentState::Cancelled,
        "revoking an offered attempt cancels the assignment"
    );

    // Resume with no active assignment is a no-op.
    let resume_json = unsafe { ffs_integrator_resume(root.as_ptr(), ptr::null()) };
    assert!(
        !resume_json.is_null(),
        "integrator resume failed: {}",
        last_err()
    );
    let resume: feanorfs_common::IntegratorObserveResult =
        serde_json::from_str(&cstr(resume_json)).unwrap();
    assert_eq!(resume.action, "none");
}
