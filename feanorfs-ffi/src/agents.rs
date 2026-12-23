use feanorfs_agent_core::{LandOptions, ResolveKeep, SpawnOptions, Workspace};
use feanorfs_common::agent_contract::AgentListOfflineResult;
use std::os::raw::c_char;
use std::panic::UnwindSafe;
use std::path::PathBuf;
use std::ptr;

use crate::strings::*;

pub(crate) fn exact_path_bytes(path: &std::path::Path) -> Result<&[u8], String> {
    path.to_str()
        .map(str::as_bytes)
        .ok_or_else(|| "agent path cannot be represented exactly as UTF-8".to_string())
}

/// Runs one exported call: an error becomes a null return plus `ffs_last_error`.
fn call(f: impl FnOnce() -> Result<*const c_char, String> + UnwindSafe) -> *const c_char {
    catch_ptr(|| {
        clear_error();
        f().unwrap_or_else(|error| {
            set_error(error);
            ptr::null()
        })
    })
}

fn json<T: serde::Serialize>(result: anyhow::Result<T>) -> Result<*const c_char, String> {
    result
        .map(|value| ok_json(&value))
        .map_err(|error| error.to_string())
}

/// [`call`] for an operation on one required string argument, which is
/// validated before the workspace opens.
fn call_with<T: serde::Serialize>(
    root: *const c_char,
    argument: *const c_char,
    f: impl FnOnce(&Workspace, &str) -> anyhow::Result<T> + UnwindSafe,
) -> *const c_char {
    call(|| {
        let argument = cstr_req(argument)?;
        json(f(&workspace(root)?, &argument))
    })
}

fn json_input<T: serde::de::DeserializeOwned>(
    input: *const c_char,
    operation: &str,
) -> Result<T, String> {
    serde_json::from_str(&cstr_req(input)?)
        .map_err(|error| format!("invalid {operation} input: {error}"))
}

pub(crate) unsafe fn imp_agent_list(root: *const c_char) -> *const c_char {
    call(|| {
        json(
            workspace(root)?
                .list()
                .map(|agents| AgentListOfflineResult { agents }),
        )
    })
}

pub(crate) unsafe fn imp_agent_spawn(
    root: *const c_char,
    name: *const c_char,
    no_sync: i32,
    replace: i32,
) -> *const c_char {
    let options = SpawnOptions {
        no_sync: no_sync != 0,
        replace: replace != 0,
    };
    call_with(root, name, |ws, name| ws.spawn(name, options))
}

pub(crate) unsafe fn imp_agent_path(root: *const c_char, name: *const c_char) -> *const c_char {
    call(|| {
        let name = cstr_req(name)?;
        let path = workspace(root)?
            .agent_path(&name)
            .map_err(|error| error.to_string())?;
        exact_path_bytes(&path).map(return_string)
    })
}

pub(crate) unsafe fn imp_agent_status(root: *const c_char, name: *const c_char) -> *const c_char {
    call_with(root, name, |ws, name| ws.status(name))
}

pub(crate) unsafe fn imp_agent_refresh(root: *const c_char, name: *const c_char) -> *const c_char {
    call_with(root, name, |ws, name| ws.refresh(name))
}

pub(crate) unsafe fn imp_agent_land(
    root: *const c_char,
    name: *const c_char,
    clean: i32,
    propose: i32,
) -> *const c_char {
    let options = LandOptions {
        clean: clean != 0,
        propose: propose != 0,
    };
    call_with(root, name, |ws, name| ws.land(name, options))
}

pub(crate) unsafe fn imp_agent_clean(root: *const c_char, name: *const c_char) -> *const c_char {
    call_with(root, name, |ws, name| ws.clean(name))
}

pub(crate) unsafe fn imp_log(root: *const c_char, limit: u32) -> *const c_char {
    call(|| json(workspace(root)?.log(usize::try_from(limit).unwrap_or(usize::MAX))))
}

pub(crate) unsafe fn imp_undo(root: *const c_char, snapshot_id: *const c_char) -> *const c_char {
    call_with(root, snapshot_id, |ws, snapshot_id| ws.undo(snapshot_id))
}

pub(crate) unsafe fn imp_agent_send(
    root: *const c_char,
    input_json: *const c_char,
) -> *const c_char {
    call(|| {
        let input = json_input(input_json, "agent_send")?;
        json(workspace(root)?.send_message(input))
    })
}

pub(crate) unsafe fn imp_agent_inbox(
    root: *const c_char,
    query_json: *const c_char,
) -> *const c_char {
    call(|| {
        let query = json_input(query_json, "agent_inbox")?;
        json(workspace(root)?.inbox(query))
    })
}

fn conflicts_keep(
    root: *const c_char,
    path: *const c_char,
    keep: i32,
    file_path: *const c_char,
) -> Result<(), String> {
    let path = cstr_req(path)?;
    let file_source = match (keep, cstr_opt(file_path)?) {
        (3, None) => return Err("keep=3 (file) requires non-null file_path".into()),
        (3, Some(p)) => Some(PathBuf::from(p)),
        _ => None,
    };
    let keep = match keep {
        0 => ResolveKeep::Local,
        1 => ResolveKeep::Cloud,
        2 => ResolveKeep::Both,
        3 => ResolveKeep::File,
        _ => return Err("keep must be 0=local, 1=cloud, 2=both, 3=file".into()),
    };
    workspace(root)?
        .resolve(&path, keep, file_source.as_deref())
        .map_err(|error| error.to_string())
}

pub(crate) unsafe fn imp_conflicts_keep(
    root: *const c_char,
    path: *const c_char,
    keep: i32,
    file_path: *const c_char,
) -> i32 {
    catch_i32(|| {
        clear_error();
        match conflicts_keep(root, path, keep, file_path) {
            Ok(()) => 0,
            Err(error) => {
                set_error(error);
                -1
            }
        }
    })
}

pub(crate) unsafe fn imp_conflict_materialize(
    root: *const c_char,
    input_json: *const c_char,
) -> *const c_char {
    call(|| {
        let input: feanorfs_common::ConflictMaterializeInput =
            json_input(input_json, "conflict_materialize")?;
        let (about_snapshot, paths) = input
            .validate()
            .map_err(|error| format!("invalid conflict_materialize input: {error}"))?;
        json(workspace(root)?.materialize_conflicts(&about_snapshot, &paths))
    })
}
