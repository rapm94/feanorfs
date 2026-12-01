use feanorfs_agent_core::{LandOptions, ResolveKeep, SpawnOptions, Workspace};
use feanorfs_common::agent_contract::AgentListOfflineResult;
use std::os::raw::c_char;
use std::path::PathBuf;
use std::ptr;

use crate::strings::*;

pub(crate) fn exact_path_bytes(path: &std::path::Path) -> Result<&[u8], String> {
    path.to_str()
        .map(str::as_bytes)
        .ok_or_else(|| "agent path cannot be represented exactly as UTF-8".to_string())
}

fn agent_by_name<T: serde::Serialize>(
    root: *const c_char,
    name: *const c_char,
    f: impl FnOnce(&Workspace, &str) -> Result<T, anyhow::Error>,
) -> *const c_char {
    clear_error();
    let name = match cstr_req(name) {
        Ok(s) => s,
        Err(e) => {
            set_error(e.to_string());
            return ptr::null();
        }
    };
    match workspace(root) {
        Ok(ws) => match f(&ws, &name) {
            Ok(r) => ok_json(&r),
            Err(e) => {
                set_error(e.to_string());
                ptr::null()
            }
        },
        Err(e) => {
            set_error(e.to_string());
            ptr::null()
        }
    }
}

pub(crate) unsafe fn imp_agent_list(root: *const c_char) -> *const c_char {
    catch_ptr(|| {
        clear_error();
        match workspace(root) {
            Ok(ws) => match ws.list() {
                Ok(names) => ok_json(&AgentListOfflineResult { agents: names }),
                Err(e) => {
                    set_error(e.to_string());
                    ptr::null()
                }
            },
            Err(e) => {
                set_error(e.to_string());
                ptr::null()
            }
        }
    })
}

pub(crate) unsafe fn imp_agent_spawn(
    root: *const c_char,
    name: *const c_char,
    no_sync: i32,
    replace: i32,
) -> *const c_char {
    catch_ptr(|| {
        clear_error();
        let name = match cstr_req(name) {
            Ok(s) => s,
            Err(e) => {
                set_error(e);
                return ptr::null();
            }
        };
        match workspace(root) {
            Ok(ws) => match ws.spawn(
                &name,
                SpawnOptions {
                    no_sync: no_sync != 0,
                    replace: replace != 0,
                },
            ) {
                Ok(r) => ok_json(&r),
                Err(e) => {
                    set_error(e.to_string());
                    ptr::null()
                }
            },
            Err(e) => {
                set_error(e.to_string());
                ptr::null()
            }
        }
    })
}

pub(crate) unsafe fn imp_agent_path(root: *const c_char, name: *const c_char) -> *const c_char {
    catch_ptr(|| {
        clear_error();
        let name = match cstr_req(name) {
            Ok(name) => name,
            Err(error) => {
                set_error(error);
                return ptr::null();
            }
        };
        match workspace(root).and_then(|ws| ws.agent_path(&name).map_err(|error| error.to_string()))
        {
            Ok(path) => match exact_path_bytes(&path) {
                Ok(bytes) => ok_string(bytes),
                Err(error) => {
                    set_error(error);
                    ptr::null()
                }
            },
            Err(error) => {
                set_error(error.to_string());
                ptr::null()
            }
        }
    })
}

pub(crate) unsafe fn imp_agent_status(root: *const c_char, name: *const c_char) -> *const c_char {
    catch_ptr(|| agent_by_name(root, name, |ws, name| ws.status(name)))
}

pub(crate) unsafe fn imp_agent_refresh(root: *const c_char, name: *const c_char) -> *const c_char {
    catch_ptr(|| agent_by_name(root, name, |ws, name| ws.refresh(name)))
}

pub(crate) unsafe fn imp_agent_land(
    root: *const c_char,
    name: *const c_char,
    clean: i32,
    propose: i32,
) -> *const c_char {
    catch_ptr(|| {
        clear_error();
        let name = match cstr_req(name) {
            Ok(s) => s,
            Err(e) => {
                set_error(e);
                return ptr::null();
            }
        };
        match workspace(root) {
            Ok(ws) => match ws.land(
                &name,
                LandOptions {
                    clean: clean != 0,
                    propose: propose != 0,
                },
            ) {
                Ok(r) => ok_json(&r),
                Err(e) => {
                    set_error(e.to_string());
                    ptr::null()
                }
            },
            Err(e) => {
                set_error(e.to_string());
                ptr::null()
            }
        }
    })
}

pub(crate) unsafe fn imp_agent_clean(root: *const c_char, name: *const c_char) -> *const c_char {
    catch_ptr(|| agent_by_name(root, name, |ws, name| ws.clean(name)))
}

pub(crate) unsafe fn imp_log(root: *const c_char, limit: u32) -> *const c_char {
    catch_ptr(|| {
        clear_error();
        match workspace(root) {
            Ok(ws) => match ws.log(usize::try_from(limit).unwrap_or(usize::MAX)) {
                Ok(result) => ok_json(&result),
                Err(error) => {
                    set_error(error.to_string());
                    ptr::null()
                }
            },
            Err(error) => {
                set_error(error.to_string());
                ptr::null()
            }
        }
    })
}

pub(crate) unsafe fn imp_undo(root: *const c_char, snapshot_id: *const c_char) -> *const c_char {
    catch_ptr(|| {
        clear_error();
        let snapshot_id = match cstr_req(snapshot_id) {
            Ok(value) => value,
            Err(error) => {
                set_error(error);
                return ptr::null();
            }
        };
        match workspace(root) {
            Ok(ws) => match ws.undo(&snapshot_id) {
                Ok(result) => ok_json(&result),
                Err(error) => {
                    set_error(error.to_string());
                    ptr::null()
                }
            },
            Err(error) => {
                set_error(error.to_string());
                ptr::null()
            }
        }
    })
}

pub(crate) unsafe fn imp_agent_send(
    root: *const c_char,
    input_json: *const c_char,
) -> *const c_char {
    catch_ptr(|| {
        clear_error();
        let input_json = match cstr_req(input_json) {
            Ok(value) => value,
            Err(error) => {
                set_error(error);
                return ptr::null();
            }
        };
        let input: feanorfs_common::AgentMessageInput = match serde_json::from_str(&input_json) {
            Ok(value) => value,
            Err(error) => {
                set_error(format!("invalid agent_send input: {error}"));
                return ptr::null();
            }
        };
        match workspace(root) {
            Ok(ws) => match ws.send_message(input) {
                Ok(result) => ok_json(&result),
                Err(error) => {
                    set_error(error.to_string());
                    ptr::null()
                }
            },
            Err(error) => {
                set_error(error.to_string());
                ptr::null()
            }
        }
    })
}

pub(crate) unsafe fn imp_agent_inbox(
    root: *const c_char,
    query_json: *const c_char,
) -> *const c_char {
    catch_ptr(|| {
        clear_error();
        let query_json = match cstr_req(query_json) {
            Ok(value) => value,
            Err(error) => {
                set_error(error);
                return ptr::null();
            }
        };
        let query: feanorfs_common::AgentInboxQuery = match serde_json::from_str(&query_json) {
            Ok(value) => value,
            Err(error) => {
                set_error(format!("invalid agent_inbox input: {error}"));
                return ptr::null();
            }
        };
        match workspace(root) {
            Ok(ws) => match ws.inbox(query) {
                Ok(result) => ok_json(&result),
                Err(error) => {
                    set_error(error.to_string());
                    ptr::null()
                }
            },
            Err(error) => {
                set_error(error.to_string());
                ptr::null()
            }
        }
    })
}

pub(crate) unsafe fn imp_conflicts_keep(
    root: *const c_char,
    path: *const c_char,
    keep: i32,
    file_path: *const c_char,
) -> i32 {
    catch_i32(|| {
        clear_error();
        let path = match cstr_req(path) {
            Ok(s) => s,
            Err(e) => {
                set_error(e);
                return -1;
            }
        };
        let file_source = match (keep, cstr_opt(file_path)) {
            (_, Err(e)) => {
                set_error(e.to_string());
                return -1;
            }
            (3, Ok(None)) => {
                set_error("keep=3 (file) requires non-null file_path");
                return -1;
            }
            (3, Ok(Some(p))) => Some(PathBuf::from(p)),
            (_, Ok(_)) => None,
        };
        let keep = match keep {
            0 => ResolveKeep::Local,
            1 => ResolveKeep::Cloud,
            2 => ResolveKeep::Both,
            3 => ResolveKeep::File,
            _ => {
                set_error("keep must be 0=local, 1=cloud, 2=both, 3=file");
                return -1;
            }
        };
        let file_ref = file_source.as_deref();
        match workspace(root) {
            Ok(ws) => match ws.resolve(&path, keep, file_ref) {
                Ok(()) => 0,
                Err(e) => {
                    set_error(e.to_string());
                    -1
                }
            },
            Err(e) => {
                set_error(e.to_string());
                -1
            }
        }
    })
}

pub(crate) unsafe fn imp_conflict_materialize(
    root: *const c_char,
    input_json: *const c_char,
) -> *const c_char {
    catch_ptr(|| {
        clear_error();
        let input_json = match cstr_req(input_json) {
            Ok(value) => value,
            Err(error) => {
                set_error(error);
                return ptr::null();
            }
        };
        let input: feanorfs_common::ConflictMaterializeInput =
            match serde_json::from_str(&input_json) {
                Ok(value) => value,
                Err(error) => {
                    set_error(format!("invalid conflict_materialize input: {error}"));
                    return ptr::null();
                }
            };
        let (about_snapshot, paths) = match input.validate() {
            Ok(selection) => selection,
            Err(error) => {
                set_error(format!("invalid conflict_materialize input: {error}"));
                return ptr::null();
            }
        };
        match workspace(root) {
            Ok(ws) => match ws.materialize_conflicts(&about_snapshot, &paths) {
                Ok(result) => ok_json(&result),
                Err(error) => {
                    set_error(error.to_string());
                    ptr::null()
                }
            },
            Err(error) => {
                set_error(error.to_string());
                ptr::null()
            }
        }
    })
}
