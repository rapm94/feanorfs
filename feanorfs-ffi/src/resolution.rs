use std::os::raw::c_char;
use std::path::PathBuf;
use std::ptr;

use crate::strings::*;

/// Decodes bounded base64 candidate bytes. Accepts either a JSON string
/// document (`"<base64>"`) or a bare base64 payload; anything over the
/// engine's 64 MiB plaintext bound fails closed.
fn decode_base64_json(input: &str) -> Result<Vec<u8>, String> {
    use base64::Engine as _;
    let encoded = match serde_json::from_str::<serde_json::Value>(input) {
        Ok(serde_json::Value::String(encoded)) => encoded,
        _ => input.to_string(),
    };
    let bytes = base64::engine::general_purpose::STANDARD
        .decode(encoded.as_bytes())
        .map_err(|error| format!("invalid candidate base64: {error}"))?;
    if bytes.len() as u64 > feanorfs_common::RESOLUTION_MAX_CANDIDATE_BYTES {
        return Err("candidate base64 exceeds the 64 MiB bound".to_string());
    }
    Ok(bytes)
}

/// Parses the optional `ffres1` flags JSON (`null`/absent for defaults, or
/// `{"superseded": bool}`); unknown keys and wrong types are typed errors.
fn parse_flags_json(ptr: *const c_char, op: &str) -> Result<bool, String> {
    let Some(json) = cstr_opt(ptr)? else {
        return Ok(false);
    };
    let value: serde_json::Value =
        serde_json::from_str(&json).map_err(|error| format!("invalid {op} flags: {error}"))?;
    match value {
        serde_json::Value::Null => Ok(false),
        serde_json::Value::Object(map) => {
            let mut superseded = false;
            for (key, value) in map {
                match key.as_str() {
                    "superseded" => {
                        superseded = value
                            .as_bool()
                            .ok_or_else(|| format!("{op} flags `superseded` must be a boolean"))?;
                    }
                    _ => return Err(format!("{op} flags carry an unknown key `{key}`")),
                }
            }
            Ok(superseded)
        }
        _ => Err(format!("{op} flags must be null or an object")),
    }
}

/// Maps one materialized-leg list to the documented `[{"role", "path"}]`
/// JSON shape (the engine returns `(role, absolute path)` tuples).
fn resolution_legs_json(
    legs: Vec<(feanorfs_common::ArtifactRoleName, PathBuf)>,
) -> Result<Vec<serde_json::Value>, String> {
    legs.into_iter()
        .map(|(role, path)| {
            serde_json::to_value(&path)
                .map(|path| serde_json::json!({ "role": role.as_str(), "path": path }))
                .map_err(|error| error.to_string())
        })
        .collect()
}

pub(crate) unsafe fn imp_resolution_prepare(
    root: *const c_char,
    path: *const c_char,
    prevention_json: *const c_char,
) -> *const c_char {
    catch_ptr(|| {
        clear_error();
        let path = match cstr_req(path) {
            Ok(value) => value,
            Err(error) => {
                set_error(error);
                return ptr::null();
            }
        };
        let prevention = match cstr_req(prevention_json) {
            Ok(json) => match serde_json::from_str(&json) {
                Ok(value) => value,
                Err(error) => {
                    set_error(format!("invalid resolution_prepare prevention: {error}"));
                    return ptr::null();
                }
            },
            Err(error) => {
                set_error(error);
                return ptr::null();
            }
        };
        match workspace(root) {
            Ok(ws) => match ws.resolution_prepare(&path, prevention) {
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

pub(crate) unsafe fn imp_resolution_status(
    root: *const c_char,
    job_id: *const c_char,
) -> *const c_char {
    catch_ptr(|| {
        clear_error();
        let job_id = match cstr_opt(job_id) {
            Ok(value) => value,
            Err(error) => {
                set_error(error);
                return ptr::null();
            }
        };
        match workspace(root) {
            Ok(ws) => match ws.resolution_status(job_id.as_deref()) {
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

pub(crate) unsafe fn imp_resolution_submit(
    root: *const c_char,
    job_id: *const c_char,
    result_json: *const c_char,
) -> *const c_char {
    catch_ptr(|| {
        clear_error();
        let job_id = match cstr_req(job_id) {
            Ok(value) => value,
            Err(error) => {
                set_error(error);
                return ptr::null();
            }
        };
        let result = match cstr_req(result_json) {
            Ok(json) => match serde_json::from_str(&json) {
                Ok(value) => value,
                Err(error) => {
                    set_error(format!("invalid resolution_submit result: {error}"));
                    return ptr::null();
                }
            },
            Err(error) => {
                set_error(error);
                return ptr::null();
            }
        };
        match workspace(root) {
            Ok(ws) => match ws.resolution_submit(&job_id, result) {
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

pub(crate) unsafe fn imp_resolution_apply(
    root: *const c_char,
    job_id: *const c_char,
) -> *const c_char {
    catch_ptr(|| {
        clear_error();
        let job_id = match cstr_req(job_id) {
            Ok(value) => value,
            Err(error) => {
                set_error(error);
                return ptr::null();
            }
        };
        match workspace(root) {
            Ok(ws) => match ws.resolution_apply(&job_id) {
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

pub(crate) unsafe fn imp_resolution_materialize(
    root: *const c_char,
    job_id: *const c_char,
) -> *const c_char {
    catch_ptr(|| {
        clear_error();
        let job_id = match cstr_req(job_id) {
            Ok(value) => value,
            Err(error) => {
                set_error(error);
                return ptr::null();
            }
        };
        match workspace(root) {
            Ok(ws) => match ws.resolution_materialize_legs(&job_id) {
                Ok(legs) => match resolution_legs_json(legs) {
                    Ok(mapped) => ok_json(&mapped),
                    Err(error) => {
                        set_error(error);
                        ptr::null()
                    }
                },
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

pub(crate) unsafe fn imp_resolution_put(
    root: *const c_char,
    job_id: *const c_char,
    base64_json: *const c_char,
) -> *const c_char {
    catch_ptr(|| {
        clear_error();
        let job_id = match cstr_req(job_id) {
            Ok(value) => value,
            Err(error) => {
                set_error(error);
                return ptr::null();
            }
        };
        let base64 = match cstr_req(base64_json) {
            Ok(value) => value,
            Err(error) => {
                set_error(error);
                return ptr::null();
            }
        };
        let bytes = match decode_base64_json(&base64) {
            Ok(bytes) => bytes,
            Err(error) => {
                set_error(error);
                return ptr::null();
            }
        };
        match workspace(root) {
            Ok(ws) => match ws.resolution_put_candidate(&job_id, &bytes) {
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

pub(crate) unsafe fn imp_resolution_answer(
    root: *const c_char,
    answer_json: *const c_char,
) -> *const c_char {
    catch_ptr(|| {
        clear_error();
        let answer = match cstr_req(answer_json) {
            Ok(json) => match serde_json::from_str::<feanorfs_common::HumanResolutionAnswer>(&json)
            {
                Ok(value) => value,
                Err(error) => {
                    set_error(format!("invalid resolution_answer input: {error}"));
                    return ptr::null();
                }
            },
            Err(error) => {
                set_error(error);
                return ptr::null();
            }
        };
        match workspace(root) {
            Ok(ws) => match ws.resolution_answer(answer) {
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

pub(crate) unsafe fn imp_resolution_defer(
    root: *const c_char,
    job_id: *const c_char,
) -> *const c_char {
    catch_ptr(|| {
        clear_error();
        let job_id = match cstr_req(job_id) {
            Ok(value) => value,
            Err(error) => {
                set_error(error);
                return ptr::null();
            }
        };
        match workspace(root) {
            Ok(ws) => match ws.resolution_defer(&job_id) {
                Ok(()) => ok_json(&serde_json::Value::Null),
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

pub(crate) unsafe fn imp_resolution_protocol_status(
    root: *const c_char,
    rebuild_json: *const c_char,
) -> *const c_char {
    catch_ptr(|| {
        clear_error();
        let rebuild = match cstr_opt(rebuild_json) {
            Ok(None) => false,
            Ok(Some(json)) => match serde_json::from_str::<serde_json::Value>(&json) {
                Ok(serde_json::Value::Null) => false,
                Ok(serde_json::Value::Bool(value)) => value,
                Ok(serde_json::Value::Object(map)) => map
                    .get("rebuild")
                    .and_then(serde_json::Value::as_bool)
                    .unwrap_or(false),
                _ => {
                    set_error(
                        "invalid resolution_protocol_status rebuild_json: expected a boolean or \
                         {\"rebuild\": bool}"
                            .to_string(),
                    );
                    return ptr::null();
                }
            },
            Err(error) => {
                set_error(error);
                return ptr::null();
            }
        };
        match workspace(root) {
            Ok(ws) => match ws.resolution_protocol_status(rebuild) {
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

pub(crate) unsafe fn imp_resolution_assign(
    root: *const c_char,
    job_id: *const c_char,
    flags_json: *const c_char,
) -> *const c_char {
    catch_ptr(|| {
        clear_error();
        let job_id = match cstr_req(job_id) {
            Ok(value) => value,
            Err(error) => {
                set_error(error);
                return ptr::null();
            }
        };
        let _flags = match parse_flags_json(flags_json, "resolution_assign") {
            Ok(flags) => flags,
            Err(error) => {
                set_error(error);
                return ptr::null();
            }
        };
        match workspace(root) {
            Ok(ws) => match ws.resolution_assign(&job_id) {
                Ok(message_id) => ok_json(&serde_json::json!({ "message_id": message_id })),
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

pub(crate) unsafe fn imp_resolution_reply(
    root: *const c_char,
    job_id: *const c_char,
    flags_json: *const c_char,
) -> *const c_char {
    catch_ptr(|| {
        clear_error();
        let job_id = match cstr_req(job_id) {
            Ok(value) => value,
            Err(error) => {
                set_error(error);
                return ptr::null();
            }
        };
        let _flags = match parse_flags_json(flags_json, "resolution_reply") {
            Ok(flags) => flags,
            Err(error) => {
                set_error(error);
                return ptr::null();
            }
        };
        match workspace(root) {
            Ok(ws) => match ws.resolution_reply(&job_id) {
                Ok(message_id) => ok_json(&serde_json::json!({ "message_id": message_id })),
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

pub(crate) unsafe fn imp_resolution_revoke(
    root: *const c_char,
    job_id: *const c_char,
    flags_json: *const c_char,
) -> *const c_char {
    catch_ptr(|| {
        clear_error();
        let job_id = match cstr_req(job_id) {
            Ok(value) => value,
            Err(error) => {
                set_error(error);
                return ptr::null();
            }
        };
        let superseded = match parse_flags_json(flags_json, "resolution_revoke") {
            Ok(flags) => flags,
            Err(error) => {
                set_error(error);
                return ptr::null();
            }
        };
        match workspace(root) {
            Ok(ws) => match ws.resolution_revoke(&job_id, superseded) {
                Ok(message_id) => ok_json(&serde_json::json!({ "message_id": message_id })),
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

pub(crate) unsafe fn imp_resolution_publish_answer(
    root: *const c_char,
    answer_json: *const c_char,
) -> *const c_char {
    catch_ptr(|| {
        clear_error();
        let answer = match cstr_req(answer_json) {
            Ok(json) => {
                match serde_json::from_str::<feanorfs_common::HumanResolutionAnswer>(&json) {
                    Ok(value) => value,
                    Err(error) => {
                        set_error(format!("invalid resolution_publish_answer input: {error}"));
                        return ptr::null();
                    }
                }
            }
            Err(error) => {
                set_error(error);
                return ptr::null();
            }
        };
        match workspace(root) {
            Ok(ws) => match ws.resolution_publish_answer(&answer) {
                Ok(message_id) => ok_json(&serde_json::json!({ "message_id": message_id })),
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
