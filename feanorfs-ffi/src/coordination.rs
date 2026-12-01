use std::os::raw::c_char;
use std::ptr;

use crate::strings::*;

pub(crate) unsafe fn imp_integrator_assign(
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
        let input: feanorfs_common::IntegratorAssignInput = match serde_json::from_str(&input_json)
        {
            Ok(value) => value,
            Err(error) => {
                set_error(format!("invalid integrator_assign input: {error}"));
                return ptr::null();
            }
        };
        match workspace(root) {
            Ok(ws) => match ws.integrator_assign(input) {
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

pub(crate) unsafe fn imp_integrator_status(
    root: *const c_char,
    assignment_id: *const c_char,
) -> *const c_char {
    catch_ptr(|| {
        clear_error();
        let assignment_id = match cstr_opt(assignment_id) {
            Ok(value) => value,
            Err(error) => {
                set_error(error);
                return ptr::null();
            }
        };
        match workspace(root) {
            Ok(ws) => match ws.integrator_status(assignment_id.as_deref()) {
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

pub(crate) unsafe fn imp_coordination_status(
    root: *const c_char,
    agent: *const c_char,
) -> *const c_char {
    catch_ptr(|| {
        clear_error();
        let agent = match cstr_opt(agent) {
            Ok(value) => value,
            Err(error) => {
                set_error(error);
                return ptr::null();
            }
        };
        match workspace(root).and_then(|ws| {
            ws.coordination_status(agent.as_deref())
                .map_err(|error| error.to_string())
        }) {
            Ok(result) => ok_json(&result),
            Err(error) => {
                set_error(error);
                ptr::null()
            }
        }
    })
}

pub(crate) unsafe fn imp_integrator_reply(
    root: *const c_char,
    input_json: *const c_char,
) -> *const c_char {
    catch_ptr(|| {
        run_json_op(root, input_json, "integrator_reply", |ws, input| {
            ws.integrator_reply(input)
        })
    })
}

pub(crate) unsafe fn imp_capabilities(
    root: *const c_char,
    input_json: *const c_char,
) -> *const c_char {
    catch_ptr(|| {
        run_json_op(root, input_json, "capabilities", |ws, input| {
            ws.capabilities(input)
        })
    })
}

pub(crate) unsafe fn imp_claim(root: *const c_char, input_json: *const c_char) -> *const c_char {
    catch_ptr(|| run_json_op(root, input_json, "claim", |ws, input| ws.claim(input)))
}

pub(crate) unsafe fn imp_done(root: *const c_char, input_json: *const c_char) -> *const c_char {
    catch_ptr(|| run_json_op(root, input_json, "done", |ws, input| ws.done(input)))
}

pub(crate) unsafe fn imp_guard(root: *const c_char, input_json: *const c_char) -> *const c_char {
    catch_ptr(|| run_json_op(root, input_json, "guard", |ws, input| ws.guard(input)))
}

pub(crate) unsafe fn imp_integrator_revoke(
    root: *const c_char,
    assignment_id: *const c_char,
    reason: *const c_char,
) -> *const c_char {
    catch_ptr(|| {
        clear_error();
        let assignment_id = match cstr_req(assignment_id) {
            Ok(value) => value,
            Err(error) => {
                set_error(error);
                return ptr::null();
            }
        };
        let reason = match cstr_req(reason) {
            Ok(value) => value,
            Err(error) => {
                set_error(error);
                return ptr::null();
            }
        };
        match workspace(root) {
            Ok(ws) => match ws.integrator_revoke(&assignment_id, &reason) {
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

pub(crate) unsafe fn imp_integrator_resume(
    root: *const c_char,
    options_json: *const c_char,
) -> *const c_char {
    catch_ptr(|| {
        clear_error();
        let (ack_timeout_ms, fallback_on_blocked) = match cstr_opt(options_json) {
            Ok(None) => (None, false),
            Ok(Some(json)) => {
                let input: feanorfs_common::IntegratorObserveInput =
                    match serde_json::from_str(&json) {
                        Ok(value) => value,
                        Err(error) => {
                            set_error(format!("invalid integrator_resume options: {error}"));
                            return ptr::null();
                        }
                    };
                (input.ack_timeout_ms, input.fallback_on_blocked)
            }
            Err(error) => {
                set_error(error);
                return ptr::null();
            }
        };
        match workspace(root) {
            Ok(ws) => match ws.integrator_resume(feanorfs_agent_core::IntegratorObserveOptions {
                ack_timeout_ms,
                fallback_on_blocked,
            }) {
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

pub(crate) unsafe fn imp_work_propose(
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
        let input: feanorfs_common::WorkProposeInput = match serde_json::from_str(&input_json) {
            Ok(value) => value,
            Err(error) => {
                set_error(format!("invalid work_propose input: {error}"));
                return ptr::null();
            }
        };
        match workspace(root) {
            Ok(ws) => match ws.work_propose(input) {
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

pub(crate) unsafe fn imp_work_decide(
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
        let input: feanorfs_common::WorkDecideInput = match serde_json::from_str(&input_json) {
            Ok(value) => value,
            Err(error) => {
                set_error(format!("invalid work_decide input: {error}"));
                return ptr::null();
            }
        };
        match workspace(root) {
            Ok(ws) => match ws.work_decide(input) {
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

pub(crate) unsafe fn imp_work_amend(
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
        let input: feanorfs_common::WorkAmendInput = match serde_json::from_str(&input_json) {
            Ok(value) => value,
            Err(error) => {
                set_error(format!("invalid work_amend input: {error}"));
                return ptr::null();
            }
        };
        match workspace(root) {
            Ok(ws) => match ws.work_amend(input) {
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

pub(crate) unsafe fn imp_work_yield(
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
        let input: feanorfs_common::WorkYieldInput = match serde_json::from_str(&input_json) {
            Ok(value) => value,
            Err(error) => {
                set_error(format!("invalid work_yield input: {error}"));
                return ptr::null();
            }
        };
        match workspace(root) {
            Ok(ws) => match ws.work_yield(input) {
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

pub(crate) unsafe fn imp_work_settle(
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
        let input: feanorfs_common::WorkSettleInput = match serde_json::from_str(&input_json) {
            Ok(value) => value,
            Err(error) => {
                set_error(format!("invalid work_settle input: {error}"));
                return ptr::null();
            }
        };
        match workspace(root) {
            Ok(ws) => match ws.work_settle(input) {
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

pub(crate) unsafe fn imp_work_complete(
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
        let input: feanorfs_common::WorkCompleteInput = match serde_json::from_str(&input_json) {
            Ok(value) => value,
            Err(error) => {
                set_error(format!("invalid work_complete input: {error}"));
                return ptr::null();
            }
        };
        match workspace(root) {
            Ok(ws) => match ws.work_complete(input) {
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

pub(crate) unsafe fn imp_work_block(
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
        let input: feanorfs_common::WorkBlockInput = match serde_json::from_str(&input_json) {
            Ok(value) => value,
            Err(error) => {
                set_error(format!("invalid work_block input: {error}"));
                return ptr::null();
            }
        };
        match workspace(root) {
            Ok(ws) => match ws.work_block(input) {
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

pub(crate) unsafe fn imp_work_status(
    root: *const c_char,
    input_json: *const c_char,
) -> *const c_char {
    catch_ptr(|| {
        clear_error();
        let input = match cstr_opt(input_json) {
            Ok(None) => feanorfs_common::WorkStatusInput::default(),
            Ok(Some(json)) => match serde_json::from_str(&json) {
                Ok(value) => value,
                Err(error) => {
                    set_error(format!("invalid work_status input: {error}"));
                    return ptr::null();
                }
            },
            Err(error) => {
                set_error(error);
                return ptr::null();
            }
        };
        match workspace(root) {
            Ok(ws) => match ws.work_status(input) {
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
