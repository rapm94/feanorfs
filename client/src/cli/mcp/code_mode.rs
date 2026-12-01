//! `feanorfs mcp --code-mode`: one bounded JavaScript meta-tool over the
//! ordinary MCP tool implementations.
//!
//! `psychoscript` is a pure-Rust interpreter whose builtins are plain
//! JavaScript (Object, Array, JSON, Math, Promise, console, Error) with no
//! filesystem, network, process, or environment globals. The only host
//! global added here is `call(tool, args)`, which routes into
//! [`super::dispatch::call_tool`], and the interpreter's empty module loader
//! is removed. This is an interpreter sandbox, not OS or
//! process isolation: the tools themselves still act with the CLI's own
//! permissions.

use std::path::{Path, PathBuf};
use std::sync::atomic::{AtomicUsize, Ordering};
use std::sync::Arc;

use psychoscript::{
    Call, Diagnostic, HostError, HostFunction, HostResult, HostValue, Limits, ProgramOptions,
    Runtime,
};
use serde::Deserialize;
use serde_json::{json, Value};

use super::dispatch::call_tool;
use super::schemas::compact_tool_list;
use super::{parse_params, InvalidParams};

/// Largest accepted script source, in bytes.
pub(super) const MAX_SCRIPT_BYTES: usize = 32 * 1024;
/// Most `call(tool, args)` invocations a single script may make.
pub(super) const MAX_CODE_MODE_TOOL_CALLS: usize = 32;
/// Bound on the retained result/log output and on the serialized envelope.
pub(super) const MAX_RESULT_BYTES: usize = 256 * 1024;

#[derive(Deserialize)]
#[serde(deny_unknown_fields)]
struct RunScriptParams {
    script: String,
}

pub(super) async fn run_script(current_dir: &Path, args: &Value) -> anyhow::Result<Value> {
    let params: RunScriptParams = parse_params("run_script", args)?;
    if params.script.len() > MAX_SCRIPT_BYTES {
        return Err(anyhow::Error::new(InvalidParams(format!(
            "run_script: script is {} bytes; the limit is {MAX_SCRIPT_BYTES}",
            params.script.len()
        ))));
    }

    let tool_calls = Arc::new(AtomicUsize::new(0));
    let runtime = Runtime::make()
        .limits(Limits {
            timeout_ms: Some(15_000),
            slice_ms: Some(2_000),
            max_heap_bytes: Some(16 * 1024 * 1024),
            max_output_bytes: Some(MAX_RESULT_BYTES),
            max_value_depth: Some(32),
            ..Limits::default()
        })
        .globals({
            let current_dir = current_dir.to_path_buf();
            let tool_calls = Arc::clone(&tool_calls);
            // Fresh host functions per run, all bound to the same call budget.
            move |_run| {
                let current_dir = current_dir.clone();
                let tool_calls = Arc::clone(&tool_calls);
                vec![
                    (
                        "call",
                        HostValue::Function(HostFunction::new_async(
                            move |args: Vec<HostValue>, _call: Call| {
                                let current_dir = current_dir.clone();
                                let tool_calls = Arc::clone(&tool_calls);
                                async move { bridge(current_dir, tool_calls, args).await }
                            },
                        )),
                    ),
                    // psychoscript installs a `require` that resolves only
                    // registered host globals; none are modules, so remove it
                    // rather than leave a loader that can never resolve.
                    ("require", HostValue::Undefined),
                ]
            }
        });

    let outcome = match runtime
        .execute_async(params.script.as_str(), &ProgramOptions::default())
        .await
    {
        Ok(outcome) => outcome,
        Err(interrupted) => {
            return Ok(json!({
                "ok": false,
                "error": interrupted.to_string(),
                "tool_calls": tool_calls.load(Ordering::SeqCst),
            }))
        }
    };

    let tool_calls_made = tool_calls.load(Ordering::SeqCst);
    let logs = outcome.log_lines();
    let warnings: Vec<Value> = outcome.warnings.iter().map(diagnostic_json).collect();
    let truncated = outcome.truncated;
    let mut output = match outcome.json() {
        Ok(result) => json!({
            "ok": true,
            "result": result,
            "logs": logs,
            "warnings": warnings,
            "tool_calls": tool_calls_made,
            "truncated": truncated,
        }),
        Err(diagnostic) => json!({
            "ok": false,
            "error": diagnostic.message_lossy(),
            "diagnostic": diagnostic_json(&diagnostic),
            "logs": logs,
            "warnings": warnings,
            "tool_calls": tool_calls_made,
            "truncated": truncated,
        }),
    };
    if serde_json::to_vec(&output)?.len() > MAX_RESULT_BYTES {
        output = json!({
            "ok": false,
            "error": format!("run_script output exceeds the {MAX_RESULT_BYTES}-byte bound"),
            "tool_calls": tool_calls_made,
            "truncated": true,
        });
    }
    Ok(output)
}

/// `call(tool, args)` as the script sees it. Thrown errors are ordinary
/// JavaScript errors the script may catch; uncaught they fail the run.
async fn bridge(
    current_dir: PathBuf,
    tool_calls: Arc<AtomicUsize>,
    args: Vec<HostValue>,
) -> HostResult {
    let Some(tool) = args.first().and_then(HostValue::as_str) else {
        return Err(HostError::located(
            "TypeError",
            "call(tool, args): `tool` must be a string",
        ));
    };
    if tool == "run_script" {
        return Err(HostError::located(
            "Error",
            "run_script cannot be called from inside run_script",
        ));
    }
    // One script runs at a time on one thread, so load/store is the whole
    // critical section; the counter never wraps back under the bound.
    let call_number = tool_calls.load(Ordering::SeqCst);
    if call_number >= MAX_CODE_MODE_TOOL_CALLS {
        return Err(HostError::located(
            "Error",
            format!(
                "tool call limit reached: at most {MAX_CODE_MODE_TOOL_CALLS} calls per run_script"
            ),
        ));
    }
    tool_calls.store(call_number + 1, Ordering::SeqCst);
    let params = args
        .get(1)
        .and_then(HostValue::to_json)
        .unwrap_or_else(|| json!({}));
    let value = if tool == "describe_tools" {
        compact_tool_list()
    } else {
        match call_tool(current_dir.as_path(), tool, &params).await {
            Ok(value) => value,
            Err(error) => return Err(HostError::located("Error", format!("{error:#}"))),
        }
    };
    Ok(HostValue::from_json(&value))
}

fn diagnostic_json(diagnostic: &Diagnostic) -> Value {
    let (line, column) = match diagnostic.location {
        Some((line, column)) => (Some(line), Some(column)),
        None => (None, None),
    };
    json!({
        "kind": format!("{:?}", diagnostic.kind),
        "message": diagnostic.message_lossy(),
        "line": line,
        "column": column,
    })
}
