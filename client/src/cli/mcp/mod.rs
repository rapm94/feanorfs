use serde::de::DeserializeOwned;
use serde::Deserialize;
use serde_json::{json, Value};
use std::io::{self, BufRead, Write};
use std::path::Path;

#[cfg(feature = "code-mode")]
mod code_mode;
mod dispatch;
mod schemas;
#[cfg(test)]
mod tests;

use dispatch::{call_tool, mcp_tool_result};
use schemas::{code_mode_tool_list, compact_tool_list};

const PROTOCOL_VERSION: &str = "2024-11-05";

#[derive(Debug)]
struct InvalidParams(String);

impl std::fmt::Display for InvalidParams {
    fn fmt(&self, formatter: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        write!(formatter, "invalid params: {}", self.0)
    }
}

impl std::error::Error for InvalidParams {}

fn parse_params<T: DeserializeOwned>(tool: &str, params: &Value) -> anyhow::Result<T> {
    serde_json::from_value(params.clone())
        .map_err(|error| anyhow::Error::new(InvalidParams(format!("{tool}: {error}"))))
}

fn response_error_code(error: &anyhow::Error) -> i32 {
    if error.downcast_ref::<InvalidParams>().is_some() {
        -32602
    } else {
        -32000
    }
}

#[derive(Deserialize)]
#[serde(deny_unknown_fields)]
struct ToolsCallParams {
    name: String,
    #[serde(default = "empty_object")]
    arguments: Value,
    /// Optional MCP request metadata supplied by clients such as OpenCode.
    /// FeanorFS does not interpret it, but it is part of the protocol
    /// envelope rather than a tool argument.
    #[serde(default, rename = "_meta")]
    _meta: Option<serde_json::Map<String, Value>>,
}

fn empty_object() -> Value {
    json!({})
}

#[derive(Deserialize)]
#[serde(deny_unknown_fields)]
struct EmptyParams {}
pub async fn run_mcp(current_dir: &Path, code_mode: bool) -> anyhow::Result<()> {
    #[cfg(not(feature = "code-mode"))]
    if code_mode {
        anyhow::bail!(
            "`feanorfs mcp --code-mode` requires the `code-mode` build feature; \
             rebuild feanorfs with default features"
        );
    }
    let stdin = io::stdin();
    let mut stdout = io::stdout();
    for line in stdin.lock().lines() {
        let line = line?;
        if line.trim().is_empty() {
            continue;
        }
        let req: Value = match serde_json::from_str(&line) {
            Ok(v) => v,
            Err(e) => {
                write_response(
                    &mut stdout,
                    Value::Null,
                    Err(anyhow::anyhow!("invalid JSON: {e}")),
                )?;
                continue;
            }
        };
        let id = req.get("id").cloned().unwrap_or(Value::Null);
        let method = req.get("method").and_then(|m| m.as_str()).unwrap_or("");
        let params = req.get("params").cloned().unwrap_or(json!({}));

        let result = dispatch(current_dir, method, &params, code_mode).await;
        write_response(&mut stdout, id, result)?;
    }
    Ok(())
}

fn write_response(
    stdout: &mut io::Stdout,
    id: Value,
    result: anyhow::Result<Value>,
) -> anyhow::Result<()> {
    let resp = match result {
        Ok(v) => json!({ "jsonrpc": "2.0", "id": id, "result": v }),
        Err(e) => json!({
            "jsonrpc": "2.0",
            "id": id,
            "error": { "code": response_error_code(&e), "message": e.to_string() }
        }),
    };
    writeln!(stdout, "{}", serde_json::to_string(&resp)?)?;
    stdout.flush()?;
    Ok(())
}
async fn dispatch(
    current_dir: &Path,
    method: &str,
    params: &Value,
    code_mode: bool,
) -> anyhow::Result<Value> {
    match method {
        "initialize" => Ok(json!({
            "protocolVersion": PROTOCOL_VERSION,
            "capabilities": { "tools": {} },
            "serverInfo": { "name": "feanorfs", "version": env!("CARGO_PKG_VERSION") }
        })),
        "tools/list" if code_mode => Ok(code_mode_tool_list()),
        "tools/list" => Ok(compact_tool_list()),
        "tools/call" => {
            let params: ToolsCallParams = parse_params("tools/call", params)?;
            tools_call(current_dir, params, code_mode).await
        }
        // Legacy direct RPC (MCP-1 compat)
        other => call_tool(current_dir, other, params).await,
    }
}

async fn tools_call(
    current_dir: &Path,
    params: ToolsCallParams,
    code_mode: bool,
) -> anyhow::Result<Value> {
    if !code_mode {
        // `run_script` and `describe_tools` only exist behind `--code-mode`;
        // the default surface stays the 17 compact tools.
        if matches!(params.name.as_str(), "run_script" | "describe_tools") {
            return Err(anyhow::Error::new(InvalidParams(format!(
                "tools/call: unknown tool `{}`",
                params.name
            ))));
        }
        let result = call_tool(current_dir, &params.name, &params.arguments).await?;
        return mcp_tool_result(result);
    }
    match params.name.as_str() {
        "run_script" => {
            #[cfg(feature = "code-mode")]
            {
                let result = self::code_mode::run_script(current_dir, &params.arguments).await?;
                let failed = result.get("ok").and_then(Value::as_bool) == Some(false);
                let mut envelope = mcp_tool_result(result)?;
                if failed {
                    envelope["isError"] = Value::Bool(true);
                }
                Ok(envelope)
            }
            #[cfg(not(feature = "code-mode"))]
            {
                anyhow::bail!(
                    "`run_script` requires the `code-mode` build feature; \
                     rebuild feanorfs with default features"
                )
            }
        }
        "describe_tools" => {
            let _: EmptyParams = parse_params("describe_tools", &params.arguments)?;
            mcp_tool_result(compact_tool_list())
        }
        // The compact tools stay directly callable next to `run_script`.
        _ => {
            let result = call_tool(current_dir, &params.name, &params.arguments).await?;
            mcp_tool_result(result)
        }
    }
}
