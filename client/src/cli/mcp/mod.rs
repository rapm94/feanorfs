use serde::de::DeserializeOwned;
use serde::Deserialize;
use serde_json::{json, Value};
use std::io::{self, BufRead, Write};
use std::path::Path;

mod dispatch;
mod schemas;
#[cfg(test)]
mod tests;

use dispatch::{call_tool, mcp_tool_result};
use schemas::compact_tool_list;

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
pub async fn run_mcp(current_dir: &Path) -> anyhow::Result<()> {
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

        let result = dispatch(current_dir, method, &params).await;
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
async fn dispatch(current_dir: &Path, method: &str, params: &Value) -> anyhow::Result<Value> {
    match method {
        "initialize" => Ok(json!({
            "protocolVersion": PROTOCOL_VERSION,
            "capabilities": { "tools": {} },
            "serverInfo": { "name": "feanorfs", "version": env!("CARGO_PKG_VERSION") }
        })),
        "tools/list" => Ok(compact_tool_list()),
        "tools/call" => {
            let params: ToolsCallParams = parse_params("tools/call", params)?;
            let result = call_tool(current_dir, &params.name, &params.arguments).await?;
            Ok(mcp_tool_result(result)?)
        }
        // Legacy direct RPC (MCP-1 compat)
        other => call_tool(current_dir, other, params).await,
    }
}
