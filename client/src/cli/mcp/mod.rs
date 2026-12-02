use serde::de::DeserializeOwned;
use serde::Deserialize;
use serde_json::{json, Value};
use std::io::{self, BufRead, Write};
use std::path::Path;

#[cfg(feature = "code-mode")]
mod code_mode;
mod dispatch;
mod schemas;
mod socket;
#[cfg(test)]
mod tests;

use dispatch::{call_tool, mcp_tool_result};
use schemas::{code_mode_tool_list, compact_tool_list};

const PROTOCOL_VERSION: &str = "2024-11-05";

/// One JSON-RPC request line, including its newline, must fit in 1 MiB.
/// The socket bridge enforces this before allocating; stdio checks the
/// decoded line so both transports share one bound.
pub(super) const MAX_MCP_LINE_BYTES: usize = 1024 * 1024;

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

#[derive(Debug, Default, Clone)]
pub struct McpOptions {
    pub code_mode: bool,
    pub socket: Option<std::path::PathBuf>,
    pub connect: Option<std::path::PathBuf>,
}

pub async fn run_mcp_with_options(current_dir: &Path, options: McpOptions) -> anyhow::Result<()> {
    if options.connect.is_some() && options.code_mode {
        anyhow::bail!("`--code-mode` is configured on the `--socket` server, not `--connect`");
    }
    #[cfg(not(feature = "code-mode"))]
    if options.code_mode {
        anyhow::bail!(
            "`feanorfs mcp --code-mode` requires the `code-mode` build feature; \
             rebuild feanorfs with default features"
        );
    }
    if let Some(socket_path) = options.socket.as_deref() {
        return socket::serve_mcp_socket(current_dir, socket_path, options.code_mode).await;
    }
    if let Some(connect_path) = options.connect.as_deref() {
        return socket::connect_mcp_socket(connect_path).await;
    }
    run_mcp(current_dir, options.code_mode).await
}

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
        let Some(response) = process_json_line(current_dir, &line, code_mode).await? else {
            continue;
        };
        if !write_response(&mut stdout, &response)? {
            // The stdio consumer closed its end; stop reading input too.
            return Ok(());
        }
    }
    Ok(())
}

/// Handles one newline-delimited JSON-RPC frame. Whitespace-only lines are
/// ignored; every other line (valid or not) produces exactly one response so
/// stdio and socket transports share identical dispatch and error codes.
pub(super) async fn process_json_line(
    current_dir: &Path,
    line: &str,
    code_mode: bool,
) -> anyhow::Result<Option<String>> {
    if line.trim().is_empty() {
        return Ok(None);
    }
    if line.len() > MAX_MCP_LINE_BYTES {
        return Ok(Some(encode_response(
            Value::Null,
            Err(anyhow::anyhow!(
                "request line exceeds {MAX_MCP_LINE_BYTES} bytes"
            )),
        )?));
    }
    let request: Value = match serde_json::from_str(line) {
        Ok(value) => value,
        Err(error) => {
            return Ok(Some(encode_response(
                Value::Null,
                Err(anyhow::anyhow!("invalid JSON: {error}")),
            )?));
        }
    };
    let id = request.get("id").cloned().unwrap_or(Value::Null);
    let method = request
        .get("method")
        .and_then(|method| method.as_str())
        .unwrap_or("");
    let params = request.get("params").cloned().unwrap_or(json!({}));
    let result = dispatch(current_dir, method, &params, code_mode).await;
    Ok(Some(encode_response(id, result)?))
}

pub(super) fn encode_response(id: Value, result: anyhow::Result<Value>) -> anyhow::Result<String> {
    let response = match result {
        Ok(value) => json!({ "jsonrpc": "2.0", "id": id, "result": value }),
        Err(error) => json!({
            "jsonrpc": "2.0",
            "id": id,
            "error": { "code": response_error_code(&error), "message": error.to_string() }
        }),
    };
    Ok(serde_json::to_string(&response)?)
}

/// Returns `Ok(false)` when the consumer is gone (`BrokenPipe`).
fn write_response(stdout: &mut io::Stdout, response: &str) -> io::Result<bool> {
    match writeln!(stdout, "{response}").and_then(|()| stdout.flush()) {
        Ok(()) => Ok(true),
        Err(error) if error.kind() == io::ErrorKind::BrokenPipe => Ok(false),
        Err(error) => Err(error),
    }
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
