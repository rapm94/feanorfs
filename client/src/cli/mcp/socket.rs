//! Bounded Unix-domain socket transport for the MCP JSON-RPC server.
//!
//! `--socket` serves the same line protocol as stdio so a sidecar can hand one
//! workspace-bound MCP server to several clients, and `--connect` bridges
//! local stdio to that socket. Both halves are Unix-only; other platforms fail
//! closed instead of silently falling back to stdio.

use std::path::Path;

#[cfg(all(unix, test))]
pub(super) use unix::{bind_socket_listener, bridge_streams, serve_listener};

pub(super) async fn serve_mcp_socket(
    current_dir: &Path,
    socket_path: &Path,
    code_mode: bool,
) -> anyhow::Result<()> {
    #[cfg(unix)]
    {
        unix::serve(current_dir, socket_path, code_mode).await
    }
    #[cfg(not(unix))]
    {
        let _ = (current_dir, socket_path, code_mode);
        anyhow::bail!(
            "`feanorfs mcp --socket` requires Unix-domain sockets, which this platform does not provide"
        )
    }
}

pub(super) async fn connect_mcp_socket(connect_path: &Path) -> anyhow::Result<()> {
    #[cfg(unix)]
    {
        unix::connect(connect_path).await
    }
    #[cfg(not(unix))]
    {
        let _ = connect_path;
        anyhow::bail!(
            "`feanorfs mcp --connect` requires Unix-domain sockets, which this platform does not provide"
        )
    }
}

#[cfg(unix)]
mod unix {
    use super::super::{encode_response, process_json_line, MAX_MCP_LINE_BYTES};
    use anyhow::Context as _;
    use serde_json::Value;
    use std::io;
    use std::os::unix::fs::{FileTypeExt as _, PermissionsExt as _};
    use std::path::{Path, PathBuf};
    use std::sync::Arc;
    use tokio::io::{
        AsyncBufReadExt as _, AsyncRead, AsyncReadExt as _, AsyncWrite, AsyncWriteExt as _,
        BufReader,
    };
    use tokio::net::unix::OwnedWriteHalf;
    use tokio::net::{UnixListener, UnixStream};
    use tokio::sync::Semaphore;

    const MAX_CONNECTIONS: usize = 16;

    /// Removes the socket file when the server exits, including on error.
    struct SocketCleanupGuard {
        path: PathBuf,
    }

    impl Drop for SocketCleanupGuard {
        fn drop(&mut self) {
            let _ = std::fs::remove_file(&self.path);
        }
    }

    enum Frame {
        Line,
        TooLong,
        Eof,
    }

    /// Validates the destination, binds, and restricts the socket to its
    /// owner. A stale socket is replaced; anything else is never deleted.
    pub(crate) fn bind_socket_listener(socket_path: &Path) -> anyhow::Result<UnixListener> {
        match std::fs::symlink_metadata(socket_path) {
            Ok(meta) if meta.file_type().is_socket() => {
                std::fs::remove_file(socket_path).with_context(|| {
                    format!("removing stale MCP socket {}", socket_path.display())
                })?;
            }
            Ok(_) => anyhow::bail!(
                "refusing to replace non-socket path {}; remove it manually",
                socket_path.display()
            ),
            Err(error) if error.kind() == io::ErrorKind::NotFound => {}
            Err(error) => {
                return Err(anyhow::Error::new(error).context(format!(
                    "inspecting MCP socket path {}",
                    socket_path.display()
                )));
            }
        }
        if let Some(parent) = socket_path.parent() {
            if !parent.as_os_str().is_empty() {
                std::fs::create_dir_all(parent).with_context(|| {
                    format!("creating MCP socket directory {}", parent.display())
                })?;
            }
        }
        let listener = UnixListener::bind(socket_path)
            .with_context(|| format!("binding MCP socket {}", socket_path.display()))?;
        std::fs::set_permissions(socket_path, std::fs::Permissions::from_mode(0o600))
            .with_context(|| format!("restricting MCP socket {}", socket_path.display()))?;
        Ok(listener)
    }

    pub(crate) async fn serve(
        current_dir: &Path,
        socket_path: &Path,
        code_mode: bool,
    ) -> anyhow::Result<()> {
        let listener = bind_socket_listener(socket_path)?;
        serve_listener(
            listener,
            current_dir.to_path_buf(),
            code_mode,
            shutdown_signal(),
        )
        .await
    }

    /// Accepts connections until `shutdown` resolves, capping concurrent
    /// clients and removing the socket file on every exit path.
    pub(crate) async fn serve_listener(
        listener: UnixListener,
        current_dir: PathBuf,
        code_mode: bool,
        shutdown: impl std::future::Future<Output = ()>,
    ) -> anyhow::Result<()> {
        let cleanup = listener
            .local_addr()
            .ok()
            .and_then(|address| address.as_pathname().map(PathBuf::from))
            .map(|path| SocketCleanupGuard { path });
        tokio::pin!(shutdown);
        let permits = Arc::new(Semaphore::new(MAX_CONNECTIONS));
        loop {
            let stream = tokio::select! {
                _ = &mut shutdown => break,
                accepted = listener.accept() => match accepted {
                    Ok((stream, _address)) => stream,
                    Err(error) if error.kind() == io::ErrorKind::Interrupted => continue,
                    Err(error) => {
                        return Err(anyhow::Error::new(error)
                            .context("accepting MCP socket connection"));
                    }
                },
            };
            let permit = tokio::select! {
                _ = &mut shutdown => break,
                permit = Arc::clone(&permits).acquire_owned() => match permit {
                    Ok(permit) => permit,
                    Err(_) => break,
                },
            };
            let current_dir = current_dir.clone();
            tokio::spawn(async move {
                let _permit = permit;
                if let Err(error) = serve_connection(stream, &current_dir, code_mode).await {
                    tracing::debug!(%error, "MCP socket connection ended with an error");
                }
            });
        }
        drop(cleanup);
        Ok(())
    }

    async fn serve_connection(
        stream: UnixStream,
        current_dir: &Path,
        code_mode: bool,
    ) -> anyhow::Result<()> {
        let (read_half, mut write_half) = stream.into_split();
        let mut reader = BufReader::new(read_half);
        let mut buffer = Vec::with_capacity(4096);
        loop {
            match read_frame(&mut reader, &mut buffer).await? {
                Frame::Eof => return Ok(()),
                Frame::TooLong => {
                    let response = encode_response(
                        Value::Null,
                        Err(anyhow::anyhow!(
                            "request line exceeds {MAX_MCP_LINE_BYTES} bytes"
                        )),
                    )?;
                    write_or_stop(&mut write_half, &response).await?;
                    return Ok(());
                }
                Frame::Line => {}
            }
            let response = match std::str::from_utf8(&buffer) {
                Ok(line) => process_json_line(current_dir, line, code_mode).await?,
                Err(_) => Some(encode_response(
                    Value::Null,
                    Err(anyhow::anyhow!("invalid JSON: request is not valid UTF-8")),
                )?),
            };
            let Some(response) = response else {
                continue;
            };
            if !write_or_stop(&mut write_half, &response).await? {
                return Ok(());
            }
        }
    }

    /// Reads one frame without ever buffering more than the line bound.
    /// A frame ending at exactly `MAX_MCP_LINE_BYTES` is accepted; anything
    /// longer (with or without a newline) is `TooLong`.
    async fn read_frame<R>(reader: &mut R, buffer: &mut Vec<u8>) -> io::Result<Frame>
    where
        R: tokio::io::AsyncBufRead + Unpin,
    {
        buffer.clear();
        let mut limited = reader.take((MAX_MCP_LINE_BYTES + 1) as u64);
        let read = limited.read_until(b'\n', buffer).await?;
        if read == 0 {
            return Ok(Frame::Eof);
        }
        if buffer.last() != Some(&b'\n') && buffer.len() > MAX_MCP_LINE_BYTES {
            return Ok(Frame::TooLong);
        }
        Ok(Frame::Line)
    }

    /// Returns `Ok(false)` when the peer closed its end.
    async fn write_or_stop(writer: &mut OwnedWriteHalf, response: &str) -> anyhow::Result<bool> {
        let write = async {
            writer.write_all(response.as_bytes()).await?;
            writer.write_all(b"\n").await?;
            writer.flush().await
        };
        match write.await {
            Ok(()) => Ok(true),
            Err(error) if error.kind() == io::ErrorKind::BrokenPipe => Ok(false),
            Err(error) => Err(error.into()),
        }
    }

    pub(crate) async fn connect(connect_path: &Path) -> anyhow::Result<()> {
        let stream = UnixStream::connect(connect_path)
            .await
            .with_context(|| format!("connecting to MCP socket {}", connect_path.display()))?;
        bridge_streams(tokio::io::stdin(), tokio::io::stdout(), stream).await
    }

    /// Pumps newline-delimited frames both ways. On stdin EOF the socket's
    /// write half is shut down so the server flushes pending responses before
    /// closing; a broken stdout ends the bridge quietly.
    pub(crate) async fn bridge_streams<R, W>(
        stdin: R,
        mut stdout: W,
        stream: UnixStream,
    ) -> anyhow::Result<()>
    where
        R: AsyncRead + Unpin,
        W: AsyncWrite + Unpin,
    {
        let (read_half, mut write_half) = stream.into_split();
        let to_server = async {
            let mut reader = BufReader::new(stdin);
            let mut line = Vec::new();
            loop {
                line.clear();
                if reader.read_until(b'\n', &mut line).await? == 0 {
                    break;
                }
                write_half.write_all(&line).await?;
                write_half.flush().await?;
            }
            write_half.shutdown().await
        };
        let to_client = async {
            let mut reader = BufReader::new(read_half);
            let mut line = Vec::new();
            loop {
                line.clear();
                if reader.read_until(b'\n', &mut line).await? == 0 {
                    break;
                }
                if let Err(error) = stdout.write_all(&line).await {
                    if error.kind() == io::ErrorKind::BrokenPipe {
                        return Ok(());
                    }
                    return Err(error);
                }
                stdout.flush().await?;
            }
            Ok(())
        };
        tokio::pin!(to_server);
        tokio::pin!(to_client);
        tokio::select! {
            result = &mut to_server => {
                result?;
                to_client.await?;
            }
            result = &mut to_client => {
                result?;
            }
        }
        Ok(())
    }

    async fn shutdown_signal() {
        match tokio::signal::unix::signal(tokio::signal::unix::SignalKind::terminate()) {
            Ok(mut terminate) => {
                tokio::select! {
                    _ = tokio::signal::ctrl_c() => {}
                    _ = terminate.recv() => {}
                }
            }
            Err(_) => {
                let _ = tokio::signal::ctrl_c().await;
            }
        }
    }
}
