use serde::de::DeserializeOwned;
use std::borrow::Cow;
use std::ffi::OsString;
use std::io::Write as _;
use std::path::PathBuf;
use std::process::{Child, Command, Stdio};
use std::sync::mpsc::Receiver;
use std::time::{Duration, Instant};
use zeroize::Zeroizing;

/// Default bound for captured stdout of ordinary JSON commands.
pub(crate) const DEFAULT_STDOUT_LIMIT: usize = 256 * 1024;
/// Bound for captured stderr of every subprocess.
pub(crate) const DEFAULT_STDERR_LIMIT: usize = 64 * 1024;
/// Bound for the typed setup-result line (`start`, `tray join`).
pub(crate) const SETUP_RESULT_STDOUT_LIMIT: usize = 64 * 1024;
/// The recent-workspace registry can legitimately list many folders.
pub(crate) const RECENT_STDOUT_LIMIT: usize = 1024 * 1024;
/// Bound for the one-line update-check JSON result.
pub(crate) const UPDATE_STDOUT_LIMIT: usize = 16 * 1024;
/// Bound for the interactive join preview line.
pub(crate) const JOIN_PREVIEW_LIMIT: usize = 65_536;
/// Bound for the complete interactive-join stdout (preview + typed tail).
pub(crate) const JOIN_STDOUT_LIMIT: usize = JOIN_PREVIEW_LIMIT + SETUP_RESULT_STDOUT_LIMIT;
/// The CLI must produce the safe preview before this deadline.
pub(crate) const JOIN_PREVIEW_TIMEOUT: Duration = Duration::from_secs(120);
/// The complete join after the preview must finish within this deadline.
pub(crate) const JOIN_TOTAL_TIMEOUT: Duration = Duration::from_secs(900);
/// Poll interval for bounded non-blocking interactive pipe drains.
pub(crate) const JOIN_POLL_INTERVAL: Duration = Duration::from_millis(20);
/// Bound after the child exits while descendants still hold its pipes.
pub(crate) const JOIN_POST_EXIT_DRAIN: Duration = Duration::from_secs(1);
/// Bound for the pairing ready event line.
pub(crate) const PAIR_LINE_LIMIT: usize = 1024;

/// written and `truncated` reports that the child wrote more.
#[derive(Debug, Clone, Default, PartialEq, Eq)]
pub struct BoundedBytes {
    pub bytes: Vec<u8>,
    pub truncated: bool,
}

impl BoundedBytes {
    pub(crate) fn read(mut reader: impl std::io::Read, limit: usize) -> Self {
        let mut bytes = Vec::with_capacity(limit.min(65_536));
        let mut truncated = false;
        let mut buffer = [0_u8; 4096];
        loop {
            match reader.read(&mut buffer) {
                // Keep draining after the bound so a chatty child never blocks
                // on a full pipe; only the bounded head is retained.
                Ok(0) | Err(_) => break,
                Ok(read) => {
                    let remaining = limit.saturating_sub(bytes.len());
                    if read > remaining {
                        truncated = true;
                    }
                    bytes.extend_from_slice(&buffer[..read.min(remaining)]);
                }
            }
        }
        Self { bytes, truncated }
    }

    /// Lossy UTF-8 view; callers only use this for human presentation.
    pub fn as_str_lossy(&self) -> Cow<'_, str> {
        String::from_utf8_lossy(&self.bytes)
    }
}

// A single owner polls both pipes. No reader thread may remain blocked after
// timeout/cancellation, including when a descendant escapes the process group.
pub(crate) trait CapturePipe: std::io::Read {
    fn prepare_capture(&self) -> std::io::Result<()>;
    fn read_available(&mut self, buffer: &mut [u8]) -> std::io::Result<usize>;
}

#[cfg(unix)]
impl<T: std::io::Read + std::os::fd::AsRawFd> CapturePipe for T {
    fn prepare_capture(&self) -> std::io::Result<()> {
        let fd = self.as_raw_fd();
        // SAFETY: fd remains owned by self throughout both calls.
        let flags = unsafe { libc::fcntl(fd, libc::F_GETFL) };
        if flags < 0 || unsafe { libc::fcntl(fd, libc::F_SETFL, flags | libc::O_NONBLOCK) } < 0 {
            return Err(std::io::Error::last_os_error());
        }
        Ok(())
    }

    fn read_available(&mut self, buffer: &mut [u8]) -> std::io::Result<usize> {
        self.read(buffer)
    }
}

#[cfg(windows)]
impl<T: std::io::Read + std::os::windows::io::AsRawHandle> CapturePipe for T {
    fn prepare_capture(&self) -> std::io::Result<()> {
        Ok(())
    }

    fn read_available(&mut self, buffer: &mut [u8]) -> std::io::Result<usize> {
        #[link(name = "kernel32")]
        extern "system" {
            fn PeekNamedPipe(
                pipe: *mut std::ffi::c_void,
                buffer: *mut std::ffi::c_void,
                size: u32,
                read: *mut u32,
                available: *mut u32,
                left: *mut u32,
            ) -> i32;
        }
        let mut available = 0;
        // SAFETY: self owns a live child pipe; only available is written.
        let ok = unsafe {
            PeekNamedPipe(
                self.as_raw_handle(),
                std::ptr::null_mut(),
                0,
                std::ptr::null_mut(),
                &mut available,
                std::ptr::null_mut(),
            )
        };
        if ok == 0 {
            let error = std::io::Error::last_os_error();
            return if error.raw_os_error() == Some(109) {
                Ok(0)
            } else {
                Err(error)
            };
        }
        if available == 0 {
            return Err(std::io::ErrorKind::WouldBlock.into());
        }
        // This adapter is the sole reader. Reading only available bytes cannot
        // wait for a writer that keeps an otherwise empty pipe open.
        let count = buffer.len().min(available as usize);
        self.read(&mut buffer[..count])
    }
}

pub(crate) fn drain_capture_pipe(
    pipe: &mut impl CapturePipe,
    output: &mut BoundedBytes,
    limit: usize,
) -> std::io::Result<bool> {
    let mut buffer = [0_u8; 4096];
    // Bound each turn so a continuously writing child cannot starve cancel,
    // the other stream, or the deadline check.
    for _ in 0..16 {
        match pipe.read_available(&mut buffer) {
            Ok(0) => return Ok(true),
            Ok(count) => {
                let remaining = limit.saturating_sub(output.bytes.len());
                output.truncated |= count > remaining;
                output
                    .bytes
                    .extend_from_slice(&buffer[..count.min(remaining)]);
            }
            Err(error) if error.kind() == std::io::ErrorKind::WouldBlock => break,
            Err(error) if error.kind() == std::io::ErrorKind::Interrupted => continue,
            Err(error) => return Err(error),
        }
    }
    Ok(false)
}

/// Captured outcome of one bounded subprocess run.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct CapturedOutput {
    pub status: std::process::ExitStatus,
    pub stdout: BoundedBytes,
    pub stderr: BoundedBytes,
}

impl CapturedOutput {
    /// Decode the bounded stdout as a typed JSON document.
    ///
    /// Fails with a typed error when the output exceeded the bound, was empty
    /// (early exit), or was not valid JSON for the requested type.
    pub fn decode_json<T: DeserializeOwned>(&self) -> Result<T, CapturedError> {
        if self.stdout.truncated {
            return Err(CapturedError::OutputOverLimit { stream: "stdout" });
        }
        if self.stdout.bytes.is_empty() {
            return Err(CapturedError::NoOutput);
        }
        serde_json::from_slice(&self.stdout.bytes)
            .map_err(|error| CapturedError::MalformedJson(format!("{error}")))
    }
}

/// Typed failure of a bounded subprocess run.
#[derive(Debug, Clone, PartialEq, Eq)]
pub enum CapturedError {
    /// The program could not be spawned.
    Spawn(String),
    /// Secret stdin was invalid (line breaks/NUL) or could not be written.
    InvalidSecret,
    Stdin(String),
    /// The child was stopped because the cancel channel fired.
    Canceled,
    /// The child exceeded the timeout; its process tree was stopped.
    Timeout {
        stdout: BoundedBytes,
        stderr: BoundedBytes,
    },
    /// The child could not be waited on.
    Wait(String),
    /// The child exited without producing decodable output.
    NoOutput,
    /// stdout exceeded the capture bound.
    OutputOverLimit {
        stream: &'static str,
    },
    /// stdout was not valid JSON for the requested type.
    MalformedJson(String),
}

impl std::fmt::Display for CapturedError {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        match self {
            CapturedError::Spawn(error) => write!(f, "could not start the command: {error}"),
            CapturedError::InvalidSecret => {
                write!(f, "the secret input contains line breaks or NUL characters")
            }
            CapturedError::Stdin(error) => write!(f, "could not write command input: {error}"),
            CapturedError::Canceled => write!(f, "the command was canceled"),
            CapturedError::Timeout { .. } => {
                write!(f, "the command did not finish in time and was stopped")
            }
            CapturedError::Wait(error) => write!(f, "could not wait for the command: {error}"),
            CapturedError::NoOutput => write!(f, "the command exited without producing output"),
            CapturedError::OutputOverLimit { stream } => {
                write!(f, "{stream} output exceeded the capture limit")
            }
            CapturedError::MalformedJson(error) => {
                write!(f, "the command returned unreadable data: {error}")
            }
        }
    }
}

/// Bounded, typed CLI subprocess adapter used by every non-interactive tray
/// command: exact `OsString` args, working directory, bounded stdout/stderr
/// with typed over-limit reporting, timeout, cancellation, typed JSON decode,
/// and optional one-line secret stdin that never enters argv, env, or logs.
#[derive(Clone)]
pub struct CapturedCommand {
    program: OsString,
    args: Vec<OsString>,
    current_dir: Option<PathBuf>,
    stdin: Option<Zeroizing<String>>,
    stdout_limit: usize,
    stderr_limit: usize,
    timeout: Option<Duration>,
}

impl std::fmt::Debug for CapturedCommand {
    /// `Debug` is a potential log surface, so the secret stdin is redacted.
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.debug_struct("CapturedCommand")
            .field("program", &self.program)
            .field("args", &self.args)
            .field("current_dir", &self.current_dir)
            .field("stdin", &self.stdin.as_ref().map(|_| "[secret redacted]"))
            .field("stdout_limit", &self.stdout_limit)
            .field("stderr_limit", &self.stderr_limit)
            .field("timeout", &self.timeout)
            .finish()
    }
}

impl CapturedCommand {
    pub fn new(program: impl Into<OsString>) -> Self {
        Self {
            program: program.into(),
            args: Vec::new(),
            current_dir: None,
            stdin: None,
            stdout_limit: DEFAULT_STDOUT_LIMIT,
            stderr_limit: DEFAULT_STDERR_LIMIT,
            timeout: None,
        }
    }

    pub fn args<I, A>(mut self, args: I) -> Self
    where
        I: IntoIterator<Item = A>,
        A: Into<OsString>,
    {
        self.args.extend(args.into_iter().map(Into::into));
        self
    }

    pub fn cwd(mut self, dir: impl Into<PathBuf>) -> Self {
        self.current_dir = Some(dir.into());
        self
    }

    pub fn stdout_limit(mut self, limit: usize) -> Self {
        self.stdout_limit = limit;
        self
    }

    pub fn stderr_limit(mut self, limit: usize) -> Self {
        self.stderr_limit = limit;
        self
    }

    pub fn timeout(mut self, timeout: Duration) -> Self {
        self.timeout = Some(timeout);
        self
    }

    /// Feed exactly one line (`secret` + `\n`) to the child's stdin and close
    /// it. The secret never appears in argv, environment, or any log surface
    /// (`Debug` redacts it).
    pub fn secret_stdin(mut self, secret: Zeroizing<String>) -> Self {
        self.stdin = Some(secret);
        self
    }

    pub fn capture(self) -> Result<CapturedOutput, CapturedError> {
        self.capture_with_cancel(None)
    }

    /// Capture with an explicit cancellation channel. A fired receiver stops
    /// the child's process tree and returns [`CapturedError::Canceled`].
    pub fn capture_with_cancel(
        &self,
        cancel: Option<&Receiver<()>>,
    ) -> Result<CapturedOutput, CapturedError> {
        let mut command = Command::new(&self.program);
        command.args(&self.args);
        if let Some(dir) = &self.current_dir {
            command.current_dir(dir);
        }
        command.stdout(Stdio::piped()).stderr(Stdio::piped());
        if self.stdin.is_some() {
            command.stdin(Stdio::piped());
        } else {
            command.stdin(Stdio::null());
        }
        let mut child =
            spawn_child(&mut command).map_err(|error| CapturedError::Spawn(format!("{error}")))?;

        if let Some(secret) = &self.stdin {
            if secret.contains(['\r', '\n', '\0']) {
                stop_child(&mut child);
                return Err(CapturedError::InvalidSecret);
            }
            let write = child
                .stdin
                .take()
                .ok_or_else(|| CapturedError::Stdin("child stdin was not piped".into()))
                .and_then(|mut stdin| {
                    stdin
                        .write_all(secret.as_bytes())
                        .and_then(|()| stdin.write_all(b"\n"))
                        .and_then(|()| stdin.flush())
                        .map_err(|error| CapturedError::Stdin(format!("{error}")))
                });
            if let Err(error) = write {
                stop_child(&mut child);
                return Err(error);
            }
        }
        // The piped stdin handle was taken out of `child` above and dropped at
        // the end of the write closure, so the child sees EOF on its input.
        // `self.stdin` (the zeroized secret) drops when this builder ends.

        let mut stdout_pipe = child.stdout.take().expect("captured stdout is piped");
        let mut stderr_pipe = child.stderr.take().expect("captured stderr is piped");
        if let Err(error) = stdout_pipe
            .prepare_capture()
            .and_then(|()| stderr_pipe.prepare_capture())
        {
            stop_child(&mut child);
            return Err(CapturedError::Wait(format!(
                "prepare output capture: {error}"
            )));
        }
        let mut stdout = BoundedBytes::default();
        let mut stderr = BoundedBytes::default();
        let mut stdout_done = false;
        let mut stderr_done = false;
        let mut status = None;
        let mut drain_deadline = None;
        let deadline = self.timeout.map(|timeout| Instant::now() + timeout);
        loop {
            let drained = (|| -> std::io::Result<()> {
                if !stdout_done {
                    stdout_done =
                        drain_capture_pipe(&mut stdout_pipe, &mut stdout, self.stdout_limit)?;
                }
                if !stderr_done {
                    stderr_done =
                        drain_capture_pipe(&mut stderr_pipe, &mut stderr, self.stderr_limit)?;
                }
                Ok(())
            })();
            if let Err(error) = drained {
                stop_child(&mut child);
                return Err(CapturedError::Wait(format!("read command output: {error}")));
            }
            if status.is_none() {
                match child.try_wait() {
                    Ok(Some(exited)) => {
                        status = Some(exited);
                        drain_deadline = Some(Instant::now() + Duration::from_secs(1));
                    }
                    Ok(None) => {}
                    Err(error) => {
                        stop_child(&mut child);
                        return Err(CapturedError::Wait(format!("{error}")));
                    }
                }
            }
            if let Some(status) = status {
                if stdout_done && stderr_done {
                    return Ok(CapturedOutput {
                        status,
                        stdout,
                        stderr,
                    });
                }
            }
            if cancel.is_some_and(|cancel| cancel.try_recv().is_ok()) {
                stop_child(&mut child);
                return Err(CapturedError::Canceled);
            }
            let now = Instant::now();
            if deadline.is_some_and(|deadline| now >= deadline)
                || drain_deadline.is_some_and(|deadline| now >= deadline)
            {
                stop_child(&mut child);
                return Err(CapturedError::Timeout { stdout, stderr });
            }
            // Both handles are dropped on every return; no detached readers.
            std::thread::sleep(Duration::from_millis(20));
        }
    }
}

/// Spawn a child as a new process-group leader on Unix (same contract as the
/// captured-command adapter) so group-based termination can stop its whole
/// tree. Legacy watch children must use this or `stop_child` misses them.
pub(crate) fn spawn_process_group(command: &mut Command) -> std::io::Result<Child> {
    #[cfg(unix)]
    {
        use std::os::unix::process::CommandExt as _;
        command.process_group(0);
    }
    command.spawn()
}

pub(crate) fn spawn_child(command: &mut Command) -> std::io::Result<Child> {
    spawn_process_group(command)
}

/// Stop a child and its process tree: SIGTERM to the group, a short grace
/// period, then SIGKILL to the group — even when the direct child already
/// exited — so grandchildren that ignored TERM cannot survive holding pipes.
/// On non-Unix, falls back to `kill()`.
pub fn stop_child(child: &mut Child) {
    #[cfg(unix)]
    {
        let pid = child.id() as libc::pid_t;
        unsafe {
            libc::kill(-pid, libc::SIGTERM);
        }
    }
    #[cfg(not(unix))]
    {
        let _ = child.kill();
    }
    let deadline = Instant::now() + Duration::from_secs(2);
    while Instant::now() < deadline {
        if child.try_wait().ok().flatten().is_some() {
            break;
        }
        std::thread::sleep(Duration::from_millis(50));
    }
    #[cfg(unix)]
    {
        let pid = child.id() as libc::pid_t;
        unsafe {
            libc::kill(-pid, libc::SIGKILL);
        }
    }
    #[cfg(not(unix))]
    {
        let _ = child.kill();
    }
    let _ = child.wait();
}
