//! Spawn `feanorfs` subprocesses — the tray never duplicates sync logic.

use crate::ui::dialog_text;
use feanorfs_common::tray_contract::{RecentWorkspacesResult, SetupResult, TrayStatusResult};
use serde::de::DeserializeOwned;
use serde::Deserialize;
use std::borrow::Cow;
use std::ffi::OsString;
use std::io::{BufRead as _, BufReader, Read as _, Write as _};
use std::path::{Path, PathBuf};
use std::process::{Child, Command, Stdio};
use std::sync::mpsc::{self, Receiver, TryRecvError};
use std::time::{Duration, Instant};
use zeroize::Zeroizing;

const PAIR_EXPIRES_SECONDS: &str = "300";

#[derive(Debug, Clone, Deserialize)]
pub(crate) struct ResolutionReview {
    pub job: feanorfs_common::ResolutionJob,
    pub result: Option<feanorfs_common::ResolutionResult>,
    pub question_generation: u32,
    pub assignment_state: String,
    #[serde(default)]
    pub human_answer: Option<feanorfs_common::HumanResolutionAnswer>,
    #[serde(default)]
    pub answer_message_id: Option<String>,
}

#[derive(Debug)]
pub(crate) enum ResolutionDecision {
    Inspect,
    Answer(feanorfs_common::HumanResolutionOption, Option<PathBuf>),
    Apply,
    PublishAnswer,
}

fn resolution_command(workspace: &Path, args: Vec<OsString>) -> Result<CapturedOutput, String> {
    let output = CapturedCommand::new(feanorfs_bin())
        .args(["--json", "agent", "resolution"])
        .args(args)
        .cwd(workspace)
        .timeout(Duration::from_secs(90))
        .capture()
        .map_err(|error| {
            truncate_error(&format!(
                "Resolution action failed: {error}. Review the job again before retrying."
            ))
        })?;
    if !output.status.success() {
        return Err("The resolution action did not complete. Review the job again before retrying; its question or conflict may have changed.".into());
    }
    Ok(output)
}

fn validate_resolution_review(review: &ResolutionReview, expected_job: &str) -> Result<(), String> {
    feanorfs_common::validate_resolution_job(&review.job)
        .map_err(|_| "Resolution job is invalid.".to_string())?;
    let result = review
        .result
        .as_ref()
        .ok_or("The resolution has no result to review.")?;
    feanorfs_common::validate_resolution_result(result)
        .map_err(|_| "Resolution result is invalid.".to_string())?;
    if (review.assignment_state != "active" && review.human_answer.is_none())
        || review.job.job_id != expected_job
        || result.job_id != review.job.job_id
        || result.assignment_id != review.job.assignment_id
        || result.attempt != review.job.attempt
        || result.conflict_fingerprint != review.job.conflict_fingerprint
        || result.owner != review.job.owner
        || (result.outcome == feanorfs_common::ResolutionOutcome::RequiresHuman
            && result.question_generation != review.question_generation)
    {
        return Err("The resolution changed. Review the current job before answering.".into());
    }
    if let Some(answer) = &review.human_answer {
        feanorfs_common::validate_human_resolution_answer(answer)
            .map_err(|_| "The saved answer is invalid.".to_string())?;
        if answer.job_id != review.job.job_id
            || answer.assignment_id != review.job.assignment_id
            || answer.attempt != review.job.attempt
            || answer.conflict_fingerprint != review.job.conflict_fingerprint
            || answer.question_generation != review.question_generation
        {
            return Err("The saved answer does not match this job.".into());
        }
    }
    Ok(())
}

/// Explicit review only: ordinary polling never fetches questions or paths.
pub(crate) fn review_resolution(workspace: &Path) -> Result<Option<ResolutionReview>, String> {
    let review: Option<ResolutionReview> = resolution_command(workspace, vec!["review".into()])?
        .decode_json()
        .map_err(|_| "Resolution review could not be read.".to_string())?;
    let Some(review) = review else {
        return Ok(None);
    };
    validate_resolution_review(&review, &review.job.job_id)?;
    Ok(Some(review))
}

pub(crate) fn submit_resolution_review(
    workspace: &Path,
    review: &ResolutionReview,
    decision: ResolutionDecision,
) -> Result<String, String> {
    if matches!(&decision, ResolutionDecision::PublishAnswer) {
        resolution_command(
            workspace,
            vec![
                "publish-answer".into(),
                review.job.job_id.clone().into(),
                "--question-generation".into(),
                review.question_generation.to_string().into(),
            ],
        )?;
        return Ok("The saved answer was published. Peer receipt is not yet confirmed.".into());
    }
    if matches!(&decision, ResolutionDecision::Inspect) {
        #[derive(Deserialize)]
        struct Leg {
            path: PathBuf,
        }
        let legs: Vec<Leg> = resolution_command(
            workspace,
            vec!["materialize".into(), review.job.job_id.clone().into()],
        )?
        .decode_json()
        .map_err(|_| "Preserved version paths could not be read.".to_string())?;
        if legs.len() > 3 {
            return Err("Unexpected preserved-version count.".into());
        }
        let Some(first) = legs.first() else {
            return Ok("This conflict has no file bytes to inspect.".into());
        };
        let folder = first
            .path
            .parent()
            .ok_or("Preserved-version folder is missing.")?;
        if !folder.is_absolute()
            || folder.file_name().and_then(|name| name.to_str()) != Some(review.job.job_id.as_str())
            || legs.iter().any(|leg| leg.path.parent() != Some(folder))
        {
            return Err("Preserved-version paths do not match this job.".into());
        }
        open::that(folder)
            .map_err(|_| "The preserved-version folder could not be opened.".to_string())?;
        return Ok("Opened the preserved versions. Save any reconciled replacement as a separate file, then choose Review Resolutions again.".into());
    }
    let applying = matches!(&decision, ResolutionDecision::Apply);
    let args = match decision {
        ResolutionDecision::Inspect => unreachable!("inspection returned above"),
        ResolutionDecision::PublishAnswer => unreachable!("answer publication returned above"),
        ResolutionDecision::Apply => vec!["apply".into(), review.job.job_id.clone().into()],
        ResolutionDecision::Answer(option, candidate) => {
            let mut args: Vec<OsString> = vec![
                "answer".into(),
                review.job.job_id.clone().into(),
                "--question-generation".into(),
                review.question_generation.to_string().into(),
            ];
            match option {
                feanorfs_common::HumanResolutionOption::Defer => args.push("--defer".into()),
                feanorfs_common::HumanResolutionOption::KeepUnresolved => {
                    args.push("--keep-unresolved".into())
                }
                feanorfs_common::HumanResolutionOption::SubmitCandidate => {
                    args.push("--candidate".into());
                    args.push(
                        candidate
                            .ok_or("Choose a replacement file first.")?
                            .into_os_string(),
                    );
                }
            }
            args
        }
    };
    let output = resolution_command(workspace, args)?;
    let result: serde_json::Value = output.decode_json().map_err(|_| {
        "Resolution outcome could not be read. Review the job before retrying.".to_string()
    })?;
    if applying && result["outcome"] == "stale" {
        return Err(
            "The conflict changed. Review it again; this candidate was not published.".into(),
        );
    }
    if applying && result["outcome"] != "published" {
        return Err("Publication could not be confirmed. Review the job before retrying.".into());
    }
    if !applying {
        let answer: feanorfs_common::HumanResolutionAnswer = serde_json::from_value(result)
            .map_err(|_| "The recorded answer could not be confirmed.".to_string())?;
        feanorfs_common::validate_human_resolution_answer(&answer)
            .map_err(|_| "The recorded answer is invalid.".to_string())?;
        if answer.job_id != review.job.job_id
            || answer.question_generation != review.question_generation
        {
            return Err("The recorded answer does not match the reviewed question.".into());
        }
        resolution_command(workspace, vec![
            "publish-answer".into(), review.job.job_id.clone().into(),
            "--question-generation".into(), review.question_generation.to_string().into(),
        ]).map_err(|_| format!(
            "Your answer is saved locally, but its publication could not be confirmed. Retry with: feanorfs agent resolution publish-answer {}",
            review.job.job_id
        ))?;
    }
    Ok("The engine recorded the outcome. Review Resolutions again for remaining questions or a candidate awaiting publication.".into())
}

/// Default bound for captured stdout of ordinary JSON commands.
const DEFAULT_STDOUT_LIMIT: usize = 256 * 1024;
/// Bound for captured stderr of every subprocess.
const DEFAULT_STDERR_LIMIT: usize = 64 * 1024;
/// Bound for the typed setup-result line (`start`, `tray join`).
const SETUP_RESULT_STDOUT_LIMIT: usize = 64 * 1024;
/// The recent-workspace registry can legitimately list many folders.
const RECENT_STDOUT_LIMIT: usize = 1024 * 1024;
/// Bound for the one-line update-check JSON result.
const UPDATE_STDOUT_LIMIT: usize = 16 * 1024;
/// Bound for the interactive join preview line.
const JOIN_PREVIEW_LIMIT: usize = 65_536;
/// Bound for the complete interactive-join stdout (preview + typed tail).
const JOIN_STDOUT_LIMIT: usize = JOIN_PREVIEW_LIMIT + SETUP_RESULT_STDOUT_LIMIT;
/// The CLI must produce the safe preview before this deadline.
const JOIN_PREVIEW_TIMEOUT: Duration = Duration::from_secs(120);
/// The complete join after the preview must finish within this deadline.
const JOIN_TOTAL_TIMEOUT: Duration = Duration::from_secs(900);
/// Poll interval for bounded non-blocking interactive pipe drains.
const JOIN_POLL_INTERVAL: Duration = Duration::from_millis(20);
/// Bound after the child exits while descendants still hold its pipes.
const JOIN_POST_EXIT_DRAIN: Duration = Duration::from_secs(1);
/// Bound for the pairing ready event line.
const PAIR_LINE_LIMIT: usize = 1024;

/// Bounded child stdout/stderr capture: `bytes` holds the first `limit` bytes
/// written and `truncated` reports that the child wrote more.
#[derive(Debug, Clone, Default, PartialEq, Eq)]
pub struct BoundedBytes {
    pub bytes: Vec<u8>,
    pub truncated: bool,
}

impl BoundedBytes {
    fn read(mut reader: impl std::io::Read, limit: usize) -> Self {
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
trait CapturePipe: std::io::Read {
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

fn drain_capture_pipe(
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

fn spawn_child(command: &mut Command) -> std::io::Result<Child> {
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

#[derive(Debug, Clone, Deserialize, PartialEq, Eq)]
pub struct HealthReport {
    pub ok: bool,
    pub checks: Vec<HealthCheck>,
}

#[derive(Debug, Clone, Deserialize, PartialEq, Eq)]
pub struct HealthCheck {
    pub name: String,
    pub status: HealthStatus,
}

#[derive(Debug, Clone, Copy, Deserialize, PartialEq, Eq)]
#[serde(rename_all = "snake_case")]
pub enum HealthStatus {
    Ok,
    Info,
    Warning,
    Failure,
}

#[derive(Debug, Clone, Deserialize, PartialEq, Eq, Hash)]
pub struct UpdateCheckResult {
    pub status: UpdateStatus,
    pub current_version: String,
    pub latest_version: String,
    pub release_url: String,
}

#[derive(Debug, Clone, Copy, Deserialize, PartialEq, Eq, Hash)]
#[serde(rename_all = "snake_case")]
pub enum UpdateStatus {
    UpToDate,
    UpdateAvailable,
    DevelopmentBuild,
}

/// JSON mirror of the CLI's `update --apply` result. `applied_version` must
/// equal the version the check advertised before install was offered.
#[derive(Debug, Clone, Deserialize, PartialEq, Eq)]
pub struct UpdateApplyOutcome {
    pub applied_version: String,
    pub previous_version: String,
    pub replaced_path: String,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub backup_path: Option<String>,
}

pub fn feanorfs_bin() -> String {
    select_feanorfs_bin(
        std::env::var("FEANORFS_BIN").ok(),
        std::env::current_exe().ok(),
        &packaged_cli_candidates(),
    )
    .unwrap_or_else(|| format!("feanorfs{}", std::env::consts::EXE_SUFFIX))
}

fn select_feanorfs_bin(
    configured: Option<String>,
    current_exe: Option<PathBuf>,
    packaged: &[PathBuf],
) -> Option<String> {
    if configured.is_some() {
        return configured;
    }
    if let Some(current) = current_exe {
        let sibling = current.with_file_name(format!("feanorfs{}", std::env::consts::EXE_SUFFIX));
        if sibling.is_file() {
            return Some(sibling.display().to_string());
        }
    }
    packaged
        .iter()
        .find(|candidate| candidate.is_file())
        .map(|candidate| candidate.display().to_string())
}

fn packaged_cli_candidates() -> Vec<PathBuf> {
    #[cfg(target_os = "macos")]
    {
        vec![PathBuf::from("/usr/local/bin/feanorfs")]
    }
    #[cfg(target_os = "linux")]
    {
        vec![PathBuf::from("/usr/bin/feanorfs")]
    }
    #[cfg(not(any(target_os = "macos", target_os = "linux")))]
    {
        Vec::new()
    }
}

pub fn workspace_has_config(path: &Path) -> bool {
    quick_capture(path, &["--json", "config"]).is_ok_and(|output| output.status.success())
}

fn home_dir() -> PathBuf {
    std::env::var("HOME")
        .or_else(|_| std::env::var("USERPROFILE"))
        .map(PathBuf::from)
        .unwrap_or_else(|_| PathBuf::from("/"))
}

/// Run a quick local command with the default bounds and a 30s timeout.
fn quick_capture(workspace: &Path, args: &[&str]) -> Result<CapturedOutput, CapturedError> {
    CapturedCommand::new(feanorfs_bin())
        .args(args)
        .cwd(workspace)
        .stdout_limit(DEFAULT_STDOUT_LIMIT)
        .stderr_limit(DEFAULT_STDERR_LIMIT)
        .timeout(Duration::from_secs(30))
        .capture()
}

fn run_checked(workspace: &Path, args: &[&str], timeout: Option<Duration>) -> Result<(), String> {
    let mut command = CapturedCommand::new(feanorfs_bin())
        .args(args)
        .cwd(workspace)
        .stdout_limit(DEFAULT_STDOUT_LIMIT)
        .stderr_limit(DEFAULT_STDERR_LIMIT);
    if let Some(timeout) = timeout {
        command = command.timeout(timeout);
    }
    let out = command
        .capture()
        .map_err(|error| {
            truncate_error(&format!(
                "FeanorFS could not start its sync command. No files were changed. Reinstall FeanorFS and try again. Details: {error}"
            ))
        })?;
    if !out.status.success() {
        let stderr = out.stderr.as_str_lossy().trim().to_string();
        let msg = if stderr.is_empty() {
            format!("feanorfs exited with {}", out.status)
        } else {
            stderr
        };
        return Err(truncate_error(&msg));
    }
    Ok(())
}

/// Trimmed stderr text with a leading `Error:` prefix removed, when any.
fn stderr_detail(stderr: &BoundedBytes) -> Option<String> {
    let text = stderr.as_str_lossy();
    let trimmed = text.trim();
    if trimmed.is_empty() {
        return None;
    }
    Some(
        trimmed
            .strip_prefix("Error:")
            .map(str::trim)
            .filter(|detail| !detail.is_empty())
            .unwrap_or(trimmed)
            .to_string(),
    )
}

fn truncate_error(msg: &str) -> String {
    const MAX_CHARS: usize = 300;
    if msg.chars().count() <= MAX_CHARS {
        return msg.to_string();
    }
    let limited: String = msg.chars().take(MAX_CHARS).collect();
    let first_line: String = limited.lines().next().unwrap_or(&limited).to_string();
    if first_line.chars().count() < limited.chars().count() {
        format!("{first_line}…")
    } else {
        format!("{limited}…")
    }
}

pub fn tray_status(workspace: &Path) -> Result<TrayStatusResult, String> {
    let out = quick_capture(workspace, &["--json", "tray", "status"]).map_err(|error| {
        truncate_error(&format!(
            "Sync status is unavailable because the FeanorFS command could not start. Your files were not changed. Reinstall FeanorFS and try again. Details: {error}"
        ))
    })?;
    if !out.status.success() {
        return Err(status_failure_message(
            stderr_detail(&out.stderr).as_deref(),
        ));
    }
    out.decode_json::<TrayStatusResult>().map_err(|_| {
        status_failure_message(Some(
            "the installed CLI returned unreadable status data; reinstall FeanorFS",
        ))
    })
}

fn status_failure_message(detail: Option<&str>) -> String {
    let recovery = "Sync status is unavailable. Your files were not changed. Quit and reopen FeanorFS; if this continues, choose Check System Health… from the tray.";
    match detail {
        Some(detail) => truncate_error(&format!("{recovery} Details: {detail}")),
        None => recovery.to_string(),
    }
}

pub fn system_health(workspace: &Path) -> Result<HealthReport, String> {
    let out = CapturedCommand::new(feanorfs_bin())
        .args(health_args())
        .cwd(workspace)
        .stdout_limit(DEFAULT_STDOUT_LIMIT)
        .stderr_limit(DEFAULT_STDERR_LIMIT)
        .timeout(Duration::from_secs(90))
        .capture()
        .map_err(|_| {
            "System health could not be checked because the FeanorFS command is unavailable. Your files were not changed. Reinstall FeanorFS and try again."
                .to_string()
        })?;
    if !out.status.success() {
        return Err(
            "System health could not be checked. Your files were not changed. Reopen FeanorFS and try again."
                .into(),
        );
    }
    out.decode_json::<HealthReport>().map_err(|_| {
        "System health could not be read from the installed FeanorFS command. Your files were not changed. Reinstall FeanorFS and try again."
            .into()
    })
}

fn health_args() -> [&'static str; 2] {
    ["--json", "doctor"]
}

pub fn check_for_updates() -> Result<UpdateCheckResult, String> {
    let out = CapturedCommand::new(feanorfs_bin())
        .args(update_args())
        .cwd(home_dir())
        .stdout_limit(UPDATE_STDOUT_LIMIT)
        .stderr_limit(DEFAULT_STDERR_LIMIT)
        .timeout(Duration::from_secs(90))
        .capture()
        .map_err(|_| {
            "Updates could not be checked because the FeanorFS command is unavailable. The installed app was not changed. Reinstall FeanorFS and try again."
                .to_string()
        })?;
    if !out.status.success() {
        return Err(
            "Updates could not be checked. The installed app was not changed. Check your internet connection and try again."
                .into(),
        );
    }
    let result: UpdateCheckResult = out.decode_json().map_err(|_| {
        "The installed FeanorFS command returned an unreadable update result. The installed app was not changed. Reinstall FeanorFS and try again."
            .to_string()
    })?;
    if !official_release_result(&result) {
        return Err(
            "The update result did not point to the official FeanorFS release page. The installed app was not changed."
                .into(),
        );
    }
    Ok(result)
}

fn update_args() -> [&'static str; 2] {
    ["--json", "update"]
}

/// Installs the advertised update by delegating to the CLI's checksum-verified
/// apply path. `expected_latest` must match the version the last check offered;
/// any other applied version is refused as a confused-deputy outcome.
pub fn install_update(expected_latest: &str) -> Result<UpdateApplyOutcome, String> {
    let out = CapturedCommand::new(feanorfs_bin())
        .args(["--json", "update", "--apply"])
        .cwd(home_dir())
        .stdout_limit(UPDATE_STDOUT_LIMIT)
        .stderr_limit(DEFAULT_STDERR_LIMIT)
        .timeout(Duration::from_secs(600))
        .capture()
        .map_err(|_| {
            "The update could not be installed because the FeanorFS command is unavailable. The installed app was not changed."
                .to_string()
        })?;
    if !out.status.success() {
        let detail = out.stderr.as_str_lossy();
        let detail = detail
            .lines()
            .rev()
            .find(|line| !line.trim().is_empty())
            .unwrap_or("unknown error");
        return Err(format!(
            "The update could not be installed. The previous FeanorFS remains in place. Detail: {detail}"
        ));
    }
    let outcome: UpdateApplyOutcome = out.decode_json().map_err(|error| {
        format!(
            "The installed FeanorFS command returned an unreadable install result ({error}). Check `feanorfs update --apply` output before retrying."
        )
    })?;
    if outcome.applied_version != expected_latest {
        return Err(format!(
            "The installer reported version {} but {} was verified. Refusing to treat this as the expected update.",
            outcome.applied_version, expected_latest
        ));
    }
    Ok(outcome)
}

fn official_release_result(result: &UpdateCheckResult) -> bool {
    if result.current_version.is_empty()
        || result.current_version.len() > 64
        || result.latest_version.is_empty()
        || result.latest_version.len() > 64
    {
        return false;
    }
    let safe_version = |value: &str| {
        value
            .chars()
            .all(|character| character.is_ascii_alphanumeric() || ".-+".contains(character))
    };
    safe_version(&result.current_version)
        && safe_version(&result.latest_version)
        && result.release_url
            == format!(
                "https://github.com/rapm94/feanorfs/releases/tag/v{}",
                result.latest_version
            )
}

pub fn tray_pause(workspace: &Path, pause: bool) -> Result<(), String> {
    let sub = if pause { "pause" } else { "resume" };
    run_checked(
        workspace,
        &["--json", "tray", sub],
        Some(Duration::from_secs(30)),
    )
}

pub fn tray_recent() -> Option<RecentWorkspacesResult> {
    let out = CapturedCommand::new(feanorfs_bin())
        .args(["--json", "tray", "recent"])
        .cwd(home_dir())
        .stdout_limit(RECENT_STDOUT_LIMIT)
        .stderr_limit(DEFAULT_STDERR_LIMIT)
        .timeout(Duration::from_secs(30))
        .capture()
        .ok()?;
    if !out.status.success() {
        return None;
    }
    out.decode_json::<RecentWorkspacesResult>().ok()
}

pub fn forget_unavailable_workspaces() -> Result<RecentWorkspacesResult, String> {
    let out = CapturedCommand::new(feanorfs_bin())
        .args(["--json", "tray", "forget-unavailable"])
        .cwd(home_dir())
        .stdout_limit(RECENT_STDOUT_LIMIT)
        .stderr_limit(DEFAULT_STDERR_LIMIT)
        .timeout(Duration::from_secs(60))
        .capture()
        .map_err(|error| {
            truncate_error(&format!(
                "The unavailable workspace entries could not be removed. No files or workspace data were changed. Reopen FeanorFS and try again. Details: {error}"
            ))
        })?;
    if !out.status.success() {
        let detail = out.stderr.as_str_lossy().trim().to_string();
        return Err(truncate_error(&format!(
            "The unavailable workspace entries could not be removed. No files or workspace data were changed. Reopen FeanorFS and try again. Details: {detail}"
        )));
    }
    out.decode_json::<RecentWorkspacesResult>().map_err(|_| {
        "The workspace list could not be refreshed. No files or workspace data were changed. Reinstall FeanorFS and try again."
            .into()
    })
}

pub fn tray_activate(path: &Path) -> Result<(), String> {
    let path_str = path
        .to_str()
        .ok_or_else(|| "workspace path is not valid UTF-8".to_string())?;
    run_checked(
        &home_dir(),
        &["tray", "activate", "--", path_str],
        Some(Duration::from_secs(30)),
    )
}

/// Run `feanorfs --json start` and return its typed setup outcome. The CLI
/// prints human progress first and the `SetupResult` as its final stdout
/// line, so the tray extracts that line and never classifies from CLI wording.
pub fn tray_setup(path: &Path) -> SetupResult {
    let out = match CapturedCommand::new(feanorfs_bin())
        .args(setup_json_args(path))
        .cwd(home_dir())
        .stdout_limit(SETUP_RESULT_STDOUT_LIMIT)
        .stderr_limit(DEFAULT_STDERR_LIMIT)
        .capture()
    {
        Ok(out) => out,
        Err(error) => {
            return SetupResult::generic(&format!(
                "FeanorFS could not start its setup command. No files were changed. Reinstall FeanorFS and try again. Details: {error}"
            ));
        }
    };
    last_setup_result_line(&out.stdout).unwrap_or_else(|| {
        SetupResult::generic(&stderr_detail(&out.stderr).unwrap_or_else(|| {
            "the installed CLI returned an unreadable setup result; reinstall FeanorFS".to_string()
        }))
    })
}

fn setup_json_args(path: &Path) -> Vec<OsString> {
    vec![
        "--json".into(),
        "start".into(),
        "--".into(),
        path.as_os_str().to_owned(),
    ]
}

/// The final stdout line of a setup run is the typed result; human progress
/// lines before it never parse as `SetupResult`.
fn last_setup_result_line(stdout: &BoundedBytes) -> Option<SetupResult> {
    stdout
        .as_str_lossy()
        .lines()
        .rev()
        .find_map(|line| serde_json::from_str::<SetupResult>(line.trim()).ok())
}

/// Outcome of one tray join: whether the user canceled, plus the typed setup
/// result (generic when the CLI never produced a typed tail).
pub struct JoinOutcome {
    pub canceled: bool,
    pub result: SetupResult,
}

pub fn join_workspace(path: &Path, pairing_code: Zeroizing<String>) -> JoinOutcome {
    join_workspace_interactive(path, pairing_code)
}

#[derive(Debug, Deserialize)]
struct JoinPreviewEvent {
    event: String,
    preview: JoinPreview,
}

#[derive(Debug, Deserialize)]
struct JoinPreview {
    local_only: JoinPathGroup,
    remote_only: JoinPathGroup,
    same: JoinPathGroup,
    conflicts: JoinPathGroup,
    large_files: JoinPathGroup,
    ignore_policy_known: bool,
    ignore_policy_differs: bool,
}

#[derive(Debug, Deserialize)]
struct JoinPathGroup {
    count: usize,
    examples: Vec<String>,
}

fn join_workspace_interactive(path: &Path, pairing_code: Zeroizing<String>) -> JoinOutcome {
    join_workspace_interactive_with(
        path,
        pairing_code,
        &feanorfs_bin(),
        JOIN_PREVIEW_TIMEOUT,
        JOIN_TOTAL_TIMEOUT,
        None,
    )
}

/// Interactive join with bounded, non-blocking drains for both pipes. There
/// are no reader threads to leak: one owner polls stdout and stderr, stops the
/// child's process tree on timeout/cancellation, and detaches nothing.
fn join_workspace_interactive_with(
    path: &Path,
    pairing_code: Zeroizing<String>,
    binary: &str,
    preview_timeout: Duration,
    total_timeout: Duration,
    cancel: Option<&Receiver<()>>,
) -> JoinOutcome {
    let canceled_failure = |canceled: bool, detail: &str| JoinOutcome {
        canceled,
        result: SetupResult::generic(detail),
    };
    if pairing_code.contains(['\r', '\n', '\0']) {
        return canceled_failure(
            false,
            "The pairing capability cannot contain line breaks or NUL characters.",
        );
    }
    let mut command = Command::new(binary);
    command
        .args(tray_join_args(path))
        .current_dir(home_dir())
        .stdin(Stdio::piped())
        .stdout(Stdio::piped())
        .stderr(Stdio::piped());
    let mut child = match spawn_child(&mut command) {
        Ok(child) => child,
        Err(error) => {
            return canceled_failure(
                false,
                &format!("failed to start secure workspace join: {error}"),
            );
        }
    };
    let mut stdin = match child.stdin.take() {
        Some(stdin) => stdin,
        None => {
            stop_child(&mut child);
            return canceled_failure(false, "failed to open secure pairing input");
        }
    };
    if let Err(error) = stdin
        .write_all(pairing_code.as_bytes())
        .and_then(|()| stdin.write_all(b"\n"))
        .and_then(|()| stdin.flush())
    {
        stop_child(&mut child);
        return canceled_failure(false, &format!("send pairing capability: {error}"));
    }
    drop(pairing_code);

    let mut stdout_pipe = child.stdout.take().expect("join stdout is piped");
    let mut stderr_pipe = child.stderr.take().expect("join stderr is piped");
    if let Err(error) = stdout_pipe
        .prepare_capture()
        .and_then(|()| stderr_pipe.prepare_capture())
    {
        stop_child(&mut child);
        return canceled_failure(false, &format!("prepare secure join output: {error}"));
    }
    let mut capture = JoinCapture::new();
    if let Err(error) = wait_for_join_preview(
        &mut child,
        &mut stdout_pipe,
        &mut stderr_pipe,
        &mut capture,
        preview_timeout,
        cancel,
    ) {
        let canceled = matches!(&error, JoinDrainError::Canceled);
        stop_child(&mut child);
        return canceled_failure(canceled, &join_drain_message(error, "preview"));
    }
    let line_end = capture
        .preview_line_end()
        .expect("successful preview wait found a line");
    let line = match std::str::from_utf8(&capture.stdout.bytes[..line_end]) {
        Ok(line) => line,
        Err(_) => {
            stop_child(&mut child);
            return canceled_failure(false, "FeanorFS returned an invalid safe join preview.");
        }
    };
    let event: JoinPreviewEvent = match serde_json::from_str(line) {
        Ok(event) => event,
        Err(_) => {
            stop_child(&mut child);
            return canceled_failure(false, "FeanorFS returned an invalid safe join preview.");
        }
    };
    if event.event != "join_preview" {
        stop_child(&mut child);
        return canceled_failure(false, "FeanorFS returned an unexpected secure join stage.");
    }

    let needs_confirmation = event.preview.local_only.count > 0
        || event.preview.conflicts.count > 0
        || event.preview.ignore_policy_differs;
    if needs_confirmation {
        let confirmed = rfd::MessageDialog::new()
            .set_title("Join this existing folder?")
            .set_description(dialog_text(join_confirmation_copy(&event.preview)))
            .set_level(rfd::MessageLevel::Warning)
            .set_buttons(rfd::MessageButtons::OkCancel)
            .show();
        if !matches!(confirmed, rfd::MessageDialogResult::Ok) {
            let _ = stdin.write_all(b"CANCEL\n");
            drop(stdin);
            stop_child(&mut child);
            return canceled_failure(
                true,
                "Join canceled. No FeanorFS setup or workspace files were changed.",
            );
        }
    }
    if let Err(error) = stdin.write_all(b"CONFIRM\n").and_then(|()| stdin.flush()) {
        stop_child(&mut child);
        return canceled_failure(false, &format!("confirm secure workspace join: {error}"));
    }
    drop(stdin);

    // The typed setup result is the final stdout line of the join protocol;
    // the preview line and any human progress precede it. Both pipes stay
    // drained to EOF so the child can never block, then classify the tail.
    let status = match drain_join_output(
        &mut child,
        &mut stdout_pipe,
        &mut stderr_pipe,
        &mut capture,
        total_timeout,
        cancel,
    ) {
        Ok(status) => status,
        Err(error) => {
            let canceled = matches!(&error, JoinDrainError::Canceled);
            stop_child(&mut child);
            return canceled_failure(canceled, &join_drain_message(error, "finish"));
        }
    };
    let tail = BoundedBytes {
        bytes: capture.stdout.bytes[line_end + 1..].to_vec(),
        truncated: capture.stdout.truncated,
    };
    if let Some(result) = last_setup_result_line(&tail) {
        return JoinOutcome {
            canceled: false,
            result,
        };
    }
    let detail = stderr_detail(&capture.stderr).unwrap_or_else(|| {
        if status.success() {
            "secure workspace join returned no typed setup result".to_string()
        } else {
            "secure workspace join failed".to_string()
        }
    });
    canceled_failure(false, &truncate_error(&detail))
}

struct JoinCapture {
    stdout: BoundedBytes,
    stderr: BoundedBytes,
    stdout_done: bool,
    stderr_done: bool,
}

impl JoinCapture {
    fn new() -> Self {
        Self {
            stdout: BoundedBytes::default(),
            stderr: BoundedBytes::default(),
            stdout_done: false,
            stderr_done: false,
        }
    }

    fn poll(
        &mut self,
        stdout: &mut impl CapturePipe,
        stderr: &mut impl CapturePipe,
    ) -> std::io::Result<()> {
        if !self.stdout_done {
            self.stdout_done = drain_capture_pipe(stdout, &mut self.stdout, JOIN_STDOUT_LIMIT)?;
        }
        if !self.stderr_done {
            self.stderr_done = drain_capture_pipe(stderr, &mut self.stderr, DEFAULT_STDERR_LIMIT)?;
        }
        Ok(())
    }

    fn is_done(&self) -> bool {
        self.stdout_done && self.stderr_done
    }

    fn preview_line_end(&self) -> Option<usize> {
        self.stdout.bytes.iter().position(|byte| *byte == b'\n')
    }
}

enum JoinDrainError {
    Io(String),
    TimedOut,
    Canceled,
    Ended,
    PreviewOverLimit,
}

fn join_drain_message(error: JoinDrainError, phase: &str) -> String {
    match error {
        JoinDrainError::Io(error) => {
            format!("read secure join output while waiting to {phase}: {error}")
        }
        JoinDrainError::TimedOut => {
            "FeanorFS did not finish the secure workspace join in time and was stopped.".into()
        }
        JoinDrainError::Canceled => {
            "Join canceled. No FeanorFS setup or workspace files were changed.".into()
        }
        JoinDrainError::Ended => "FeanorFS ended before the safe join preview was ready.".into(),
        JoinDrainError::PreviewOverLimit => {
            "FeanorFS returned an oversized safe join preview.".into()
        }
    }
}

fn wait_for_join_preview(
    child: &mut Child,
    stdout: &mut impl CapturePipe,
    stderr: &mut impl CapturePipe,
    capture: &mut JoinCapture,
    timeout: Duration,
    cancel: Option<&Receiver<()>>,
) -> Result<(), JoinDrainError> {
    let deadline = Instant::now() + timeout;
    let mut status = None;
    let mut drain_deadline = None;
    loop {
        capture
            .poll(stdout, stderr)
            .map_err(|error| JoinDrainError::Io(format!("{error}")))?;
        if let Some(end) = capture.preview_line_end() {
            return if end > JOIN_PREVIEW_LIMIT {
                Err(JoinDrainError::PreviewOverLimit)
            } else {
                Ok(())
            };
        }
        if capture.stdout.bytes.len() > JOIN_PREVIEW_LIMIT || capture.stdout.truncated {
            return Err(JoinDrainError::PreviewOverLimit);
        }
        if status.is_none() {
            match child.try_wait() {
                Ok(Some(exited)) => {
                    status = Some(exited);
                    drain_deadline = Some(Instant::now() + JOIN_POST_EXIT_DRAIN);
                }
                Ok(None) => {}
                Err(error) => return Err(JoinDrainError::Io(format!("{error}"))),
            }
        }
        if status.is_some() && capture.stdout_done {
            return Err(JoinDrainError::Ended);
        }
        if cancel.is_some_and(|cancel| cancel.try_recv().is_ok()) {
            return Err(JoinDrainError::Canceled);
        }
        let now = Instant::now();
        if now >= deadline || drain_deadline.is_some_and(|deadline| now >= deadline) {
            return Err(JoinDrainError::TimedOut);
        }
        std::thread::sleep(JOIN_POLL_INTERVAL);
    }
}

fn drain_join_output(
    child: &mut Child,
    stdout: &mut impl CapturePipe,
    stderr: &mut impl CapturePipe,
    capture: &mut JoinCapture,
    timeout: Duration,
    cancel: Option<&Receiver<()>>,
) -> Result<std::process::ExitStatus, JoinDrainError> {
    let deadline = Instant::now() + timeout;
    let mut status = None;
    let mut drain_deadline = None;
    loop {
        capture
            .poll(stdout, stderr)
            .map_err(|error| JoinDrainError::Io(format!("{error}")))?;
        if status.is_none() {
            match child.try_wait() {
                Ok(Some(exited)) => {
                    status = Some(exited);
                    drain_deadline = Some(Instant::now() + JOIN_POST_EXIT_DRAIN);
                }
                Ok(None) => {}
                Err(error) => return Err(JoinDrainError::Io(format!("{error}"))),
            }
        }
        if let Some(exited) = status {
            if capture.is_done() {
                return Ok(exited);
            }
        }
        if cancel.is_some_and(|cancel| cancel.try_recv().is_ok()) {
            return Err(JoinDrainError::Canceled);
        }
        let now = Instant::now();
        if now >= deadline || drain_deadline.is_some_and(|deadline| now >= deadline) {
            return Err(JoinDrainError::TimedOut);
        }
        std::thread::sleep(JOIN_POLL_INTERVAL);
    }
}

fn join_confirmation_copy(preview: &JoinPreview) -> String {
    let mut message = format!(
        "FeanorFS compared this folder with the encrypted mirror before changing anything.\n\nLocal only — upload: {}\nMirror only — download: {}\nAlready identical: {}\nDifferent at the same path — keep for review: {}",
        preview.local_only.count,
        preview.remote_only.count,
        preview.same.count,
        preview.conflicts.count,
    );
    if preview.ignore_policy_differs {
        message.push_str(
            "\n\nThe mirror uses different ignore rules. Its encrypted rules will replace this folder's global rules before the first sync.",
        );
    } else if !preview.ignore_policy_known {
        message
            .push_str("\n\nThis is an older invite, so this folder's ignore rules will be kept.");
    }
    if preview.large_files.count > 0 {
        message.push_str(&format!(
            "\n\nLarge files: {}. They will use authenticated encrypted chunks; use `feanorfs ignore <pattern>` for disposable files.",
            preview.large_files.count
        ));
    }
    let examples = preview
        .conflicts
        .examples
        .iter()
        .chain(preview.local_only.examples.iter())
        .take(5)
        .cloned()
        .collect::<Vec<_>>();
    if !examples.is_empty() {
        message.push_str("\n\nExamples:\n");
        message.push_str(&examples.join("\n"));
    }
    message.push_str(
        "\n\nChoose OK only if you want to continue. FeanorFS will not auto-merge different content; those paths remain visible for your choice.",
    );
    message
}

pub fn stop_workspace(path: &Path) -> Result<(), String> {
    let path = path
        .to_str()
        .ok_or_else(|| "workspace path is not valid UTF-8".to_string())?;
    run_checked(&home_dir(), &stop_args(path), Some(Duration::from_secs(60)))
}

pub fn export_recovery_kit(
    workspace: &Path,
    destination: &Path,
    passphrase: Zeroizing<String>,
) -> Result<(), String> {
    run_with_stdin_secret(
        workspace,
        recovery_export_args(destination),
        passphrase,
        "recovery passphrase",
        "workspace recovery",
    )
}

pub fn import_recovery_kit(
    source: &Path,
    destination: &Path,
    passphrase: Zeroizing<String>,
) -> Result<(), String> {
    run_with_stdin_secret(
        &home_dir(),
        recovery_import_args(source, destination),
        passphrase,
        "recovery passphrase",
        "workspace recovery",
    )
}

fn tray_join_args(destination: &Path) -> Vec<OsString> {
    vec![
        "tray".into(),
        "join".into(),
        "--".into(),
        destination.as_os_str().to_owned(),
    ]
}

fn recovery_export_args(destination: &Path) -> Vec<OsString> {
    vec![
        "recovery".into(),
        "export".into(),
        "--replace".into(),
        "--passphrase-stdin".into(),
        "--".into(),
        destination.as_os_str().to_owned(),
    ]
}

fn recovery_import_args(source: &Path, destination: &Path) -> Vec<OsString> {
    vec![
        "recovery".into(),
        "import".into(),
        "--passphrase-stdin".into(),
        "--".into(),
        source.as_os_str().to_owned(),
        destination.as_os_str().to_owned(),
    ]
}

fn run_with_stdin_secret(
    current_dir: &Path,
    args: Vec<OsString>,
    secret: Zeroizing<String>,
    input_name: &str,
    operation: &str,
) -> Result<(), String> {
    if secret.contains(['\r', '\n', '\0']) {
        return Err(format!(
            "The {input_name} cannot contain line breaks or NUL characters."
        ));
    }
    let out = match CapturedCommand::new(feanorfs_bin())
        .args(args)
        .cwd(current_dir)
        .stdout_limit(DEFAULT_STDOUT_LIMIT)
        .stderr_limit(DEFAULT_STDERR_LIMIT)
        .secret_stdin(secret)
        .capture()
    {
        Ok(out) => out,
        Err(CapturedError::InvalidSecret) => {
            return Err(format!(
                "The {input_name} cannot contain line breaks or NUL characters."
            ));
        }
        Err(CapturedError::Stdin(error)) => {
            return Err(format!("send {input_name}: {error}"));
        }
        Err(error) => {
            return Err(format!("failed to start {operation}: {error}"));
        }
    };
    if out.status.success() {
        return Ok(());
    }
    let stderr = out.stderr.as_str_lossy().trim().to_string();
    let fallback = format!("{operation} failed");
    Err(truncate_error(if stderr.is_empty() {
        &fallback
    } else {
        &stderr
    }))
}

fn stop_args(path: &str) -> [&str; 4] {
    ["--json", "stop", "--", path]
}

#[derive(Debug, Deserialize, PartialEq, Eq)]
pub struct PairReady {
    event: String,
    pub code: String,
    pub expires_in_seconds: u64,
}

pub enum PairSessionEvent {
    Ready(PairReady),
    Done {
        paired: bool,
        canceled: bool,
        error: Option<String>,
    },
}

fn pair_args() -> [&'static str; 4] {
    ["pair", "--tray", "--expires", PAIR_EXPIRES_SECONDS]
}

pub fn run_pairing_session(
    workspace: &Path,
    cancel: Receiver<()>,
    emit: impl FnMut(PairSessionEvent),
) {
    run_pairing_session_with_bin(workspace, &feanorfs_bin(), cancel, emit);
}

pub fn copy_pairing_clipboard(code: &str) {
    if let Ok(mut clipboard) = arboard::Clipboard::new() {
        let _ = clipboard.set_text(code);
    }
}

pub fn clear_pairing_clipboard(code: &str) {
    if let Ok(mut clipboard) = arboard::Clipboard::new() {
        if clipboard.get_text().is_ok_and(|current| current == code) {
            let _ = clipboard.set_text("");
        }
    }
}

fn run_pairing_session_with_bin(
    workspace: &Path,
    binary: &str,
    cancel: Receiver<()>,
    mut emit: impl FnMut(PairSessionEvent),
) {
    let mut command = Command::new(binary);
    command
        .args(pair_args())
        .current_dir(workspace)
        .stdin(Stdio::null())
        .stdout(Stdio::piped())
        .stderr(Stdio::piped());
    let mut child = match spawn_child(&mut command) {
        Ok(child) => child,
        Err(error) => {
            emit(PairSessionEvent::Done {
                paired: false,
                canceled: false,
                error: Some(format!("failed to start secure pairing: {error}")),
            });
            return;
        }
    };

    let stdout = child.stdout.take().expect("pairing stdout is piped");
    let (ready_tx, ready_rx) = mpsc::channel();
    let reader = std::thread::spawn(move || {
        let mut reader = BufReader::new(stdout);
        let mut line = String::new();
        let ready = std::io::Read::by_ref(&mut reader)
            .take(PAIR_LINE_LIMIT as u64 + 1)
            .read_line(&mut line)
            .map_err(|error| format!("read pairing code: {error}"))
            .and_then(|read| {
                if read == 0 {
                    Err("pairing ended before a code was ready".to_string())
                } else if read > PAIR_LINE_LIMIT || !line.ends_with('\n') {
                    Err("secure pairing event exceeded the 1024-byte limit".to_string())
                } else {
                    parse_pair_ready(line.trim_end())
                }
            });
        let _ = ready_tx.send(ready);
        for line in reader.lines() {
            if line.is_err() {
                break;
            }
        }
    });

    let mut ready_emitted = false;
    loop {
        match ready_rx.try_recv() {
            Ok(Ok(ready)) => {
                ready_emitted = true;
                emit(PairSessionEvent::Ready(ready));
            }
            Ok(Err(error)) => {
                graceful_stop_child(&mut child);
                let _ = reader.join();
                emit(PairSessionEvent::Done {
                    paired: false,
                    canceled: false,
                    error: Some(error),
                });
                return;
            }
            Err(TryRecvError::Empty) => {}
            Err(TryRecvError::Disconnected) if !ready_emitted => {
                graceful_stop_child(&mut child);
                let _ = reader.join();
                emit(PairSessionEvent::Done {
                    paired: false,
                    canceled: false,
                    error: Some("pairing code channel closed unexpectedly".into()),
                });
                return;
            }
            Err(TryRecvError::Disconnected) => {}
        }

        match cancel.try_recv() {
            Ok(()) | Err(TryRecvError::Disconnected) => {
                graceful_stop_child(&mut child);
                let _ = reader.join();
                emit(PairSessionEvent::Done {
                    paired: false,
                    canceled: true,
                    error: None,
                });
                return;
            }
            Err(TryRecvError::Empty) => {}
        }

        match child.try_wait() {
            Ok(Some(status)) => {
                let _ = reader.join();
                if !ready_emitted {
                    if let Ok(Ok(ready)) = ready_rx.try_recv() {
                        emit(PairSessionEvent::Ready(ready));
                    }
                }
                let error = (!status.success()).then(|| pairing_stderr(&mut child));
                emit(PairSessionEvent::Done {
                    paired: status.success(),
                    canceled: false,
                    error,
                });
                return;
            }
            Ok(None) => std::thread::sleep(Duration::from_millis(50)),
            Err(error) => {
                graceful_stop_child(&mut child);
                let _ = reader.join();
                emit(PairSessionEvent::Done {
                    paired: false,
                    canceled: false,
                    error: Some(format!("check secure pairing process: {error}")),
                });
                return;
            }
        }
    }
}

fn parse_pair_ready(line: &str) -> Result<PairReady, String> {
    let ready: PairReady = serde_json::from_str(line)
        .map_err(|error| format!("read secure pairing event: {error}"))?;
    let valid_lan_code = ready.code.len() == 24
        && ready.code.starts_with("fnp1-")
        && ready
            .code
            .bytes()
            .all(|byte| byte.is_ascii_alphanumeric() || byte == b'-');
    let relay_payload = ready.code.strip_prefix("fnp2-");
    let valid_relay_code = ready.code.len() <= 900
        && relay_payload.is_some_and(|payload| {
            !payload.is_empty()
                && payload.len().is_multiple_of(2)
                && payload
                    .bytes()
                    .all(|byte| byte.is_ascii_digit() || matches!(byte, b'a'..=b'f'))
        });
    if ready.event != "ready"
        || !(valid_lan_code || valid_relay_code)
        || !(30..=900).contains(&ready.expires_in_seconds)
    {
        return Err("feanorfs returned an invalid secure pairing event".into());
    }
    Ok(ready)
}

fn pairing_stderr(child: &mut Child) -> String {
    let captured = child
        .stderr
        .take()
        .map(|pipe| BoundedBytes::read(pipe, DEFAULT_STDERR_LIMIT))
        .unwrap_or_default();
    let stderr = captured.as_str_lossy();
    let message = stderr
        .lines()
        .rev()
        .find(|line| !line.trim().is_empty())
        .unwrap_or("secure pairing stopped unexpectedly");
    truncate_error(message)
}

/// Gracefully stop a child and its whole process tree (see [`stop_child`]).
pub fn graceful_stop_child(child: &mut Child) {
    stop_child(child);
}

pub fn conflicts_keep(workspace: &Path, path: &str, choice: &str) -> Result<(), String> {
    let flag = match choice {
        "local" => "--local",
        "cloud" => "--cloud",
        "both" => "--both",
        _ => return Err(format!("unknown keep choice: {choice}")),
    };
    run_checked(
        workspace,
        &["--json", "conflicts", "keep", flag, "--", path],
        Some(Duration::from_secs(60)),
    )
}

pub fn conflicts_keep_all(workspace: &Path, choice: &str) -> Result<(), String> {
    let flag = match choice {
        "local" => "--local",
        "cloud" => "--cloud",
        _ => return Err(format!("unknown bulk keep choice: {choice}")),
    };
    run_checked(
        workspace,
        &["--json", "conflicts", "keep", "--all", flag],
        Some(Duration::from_secs(60)),
    )
}

pub fn agent_land(workspace: &Path, name: &str) -> Result<(), String> {
    run_checked(
        workspace,
        &["--json", "agent", "land", "--", name],
        Some(Duration::from_secs(60)),
    )
}

pub fn sync_once(workspace: &Path) -> Result<(), String> {
    // A user-triggered sync pass can legitimately take a long time.
    run_checked(workspace, &["--json", "sync", "--no-watch"], None)
}

#[derive(Deserialize)]
struct BackgroundServiceResult {
    status: String,
}

pub fn background_service_managed(workspace: &Path) -> bool {
    let Ok(out) = quick_capture(workspace, &["--json", "service", "status"]) else {
        return false;
    };
    if !out.status.success() {
        return false;
    }
    out.decode_json::<BackgroundServiceResult>()
        .is_ok_and(|result| result.status != "not_installed")
}

pub fn background_service_stop(workspace: &Path) -> Result<(), String> {
    run_checked(
        workspace,
        &["--json", "service", "stop"],
        Some(Duration::from_secs(60)),
    )
}

pub fn background_service_start(workspace: &Path) -> Result<(), String> {
    run_checked(
        workspace,
        &["--json", "service", "start"],
        Some(Duration::from_secs(60)),
    )
}

#[cfg(test)]
mod tests {
    use super::*;
    use feanorfs_common::tray_contract::{SetupRecovery, SetupStage};

    #[cfg(unix)]
    #[test]
    fn legacy_watch_spawn_owns_its_process_group() {
        let mut command = Command::new("/bin/sleep");
        command.arg("30");
        let mut child = spawn_process_group(&mut command).expect("spawn test child");
        let pid = child.id() as libc::pid_t;
        // SAFETY: getpgid only queries the process just spawned by this test.
        let group = unsafe { libc::getpgid(pid) };
        // Ensure cleanup even if the group assertion fails.
        let _ = child.kill();
        let _ = child.wait();
        assert_eq!(group, pid, "group termination must target the owned child");
    }

    #[cfg(unix)]
    #[test]
    fn capture_deadline_survives_child_exit_with_inherited_pipes() {
        let started = Instant::now();
        // Finite sleep also bounds the regression on the old implementation,
        // whose unconditional reader joins wait four seconds for EOF.
        let result = CapturedCommand::new("/bin/sh")
            .args([
                "-c",
                "sleep 4 & printf ready; printf diagnostic >&2; exit 0",
            ])
            .timeout(Duration::from_millis(150))
            .capture();
        let elapsed = started.elapsed();
        let CapturedError::Timeout { stdout, stderr } =
            result.expect_err("inherited pipes must not bypass the deadline")
        else {
            panic!("expected capture timeout");
        };
        assert_eq!(stdout.bytes, b"ready");
        assert_eq!(stderr.bytes, b"diagnostic");
        assert!(elapsed < Duration::from_secs(2), "capture took {elapsed:?}");
    }

    #[test]
    fn resolution_review_rejects_changed_question_binding_and_terminal_jobs() {
        use feanorfs_common::resolution_contract::resolution_fixtures;
        let mut review = ResolutionReview {
            job: resolution_fixtures::job(),
            result: Some(resolution_fixtures::human_result()),
            question_generation: 1,
            assignment_state: "active".into(),
            human_answer: None,
            answer_message_id: None,
        };
        assert!(validate_resolution_review(&review, &review.job.job_id).is_ok());
        review.question_generation = 2;
        assert!(validate_resolution_review(&review, &review.job.job_id).is_err());
        review.question_generation = 1;
        review.assignment_state = "completed".into();
        assert!(validate_resolution_review(&review, &review.job.job_id).is_err());
        review.assignment_state = "deferred".into();
        review.human_answer = Some(feanorfs_common::HumanResolutionAnswer {
            schema_version: feanorfs_common::RESOLUTION_SCHEMA_VERSION,
            job_id: review.job.job_id.clone(),
            assignment_id: review.job.assignment_id.clone(),
            attempt: review.job.attempt,
            conflict_fingerprint: review.job.conflict_fingerprint.clone(),
            question_generation: 1,
            chosen_option: feanorfs_common::HumanResolutionOption::Defer,
            candidate: None,
            verification: None,
        });
        assert!(validate_resolution_review(&review, &review.job.job_id).is_ok());
        review.human_answer.as_mut().unwrap().question_generation = 2;
        assert!(validate_resolution_review(&review, &review.job.job_id).is_err());
        review.human_answer = None;
        review.assignment_state = "active".into();
        review.result.as_mut().unwrap().conflict_fingerprint = "f".repeat(64);
        assert!(validate_resolution_review(&review, &review.job.job_id).is_err());
    }

    #[test]
    fn cli_discovery_prefers_override_then_colocated_then_packaged_binary() {
        let root = std::env::temp_dir().join(format!(
            "feanorfs-tray-cli-discovery-{}-{}",
            std::process::id(),
            std::time::SystemTime::now()
                .duration_since(std::time::UNIX_EPOCH)
                .unwrap()
                .as_nanos()
        ));
        let app = root.join("app");
        std::fs::create_dir_all(&app).unwrap();
        let current = app.join(format!("feanorfs-tray{}", std::env::consts::EXE_SUFFIX));
        let sibling = app.join(format!("feanorfs{}", std::env::consts::EXE_SUFFIX));
        let packaged = root.join("packaged-feanorfs");
        std::fs::write(&sibling, b"sibling").unwrap();
        std::fs::write(&packaged, b"packaged").unwrap();

        assert_eq!(
            select_feanorfs_bin(
                Some("/explicit/feanorfs".into()),
                Some(current.clone()),
                std::slice::from_ref(&packaged)
            )
            .as_deref(),
            Some("/explicit/feanorfs")
        );
        assert_eq!(
            select_feanorfs_bin(None, Some(current.clone()), std::slice::from_ref(&packaged)),
            Some(sibling.display().to_string())
        );
        std::fs::remove_file(&sibling).unwrap();
        assert_eq!(
            select_feanorfs_bin(None, Some(current), std::slice::from_ref(&packaged)),
            Some(packaged.display().to_string())
        );

        std::fs::remove_dir_all(root).unwrap();
    }

    #[test]
    fn packaged_cli_candidate_matches_native_install_location() {
        let candidates = packaged_cli_candidates();
        #[cfg(target_os = "macos")]
        assert_eq!(candidates, [PathBuf::from("/usr/local/bin/feanorfs")]);
        #[cfg(target_os = "linux")]
        assert_eq!(candidates, [PathBuf::from("/usr/bin/feanorfs")]);
        #[cfg(target_os = "windows")]
        assert!(candidates.is_empty());
    }

    #[test]
    fn truncate_error_respects_char_boundary() {
        let msg = "é".repeat(400);
        let out = truncate_error(&msg);
        assert!(out.chars().count() <= 301);
    }

    #[test]
    fn status_failure_reassures_and_gives_recovery_before_details() {
        let message = status_failure_message(Some("connection refused"));
        assert!(message.starts_with("Sync status is unavailable."));
        assert!(message.contains("Your files were not changed."));
        assert!(message.contains("Check System Health"));
        assert!(message.ends_with("Details: connection refused"));
    }

    #[test]
    fn health_report_reads_only_named_statuses_from_doctor_json() {
        let report: HealthReport = serde_json::from_str(
            r#"{
                "ok": false,
                "checks": [
                    {
                        "name": "server",
                        "status": "failure",
                        "message": "detail intentionally ignored",
                        "action": "action intentionally ignored"
                    },
                    {
                        "name": "e2ee",
                        "status": "ok",
                        "message": "detail intentionally ignored"
                    }
                ]
            }"#,
        )
        .unwrap();
        assert!(!report.ok);
        assert_eq!(report.checks.len(), 2);
        assert_eq!(report.checks[0].name, "server");
        assert_eq!(report.checks[0].status, HealthStatus::Failure);
        assert_eq!(report.checks[1].status, HealthStatus::Ok);
    }

    #[test]
    fn pairing_subprocess_arguments_contain_no_generated_secret() {
        assert_eq!(
            pair_args(),
            ["pair", "--tray", "--expires", PAIR_EXPIRES_SECONDS]
        );
    }

    #[test]
    fn stop_subprocess_places_untrusted_path_after_separator() {
        assert_eq!(
            stop_args("--workspace-that-looks-like-a-flag"),
            ["--json", "stop", "--", "--workspace-that-looks-like-a-flag"]
        );
    }

    #[test]
    fn health_and_repair_subprocess_arguments_are_public_and_flag_safe() {
        assert_eq!(health_args(), ["--json", "doctor"]);
        assert_eq!(
            setup_json_args(Path::new("--folder-that-looks-like-a-flag")),
            vec![
                OsString::from("--json"),
                OsString::from("start"),
                OsString::from("--"),
                OsString::from("--folder-that-looks-like-a-flag"),
            ]
        );
        assert_eq!(update_args(), ["--json", "update"]);
    }

    #[test]
    fn tray_accepts_only_bounded_official_release_results() {
        let result = UpdateCheckResult {
            status: UpdateStatus::UpdateAvailable,
            current_version: "0.4.0".into(),
            latest_version: "0.5.0".into(),
            release_url: "https://github.com/rapm94/feanorfs/releases/tag/v0.5.0".into(),
        };
        assert!(official_release_result(&result));
        for invalid in [
            "https://github.example/rapm94/feanorfs/releases/tag/v0.5.0",
            "https://github.com.evil.example/rapm94/feanorfs/releases/tag/v0.5.0",
            "https://github.com/rapm94/feanorfs/releases/tag/v0.4.0",
            "https://github.com/rapm94/feanorfs/releases/tag/v0.5.0?download=1",
        ] {
            let mut tampered = result.clone();
            tampered.release_url = invalid.into();
            assert!(!official_release_result(&tampered));
        }
    }

    #[test]
    fn recovery_subprocess_arguments_contain_paths_but_no_secrets() {
        assert_eq!(
            recovery_export_args(Path::new("--kit.fnrk")),
            vec![
                OsString::from("recovery"),
                OsString::from("export"),
                OsString::from("--replace"),
                OsString::from("--passphrase-stdin"),
                OsString::from("--"),
                OsString::from("--kit.fnrk"),
            ]
        );
        assert_eq!(
            recovery_import_args(Path::new("kit.fnrk"), Path::new("--restored")),
            vec![
                OsString::from("recovery"),
                OsString::from("import"),
                OsString::from("--passphrase-stdin"),
                OsString::from("--"),
                OsString::from("kit.fnrk"),
                OsString::from("--restored"),
            ]
        );
        assert_eq!(
            tray_join_args(Path::new("--joined")),
            vec![
                OsString::from("tray"),
                OsString::from("join"),
                OsString::from("--"),
                OsString::from("--joined"),
            ]
        );
    }

    #[test]
    fn pairing_ready_event_is_strictly_validated() {
        let ready = parse_pair_ready(
            r#"{"event":"ready","code":"fnp1-2345-6789-ABCD-EFGH","expires_in_seconds":300}"#,
        )
        .unwrap();
        assert_eq!(ready.code, "fnp1-2345-6789-ABCD-EFGH");
        let relay =
            parse_pair_ready(r#"{"event":"ready","code":"fnp2-7b7d","expires_in_seconds":300}"#)
                .unwrap();
        assert_eq!(relay.code, "fnp2-7b7d");
        assert!(parse_pair_ready(
            r#"{"event":"ready","code":"fnr1-secret","expires_in_seconds":300}"#
        )
        .is_err());
        assert!(parse_pair_ready(
            r#"{"event":"ready","code":"fnp1-2345-6789-ABCD-EFGH","expires_in_seconds":999}"#
        )
        .is_err());
    }

    #[cfg(unix)]
    #[test]
    fn canceling_pairing_stops_the_child_without_an_error() {
        use std::os::unix::fs::PermissionsExt as _;

        let root = std::env::temp_dir().join(format!(
            "feanorfs-tray-pair-test-{}-{}",
            std::process::id(),
            std::time::SystemTime::now()
                .duration_since(std::time::UNIX_EPOCH)
                .unwrap()
                .as_nanos()
        ));
        std::fs::create_dir_all(&root).unwrap();
        let script = root.join("fake-feanorfs");
        std::fs::write(
            &script,
            b"#!/bin/sh\nprintf '%s\\n' '{\"event\":\"ready\",\"code\":\"fnp1-2345-6789-ABCD-EFGH\",\"expires_in_seconds\":300}'\ntrap 'exit 0' TERM\nwhile :; do sleep 1; done\n",
        )
        .unwrap();
        std::fs::set_permissions(&script, std::fs::Permissions::from_mode(0o700)).unwrap();

        let (cancel, cancel_rx) = mpsc::channel();
        let mut saw_ready = false;
        let mut done = None;
        run_pairing_session_with_bin(
            &root,
            script.to_str().unwrap(),
            cancel_rx,
            |event| match event {
                PairSessionEvent::Ready(_) => {
                    saw_ready = true;
                    cancel.send(()).unwrap();
                }
                PairSessionEvent::Done {
                    paired,
                    canceled,
                    error,
                } => done = Some((paired, canceled, error)),
            },
        );

        assert!(saw_ready);
        assert_eq!(done, Some((false, true, None)));
        std::fs::remove_dir_all(root).unwrap();
    }

    const JOIN_PREVIEW_JSON: &str = r#"{"event":"join_preview","preview":{"local_only":{"count":0,"examples":[]},"remote_only":{"count":0,"examples":[]},"same":{"count":0,"examples":[]},"conflicts":{"count":0,"examples":[]},"large_files":{"count":0,"examples":[]},"ignore_policy_known":true,"ignore_policy_differs":false}}"#;

    #[cfg(unix)]
    #[test]
    fn join_drains_both_pipes_and_parses_typed_tail_after_large_output() {
        let root = fake_cli_dir("join-drain");
        let script = root.join("fake-feanorfs");
        write_executable_script(
            &script,
            &format!(
                "#!/bin/sh\nIFS= read -r _code\nprintf '%s\\n' '{preview}'\nIFS= read -r confirm\n[ \"$confirm\" = CONFIRM ] || exit 1\nhead -c 100000 /dev/zero | tr '\\0' 'x'\nhead -c 100000 /dev/zero | tr '\\0' 'e' >&2\nprintf '\\n%s\\n' '{{\"stage\":\"initial_sync\",\"committed\":{{\"workspace_configured\":true,\"initial_sync_completed\":true,\"background_service_installed\":false,\"tray_registered\":false}},\"retryable\":true,\"recovery\":\"retry_start\",\"detail\":\"joined\"}}'\n",
                preview = JOIN_PREVIEW_JSON
            ),
        );

        let started = Instant::now();
        let outcome = join_workspace_interactive_with(
            &root,
            Zeroizing::new("fnp1-test-capability".to_string()),
            script.to_str().unwrap(),
            Duration::from_secs(10),
            Duration::from_secs(30),
            None,
        );
        assert!(
            started.elapsed() < Duration::from_secs(20),
            "both pipes must drain without blocking"
        );
        assert!(!outcome.canceled);
        assert_eq!(outcome.result.stage, SetupStage::InitialSync);
        assert_eq!(outcome.result.detail.as_deref(), Some("joined"));
        std::fs::remove_dir_all(root).unwrap();
    }

    #[cfg(unix)]
    #[test]
    fn join_cancellation_stops_a_child_that_never_previews() {
        let root = fake_cli_dir("join-cancel");
        let script = root.join("fake-feanorfs");
        write_executable_script(
            &script,
            "#!/bin/sh\nIFS= read -r _code\ntrap '' TERM\nwhile :; do sleep 1; done\n",
        );
        let (cancel_tx, cancel_rx) = mpsc::channel();
        cancel_tx.send(()).unwrap();

        let started = Instant::now();
        let outcome = join_workspace_interactive_with(
            &root,
            Zeroizing::new("fnp1-test-capability".to_string()),
            script.to_str().unwrap(),
            Duration::from_secs(5),
            Duration::from_secs(5),
            Some(&cancel_rx),
        );
        assert!(
            started.elapsed() < Duration::from_secs(10),
            "cancellation must stop the child instead of blocking on a pipe"
        );
        assert!(outcome.canceled);
        assert!(outcome
            .result
            .detail
            .as_deref()
            .unwrap_or_default()
            .contains("canceled"));
        std::fs::remove_dir_all(root).unwrap();
    }

    #[cfg(unix)]
    #[test]
    fn join_timeout_stops_a_child_holding_both_pipes() {
        let root = fake_cli_dir("join-timeout");
        let script = root.join("fake-feanorfs");
        write_executable_script(
            &script,
            &format!(
                "#!/bin/sh\nIFS= read -r _code\nprintf '%s\\n' '{preview}'\ntrap '' TERM\nwhile :; do sleep 1; done\n",
                preview = JOIN_PREVIEW_JSON
            ),
        );

        let started = Instant::now();
        let outcome = join_workspace_interactive_with(
            &root,
            Zeroizing::new("fnp1-test-capability".to_string()),
            script.to_str().unwrap(),
            Duration::from_secs(5),
            Duration::from_millis(400),
            None,
        );
        assert!(
            started.elapsed() < Duration::from_secs(10),
            "timeout must stop the child instead of blocking on a pipe"
        );
        assert!(!outcome.canceled);
        assert!(outcome
            .result
            .detail
            .as_deref()
            .unwrap_or_default()
            .contains("did not finish"));
        std::fs::remove_dir_all(root).unwrap();
    }

    // All current callers are unix-gated child-process tests; Windows keeps
    // the helper compiled for future cross-platform coverage.
    #[cfg_attr(windows, allow(dead_code))]
    fn fake_cli_dir(name: &str) -> PathBuf {
        let root = std::env::temp_dir().join(format!(
            "feanorfs-tray-{name}-{}-{}",
            std::process::id(),
            std::time::SystemTime::now()
                .duration_since(std::time::UNIX_EPOCH)
                .unwrap()
                .as_nanos()
        ));
        std::fs::create_dir_all(&root).unwrap();
        root
    }

    #[cfg(unix)]
    fn write_executable_script(path: &Path, body: &str) {
        use std::os::unix::fs::PermissionsExt as _;
        std::fs::write(path, body).unwrap();
        std::fs::set_permissions(path, std::fs::Permissions::from_mode(0o700)).unwrap();
    }

    #[cfg(unix)]
    fn process_alive(pid: i32) -> bool {
        // `kill(pid, 0)` returns 0 while the process exists (same user).
        unsafe { libc::kill(pid as libc::pid_t, 0) == 0 }
    }

    #[cfg(unix)]
    #[test]
    fn oversized_child_output_is_bounded_and_decode_fails_typed() {
        let root = fake_cli_dir("overflow");
        let script = root.join("fake-feanorfs");
        write_executable_script(
            &script,
            "#!/bin/sh\nhead -c 200000 /dev/zero | tr '\\0' 'x'\n",
        );
        let output = CapturedCommand::new(script.as_os_str().to_owned())
            .stdout_limit(1024)
            .stderr_limit(1024)
            .capture()
            .unwrap();
        assert!(output.status.success());
        assert!(output.stdout.truncated);
        assert!(output.stdout.bytes.len() <= 1024);
        assert!(output.stderr.bytes.is_empty());
        let decoded: Result<TrayStatusResult, _> = output.decode_json();
        assert!(matches!(
            decoded,
            Err(CapturedError::OutputOverLimit { stream: "stdout" })
        ));
        std::fs::remove_dir_all(root).unwrap();
    }

    #[cfg(unix)]
    #[test]
    fn hung_child_times_out_and_its_process_tree_is_cleaned_up() {
        let root = fake_cli_dir("hung");
        let marker = root.join("orphan.pid");
        let script = root.join("fake-feanorfs");
        // The grandchild ignores TERM, so only the group SIGKILL can reach it.
        write_executable_script(
            &script,
            &format!(
                "#!/bin/sh\nsh -c 'echo $$ > \"{marker}\"; trap \"\" TERM; while :; do sleep 1; done' &\nwhile :; do sleep 1; done\n",
                marker = marker.display()
            ),
        );
        let (result_tx, result_rx) = mpsc::channel();
        std::thread::spawn(move || {
            let result = CapturedCommand::new(script.as_os_str().to_owned())
                .stdout_limit(1024)
                .stderr_limit(1024)
                .timeout(Duration::from_millis(1500))
                .capture();
            let _ = result_tx.send(result);
        });
        let result = result_rx
            .recv_timeout(Duration::from_secs(30))
            .expect("capture must return");
        assert!(matches!(result, Err(CapturedError::Timeout { .. })));

        // The grandchild may spawn a moment before the timeout fires; if it
        // did, it must be dead after the process-tree cleanup.
        let deadline = Instant::now() + Duration::from_secs(2);
        while !marker.is_file() && Instant::now() < deadline {
            std::thread::sleep(Duration::from_millis(20));
        }
        if marker.is_file() {
            let pid: i32 = std::fs::read_to_string(&marker)
                .expect("orphan marker")
                .trim()
                .parse()
                .expect("orphan pid");
            let deadline = Instant::now() + Duration::from_secs(2);
            while process_alive(pid) && Instant::now() < deadline {
                std::thread::sleep(Duration::from_millis(20));
            }
            assert!(!process_alive(pid), "orphaned grandchild must be reaped");
        }
        std::fs::remove_dir_all(root).unwrap();
    }

    #[cfg(unix)]
    #[test]
    fn early_exit_without_output_is_a_typed_no_output_error() {
        let root = fake_cli_dir("early");
        let script = root.join("fake-feanorfs");
        write_executable_script(&script, "#!/bin/sh\nexit 0\n");
        let output = CapturedCommand::new(script.as_os_str().to_owned())
            .stdout_limit(1024)
            .stderr_limit(1024)
            .capture()
            .unwrap();
        assert!(output.status.success());
        assert!(matches!(
            output.decode_json::<TrayStatusResult>(),
            Err(CapturedError::NoOutput)
        ));
        std::fs::remove_dir_all(root).unwrap();
    }

    #[cfg(unix)]
    #[test]
    fn malformed_json_is_a_typed_decode_error() {
        let root = fake_cli_dir("bad-json");
        let script = root.join("fake-feanorfs");
        write_executable_script(&script, "#!/bin/sh\nprintf 'this is not json'\n");
        let output = CapturedCommand::new(script.as_os_str().to_owned())
            .stdout_limit(1024)
            .stderr_limit(1024)
            .capture()
            .unwrap();
        assert!(matches!(
            output.decode_json::<TrayStatusResult>(),
            Err(CapturedError::MalformedJson(_))
        ));
        std::fs::remove_dir_all(root).unwrap();
    }

    #[cfg(unix)]
    #[test]
    fn secret_stdin_is_one_line_and_never_exposed_to_argv_env_or_errors() {
        let root = fake_cli_dir("secret");
        let argv_file = root.join("argv.txt");
        let env_file = root.join("env.txt");
        let stdin_file = root.join("stdin.txt");
        let script = root.join("fake-feanorfs");
        write_executable_script(
            &script,
            &format!(
                "#!/bin/sh\nprintf '%s\\n' \"$@\" > \"{argv_file}\"\nenv > \"{env_file}\"\ncat > \"{stdin_file}\"\n",
                argv_file = argv_file.display(),
                env_file = env_file.display(),
                stdin_file = stdin_file.display(),
            ),
        );

        let secret = Zeroizing::new("hunter2-secret".to_string());
        let command = CapturedCommand::new(script.as_os_str().to_owned())
            .args([OsString::from("--flag"), OsString::from("--value")])
            .stdout_limit(1024)
            .stderr_limit(1024)
            .secret_stdin(secret.clone());
        // Debug is a log surface: it must never expose the secret.
        let debug_render = format!("{command:?}");
        assert!(!debug_render.contains("hunter2-secret"));

        let output = command.capture().unwrap();
        assert!(output.status.success());

        let argv = std::fs::read_to_string(&argv_file).unwrap();
        let env = std::fs::read_to_string(&env_file).unwrap();
        let stdin = std::fs::read_to_string(&stdin_file).unwrap();
        assert!(!argv.contains("hunter2-secret"));
        assert!(!env.contains("hunter2-secret"));
        assert_eq!(stdin, "hunter2-secret\n");

        // Errors never echo the secret either.
        let error = CapturedCommand::new(root.join("does-not-exist").as_os_str().to_owned())
            .secret_stdin(secret)
            .capture()
            .expect_err("spawn must fail");
        assert!(!format!("{error:?}").contains("hunter2-secret"));
        std::fs::remove_dir_all(root).unwrap();
    }

    #[cfg(unix)]
    #[test]
    fn secret_stdin_rejects_line_breaks_without_spawning() {
        let root = fake_cli_dir("bad-secret");
        let script = root.join("fake-feanorfs");
        write_executable_script(&script, "#!/bin/sh\ncat\n");
        // Linux containers can answer exec of a freshly written file with
        // ETXTBSY; that is transport noise around the setup, not the
        // contract under test. Only the invalid-secret rejection must hold.
        let mut attempts = 0;
        let error = loop {
            match CapturedCommand::new(script.as_os_str().to_owned())
                .secret_stdin(Zeroizing::new("line\nbreak".to_string()))
                .capture()
            {
                Err(error @ CapturedError::InvalidSecret) => break error,
                Err(CapturedError::Spawn(message))
                    if message.contains("Text file busy") && attempts < 5 =>
                {
                    attempts += 1;
                    std::thread::sleep(std::time::Duration::from_millis(200));
                }
                other => panic!("invalid secret must be rejected without spawning: {other:?}"),
            }
        };
        assert_eq!(error, CapturedError::InvalidSecret);
        std::fs::remove_dir_all(root).unwrap();
    }

    #[cfg(unix)]
    #[test]
    fn canceling_a_capture_stops_the_child_process_tree() {
        let root = fake_cli_dir("cancel");
        let marker = root.join("started.pid");
        let script = root.join("fake-feanorfs");
        write_executable_script(
            &script,
            &format!(
                "#!/bin/sh\necho $$ > \"{marker}\"\nwhile :; do sleep 1; done\n",
                marker = marker.display(),
            ),
        );
        let (cancel_tx, cancel_rx) = mpsc::channel();
        let (result_tx, result_rx) = mpsc::channel();
        std::thread::spawn(move || {
            let result = CapturedCommand::new(script.as_os_str().to_owned())
                .stdout_limit(1024)
                .stderr_limit(1024)
                .capture_with_cancel(Some(&cancel_rx));
            let _ = result_tx.send(result);
        });
        // Wait for the child to be running, then cancel it. Cold CI runners
        // can take seconds to schedule the script process.
        let deadline = Instant::now() + Duration::from_secs(30);
        while !marker.is_file() && Instant::now() < deadline {
            std::thread::sleep(Duration::from_millis(20));
        }
        assert!(marker.is_file(), "child must start before cancellation");
        cancel_tx.send(()).unwrap();
        let result = result_rx
            .recv_timeout(Duration::from_secs(15))
            .expect("capture must return");
        assert!(matches!(result, Err(CapturedError::Canceled)));
        std::fs::remove_dir_all(root).unwrap();
    }

    #[test]
    fn setup_result_line_extraction_skips_human_progress_and_preview() {
        let mut stdout = BoundedBytes {
            bytes: br#"Running sync...
Initial sync completed.
{"event":"join_preview","preview":{}}
Some human wording that changed completely
{"stage":"initial_sync","committed":{"workspace_configured":true,"initial_sync_completed":true,"background_service_installed":false,"tray_registered":false},"retryable":true,"recovery":"retry_start","detail":"reworded CLI message"}
"#
            .to_vec(),
            truncated: false,
        };
        let result = last_setup_result_line(&stdout).expect("typed line must be found");
        assert_eq!(result.stage, SetupStage::InitialSync);
        assert_eq!(result.detail.as_deref(), Some("reworded CLI message"));

        // No typed line at all (crashed/very old CLI) → None, so the caller
        // falls back to a generic outcome.
        stdout.bytes = b"just human text\n".to_vec();
        assert!(last_setup_result_line(&stdout).is_none());
    }

    #[test]
    fn setup_result_json_fixture_decodes_stable_stage_names() {
        let fixture = r#"{"stage":"service_installed","committed":{"workspace_configured":true,"initial_sync_completed":true,"background_service_installed":true,"tray_registered":false},"retryable":true,"recovery":"retry_tray","detail":"whatever the CLI says"}"#;
        let result: SetupResult = serde_json::from_str(fixture).unwrap();
        assert_eq!(result.stage, SetupStage::ServiceInstalled);
        assert_eq!(result.recovery, Some(SetupRecovery::RetryTray));
        assert!(result.committed.background_service_installed);
    }
}
