use crate::ui::dialog_text;
use feanorfs_common::tray_contract::SetupResult;
use serde::Deserialize;
use std::io::{BufRead as _, BufReader, Read as _, Write as _};
use std::path::Path;
use std::process::{Child, Command, Stdio};
use std::sync::mpsc::{self, Receiver, TryRecvError};
use std::time::{Duration, Instant};
use zeroize::Zeroizing;

use super::capture::*;
use super::commands::{
    feanorfs_bin, home_dir, last_setup_result_line, stderr_detail, tray_join_args, truncate_error,
};

pub(crate) const PAIR_EXPIRES_SECONDS: &str = "300";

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
pub(crate) struct JoinPreview {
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

pub(crate) fn join_workspace_interactive(
    path: &Path,
    pairing_code: Zeroizing<String>,
) -> JoinOutcome {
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
pub(crate) fn join_workspace_interactive_with(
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

pub(crate) struct JoinCapture {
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

pub(crate) enum JoinDrainError {
    Io(String),
    TimedOut,
    Canceled,
    Ended,
    PreviewOverLimit,
}

pub(crate) fn join_drain_message(error: JoinDrainError, phase: &str) -> String {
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

pub(crate) fn wait_for_join_preview(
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

pub(crate) fn drain_join_output(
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

pub(crate) fn join_confirmation_copy(preview: &JoinPreview) -> String {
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

pub(crate) fn pair_args() -> [&'static str; 4] {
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

pub(crate) fn run_pairing_session_with_bin(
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

pub(crate) fn parse_pair_ready(line: &str) -> Result<PairReady, String> {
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

pub(crate) fn pairing_stderr(child: &mut Child) -> String {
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
