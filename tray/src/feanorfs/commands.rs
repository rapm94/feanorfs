use feanorfs_common::tray_contract::{
    RecentWorkspacesResult, SetupResult, TrayOverviewResult, TrayStatusResult,
};
use serde::Deserialize;
use std::ffi::OsString;
use std::path::{Path, PathBuf};
use std::time::Duration;
use zeroize::Zeroizing;

use super::capture::*;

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

pub(crate) fn resolution_command(
    workspace: &Path,
    args: Vec<OsString>,
) -> Result<CapturedOutput, String> {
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

pub(crate) fn validate_resolution_review(
    review: &ResolutionReview,
    expected_job: &str,
) -> Result<(), String> {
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
    #[serde(default)]
    pub services: ServiceRefresh,
}

/// Whether the CLI moved the background services to the new version. A CLI too
/// old to report it never restarted them, which is the `Failed` case.
#[derive(Debug, Clone, Copy, Default, Deserialize, PartialEq, Eq)]
#[serde(rename_all = "snake_case")]
pub enum ServiceRefresh {
    NotInstalled,
    Restarted,
    #[default]
    Failed,
}

pub fn feanorfs_bin() -> String {
    select_feanorfs_bin(
        std::env::var("FEANORFS_BIN").ok(),
        std::env::current_exe().ok(),
        &packaged_cli_candidates(),
    )
    .unwrap_or_else(|| format!("feanorfs{}", std::env::consts::EXE_SUFFIX))
}

pub(crate) fn select_feanorfs_bin(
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

pub(crate) fn packaged_cli_candidates() -> Vec<PathBuf> {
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

pub(crate) fn home_dir() -> PathBuf {
    std::env::var("HOME")
        .or_else(|_| std::env::var("USERPROFILE"))
        .map(PathBuf::from)
        .unwrap_or_else(|_| PathBuf::from("/"))
}

/// Run a quick local command with the default bounds and a 30s timeout.
pub(crate) fn quick_capture(
    workspace: &Path,
    args: &[&str],
) -> Result<CapturedOutput, CapturedError> {
    CapturedCommand::new(feanorfs_bin())
        .args(args)
        .cwd(workspace)
        .stdout_limit(DEFAULT_STDOUT_LIMIT)
        .stderr_limit(DEFAULT_STDERR_LIMIT)
        .timeout(Duration::from_secs(30))
        .capture()
}

pub(crate) fn run_checked(
    workspace: &Path,
    args: &[&str],
    timeout: Option<Duration>,
) -> Result<(), String> {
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
pub(crate) fn stderr_detail(stderr: &BoundedBytes) -> Option<String> {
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

pub(crate) fn truncate_error(msg: &str) -> String {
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

/// Fetches the complete recurring desktop projection in one CLI process.
pub fn tray_overview(workspace: &Path) -> Result<TrayOverviewResult, String> {
    let out = CapturedCommand::new(feanorfs_bin())
        .args(["--json", "tray", "overview"])
        .cwd(workspace)
        .stdout_limit(RECENT_STDOUT_LIMIT)
        .stderr_limit(DEFAULT_STDERR_LIMIT)
        .timeout(Duration::from_secs(30))
        .capture()
        .map_err(|error| {
            truncate_error(&format!(
                "Sync status is unavailable because the FeanorFS command could not start. Your files were not changed. Reinstall FeanorFS and try again. Details: {error}"
            ))
        })?;
    let overview = out
        .status
        .success()
        .then(|| out.decode_json::<TrayOverviewResult>().ok())
        .flatten();
    overview_or_fallback(overview, || {
        // Desktop and CLI installers can be replaced independently. Preserve
        // the stable status contract when a newer tray runs beside a CLI that
        // predates `overview`. Keep the last good folder list: the legacy
        // `recent` command could block behind the registry writer.
        tray_status(workspace).map(|status| TrayOverviewResult {
            status,
            recent: None,
        })
    })
}

pub(crate) fn overview_or_fallback(
    overview: Option<TrayOverviewResult>,
    fallback: impl FnOnce() -> Result<TrayOverviewResult, String>,
) -> Result<TrayOverviewResult, String> {
    match overview {
        Some(overview) => Ok(overview),
        None => fallback(),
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

pub(crate) fn status_failure_message(detail: Option<&str>) -> String {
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

pub(crate) fn health_args() -> [&'static str; 2] {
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

pub(crate) fn update_args() -> [&'static str; 2] {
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

pub(crate) fn official_release_result(result: &UpdateCheckResult) -> bool {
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

pub(crate) fn setup_json_args(path: &Path) -> Vec<OsString> {
    vec![
        "--json".into(),
        "start".into(),
        "--".into(),
        path.as_os_str().to_owned(),
    ]
}

/// The final stdout line of a setup run is the typed result; human progress
/// lines before it never parse as `SetupResult`.
pub(crate) fn last_setup_result_line(stdout: &BoundedBytes) -> Option<SetupResult> {
    stdout
        .as_str_lossy()
        .lines()
        .rev()
        .find_map(|line| serde_json::from_str::<SetupResult>(line.trim()).ok())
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

pub(crate) fn tray_join_args(destination: &Path) -> Vec<OsString> {
    vec![
        "tray".into(),
        "join".into(),
        "--".into(),
        destination.as_os_str().to_owned(),
    ]
}

pub(crate) fn recovery_export_args(destination: &Path) -> Vec<OsString> {
    vec![
        "recovery".into(),
        "export".into(),
        "--replace".into(),
        "--passphrase-stdin".into(),
        "--".into(),
        destination.as_os_str().to_owned(),
    ]
}

pub(crate) fn recovery_import_args(source: &Path, destination: &Path) -> Vec<OsString> {
    vec![
        "recovery".into(),
        "import".into(),
        "--passphrase-stdin".into(),
        "--".into(),
        source.as_os_str().to_owned(),
        destination.as_os_str().to_owned(),
    ]
}

pub(crate) fn run_with_stdin_secret(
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

pub(crate) fn stop_args(path: &str) -> [&str; 4] {
    ["--json", "stop", "--", path]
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
