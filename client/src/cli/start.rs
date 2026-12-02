use anyhow::Context as _;
use feanorfs_client::lock::try_acquire_sync_lock;
use feanorfs_client::{
    load_config, load_global_config, register_workspace, save_config_secure,
    save_global_config_secure, watch, ApiClient, Config, GlobalConfig,
};
use feanorfs_common::tray_contract::{SetupCommitted, SetupRecovery, SetupResult, SetupStage};
use feanorfs_common::{
    decode_hub_invite, looks_like_hub_invite, looks_like_invite, HubInvite, WorkspaceInvite,
};
use std::path::{Path, PathBuf};
use zeroize::Zeroizing;

use super::pair::{looks_like_pair_code, receive, PairCode};
use super::util::{
    acquire_token, initialize_local_mirror, initialize_new_mirror, join_from_invite,
    join_from_workspace_invite, link_existing_mirror, resolve_server_url, HubConnection,
};

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum WatchMode {
    Background,
    Foreground,
    OneShot,
}

#[derive(Clone)]
pub struct StartOptions {
    pub target: Option<String>,
    pub folder: Option<PathBuf>,
    pub workspace: Option<String>,
    pub encryption_key: Option<String>,
    pub server_token: Option<String>,
    pub lan: bool,
    pub local: bool,
    pub host: bool,
    pub relay: Option<String>,
    pub no_watch: bool,
    pub foreground: bool,
    pub accept_join: bool,
    /// Decrypted in-process recovery input. This never comes from argv and is
    /// intentionally excluded from `Debug` output.
    pub recovery_invite: Option<WorkspaceInvite>,
    /// Parsed in-process pairing input supplied by the bundled tray through
    /// bounded stdin. The value zeroizes itself and never enters argv/env.
    pub pair_code: Option<PairCode>,
    /// Read an `fnr1-…`, `fnh1-…`, or `fnp1/fnp2` invite/capability from a secret file
    /// instead of argv/environment (e.g., `/run/secrets/feanorfs-invite`).
    pub invite_file: Option<PathBuf>,
    /// Read one invite/capability line from bounded stdin instead of argv/environment.
    pub invite_stdin: bool,
}

enum ParsedTarget {
    Invite(Zeroizing<String>),
    PairCode(PairCode),
    HubInvite(HubInvite),
    ServerUrl(String),
    Folder(PathBuf),
}

fn looks_like_url(s: &str) -> bool {
    s.starts_with("http://") || s.starts_with("https://")
}

/// Unambiguous bare `host:port` setup URLs without a scheme.
///
/// A Windows drive path also contains a colon, and relative folders may do so
/// on Unix. Keep those as folders. Custom single-label hostnames remain
/// available through an explicit `https://` URL.
fn looks_like_server_host(s: &str) -> bool {
    if s.chars()
        .any(|character| matches!(character, '/' | '\\' | ' '))
        || looks_like_invite(s)
        || looks_like_hub_invite(s)
    {
        return false;
    }

    let Ok(url) = reqwest::Url::parse(&format!("https://{s}")) else {
        return false;
    };
    if url.port().is_none()
        || url.path() != "/"
        || url.query().is_some()
        || url.fragment().is_some()
        || !url.username().is_empty()
        || url.password().is_some()
    {
        return false;
    }

    url.host_str().is_some_and(|host| {
        let ip_host = host.trim_start_matches('[').trim_end_matches(']');
        host == "localhost" || ip_host.parse::<std::net::IpAddr>().is_ok() || host.contains('.')
    })
}

fn normalize_server_url(s: &str) -> String {
    if looks_like_url(s) {
        s.to_string()
    } else {
        format!("https://{s}")
    }
}

fn new_workspace_id(explicit: Option<&str>) -> anyhow::Result<String> {
    if let Some(explicit) = explicit {
        if explicit.trim().is_empty() {
            anyhow::bail!("--workspace cannot be empty");
        }
        return Ok(explicit.to_string());
    }

    let mut random = [0_u8; 16];
    getrandom::fill(&mut random).context("generate private workspace ID")?;
    let mut id = String::with_capacity(37);
    id.push_str("fsw1-");
    for byte in random {
        use std::fmt::Write as _;
        write!(id, "{byte:02x}").expect("writing to String cannot fail");
    }
    Ok(id)
}

fn parse_target(raw: &str) -> anyhow::Result<ParsedTarget> {
    if looks_like_invite(raw) {
        return Ok(ParsedTarget::Invite(Zeroizing::new(raw.to_string())));
    }
    if looks_like_pair_code(raw) {
        return Ok(ParsedTarget::PairCode(PairCode::parse(raw)?));
    }
    if looks_like_hub_invite(raw) {
        return Ok(ParsedTarget::HubInvite(decode_hub_invite(raw)?));
    }
    if looks_like_url(raw) || looks_like_server_host(raw) {
        return Ok(ParsedTarget::ServerUrl(normalize_server_url(raw)));
    }
    let expanded = if raw.starts_with('~') {
        let home = std::env::var("HOME").unwrap_or_else(|_| "~".into());
        raw.replacen('~', &home, 1)
    } else {
        raw.to_string()
    };
    Ok(ParsedTarget::Folder(PathBuf::from(expanded)))
}

/// Supervised `service run` worker. `run_watch` owns the initial sync and
/// retries failures with in-process backoff, so a pass that fails every time
/// (unreachable hub, oversized state) never exits the worker into a supervisor
/// restart loop that rescans the whole folder on each respawn.
pub(crate) async fn run_supervised_watch(work_dir: &Path) -> anyhow::Result<()> {
    let config = load_config(work_dir)?;
    let db = crate::open_client_db(work_dir).await?;
    let api = crate::open_api_client(work_dir, &config).await?;
    watch::run_watch(
        watch::WatchTarget {
            api: &api,
            db: &db,
            dir: work_dir,
            workspace_id: &config.workspace_id,
            password: config.encryption_password.as_deref(),
        },
        false,
    )
    .await
}

pub(crate) async fn finish_sync_watch(
    work_dir: &Path,
    watch_mode: WatchMode,
) -> anyhow::Result<()> {
    let managed_was_running = if watch_mode == WatchMode::Background {
        super::service::stop_for_start(work_dir)?
    } else {
        false
    };
    finish_sync_watch_with_restore(work_dir, watch_mode, managed_was_running).await
}

async fn finish_sync_watch_with_restore(
    work_dir: &Path,
    watch_mode: WatchMode,
    managed_was_running: bool,
) -> anyhow::Result<()> {
    let result = finish_sync_watch_suspended(work_dir, watch_mode).await;
    if result.is_err() && managed_was_running {
        if let Err(restart_error) = super::service::restore_after_failed_start(work_dir) {
            eprintln!(
                "Warning: automatic sync could not be restored after the failed start: {restart_error}"
            );
        }
    }
    result
}

// Keep every fallible operation after suspension inside the compensation boundary.
async fn finish_sync_watch_suspended(work_dir: &Path, watch_mode: WatchMode) -> anyhow::Result<()> {
    let config = load_config(work_dir)?;
    if config.format_version < 3 {
        eprintln!("Note: run `feanorfs migrate` to upgrade this workspace to format v3.");
    }
    let db = crate::open_client_db(work_dir).await?;
    let api = crate::open_api_client(work_dir, &config).await?;

    println!("Running sync...");
    // A tray status scan can have read the recent-workspace registry just
    // before `stop` removes it. Give that already-running read-only scan a
    // bounded opportunity to finish, then hold the lock across initial sync so
    // neither the tray nor a newly starting worker can win the handoff race.
    let sync_result = async {
        let initial_sync_guard =
            try_acquire_sync_lock(work_dir, std::time::Duration::from_secs(10)).await?;
        let result = feanorfs_client::commands::do_sync_guarded(
            &api,
            &db,
            work_dir,
            &config.workspace_id,
            config.encryption_password.as_deref(),
            false,
            &initial_sync_guard,
        )
        .await;
        drop(initial_sync_guard);
        result
    }
    .await;
    let sync_result = match sync_result {
        Ok(result) => result,
        Err(error) => {
            let message = format!(
                "Initial sync did not complete. This folder's encrypted FeanorFS setup is saved, and rerunning `feanorfs start -- {}` will resume it without pairing again or changing its workspace identity. Details: {error:#}",
                work_dir.display()
            );
            return Err(SetupStageError {
                result: SetupResult::staged(
                    SetupStage::Paired,
                    SetupCommitted {
                        workspace_configured: true,
                        ..SetupCommitted::default()
                    },
                    SetupRecovery::RetryStart,
                    &message,
                ),
            }
            .into());
        }
    };
    if sync_result.large_file_count > 0 {
        println!(
            "Large-file transport: {} file(s) used authenticated encrypted chunks.",
            sync_result.large_file_count
        );
        for path in &sync_result.large_file_examples {
            println!("  {path}");
        }
        println!(
            "Keep legitimate large files normally; run `feanorfs ignore <pattern>` for disposable artifacts."
        );
    }

    // Migrate legacy protected-file credentials only after sync succeeds and before the
    // unattended service starts. Headless systems keep the private-file fallback.
    // Endpoint selection may have safely replaced a legacy numeric LAN URL
    // after its authenticated probe. Reload so credential protection does not
    // overwrite that migration with the stale pre-probe config.
    let config = load_config(work_dir)?;
    save_config_secure(work_dir, &config)?;
    println!("Initial sync completed.");
    if let Ok(global) = load_global_config() {
        if let Err(error) = save_global_config_secure(&global) {
            eprintln!("Warning: could not migrate cached server credentials: {error}");
        }
    }

    if let Err(e) = register_workspace(work_dir) {
        eprintln!("Warning: could not register workspace for tray: {e}");
    }

    let _ = super::integrate::install_detected_hosts_quiet().await;

    match watch_mode {
        WatchMode::OneShot => {}
        WatchMode::Foreground => {
            watch::run_watch(
                watch::WatchTarget {
                    api: &api,
                    db: &db,
                    dir: work_dir,
                    workspace_id: &config.workspace_id,
                    password: config.encryption_password.as_deref(),
                },
                false,
            )
            .await?;
        }
        WatchMode::Background => {
            // The supervised worker opens the same workspace state. Release
            // this process's handles before launchd/systemd starts it so the
            // first launch cannot lose a lock race and enter restart backoff.
            drop(api);
            drop(db);
            super::service::install_and_start(work_dir)?;
        }
    }
    Ok(())
}

fn watch_mode(opts: &StartOptions) -> WatchMode {
    if opts.no_watch {
        WatchMode::OneShot
    } else if opts.foreground {
        WatchMode::Foreground
    } else {
        WatchMode::Background
    }
}

/// Typed setup failure: carries the tray contract outcome while its `Display`
/// stays the stable human message. The tray classifies from the typed fields
/// (`stage`, `committed`, `recovery`) and never from that text.
#[derive(Debug, Clone)]
pub(crate) struct SetupStageError {
    pub result: SetupResult,
}

impl std::fmt::Display for SetupStageError {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.write_str(
            self.result
                .detail
                .as_deref()
                .unwrap_or("FeanorFS setup did not complete"),
        )
    }
}

impl std::error::Error for SetupStageError {}

fn typed_outcome(result: &anyhow::Result<()>) -> SetupResult {
    match result {
        Ok(()) => SetupResult::completed(),
        Err(error) => error
            .downcast_ref::<SetupStageError>()
            .map(|stage| stage.result.clone())
            .unwrap_or_else(|| SetupResult::generic(&format!("{error:#}"))),
    }
}

/// Emit the typed setup outcome as the final single JSON line of stdout.
/// Human progress output stays on stdout too; the tray contract is that the
/// setup result is the last line, so the tray never parses human text.
pub(crate) fn write_setup_result_line(result: &SetupResult) -> anyhow::Result<()> {
    use std::io::Write as _;
    let stdout = std::io::stdout();
    let mut stdout = stdout.lock();
    serde_json::to_writer(&mut stdout, result)?;
    writeln!(stdout)?;
    stdout.flush()?;
    Ok(())
}

/// `feanorfs --json start`: run the normal start flow, then emit the typed
/// setup result as the final stdout line — on success and on failure. The
/// exit status still signals failure; the tray classifies from the typed line.
pub(crate) async fn run_start_json(current_dir: &Path, opts: StartOptions) -> anyhow::Result<()> {
    let result = run_start(current_dir, opts).await;
    write_setup_result_line(&typed_outcome(&result))?;
    result
}

/// Machine-mode setup used by the interactive `tray join` protocol: the caller
/// writes the typed outcome line itself, so this only returns the outcome.
pub(crate) async fn run_start_typed(current_dir: &Path, opts: StartOptions) -> SetupResult {
    let result = run_start(current_dir, opts).await;
    typed_outcome(&result)
}

async fn ensure_owned_private_hub_for_resume(
    work_dir: &Path,
    mut config: feanorfs_client::Config,
) -> anyhow::Result<bool> {
    let legacy_http = config.tls_ca_pem.is_none() && config.server_url.starts_with("http://");
    let hub =
        super::hub_service::ensure_private_hub(config.server_password.clone(), legacy_http).await?;
    let ca_changed = config.tls_ca_pem != hub.tls_ca_pem;
    let upgraded_transport = legacy_http || ca_changed;
    if upgraded_transport {
        config.server_url = hub.url;
    }
    config.server_password = hub.token.clone();
    config.tls_ca_pem = hub.tls_ca_pem.clone();
    config.mesh = hub.mesh.clone();
    save_config_secure(work_dir, &config)?;
    save_global_config_secure(&GlobalConfig {
        server_url: config.server_url,
        server_password: hub.token,
        tls_ca_pem: hub.tls_ca_pem,
        relay: config.relay,
        mesh: config.mesh,
    })?;
    Ok(upgraded_transport)
}

fn config_with_refreshed_hub(current: &Config, invite: HubInvite) -> anyhow::Result<Config> {
    if !invite.server_url.starts_with("https://") {
        anyhow::bail!(
            "Refreshing hub trust requires HTTPS so the replacement access token is never sent in plaintext."
        );
    }
    if invite.server_token.is_none() {
        anyhow::bail!(
            "The replacement hub invite has no access token. Use the authenticated fnh1 invite emitted by the hub after identity rotation."
        );
    }
    if current.encryption_password.is_none() {
        anyhow::bail!(
            "This workspace has no recoverable E2EE key. Restore its local credentials before refreshing hub trust."
        );
    }
    if current.format_version < 3 {
        anyhow::bail!(
            "Hub trust refresh requires format-v3 encrypted snapshots. Run `feanorfs migrate` before rotating the hub identity."
        );
    }

    let mut refreshed = current.clone();
    refreshed.server_url = invite.server_url;
    refreshed.server_password = invite.server_token;
    refreshed.tls_ca_pem = invite.tls_ca_pem;
    refreshed.relay = invite.relay;
    refreshed.mesh = invite.mesh;
    refreshed.hub_local = false;
    Ok(refreshed)
}

async fn refresh_hub_trust(work_dir: &Path, invite: HubInvite) -> anyhow::Result<()> {
    let current = load_config(work_dir)?;
    let refreshed = config_with_refreshed_hub(&current, invite)?;
    authenticate_refreshed_hub(&refreshed).await?;

    save_config_secure(work_dir, &refreshed)?;
    if let Err(error) = save_global_config_secure(&GlobalConfig {
        server_url: refreshed.server_url.clone(),
        server_password: refreshed.server_password.clone(),
        tls_ca_pem: refreshed.tls_ca_pem.clone(),
        relay: refreshed.relay.clone(),
        mesh: refreshed.mesh.clone(),
    }) {
        eprintln!("Warning: could not update the default hub connection: {error}");
    }

    println!("Authenticated the replacement hub identity for this folder.");
    println!("  Workspace and E2EE key: preserved");
    println!("  Encrypted snapshots and local files: preserved");
    Ok(())
}

const MAX_INVITE_INPUT_BYTES: u64 = 16 * 1024;

/// Read one capability line from a secret file or stdin without echoing it.
/// Trailing whitespace is ignored so mounted Kubernetes/Docker secrets that end
/// in a newline work, but any further line break or control character is rejected.
fn read_secret_invite_from_reader(
    reader: impl std::io::Read,
    source: &str,
) -> anyhow::Result<Zeroizing<String>> {
    use std::io::Read as _;
    use zeroize::Zeroize as _;

    let mut bytes = Vec::new();
    reader
        .take(MAX_INVITE_INPUT_BYTES + 1)
        .read_to_end(&mut bytes)
        .with_context(|| format!("read invite input from {source}"))?;
    if bytes.len() as u64 > MAX_INVITE_INPUT_BYTES {
        bytes.zeroize();
        anyhow::bail!("invite input from {source} exceeds maximum length (16 KiB)");
    }

    let text = match String::from_utf8(bytes) {
        Ok(text) => text,
        Err(error) => {
            let mut bytes = error.into_bytes();
            bytes.zeroize();
            anyhow::bail!("invite input from {source} is not valid UTF-8");
        }
    };
    let text = Zeroizing::new(text);
    let single_line = text
        .strip_suffix("\r\n")
        .or_else(|| text.strip_suffix('\n'))
        .unwrap_or(text.as_str());
    if single_line
        .chars()
        .any(|character| character.is_ascii_control())
    {
        anyhow::bail!("invite from {source} must be a single line without control characters");
    }
    let trimmed = single_line.trim();
    if trimmed.is_empty() {
        anyhow::bail!("invite from {source} is empty");
    }
    if !(looks_like_invite(trimmed)
        || looks_like_hub_invite(trimmed)
        || looks_like_pair_code(trimmed))
    {
        anyhow::bail!(
            "invite from {source} is not a recognized fnr1, fnh1, or fnp1/fnp2 capability"
        );
    }
    Ok(Zeroizing::new(trimmed.to_string()))
}

fn read_secret_invite_file(path: &Path) -> anyhow::Result<Zeroizing<String>> {
    // Resolve the path first so Docker/Kubernetes `/run/secrets/...` symlink
    // mounts pass the regular-file check instead of being rejected as links.
    let metadata =
        std::fs::metadata(path).with_context(|| format!("read invite file {}", path.display()))?;
    if !metadata.is_file() {
        anyhow::bail!("invite file {} is not a regular file", path.display());
    }
    if metadata.len() > MAX_INVITE_INPUT_BYTES {
        anyhow::bail!(
            "invite input from {} exceeds maximum length (16 KiB)",
            path.display()
        );
    }
    let file = std::fs::File::open(path)
        .with_context(|| format!("open invite file {}", path.display()))?;
    read_secret_invite_from_reader(file, &path.display().to_string())
}

fn read_secret_invite_stdin() -> anyhow::Result<Zeroizing<String>> {
    let stdin = std::io::stdin();
    read_secret_invite_from_reader(stdin.lock(), "stdin")
}

async fn authenticate_refreshed_hub(refreshed: &Config) -> anyhow::Result<()> {
    let candidate = ApiClient::new_with_tls(
        &refreshed.server_url,
        refreshed.server_password.as_deref(),
        refreshed.tls_ca_pem.as_deref(),
    )?;

    let replacement_head = candidate
        .get_head(&refreshed.workspace_id)
        .await
        .context(
            "Replacement hub identity could not be authenticated; existing connection settings were preserved",
        )?;
    if replacement_head.is_none() {
        anyhow::bail!(
            "The authenticated replacement hub does not contain this workspace; existing connection settings were preserved"
        );
    }
    Ok(())
}

pub async fn run_start(current_dir: &Path, mut opts: StartOptions) -> anyhow::Result<()> {
    let watch_mode = watch_mode(&opts);
    let mut folder = opts.folder.clone();
    let mut invite: Option<Zeroizing<String>> = None;
    let mut recovery_invite = opts.recovery_invite.take();
    let mut pair_code = opts.pair_code.take();
    let mut hub_invite: Option<HubInvite> = None;
    let mut server_url: Option<String> = None;

    if pair_code.is_some() && opts.target.is_some() {
        anyhow::bail!("pairing input cannot be combined with another start target");
    }

    let invite_source = opts.invite_file.is_some() || opts.invite_stdin;
    if opts.invite_file.is_some() && opts.invite_stdin {
        anyhow::bail!("--invite-file cannot be combined with --invite-stdin");
    }
    if invite_source && (pair_code.is_some() || recovery_invite.is_some()) {
        anyhow::bail!(
            "--invite-file/--invite-stdin cannot be combined with an in-process pairing or recovery invite"
        );
    }

    if invite_source {
        // The first positional is the folder here: `start --invite-file <secret> <folder>`.
        if let Some(raw) = opts.target.take() {
            match parse_target(raw.as_str())? {
                ParsedTarget::Folder(path) => {
                    if folder.is_some() {
                        anyhow::bail!(
                            "Specify one folder path when using --invite-file or --invite-stdin."
                        );
                    }
                    folder = Some(path);
                }
                _ => anyhow::bail!(
                    "cannot combine --invite-file/--invite-stdin with an invite, pairing code, or server URL argument"
                ),
            }
        }

        let secret = match opts.invite_file.as_deref() {
            Some(path) => read_secret_invite_file(path)?,
            None => read_secret_invite_stdin()?,
        };
        match parse_target(secret.as_str())? {
            ParsedTarget::Invite(value) => invite = Some(value),
            ParsedTarget::PairCode(value) => pair_code = Some(value),
            ParsedTarget::HubInvite(value) => hub_invite = Some(value),
            ParsedTarget::ServerUrl(_) | ParsedTarget::Folder(_) => {
                anyhow::bail!("invite input must be an fnr1, fnh1, or fnp1/fnp2 capability")
            }
        }
    } else if let Some(raw) = opts.target.take() {
        let raw = Zeroizing::new(raw);
        match parse_target(raw.as_str())? {
            ParsedTarget::Invite(s) => invite = Some(s),
            ParsedTarget::PairCode(s) => pair_code = Some(s),
            ParsedTarget::HubInvite(invite) => hub_invite = Some(invite),
            ParsedTarget::ServerUrl(u) => server_url = Some(u),
            ParsedTarget::Folder(p) => {
                if folder.is_some() {
                    anyhow::bail!(
                        "Specify one folder path. The second positional is only for a server, \
                         pairing code, or invite target."
                    );
                }
                folder = Some(p);
            }
        }
    }

    if opts.host
        && (invite.is_some()
            || recovery_invite.is_some()
            || pair_code.is_some()
            || hub_invite.is_some()
            || server_url.is_some())
    {
        anyhow::bail!("--host cannot be combined with a server, pairing code, or invite");
    }
    if opts.relay.is_some()
        && (invite.is_some()
            || recovery_invite.is_some()
            || pair_code.is_some()
            || hub_invite.is_some()
            || server_url.is_some()
            || opts.local
            || opts.lan)
    {
        anyhow::bail!(
            "--relay configures this computer's private hub and cannot be combined with another hub or invite"
        );
    }

    let work_dir = folder.clone().unwrap_or_else(|| current_dir.to_path_buf());
    if work_dir != current_dir {
        std::fs::create_dir_all(&work_dir)
            .with_context(|| format!("create workspace folder {}", work_dir.display()))?;
        std::env::set_current_dir(&work_dir)?;
    }
    let work_dir = std::env::current_dir()?;

    let has_config = load_config(&work_dir).is_ok();
    if has_config && opts.host && opts.encryption_key.is_none() {
        let config = load_config(&work_dir)?;
        if !super::hub_service::owns_workspace(&config) {
            anyhow::bail!(
                "This workspace belongs to a different hub. Omit --host to resume it, or run --host in an unconfigured folder to create a new private workspace."
            );
        }
        let upgraded_transport = ensure_owned_private_hub_for_resume(&work_dir, config).await?;
        println!("Private encrypted hub is running automatically on this computer.");
        if upgraded_transport {
            println!("Upgraded this workspace from local HTTP to authenticated native TLS.");
        }
        if let Some(relay) = opts.relay.as_deref() {
            let config = load_config(&work_dir)?;
            super::hub_service::configure_relay_for_pairing(&work_dir, &config, relay).await?;
            println!("Private encrypted hub is available through the opaque relay.");
        }
        return finish_sync_watch(&work_dir, watch_mode).await;
    }
    if has_config && opts.relay.is_some() && opts.encryption_key.is_none() {
        let config = load_config(&work_dir)?;
        if !super::hub_service::owns_workspace(&config) {
            anyhow::bail!(
                "This workspace belongs to a different hub. --relay can only expose the private hub owned by this computer."
            );
        }
        super::hub_service::ensure_private_hub(config.server_password.clone(), false).await?;
        super::hub_service::configure_relay_for_pairing(
            &work_dir,
            &config,
            opts.relay.as_deref().expect("checked relay"),
        )
        .await?;
        println!("Private encrypted hub is available through the opaque relay.");
        return finish_sync_watch(&work_dir, watch_mode).await;
    }
    let is_relink = opts.encryption_key.is_some()
        || invite.is_some()
        || recovery_invite.is_some()
        || pair_code.is_some()
        || hub_invite.is_some();
    let wants_setup = server_url.is_some()
        || opts.local
        || opts.host
        || opts.encryption_key.is_some()
        || opts.lan
        || invite.is_some()
        || recovery_invite.is_some()
        || pair_code.is_some()
        || hub_invite.is_some()
        || opts.workspace.is_some()
        || (!has_config && load_global_config().is_ok());

    if has_config && wants_setup && !is_relink {
        anyhow::bail!(
            "Workspace already configured in this folder. Use `feanorfs sync` to resume, \
             or pass an invite / `--encryption-key` to re-link."
        );
    }

    if let Some(invite) = recovery_invite.take() {
        join_from_workspace_invite(&work_dir, invite, false, opts.accept_join).await?;
        return finish_sync_watch(&work_dir, watch_mode).await;
    }

    if let Some(token) = invite {
        join_from_invite(&work_dir, &token, false, opts.accept_join).await?;
        return finish_sync_watch(&work_dir, watch_mode).await;
    }

    if let Some(code) = pair_code {
        println!("Finding the other computer…");
        let token = receive(&code, std::time::Duration::from_secs(20)).await?;
        println!("Secure pairing completed.");
        if let Err(error) = join_from_invite(&work_dir, &token, false, opts.accept_join).await {
            anyhow::bail!(
                "Secure pairing completed, but this folder was not linked. No pairing secret was saved; retry with a new one-time code. Details: {error:#}"
            );
        }
        if let Err(error) = finish_sync_watch(&work_dir, watch_mode).await {
            anyhow::bail!("Secure pairing completed. {error:#}");
        }
        return Ok(());
    }

    if let Some(invite) = hub_invite {
        if has_config {
            refresh_hub_trust(&work_dir, invite).await?;
            return finish_sync_watch(&work_dir, watch_mode).await;
        }
        initialize_new_mirror(
            &work_dir,
            new_workspace_id(opts.workspace.as_deref())?,
            opts.encryption_key.clone(),
            HubConnection {
                url: invite.server_url,
                token: invite.server_token,
                tls_ca_pem: invite.tls_ca_pem,
                relay: invite.relay,
                mesh: invite.mesh,
            },
            true,
            false,
        )
        .await?;
        return finish_sync_watch(&work_dir, watch_mode).await;
    }

    if opts.local {
        initialize_local_mirror(
            &work_dir,
            new_workspace_id(opts.workspace.as_deref())?,
            opts.encryption_key.clone(),
        )
        .await?;
        return finish_sync_watch(&work_dir, watch_mode).await;
    }

    if opts.host || opts.relay.is_some() {
        let hub = super::hub_service::ensure_private_hub(None, false).await?;
        println!("Private encrypted hub is running automatically on this computer.");
        initialize_new_mirror(
            &work_dir,
            new_workspace_id(opts.workspace.as_deref())?,
            opts.encryption_key.clone(),
            hub,
            true,
            false,
        )
        .await?;
        if let Some(relay) = opts.relay.as_deref() {
            let config = load_config(&work_dir)?;
            super::hub_service::configure_relay_for_pairing(&work_dir, &config, relay).await?;
            println!("Private encrypted hub is available through the opaque relay.");
        }
        return finish_sync_watch(&work_dir, watch_mode).await;
    }

    if let Some(url) = server_url {
        let token = acquire_token(&url, opts.server_token.clone()).await?;
        initialize_new_mirror(
            &work_dir,
            new_workspace_id(opts.workspace.as_deref())?,
            opts.encryption_key.clone(),
            HubConnection {
                url,
                token,
                tls_ca_pem: None,
                relay: None,
                mesh: None,
            },
            true,
            false,
        )
        .await?;
        return finish_sync_watch(&work_dir, watch_mode).await;
    }

    if let Some(ref key) = opts.encryption_key {
        let workspace = opts
            .workspace
            .clone()
            .context("--workspace is required with --encryption-key")?;
        let url = resolve_server_url(None, opts.lan)?;
        link_existing_mirror(
            &work_dir,
            workspace,
            key.clone(),
            HubConnection {
                url,
                token: opts.server_token.clone(),
                tls_ca_pem: None,
                relay: None,
                mesh: None,
            },
            false,
            false,
        )
        .await?;
        return finish_sync_watch(&work_dir, watch_mode).await;
    }

    if has_config {
        let config = load_config(&work_dir)?;
        if super::hub_service::owns_workspace(&config) {
            let upgraded_transport = ensure_owned_private_hub_for_resume(&work_dir, config).await?;
            if upgraded_transport {
                println!("Updated this private hub to authenticated native TLS.");
            }
        }
        return finish_sync_watch(&work_dir, watch_mode).await;
    }

    if opts.lan {
        let url = resolve_server_url(None, true)?;
        let token = acquire_token(&url, opts.server_token.clone()).await?;
        initialize_new_mirror(
            &work_dir,
            new_workspace_id(opts.workspace.as_deref())?,
            None,
            HubConnection {
                url,
                token,
                tls_ca_pem: None,
                relay: None,
                mesh: None,
            },
            true,
            false,
        )
        .await?;
        return finish_sync_watch(&work_dir, watch_mode).await;
    }

    if let Ok(global) = load_global_config() {
        let url = global.server_url;
        let token = acquire_token(&url, opts.server_token.or(global.server_password)).await?;
        initialize_new_mirror(
            &work_dir,
            new_workspace_id(opts.workspace.as_deref())?,
            None,
            HubConnection {
                url,
                token,
                tls_ca_pem: global.tls_ca_pem,
                relay: global.relay,
                mesh: global.mesh,
            },
            false,
            false,
        )
        .await?;
        return finish_sync_watch(&work_dir, watch_mode).await;
    }

    let hub = super::hub_service::ensure_private_hub(None, false).await?;
    println!("Private encrypted hub is running automatically on this computer.");
    initialize_new_mirror(
        &work_dir,
        new_workspace_id(opts.workspace.as_deref())?,
        opts.encryption_key,
        hub,
        true,
        false,
    )
    .await?;
    finish_sync_watch(&work_dir, watch_mode).await
}

#[cfg(test)]
mod tests {
    use super::*;

    #[tokio::test]
    async fn config_failure_restores_suspended_desired_state() {
        let dir = tempfile::tempdir().unwrap();
        let config = Config {
            server_url: "http://127.0.0.1:1".into(),
            workspace_id: "start-restore-test".into(),
            encryption_password: Some("e".repeat(64)),
            server_password: None,
            tls_ca_pem: None,
            format_version: 3,
            hub_local: false,
            relay: None,
            mesh: None,
        };
        feanorfs_client::save_config(dir.path(), &config).unwrap();
        super::super::supervisor::add_workspace(dir.path()).unwrap();
        super::super::supervisor::stop_workspace_in_registry(dir.path()).unwrap();
        let state = feanorfs_agent_core::workspace_state_path(dir.path()).unwrap();
        std::fs::write(state.join("config.json"), "invalid-json").unwrap();
        let result = finish_sync_watch_with_restore(dir.path(), WatchMode::Background, true).await;
        assert!(result.is_err());
        let canonical = dir.path().canonicalize().unwrap();
        assert!(super::super::supervisor::registered_workspaces()
            .unwrap()
            .contains(&canonical.to_str().unwrap().to_string()));
        super::super::supervisor::remove_workspace_from_registry(dir.path()).unwrap();
    }

    #[test]
    fn parse_invite_target() {
        let t = "fnr1-deadbeef";
        assert!(matches!(parse_target(t).unwrap(), ParsedTarget::Invite(_)));
    }

    #[test]
    fn parse_url_target() {
        assert!(matches!(
            parse_target("https://x:3030").unwrap(),
            ParsedTarget::ServerUrl(_)
        ));
    }

    #[test]
    fn parse_pair_code_target() {
        assert!(matches!(
            parse_target("fnp1-2345-6789-ABCD-EFGH").unwrap(),
            ParsedTarget::PairCode(_)
        ));
    }

    #[test]
    fn parse_legacy_host_port() {
        match parse_target("127.0.0.1:3030").unwrap() {
            ParsedTarget::ServerUrl(u) => assert_eq!(u, "https://127.0.0.1:3030"),
            _ => panic!("expected server url"),
        }
        assert!(matches!(
            parse_target("localhost:3030").unwrap(),
            ParsedTarget::ServerUrl(url) if url == "https://localhost:3030"
        ));
        assert!(matches!(
            parse_target("hub.example:3030").unwrap(),
            ParsedTarget::ServerUrl(url) if url == "https://hub.example:3030"
        ));
        assert!(matches!(
            parse_target("[::1]:3030").unwrap(),
            ParsedTarget::ServerUrl(url) if url == "https://[::1]:3030"
        ));
    }

    #[test]
    fn parse_secure_hub_invite_target() {
        let invite = feanorfs_common::HubInvite {
            server_url: "https://127.0.0.1:3030".into(),
            server_token: Some("token".into()),
            tls_ca_pem: Some("public-ca".into()),
            relay: None,
            mesh: None,
        };
        let encoded = feanorfs_common::encode_hub_invite(&invite).unwrap();
        assert!(matches!(
            parse_target(&encoded).unwrap(),
            ParsedTarget::HubInvite(decoded) if decoded == invite
        ));
    }

    #[test]
    fn parse_folder_target() {
        assert!(matches!(
            parse_target("/tmp/ws").unwrap(),
            ParsedTarget::Folder(_)
        ));
    }

    #[test]
    fn parse_new_relative_folder_target() {
        assert!(matches!(
            parse_target("new-workspace").unwrap(),
            ParsedTarget::Folder(path) if path == Path::new("new-workspace")
        ));
    }

    #[test]
    fn windows_and_colon_folder_targets_are_not_misclassified_as_servers() {
        for folder in [
            r"C:\Users\Raul\project",
            "C:/Users/Raul/project",
            "localhost-project",
            "project:3030",
            "/tmp/project:3030",
        ] {
            assert!(matches!(
                parse_target(folder).unwrap(),
                ParsedTarget::Folder(path) if path == Path::new(folder)
            ));
        }
    }

    #[test]
    fn generated_workspace_ids_are_opaque_and_unique() {
        let first = new_workspace_id(None).unwrap();
        let second = new_workspace_id(None).unwrap();
        assert!(first.starts_with("fsw1-"));
        assert_eq!(first.len(), 37);
        assert_ne!(first, second);
        assert!(first[5..].chars().all(|c| c.is_ascii_hexdigit()));
    }

    #[test]
    fn explicit_workspace_id_is_preserved() {
        assert_eq!(new_workspace_id(Some("team-app")).unwrap(), "team-app");
        assert!(new_workspace_id(Some(" ")).is_err());
    }

    #[test]
    fn typed_outcome_preserves_staged_failures_and_generic_fallbacks() {
        let staged = SetupStageError {
            result: SetupResult::staged(
                SetupStage::InitialSync,
                SetupCommitted {
                    workspace_configured: true,
                    initial_sync_completed: true,
                    ..SetupCommitted::default()
                },
                SetupRecovery::RetryStart,
                "Initial sync completed, but automatic background sync could not be installed.",
            ),
        };
        let outcome = typed_outcome(&Err(anyhow::Error::new(staged)));
        assert_eq!(outcome.stage, SetupStage::InitialSync);
        assert!(outcome.committed.workspace_configured);
        assert!(outcome.committed.initial_sync_completed);
        assert!(!outcome.committed.background_service_installed);
        assert!(outcome.retryable);
        assert_eq!(outcome.recovery, Some(SetupRecovery::RetryStart));

        let generic = typed_outcome(&Err(anyhow::anyhow!("connection refused")));
        assert_eq!(generic.stage, SetupStage::None);
        assert!(!generic.committed.workspace_configured);
        assert_eq!(generic.detail.as_deref(), Some("connection refused"));

        let completed = typed_outcome(&Ok(()));
        assert_eq!(completed.stage, SetupStage::TrayRegistered);
        assert!(completed.committed.tray_registered);
        assert!(!completed.retryable);
        assert_eq!(completed.recovery, None);
    }

    #[test]
    fn setup_stage_error_display_is_the_stable_human_message() {
        let staged = SetupStageError {
            result: SetupResult::staged(
                SetupStage::Paired,
                SetupCommitted {
                    workspace_configured: true,
                    ..SetupCommitted::default()
                },
                SetupRecovery::RetryStart,
                "Initial sync did not complete. This folder's encrypted FeanorFS setup is saved.",
            ),
        };
        let rendered = format!("{staged}");
        assert!(rendered.contains("Initial sync did not complete"));
        // The human wording is presentation; the typed stage drives the tray.
        assert_eq!(staged.result.stage, SetupStage::Paired);
    }

    #[test]
    fn setup_result_json_round_trips_with_stable_stage_names() {
        let result = SetupResult::staged(
            SetupStage::ServiceInstalled,
            SetupCommitted {
                workspace_configured: true,
                initial_sync_completed: true,
                background_service_installed: true,
                ..SetupCommitted::default()
            },
            SetupRecovery::RetryTray,
            "system tray could not be installed",
        );
        let json = serde_json::to_string(&result).unwrap();
        let reparsed: SetupResult = serde_json::from_str(&json).unwrap();
        assert_eq!(reparsed, result);
        assert!(json.contains("\"stage\":\"service_installed\""));
        assert!(json.contains("\"recovery\":\"retry_tray\""));
        assert!(json.contains("\"retryable\":true"));
    }

    #[test]
    fn refreshed_hub_preserves_workspace_identity_and_e2ee_key() {
        let current = Config {
            server_url: "https://old.example".into(),
            workspace_id: "fsw1-existing".into(),
            encryption_password: Some("a".repeat(64)),
            server_password: Some("old-token".into()),
            tls_ca_pem: Some("old-public-ca".into()),
            format_version: 3,
            hub_local: false,
            relay: None,
            mesh: None,
        };
        let refreshed = config_with_refreshed_hub(
            &current,
            HubInvite {
                server_url: "https://new.example".into(),
                server_token: Some("new-token".into()),
                tls_ca_pem: Some("new-public-ca".into()),
                relay: None,
                mesh: None,
            },
        )
        .unwrap();

        assert_eq!(refreshed.workspace_id, current.workspace_id);
        assert_eq!(refreshed.encryption_password, current.encryption_password);
        assert_eq!(refreshed.format_version, current.format_version);
        assert_eq!(refreshed.server_url, "https://new.example");
        assert_eq!(refreshed.server_password.as_deref(), Some("new-token"));
        assert_eq!(refreshed.tls_ca_pem.as_deref(), Some("new-public-ca"));
    }

    #[test]
    fn refreshed_hub_rejects_plaintext_or_unauthenticated_invites() {
        let current = Config {
            server_url: "https://old.example".into(),
            workspace_id: "fsw1-existing".into(),
            encryption_password: Some("a".repeat(64)),
            server_password: Some("old-token".into()),
            tls_ca_pem: Some("old-public-ca".into()),
            format_version: 3,
            hub_local: false,
            relay: None,
            mesh: None,
        };

        assert!(config_with_refreshed_hub(
            &current,
            HubInvite {
                server_url: "http://new.example".into(),
                server_token: Some("new-token".into()),
                tls_ca_pem: None,
                relay: None,
                mesh: None,
            },
        )
        .is_err());
        assert!(config_with_refreshed_hub(
            &current,
            HubInvite {
                server_url: "https://new.example".into(),
                server_token: None,
                tls_ca_pem: None,
                relay: None,
                mesh: None,
            },
        )
        .is_err());
    }

    #[tokio::test]
    async fn refreshed_hub_authenticates_the_existing_opaque_head() {
        let data = tempfile::tempdir().unwrap();
        let listener = std::net::TcpListener::bind((std::net::Ipv4Addr::LOCALHOST, 0)).unwrap();
        let port = listener.local_addr().unwrap().port();
        drop(listener);

        let mut options = feanorfs_server::ServeOptions {
            data_dir: data.path().to_path_buf(),
            port,
            token: Some("replacement-token".into()),
            ..feanorfs_server::ServeOptions::default()
        };
        let identity = feanorfs_server::prepare_tls(&mut options).unwrap().unwrap();
        let ca = identity.public_ca_pem.unwrap();
        let server = tokio::spawn(feanorfs_server::run_http_server(options));
        let url = format!("https://127.0.0.1:{port}");
        let api = ApiClient::new_with_tls(&url, Some("replacement-token"), Some(&ca)).unwrap();

        let mut ready = false;
        for _ in 0..100 {
            if api.get_workspaces().await.is_ok() {
                ready = true;
                break;
            }
            tokio::time::sleep(std::time::Duration::from_millis(20)).await;
        }
        assert!(ready, "replacement TLS hub did not become ready");

        let workspace = "fsw1-existing";
        let snapshot = b"opaque snapshot";
        let snapshot_id = feanorfs_common::hash_bytes(snapshot);
        api.upload_object(workspace, &snapshot_id, snapshot.to_vec())
            .await
            .unwrap();
        api.upload_manifest(workspace, &snapshot_id, std::slice::from_ref(&snapshot_id))
            .await
            .unwrap();
        api.swap_head(workspace, None, &snapshot_id).await.unwrap();

        let refreshed = Config {
            server_url: url,
            workspace_id: workspace.into(),
            encryption_password: Some("a".repeat(64)),
            server_password: Some("replacement-token".into()),
            tls_ca_pem: Some(ca),
            format_version: 3,
            hub_local: false,
            relay: None,
            mesh: None,
        };
        authenticate_refreshed_hub(&refreshed).await.unwrap();

        let mut wrong_token = refreshed.clone();
        wrong_token.server_password = Some("wrong-token".into());
        assert!(authenticate_refreshed_hub(&wrong_token).await.is_err());

        let mut missing_workspace = refreshed;
        missing_workspace.workspace_id = "fsw1-missing".into();
        assert!(authenticate_refreshed_hub(&missing_workspace)
            .await
            .is_err());

        server.abort();
    }

    #[test]
    fn secret_invite_reader_accepts_one_trailing_newline() {
        for (input, expected) in [
            ("fnr1-abc\r\n", "fnr1-abc"),
            ("fnh1-abc\n", "fnh1-abc"),
            ("  fnp1-2345-6789-ABCD-EFGH  \n", "fnp1-2345-6789-ABCD-EFGH"),
        ] {
            let secret =
                read_secret_invite_from_reader(std::io::Cursor::new(input), "test").unwrap();
            assert_eq!(secret.as_str(), expected);
        }
    }

    #[test]
    fn secret_invite_reader_rejects_empty_input() {
        for input in ["", "\n", "\r\n", "   \n"] {
            let error =
                read_secret_invite_from_reader(std::io::Cursor::new(input), "test").unwrap_err();
            assert!(error.to_string().contains("is empty"), "{error}");
        }
    }

    #[test]
    fn secret_invite_reader_rejects_oversized_input() {
        let oversized = format!("fnr1-{}", "a".repeat(MAX_INVITE_INPUT_BYTES as usize));
        let error =
            read_secret_invite_from_reader(std::io::Cursor::new(oversized), "test").unwrap_err();
        assert!(
            error.to_string().contains("exceeds maximum length"),
            "{error}"
        );
    }

    #[test]
    fn secret_invite_reader_rejects_multiline_input() {
        for input in ["fnr1-abc\ndef\n", "fnr1-abc\rdef", "fnr1-abc\n\n"] {
            let error =
                read_secret_invite_from_reader(std::io::Cursor::new(input), "test").unwrap_err();
            assert!(error.to_string().contains("single line"), "{error}");
        }
    }

    #[test]
    fn secret_invite_reader_rejects_unknown_input_without_leaking_it() {
        let secret = "hunter2-not-an-invite";
        let error =
            read_secret_invite_from_reader(std::io::Cursor::new(secret), "test").unwrap_err();
        let message = error.to_string();
        assert!(message.contains("not a recognized"), "{message}");
        assert!(!message.contains(secret), "{message}");
    }

    #[cfg(unix)]
    #[test]
    fn secret_invite_file_follows_symlink() {
        use std::os::unix::fs::symlink;

        let dir = tempfile::tempdir().unwrap();
        let target = dir.path().join("feanorfs-invite");
        let link = dir.path().join("mounted-invite");
        std::fs::write(&target, b"fnr1-symlinked\r\n").unwrap();
        symlink(&target, &link).unwrap();

        let secret = read_secret_invite_file(&link).unwrap();
        assert_eq!(secret.as_str(), "fnr1-symlinked");
    }
}
