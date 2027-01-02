//! Opt-in OS write-boundary confinement for `agent run`.
//!
//! This is defense in depth for an interactive agent command, not a security
//! boundary the rest of FeanorFS relies on: the child keeps normal read/execute
//! access and only loses permission to write outside the set the caller allows.
//!
//! Platform coverage:
//!
//! - macOS: a Seatbelt (SBPL) profile denied all `file-write*` operations and
//!   allows the agent worktree, the temp directories, and device nodes.
//! - Linux: a Landlock ruleset installed in `pre_exec` that handles only write
//!   rights, leaving read and execute unhandled.
//! - Everywhere else: refuse the request instead of launching unconfined.
//!
//! The module also owns the reusable right-bit helpers so their arithmetic is
//! unit-tested on every platform, including hosts without Landlock.

use anyhow::{bail, Context as _, Result};
use std::path::{Path, PathBuf};

/// Opt-in OS write-boundary confinement for one interactive agent command.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Default)]
pub enum AgentJailMode {
    /// Launch the command unconfined.
    #[default]
    None,
    /// Writes are limited to the agent worktree, temp directories, device
    /// nodes, and an optional shared build target directory.
    Worktree,
    /// No filesystem writes are allowed beyond the device nodes shells need.
    ReadOnly,
}

/// Options for [`super::run_agent_interactive_with_run_options`].
#[derive(Debug, Clone, Copy, Default)]
pub struct InteractiveRunOptions {
    pub ephemeral: bool,
    pub json: bool,
    pub verify: bool,
    pub jail: AgentJailMode,
}

/// Landlock `LANDLOCK_ACCESS_FS_WRITE_FILE`.
const LANDLOCK_ACCESS_FS_WRITE_FILE: u64 = 1 << 1;
/// Landlock `LANDLOCK_ACCESS_FS_REMOVE_DIR`.
const LANDLOCK_ACCESS_FS_REMOVE_DIR: u64 = 1 << 4;
/// Landlock `LANDLOCK_ACCESS_FS_REMOVE_FILE`.
const LANDLOCK_ACCESS_FS_REMOVE_FILE: u64 = 1 << 5;
/// Landlock `LANDLOCK_ACCESS_FS_MAKE_CHAR`.
const LANDLOCK_ACCESS_FS_MAKE_CHAR: u64 = 1 << 6;
/// Landlock `LANDLOCK_ACCESS_FS_MAKE_DIR`.
const LANDLOCK_ACCESS_FS_MAKE_DIR: u64 = 1 << 7;
/// Landlock `LANDLOCK_ACCESS_FS_MAKE_REG`.
const LANDLOCK_ACCESS_FS_MAKE_REG: u64 = 1 << 8;
/// Landlock `LANDLOCK_ACCESS_FS_MAKE_SOCK`.
const LANDLOCK_ACCESS_FS_MAKE_SOCK: u64 = 1 << 9;
/// Landlock `LANDLOCK_ACCESS_FS_MAKE_FIFO`.
const LANDLOCK_ACCESS_FS_MAKE_FIFO: u64 = 1 << 10;
/// Landlock `LANDLOCK_ACCESS_FS_MAKE_BLOCK`.
const LANDLOCK_ACCESS_FS_MAKE_BLOCK: u64 = 1 << 11;
/// Landlock `LANDLOCK_ACCESS_FS_MAKE_SYM`.
const LANDLOCK_ACCESS_FS_MAKE_SYM: u64 = 1 << 12;
/// Landlock `LANDLOCK_ACCESS_FS_REFER`, added in ABI v2.
const LANDLOCK_ACCESS_FS_REFER: u64 = 1 << 13;
/// Landlock `LANDLOCK_ACCESS_FS_TRUNCATE`, added in ABI v3.
const LANDLOCK_ACCESS_FS_TRUNCATE: u64 = 1 << 14;

/// Every write-class mutation right a v1 ruleset handles for a directory.
///
/// Read, execute, and `READ_DIR` stay unhandled so toolchains can keep reading
/// their inputs and executables. Newer ABI versions only add the rights the
/// kernel advertises through [`landlock_handled_write_rights`].
#[cfg_attr(not(target_os = "linux"), allow(dead_code))]
fn landlock_handled_write_rights(abi: u32) -> u64 {
    let mut rights = LANDLOCK_ACCESS_FS_WRITE_FILE
        | LANDLOCK_ACCESS_FS_REMOVE_DIR
        | LANDLOCK_ACCESS_FS_REMOVE_FILE
        | LANDLOCK_ACCESS_FS_MAKE_CHAR
        | LANDLOCK_ACCESS_FS_MAKE_DIR
        | LANDLOCK_ACCESS_FS_MAKE_REG
        | LANDLOCK_ACCESS_FS_MAKE_SOCK
        | LANDLOCK_ACCESS_FS_MAKE_FIFO
        | LANDLOCK_ACCESS_FS_MAKE_BLOCK
        | LANDLOCK_ACCESS_FS_MAKE_SYM;
    if abi >= 2 {
        rights |= LANDLOCK_ACCESS_FS_REFER;
    }
    if abi >= 3 {
        rights |= LANDLOCK_ACCESS_FS_TRUNCATE;
    }
    rights
}

/// Write-class rights valid for a single-file rule (`/dev/null`, `/dev/tty`).
#[cfg_attr(not(target_os = "linux"), allow(dead_code))]
fn landlock_file_write_rights(abi: u32) -> u64 {
    let mut rights = LANDLOCK_ACCESS_FS_WRITE_FILE;
    if abi >= 3 {
        rights |= LANDLOCK_ACCESS_FS_TRUNCATE;
    }
    rights
}

/// Builds the child command, confined when `mode` is not [`AgentJailMode::None`].
///
/// `agent_dir` is the agent worktree root as the caller knows it; the platform
/// implementation canonicalizes it and adds the raw form when the two differ.
pub(super) fn build_command(
    command: &[String],
    mode: AgentJailMode,
    agent_dir: &Path,
    shared_target_dir: Option<&Path>,
) -> Result<tokio::process::Command> {
    if command.is_empty() {
        bail!("agent run requires a command");
    }
    match mode {
        AgentJailMode::None => {
            let mut child = tokio::process::Command::new(&command[0]);
            child.args(&command[1..]);
            Ok(child)
        }
        AgentJailMode::Worktree | AgentJailMode::ReadOnly => {
            build_confined_command(command, mode, agent_dir, shared_target_dir)
        }
    }
}

/// Rejects path text that cannot appear verbatim inside an SBPL string literal.
///
/// Control characters, newlines, and NUL would let a crafted directory name
/// break out of the quoted literal, so the whole jail request fails closed.
#[cfg_attr(not(target_os = "macos"), allow(dead_code))]
fn validate_profile_path(path: &Path) -> Result<&str> {
    let text = path.to_str().with_context(|| {
        format!(
            "jail path '{}' is not valid UTF-8; OS write-boundary confinement cannot quote it",
            path.display()
        )
    })?;
    if let Some(byte) = text
        .bytes()
        .find(|byte| *byte == b'\0' || *byte == b'\n' || *byte == b'\r' || byte.is_ascii_control())
    {
        bail!(
            "jail path '{}' contains control byte 0x{byte:02x}; OS write-boundary confinement cannot quote it",
            path.display()
        );
    }
    Ok(text)
}

/// Escapes backslash and double quote for an SBPL string literal.
#[cfg_attr(not(target_os = "macos"), allow(dead_code))]
fn escape_sbpl(text: &str) -> String {
    let mut escaped = String::with_capacity(text.len());
    for character in text.chars() {
        match character {
            '\\' => escaped.push_str("\\\\"),
            '"' => escaped.push_str("\\\""),
            other => escaped.push(other),
        }
    }
    escaped
}

/// Canonical form of `path`, or the original when the path does not exist yet.
#[cfg_attr(not(target_os = "macos"), allow(dead_code))]
fn canonical_or_self(path: &Path) -> PathBuf {
    path.canonicalize().unwrap_or_else(|_| path.to_path_buf())
}

/// Adds `path` to `paths` in canonical form, deduplicating repeats.
#[cfg_attr(not(target_os = "macos"), allow(dead_code))]
fn push_unique(paths: &mut Vec<PathBuf>, path: PathBuf) {
    if !paths.contains(&path) {
        paths.push(path);
    }
}

/// Seatbelt profile for `mode`.
///
/// The profile always starts by allowing normal operation and then denying
/// every write, so only the explicitly granted paths remain writable.
#[cfg(target_os = "macos")]
pub(super) fn sandbox_profile(
    mode: AgentJailMode,
    agent_dir: &Path,
    temp_dir: &Path,
    shared_target_dir: Option<&Path>,
) -> Result<String> {
    let mut write_targets = Vec::new();
    if mode == AgentJailMode::Worktree {
        // Raw before canonical keeps the profile readable in tests.
        push_unique(&mut write_targets, agent_dir.to_path_buf());
        push_unique(&mut write_targets, canonical_or_self(agent_dir));
        push_unique(&mut write_targets, canonical_or_self(temp_dir));
        for shared in ["/private/tmp", "/tmp"] {
            let path = Path::new(shared);
            if path.exists() {
                push_unique(&mut write_targets, canonical_or_self(path));
            }
        }
        if let Some(shared_target_dir) = shared_target_dir {
            push_unique(&mut write_targets, canonical_or_self(shared_target_dir));
        }
    }

    let mut profile = String::from("(version 1)\n(allow default)\n(deny file-write*)\n");
    profile.push_str("(allow file-write*\n");
    for device in ["/dev/null", "/dev/tty", "/dev/ptmx", "/dev/dtracehelper"] {
        profile.push_str(&format!("  (literal \"{}\")\n", escape_sbpl(device)));
    }
    profile.push_str("  (subpath \"/dev/fd\")\n");
    for device in ["/dev/zero", "/dev/stdin", "/dev/stdout", "/dev/stderr"] {
        profile.push_str(&format!("  (literal \"{}\")\n", escape_sbpl(device)));
    }
    for path in &write_targets {
        let text = validate_profile_path(path)?;
        profile.push_str(&format!("  (subpath \"{}\")\n", escape_sbpl(text)));
    }
    profile.push_str(")\n");
    Ok(profile)
}

#[cfg(target_os = "macos")]
fn build_confined_command(
    command: &[String],
    mode: AgentJailMode,
    agent_dir: &Path,
    shared_target_dir: Option<&Path>,
) -> Result<tokio::process::Command> {
    const SANDBOX_EXEC: &str = "/usr/bin/sandbox-exec";
    if !Path::new(SANDBOX_EXEC).exists() {
        bail!(
            "OS write-boundary confinement needs {SANDBOX_EXEC}, which is not present; \
             refusing to launch the agent command unconfined"
        )
    }
    let profile = sandbox_profile(mode, agent_dir, &std::env::temp_dir(), shared_target_dir)?;
    let mut child = tokio::process::Command::new(SANDBOX_EXEC);
    child.args(["-p", &profile, "--", &command[0]]);
    child.args(&command[1..]);
    Ok(child)
}

#[cfg(target_os = "linux")]
fn build_confined_command(
    command: &[String],
    mode: AgentJailMode,
    agent_dir: &Path,
    shared_target_dir: Option<&Path>,
) -> Result<tokio::process::Command> {
    use std::os::unix::process::CommandExt as _;

    let plan = landlock::Plan::build(mode, agent_dir, shared_target_dir)?;
    let mut child = tokio::process::Command::new(&command[0]);
    child.args(&command[1..]);
    // `Plan::apply` performs only async-signal-safe syscalls and owns the
    // pre-allocated path strings, so `pre_exec` never allocates.
    unsafe {
        child.as_std_mut().pre_exec(move || plan.apply());
    }
    Ok(child)
}

#[cfg(not(any(target_os = "macos", target_os = "linux")))]
fn build_confined_command(
    _command: &[String],
    _mode: AgentJailMode,
    _agent_dir: &Path,
    _shared_target_dir: Option<&Path>,
) -> Result<tokio::process::Command> {
    bail!(
        "--jail / --readonly OS write-boundary confinement is supported only on \
         macOS (Seatbelt) and Linux (Landlock)"
    )
}

#[cfg(target_os = "linux")]
mod landlock {
    use super::*;
    use std::ffi::CString;
    use std::os::unix::ffi::OsStrExt as _;
    use std::ptr;

    const LANDLOCK_CREATE_RULESET_VERSION: u32 = 1;
    const LANDLOCK_RULE_PATH_BENEATH: i32 = 1;

    #[repr(C)]
    // `handled_access_fs` is read by the kernel, not by Rust code.
    #[allow(dead_code)]
    struct LandlockRulesetAttr {
        handled_access_fs: u64,
    }

    /// Must stay `packed`: the kernel header defines this layout without
    /// padding, and the kernel rejects a larger/misaligned struct.
    #[repr(C, packed)]
    // Both fields are read by the kernel, not by Rust code.
    #[allow(dead_code)]
    struct LandlockPathBeneathAttr {
        allowed_access: u64,
        parent_fd: i32,
    }

    #[derive(Clone, Copy)]
    enum Access {
        Directory,
        File,
    }

    struct Entry {
        path: CString,
        access: Access,
    }

    /// Paths and rights resolved before `fork`, so `pre_exec` only syscalls.
    pub(super) struct Plan {
        handled_access_fs: u64,
        file_access: u64,
        entries: Vec<Entry>,
    }

    fn abi_version() -> std::io::Result<u32> {
        // SAFETY: the version query takes a null ruleset pointer and a zero
        // size; it only inspects the requested flag.
        let abi = unsafe {
            libc::syscall(
                libc::SYS_landlock_create_ruleset,
                ptr::null::<libc::c_void>(),
                0usize,
                LANDLOCK_CREATE_RULESET_VERSION,
            )
        };
        if abi < 1 {
            return Err(std::io::Error::last_os_error());
        }
        Ok(abi as u32)
    }

    impl Plan {
        pub(super) fn build(
            mode: AgentJailMode,
            agent_dir: &Path,
            shared_target_dir: Option<&Path>,
        ) -> Result<Self> {
            let abi = abi_version().with_context(|| {
                "OS write-boundary confinement needs Landlock ABI v1 or newer; \
                 this kernel or its configuration does not provide it, so the \
                 agent command was not launched unconfined"
            })?;
            let handled_access_fs = landlock_handled_write_rights(abi);
            let file_access = landlock_file_write_rights(abi);
            let mut entries = Vec::new();

            if mode == AgentJailMode::Worktree {
                let mut directories = Vec::new();
                push_unique(&mut directories, agent_dir.to_path_buf());
                push_unique(&mut directories, canonical_or_self(agent_dir));
                push_unique(&mut directories, std::env::temp_dir());
                push_unique(&mut directories, canonical_or_self(&std::env::temp_dir()));
                for shared in ["/private/tmp", "/tmp"] {
                    let path = Path::new(shared);
                    if path.exists() {
                        push_unique(&mut directories, canonical_or_self(path));
                    }
                }
                if let Some(shared_target_dir) = shared_target_dir {
                    // The shared target directory usually appears on the first
                    // build; create it now so `pre_exec` can open it.
                    std::fs::create_dir_all(shared_target_dir).with_context(|| {
                        format!(
                            "create shared target directory '{}'",
                            shared_target_dir.display()
                        )
                    })?;
                    push_unique(&mut directories, canonical_or_self(shared_target_dir));
                }
                for directory in directories {
                    entries.push(Entry {
                        path: c_string(&directory)?,
                        access: Access::Directory,
                    });
                }
            }

            for device in ["/dev/null", "/dev/tty"] {
                let path = Path::new(device);
                if path.exists() {
                    entries.push(Entry {
                        path: c_string(path)?,
                        access: Access::File,
                    });
                }
            }

            Ok(Self {
                handled_access_fs,
                file_access,
                entries,
            })
        }

        /// Installs the ruleset in the forked child before `exec`.
        ///
        /// Only `prctl`, `open`, `close`, and the Landlock syscalls run here;
        /// every path was allocated by `build`, so this is async-signal-safe.
        pub(super) fn apply(&self) -> std::io::Result<()> {
            // SAFETY: the plan owns valid C strings for the life of the call
            // and every syscall uses pointer/size pairs it constructed.
            unsafe {
                if libc::prctl(libc::PR_SET_NO_NEW_PRIVS, 1, 0, 0, 0) != 0 {
                    return Err(std::io::Error::last_os_error());
                }
                let attr = LandlockRulesetAttr {
                    handled_access_fs: self.handled_access_fs,
                };
                let ruleset_fd = libc::syscall(
                    libc::SYS_landlock_create_ruleset,
                    ptr::addr_of!(attr),
                    std::mem::size_of::<LandlockRulesetAttr>(),
                    0u32,
                ) as libc::c_int;
                if ruleset_fd < 0 {
                    return Err(std::io::Error::last_os_error());
                }
                for entry in &self.entries {
                    // O_PATH opens directories and devices without read
                    // permission, and O_CLOEXEC keeps the descriptor out of
                    // the final command.
                    let parent_fd = libc::open(entry.path.as_ptr(), libc::O_PATH | libc::O_CLOEXEC);
                    if parent_fd < 0 {
                        let error = std::io::Error::last_os_error();
                        libc::close(ruleset_fd);
                        return Err(error);
                    }
                    let allowed_access = match entry.access {
                        Access::Directory => self.handled_access_fs,
                        Access::File => self.file_access,
                    };
                    let rule = LandlockPathBeneathAttr {
                        allowed_access,
                        parent_fd,
                    };
                    let added = libc::syscall(
                        libc::SYS_landlock_add_rule,
                        ruleset_fd,
                        LANDLOCK_RULE_PATH_BENEATH,
                        ptr::addr_of!(rule),
                        0u32,
                    );
                    if added != 0 {
                        let error = std::io::Error::last_os_error();
                        libc::close(parent_fd);
                        libc::close(ruleset_fd);
                        return Err(error);
                    }
                    libc::close(parent_fd);
                }
                let restricted = libc::syscall(libc::SYS_landlock_restrict_self, ruleset_fd, 0u32);
                let error = std::io::Error::last_os_error();
                libc::close(ruleset_fd);
                if restricted != 0 {
                    return Err(error);
                }
                Ok(())
            }
        }
    }

    fn c_string(path: &Path) -> Result<CString> {
        CString::new(path.as_os_str().as_bytes()).with_context(|| {
            format!(
                "jail path '{}' contains a NUL byte and cannot be opened",
                path.display()
            )
        })
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn handled_rights_start_with_every_v1_write_class() {
        let v1 = landlock_handled_write_rights(1);
        for bit in [
            LANDLOCK_ACCESS_FS_WRITE_FILE,
            LANDLOCK_ACCESS_FS_REMOVE_DIR,
            LANDLOCK_ACCESS_FS_REMOVE_FILE,
            LANDLOCK_ACCESS_FS_MAKE_CHAR,
            LANDLOCK_ACCESS_FS_MAKE_DIR,
            LANDLOCK_ACCESS_FS_MAKE_REG,
            LANDLOCK_ACCESS_FS_MAKE_SOCK,
            LANDLOCK_ACCESS_FS_MAKE_FIFO,
            LANDLOCK_ACCESS_FS_MAKE_BLOCK,
            LANDLOCK_ACCESS_FS_MAKE_SYM,
        ] {
            assert_ne!(v1 & bit, 0, "v1 must handle write right {bit:#x}");
        }
        assert_eq!(v1 & LANDLOCK_ACCESS_FS_REFER, 0);
        assert_eq!(v1 & LANDLOCK_ACCESS_FS_TRUNCATE, 0);
        // Read, execute, and READ_DIR stay unhandled by design.
        for bit in [1u64 << 0, 1 << 2, 1 << 3] {
            assert_eq!(v1 & bit, 0, "read/execute right {bit:#x} must stay free");
        }
    }

    #[test]
    fn newer_abis_add_only_refer_and_truncate() {
        let v1 = landlock_handled_write_rights(1);
        let v2 = landlock_handled_write_rights(2);
        let v3 = landlock_handled_write_rights(3);
        assert_eq!(v2, v1 | LANDLOCK_ACCESS_FS_REFER);
        assert_eq!(v3, v2 | LANDLOCK_ACCESS_FS_TRUNCATE);
    }

    #[test]
    fn file_rights_never_include_directory_or_refer_bits() {
        assert_eq!(landlock_file_write_rights(1), LANDLOCK_ACCESS_FS_WRITE_FILE);
        assert_eq!(landlock_file_write_rights(2), LANDLOCK_ACCESS_FS_WRITE_FILE);
        assert_eq!(
            landlock_file_write_rights(3),
            LANDLOCK_ACCESS_FS_WRITE_FILE | LANDLOCK_ACCESS_FS_TRUNCATE
        );
        for abi in 1..=6 {
            assert_eq!(
                landlock_file_write_rights(abi)
                    & (LANDLOCK_ACCESS_FS_REMOVE_FILE | LANDLOCK_ACCESS_FS_REFER),
                0
            );
        }
    }

    #[test]
    fn sbpl_escaping_covers_backslash_and_quote() {
        assert_eq!(escape_sbpl("/plain/path"), "/plain/path");
        assert_eq!(escape_sbpl("/a\"b"), "/a\\\"b");
        assert_eq!(escape_sbpl("/a\\b"), "/a\\\\b");
        assert_eq!(escape_sbpl("\\\""), "\\\\\\\"");
    }

    #[test]
    fn profile_paths_reject_control_bytes() {
        assert!(validate_profile_path(Path::new("/ok/path")).is_ok());
        for bad in ["/bad\npath", "/bad\rpath", "/bad\tpath", "/bad\u{7f}path"] {
            assert!(
                validate_profile_path(Path::new(bad)).is_err(),
                "{bad:?} must be refused"
            );
        }
    }

    #[cfg(target_os = "macos")]
    #[test]
    fn worktree_profile_allows_the_worktree_and_shared_target() {
        let profile = sandbox_profile(
            AgentJailMode::Worktree,
            Path::new("/worktrees/agent-a"),
            Path::new("/var/folders/example/T"),
            Some(Path::new("/workspace/target")),
        )
        .unwrap();
        assert!(profile.starts_with("(version 1)\n(allow default)\n(deny file-write*)\n"));
        assert!(profile.contains("(subpath \"/worktrees/agent-a\")"));
        assert!(profile.contains("(subpath \"/var/folders/example/T\")"));
        assert!(profile.contains("(subpath \"/workspace/target\")"));
        assert!(profile.contains("(literal \"/dev/null\")"));
        assert!(profile.contains("(subpath \"/dev/fd\")"));
    }

    #[cfg(target_os = "macos")]
    #[test]
    fn readonly_profile_allows_only_devices() {
        let profile = sandbox_profile(
            AgentJailMode::ReadOnly,
            Path::new("/worktrees/agent-a"),
            Path::new("/var/folders/example/T"),
            Some(Path::new("/workspace/target")),
        )
        .unwrap();
        assert!(profile.starts_with("(version 1)\n(allow default)\n(deny file-write*)\n"));
        assert!(!profile.contains("/worktrees/agent-a"));
        assert!(!profile.contains("example/T"));
        assert!(!profile.contains("/workspace/target"));
        assert!(profile.contains("(literal \"/dev/null\")"));
    }

    #[cfg(target_os = "macos")]
    #[test]
    fn worktree_profile_omits_shared_target_when_absent() {
        let profile = sandbox_profile(
            AgentJailMode::Worktree,
            Path::new("/worktrees/agent-a"),
            Path::new("/var/folders/example/T"),
            None,
        )
        .unwrap();
        assert!(!profile.contains("/workspace"));
        let readonly = sandbox_profile(
            AgentJailMode::ReadOnly,
            Path::new("/worktrees/agent-a"),
            Path::new("/var/folders/example/T"),
            None,
        )
        .unwrap();
        assert!(!readonly.contains("agent-a"));
    }

    #[test]
    fn none_mode_builds_the_plain_command() {
        let command = vec!["/bin/echo".to_string(), "hello".to_string()];
        let built = build_command(
            &command,
            AgentJailMode::None,
            Path::new("/worktrees/agent-a"),
            None,
        )
        .unwrap();
        let debug = format!("{built:?}");
        assert!(debug.contains("/bin/echo"));
        assert!(debug.contains("hello"));
    }
}
