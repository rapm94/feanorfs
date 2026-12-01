# Release and product automation

## Purpose

Own platform installers, native package assembly, and executable product smoke
tests used by local verification and GitHub release workflows.

## Ownership

- `install.sh`, `install-macos.sh`, and `install.ps1` — public platform-aware installers; Windows automation verifies and delegates only to the canonical native setup EXE.
- `package-macos.sh`, `package-linux.sh`, `linux-package.nfpm.yaml`, and `windows-installer.iss` — exact native desktop installer assembly and metadata (`windows-installer.iss` edits user `PATH` by exact normalized `;`-delimited segments via `NormalizePathSegment`, never substring `StringChangeEx`).
- `update-release-product-state.sh`, `check-release-readiness.sh`, `release-plz-cargo.sh`, and `test-release-plz-cargo.sh` — deterministic product-change carrier, pre-tag Cargo/Node/changelog/tag/installer/artifact agreement gate, and locked single-crate historical release adapter plus its hermetic test.
- `test-release-workflow-policy.sh` — static contract for the cargo-dist reusable jobs, exact staged-asset barrier, optional signing gates, unsigned release guard/no-clobber/1.100.1 pin, Windows installer PATH invariant, Windows smoke-before-attest ordering, and one-time announcement ordering.
- `release-evidence.sh` and `test-release-evidence.sh` — exact tag/release/SHA/version evidence plus its offline input, success-output, and mismatch contract test.
- `smoke-macos-product.sh`, `smoke-macos-keychain.sh`, `smoke-linux-packages.sh`, `smoke-windows-installer.ps1`, and `smoke-windows-product.ps1` — installed-product lifecycle, signed-credential, clean-distribution, and native-installer proof.
- `smoke-relay-container.sh` — hardened opaque-relay image proof.
- `test-install-routing.sh` and `test-install-routing.ps1` — fail-closed installer routing tests.
- `smoke-test.sh` and `demo-agent-loop.sh` — source-product and agent SDK demonstrations; `smoke-test.sh` is wired into CI as the non-PR `source-smoke` job and requires a valid 64-lowercase-hex E2EE test key (v3 rejects human passphrases).
- `smoke-upgrade.sh` — source-level previous-release state-compatibility smoke: create with old CLI bytes, replace the same CLI path, resume with current bytes, and assert identity/encrypted-config/files/reachable-history preservation plus E2EE readability. It deliberately does not claim worker restart coverage and remains partial AI-1 evidence, not the required native installed-product hub/worker/tray/login-job matrix (wired into CI as the non-PR `upgrade-smoke` job).

## Local Contracts

- A listed desktop artifact must pass checksum, payload, architecture, signature/attestation, and platform-specific validation. Verification failure never falls back to a weaker product. On Linux, `install.sh` verifies the GitHub build attestation automatically when an authenticated `gh` CLI is available.
- Package scripts emit only the documented CLI, tray, launcher/icon, license, and README payloads. Keep native dependency metadata synchronized with the tray implementation. The Linux tray must have no `libxdo` dependency because the app uses no predefined editing actions and Debian/Arch publish incompatible SONAMEs.
- `smoke-linux-packages.sh` mounts only the exact package read-only into digest-pinned Debian/Fedora images on both architectures and official Arch on x86-64, requires normal dependency resolution, creates an idle format-v3 encrypted workspace, and proves the tray remains alive under Xvfb/D-Bus. Official Arch has no ARM64 container; that leg combines exact Arch metadata/payload verification with native ARM64 execution in Debian/Fedora. Docker is the CI default; Podman is equivalent.
- Product smoke tests use isolated homes/data, clean up services/processes on every exit, and never print or place credentials, recovery passphrases, pairing capabilities, invites, routes, or private keys in argv/environment/logs.
- Product-smoke failure diagnostics must remain bounded and redact capability
  shapes plus 64-hex secrets/hashes before writing CI output.
- macOS product smoke launches the packaged tray from an isolated unconfigured working directory with `--first-run` and samples its main thread; success requires the native `CFUserNotificationDisplayAlert` start-or-join choice, not merely a tray process that stayed alive.
- Product smokes read and validate the automatic hub's persisted `listen-port`; never assume a fresh hub must own 3030 or place the selected port in service arguments.
- Windows product smoke requires real Credential Manager references, verifies global/workspace JSON redaction plus background reload, and deletes only its exact random credential targets during cleanup; never leave CI credentials orphaned.
- `smoke-windows-product.ps1 -HeadlessRunner` still requires the supervisor, hub, and workspace watcher to run and validates the tray task's exact action plus `InteractiveToken` principal, but accepts the tray task settling `Ready` when no interactive desktop exists. Use this mode only for hosted CI and trusted release gates; omit it for the separate manual interactive tray runtime proof.
- Downloaded tools and release artifacts use HTTPS, fail on transport errors, and are checksum- or signature-pinned before execution. PowerShell must require a canonical stable tag, the canonical setup EXE plus checksum, valid Authenticode, setup ProductVersion and installed CLI version equal to that tag, and (when `FEANORFS_WINDOWS_SIGNER_SUBJECTS` is configured) an exact approved certificate subject before execution; it never downloads or invokes a legacy installer script.
- Verified desktop installers hand an interactive user directly to the tray after installation. Launch only the exact installed tray with the public, non-secret `--first-run` hint after all checksum, signature, architecture, and payload checks succeed; never launch a CLI-only fallback or failed artifact. When no workspace resolves, the tray presents its native start-or-join choice and delegates the result to existing menu actions. Root/headless sessions and `FEANORFS_NO_LAUNCH=1` must remain noninteractive and print the terminal setup path. A tray launch failure must not roll back an otherwise verified installation.
- Native Linux installation verifies the tray's complete `ldd` result and rejects any `libxdo` ABI before launch. It gives distro-specific dependency repair, backs up superseded `~/.local/bin/feanorfs{,-tray}` files only after the native package succeeds, and invokes hidden `service refresh-installation` so existing hub/workspace/tray login jobs select the new executable identities.
- `update-release-product-state.sh` hashes only tracked product implementation/automation paths and excludes its carrier file. Release automation commits a changed digest onto the release branch so external client/tray/installer/workflow changes select the common release package without a manual version edit. `check-release-readiness.sh` must pass only for the versioned, CI-tested pre-tag commit.

## Work Guidance

- Keep Unix scripts POSIX `sh` unless an existing macOS-only workflow requires Bash.
- Keep PowerShell installers non-interactive by default and fail closed on Authenticode or checksum errors.
- Prefer mainstream package managers and native service/UI facilities over custom installers or supervisors.

## Verification

- `sh scripts/test-acceptance-matrix.sh` — proves the local acceptance matrix exits nonzero on check failures while reporting required field work as skipped; the matrix itself also runs the Git workflow recipe.
- `sh scripts/test-git-workflow.sh` — executes the publication guard extracted from `docs/usage.md` in disposable local clones; checks staging/WIP/divergence refusal, file-preserving advancement, and independent worktree indexes. No FeanorFS runtime or cross-machine claims.
- `shellcheck scripts/*.sh`
- `scripts/test-install-routing.sh`
- `scripts/smoke-upgrade.sh OLD_BIN NEW_BIN` (CI: `upgrade-smoke` job builds the previous release tag as OLD_BIN)
- `scripts/test-install-routing.ps1` on Windows
- `scripts/smoke-linux-packages.sh FEANORFS_DEB FEANORFS_RPM FEANORFS_ARCH_PACKAGE` on a Docker/Podman host
- `scripts/smoke-windows-installer.ps1 SETUP_EXE FEANORFS_BIN FEANORFS_TRAY_BIN` on Windows; add `-RequireAuthenticode` for publication
- `scripts/smoke-windows-product.ps1 FEANORFS_BIN FEANORFS_TRAY_BIN` on Windows; add `-RequireAuthenticode` for publishable binaries
- Platform-specific macOS and relay smoke commands documented in `.github/AGENTS.md`

## Child DOX Index

No child directories require separate contracts.
