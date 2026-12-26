# FeanorFS product TODO

This is the only authoritative open-work list. Shipped work belongs in
`CHANGELOG.md`; remove completed or superseded items instead of retaining a
backlog history.

## Founder tasks

These require account ownership or representative human acceptance. Never
commit credentials or paste them into issues, logs, or chat.

### F1. Provide trusted desktop-signing access

- [ ] Add Developer ID Application/Installer and App Store Connect notarization
  credentials to GitHub Actions for the universal macOS `.dmg`/`.pkg`.
- [ ] Configure Azure Artifact Signing through GitHub OIDC for the Windows CLI,
  tray, and installer `.exe`.

Done when the fail-closed workflows publish notarized macOS and Authenticode
Windows products from one immutable tag. Unsigned GitHub releases must not be
presented as trusted macOS or Windows installers.

### F2. Accept onboarding on ordinary desktop sessions

Blocked on F1 for macOS and Windows.

- [ ] Install through the trusted `.dmg`, `.exe`, `.deb`, `.rpm`, and
  `.pkg.tar.zst` products as ordinary users; accept or report a reproducible
  defect in tray-first Start/Join/Not Now, login persistence, update behavior,
  and clean uninstall.
- [ ] Repeat the released Arch package and tray flow in a real CachyOS Wayland
  session. Automated SSH evidence from an i3/X11 session does not count.

Record only OS/version and secret-free acceptance or reproduction evidence.

### F4. Lock the GitHub release control plane

- [ ] Protect every tag accepted by the generated release workflow (not only
  `v*`): restrict creation to the release automation identity and prevent
  update/deletion, including by administrators.
- [ ] Protect the `prod` environment with required reviewers, release-only
  deployment policy, and no administrator bypass.
- [ ] Enable required Code Owner reviews through the repository branch rules for
  the release/distribution surfaces already mapped in `.github/CODEOWNERS`.

Done when GitHub's APIs report these controls enabled. This requires a distinct
release identity and an independent reviewer; repository code cannot create
either safely.

### F5. Decide format-v1 legacy decryption retirement

- [ ] Collect `feanorfs doctor --migration-report` from every real install you
  know of (it reports only aggregate format counts) and decide whether the v1
  XOR decrypt path and its migration fences can be removed.

Done when the decision and its evidence are recorded. Until then the legacy
path stays: removing it would make unmigrated v1 workspaces unreadable.

### F6. Repeat cross-machine routing on physical hardware

- [ ] From the physical Linux machine, `feanorfs agent send cap:ios-build`
  to the Mac's agent and check the Mac's `feanorfs status` Git-baseline
  warning with the two clones on different commits. A Linux container does
  not count.

## AI tasks

### AI-10. Finish confirmed review fixes and acceptance

Preserve pre-existing working-tree changes. Order: data preservation/locking,
rekey, lifecycle/transport, then contracts/release tooling. Revalidate findings
before editing; false positives and compatibility constraints need evidence.

- [ ] Finish Unix materialization backup-retry/durability fixes and broader
  recovery coverage, then run the broader verification.
- [ ] Complete locking/registry/access-log, server GC/waiter/durability, and
  lifecycle batches; collect independent review and exact test results.
- [ ] Finish compatibility acceptance for source-bound rekey publication,
  including the cancelled review of the local-drift tests. Only the legacy/v3
  crash-resume case after an uncertain CAS is covered, so do not claim broad
  local-drift safety. Older pre-publication journals without source binding
  fail closed and keep their keys for manual recovery; do not claim automatic
  compatibility.
- [ ] Complete contract/reducer review and compatibility handling, including
  the broader contract release review.
- [ ] Complete transport/embedded-hub fixes after interrupted agent execution.
- [ ] Finish independent review and native Windows cleanup/verification for
  bounded tray capture, including the interactive join pipes (`JoinCapture`).
- [ ] Run final formatting, Clippy, cross-crate tests, independent review, and
  cross-platform/native CI acceptance. Local macOS runs are not cross-platform
  release proof.

Done when every confirmed finding has executable acceptance evidence or an
explicit compatibility/platform blocker. Native Windows, Wayland, signing,
and cross-NAT field claims require their actual environments. Remove this
entry when its implementation and verification work is complete.

### AI-9. Complete the shared-workspace daily workflow

- [ ] Exercise the native conflict-resolution dialogs (tray **Review
  Resolutions…**) by hand. The automated two-agent journey does not cover them.

Done when native-dialog interaction has recorded evidence. Real multi-device
testing stays explicitly unverified until AI-1, AI-6, and AI-7 cover it.

### AI-1. Complete released-product installation acceptance

- [ ] Install the exact published products on macOS, CachyOS, and Windows.
  Verify matching versions, managed services, mDNS, `doctor`, and a bounded
  cross-machine sync while preserving the Mac workspaces as authoritative.

Done when the installed binaries have exact-release provenance and a
secret-free post-install record. Source builds, mounted installers, ad-hoc
signatures, and services executing from the development checkout do not count.

### AI-2. Mixed-version protocol peers on released products

- [ ] Exercise an older released product against a newer one (and vice versa)
  for `ffwork1` intents and `ffres1` assignment/result/answer profiles:
  unknown or malformed profiles must not create or alter typed protocol
  projection entries (observation cursors and bounded seen-ID bookkeeping may
  advance), and legacy unfingerprinted conflicts must stay manual-only. Use the
  installed products from AI-1.

Done when the two released versions converge on identical projections without
corruption, or a reproducible defect is recorded with OS/version evidence.

### AI-5. Verify portable workspace-state identity and retirement on CI

- [ ] Confirm the identity and retirement test matrix on the Linux and Windows
  CI runners before the next release.

Done when same-path replacement, relocation, adoption refusal, lease
contention, and tombstone cleanup pass on macOS, Linux, and Windows runners
with no split or retired live state.

### AI-6. Finish continuous-agent field verification

- [ ] Validate installed macOS, Windows, and Linux process ownership and
  shutdown: `agent run` final flush under each native installer, supervisor
  restart during active reconciliation, and duplicate-owner rejection from
  separate processes.
- [ ] Run a network-isolated two-active-agent soak with live feedback, a
  genuine conflict, explicit resolution, disconnection, and recovery,
  instrumented for zero lost updates and zero echo loops.
- [ ] Measure the small-file two-client LAN convergence target (p95 < 3 s,
  excluding backoff and conflict resolution) with the head-wait path active.

Done when the verification matrix in `docs/acceptance-evidence.md` passes on
installed products with no lost updates, automatic merge, unbounded
loop, plaintext regression, Git dependency, or false exactly-once execution
claim.

### AI-7. Mesh transport field hardening

Required before calling the direct path (`docs/mesh-transport.md`)
production-default on real networks:

- [ ] Restrict punch admission to workspace members once membership is
  queryable without new hub endpoints. Today any token holder may punch;
  bridged traffic still terminates at the token-authenticated hub.
- [ ] Two-machine cross-NAT punch soak with typed outcome stats from
  `mesh-state.json`.

Done when a two-machine cross-NAT transfer completes over the punched path
with recorded stats, no relay configured, and no secret-bearing surface added.

### AI-12. Windows dropped-connection upload retries

- [ ] Find out why a loopback connection the hub drops mid-upload surfaces on
  Windows as a reqwest read timeout (after `HTTP_READ_TIMEOUT`, 60 s) instead of
  a reset, so `connection_dropped` never retries it. Check whether a hub that
  answers 503 before reading the body makes Windows clients wait the same way.
- [ ] Re-enable `uploads_retry_a_dropped_connection_but_not_an_unreachable_hub`
  on Windows (its `cfg_attr(windows, ignore)` in `agent-core/src/api/tests.rs`)
  once `windows-latest` CI confirms `early_503` and reset timing.

Acceptance: the test passes on `windows-latest` without the ignore, and a
Windows client retries a dropped upload within the 11.15 s busy-retry bound.
