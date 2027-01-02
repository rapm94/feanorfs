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

### AI-10. Complete recovery and compatibility acceptance

- [ ] Repeat the macOS recovery suite on Linux and verify directory durability
  under interrupted restores and file/directory transitions. Obtain independent
  review of replacement races, locking, registry, access logs and hub durability.
- [ ] Exercise simultaneous local edits and competing publication during rekey
  on separate hosts. Confirm the local edit, journal and published candidate
  remain recoverable and a fresh client decrypts the accepted head.
- [ ] Verify interrupted transport and embedded-hub recovery, projection
  compatibility and Windows tray capture/descendant cleanup on native runners.
  Include independent review of GC, waiters and release acceptance.
- [ ] Exercise native conflict-answer dialogs by hand against superseded assignments and
  changed questions. Preserve the originally displayed generation.

Done when each confirmed finding has executable evidence or an explicit
platform or compatibility blocker in [acceptance evidence](docs/acceptance-evidence.md).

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
- [ ] Repeat the 32-worker disjoint workload under sustained load on
  independent hosts. Record elapsed time, verified tasks per hour, worker
  outcomes, missing edits and human interventions, including failed runs.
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
