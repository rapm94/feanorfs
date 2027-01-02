# FeanorFS

[![CI](https://github.com/rapm94/feanorfs/actions/workflows/ci.yml/badge.svg)](https://github.com/rapm94/feanorfs/actions/workflows/ci.yml)
[![Security](https://github.com/rapm94/feanorfs/actions/workflows/security.yml/badge.svg)](https://github.com/rapm94/feanorfs/actions/workflows/security.yml)
[![Release](https://github.com/rapm94/feanorfs/actions/workflows/release.yml/badge.svg)](https://github.com/rapm94/feanorfs/actions/workflows/release.yml)

> **An encrypted, self-hosted workspace for developers and coding agents.**

FeanorFS keeps a working folder, uncommitted and gitignored files included, mirrored across your computers, and gives coding agents their own copies of it to work in. It is for developers who work on more than one machine or run several agents on one project. The hub in the middle stores only encrypted data. FeanorFS is pre-1.0.

**The hub must be on and reachable for your computers to sync.** By default it runs on the first computer you set up, so when that one sleeps, syncing stops until it wakes. Run the hub on an always-on machine if you have one ([dedicated server](docs/usage.md#dedicated-server-and-advanced-self-hosting)).

## Quick start

For two computers on the same network.

### 1. Install on both

**Linux** (x86-64, ARM64). Installs the CLI and tray and asks for administrator access:

```bash
curl --proto '=https' --tlsv1.2 -LsSf \
  https://raw.githubusercontent.com/rapm94/feanorfs/main/scripts/install.sh | sh
```

**macOS** has no released app or installer yet ([details](#macos-app-not-released-yet)), so build [from source](#from-source) with Rust 1.100.1 or later:

```bash
git clone https://github.com/rapm94/feanorfs.git
cd feanorfs
cargo install --locked --path client
```

**Windows** has no installer yet: use the [CLI zip](#windows-installer-not-released-yet).

### 2. First computer

```bash
cd ~/projects/my-app
feanorfs start   # private encrypted hub, first sync, background sync at login
feanorfs pair    # prints a single-use fnp1-… code, valid for 5 minutes
```

Leave `pair` running until the other computer has joined. This computer now hosts the hub.

### 3. Second computer

```bash
feanorfs start fnp1-... ~/projects/my-app
```

The folder can be new, empty, or an existing clone of the same repository. If it holds files the mirror lacks, or files that differ, FeanorFS shows the plan and waits for you to type `JOIN`. After that, edit on either computer and the change appears on the other. `feanorfs status` shows any difference.

In the desktop tray the same steps are **Start Mirroring a Folder…**, **Pair Another Computer…**, and **Join Another Computer…**. Computers on different networks need a [relay you host yourself](docs/usage.md#off-lan-pairing-and-private-hub-transport).

### Stop

```bash
feanorfs stop ~/projects/my-app   # on each computer you want to stop
```

This ends automatic sync only. Your files, encrypted setup, hub data, and remote snapshots stay, and running `feanorfs start` in the folder resumes. `feanorfs folders` lists what a computer mirrors.

## Working with agents

From a mirrored folder, run a trusted tool in a named worktree. Enable automatic approval of non-overlapping claims only on the machine you choose to coordinate.

```bash
feanorfs agent coordinate --enable
feanorfs agent run worker -- cargo fmt --all
feanorfs --json agent run check --verify -- cargo test --locked
feanorfs status
```

`completed` means the command succeeded and reconciliation finished. `verified` also requires a passing check on the pinned snapshot's selected inputs. Credential-like filenames are excluded from checks. The command still runs as your OS user. For pending or uncertain work, inspect `feanorfs agent next --for worker` before retrying. [Remote checks and recovery](docs/remote-offload.md).

From a trusted mirror, run `feanorfs agent runner init NAME` on each machine to start a worker without Python. Add `--opencode` to allow paid OpenCode Go drafts for new files. To let the remote model read and edit an existing file in a private copy, also pass `--edit-path src/parser.rs` for the reviewed version. Review changes locally with `feanorfs agent review ID` before applying them. [Two-machine walkthrough](eval/README.md#shared-worker-pool).

For shared work, run `feanorfs agent workers` to discover available tasks and coding profiles. Submit once with `feanorfs agent queue <task> --wait 120`. Add `--to`, `--require`, `--harness`, `--coding-agent` or `--model` to narrow the match. Follow the [worker setup guide](docs/remote-offload.md#shared-queue).

To develop FeanorFS itself, use the [isolated source trial](eval/README.md#develop-feanorfs-with-feanorfs). It checks the source transfer before launching agents and keeps their output separate for review.

## Scope and Git

FeanorFS is **not version control**: no staging, branches, tags, rebase, or merge UI. Its bounded snapshot log is for recovery and undo. Keep using Git for history:

```text
working tree = local Git baseline + shared FeanorFS WIP
```

Each computer keeps a normal Git clone. A tracked file edited on one shows as modified on all of them: that is the shared work in progress, not corruption. FeanorFS never writes or syncs `.git`/`.jj`, never runs Git commands, and never stages, commits, resets, or merges. It only reads `.git/HEAD` and the ref it names, so `feanorfs status` can warn when clones are on different commits. To publish, commit on one computer and advance the others ([Git across machines](docs/usage.md#git-across-machines)).

It syncs what is on disk, **including gitignored and untracked files such as `.env`** (encrypted). It skips `.git/`, `.jj/`, and legacy FeanorFS metadata, leaves out build trees such as `target/` and `node_modules/` by default, and adds no file to your project. Exclude more with `feanorfs ignore <pattern>` ([sync scope](docs/sync-scope.md)).

## Features

- **Background sync.** `start` once and it resumes at login; `stop` reverses that without touching your files.
- **End-to-end encryption.** File contents, names, and folder layout are encrypted before they leave your computer.
- **No silent merges.** Concurrent edits become conflicts, with every version kept for you to choose with `feanorfs conflicts`.
- **Undo and recovery.** `feanorfs log` lists earlier snapshots and `undo` restores one; `recovery export` saves an encrypted way back into a workspace.
- **Health checks.** `feanorfs overview` and `doctor` show what is running and what is broken; the tray (released for Linux) runs the same health check without a terminal.
- **Agent workspaces.** `feanorfs agent run worker -- <command>` creates or reuses a private copy and reconciles edits. `feanorfs status` shows local activity. [Agent guide](docs/usage.md#agent--isolated-workspace-copies).
- **Agent coordination.** Claim, work, integrator, resolution, guard, and capabilities, through the CLI, MCP, and Rust crate. `feanorfs agent --help` shows the everyday commands and names the advanced ones ([guide](docs/agent-communication.md)).
- **Linked repositories.** `feanorfs peer` and `fleet` let you or an agent list, search, and read other workspaces without checking them out ([peers and fleets](docs/usage.md#cross-repo-peers-and-fleets)).

## Installation

One binary, `feanorfs`, is both the sync client and the hub (`feanorfs serve`).

### Linux (no Rust required)

The `install.sh` command in the [Quick start](#1-install-on-both) supports x86-64 and ARM64. It installs a checksummed `.deb` (Debian/Ubuntu), `.rpm` (Fedora/RHEL), or `.pkg.tar.zst` (Arch/Manjaro), so your package manager pulls in the tray's desktop dependencies. Other distributions, and custom install prefixes, get a checksummed tar bundle. CI install-tests the native packages on Debian 13, Fedora 44, and Arch Linux. If an authenticated `gh` CLI is present, the script also verifies the GitHub build attestation.

### macOS (app not released yet)

The signed disk image (`FeanorFS-macOS.dmg`) with the menu-bar app and its installer script (`feanorfs-macos-installer.sh`) are **not released**: the first notarized release is waiting on Apple signing credentials ([TODO.md](TODO.md), F1). Until then `install.sh` stops with an error on macOS.

Build [from source](#from-source) instead. The CLI alone is also on [GitHub Releases](https://github.com/rapm94/feanorfs/releases), not notarized by Apple.

### Windows (installer not released yet)

The signed installer (`FeanorFS-windows-x86_64-setup.exe`) and its PowerShell wrapper (`feanorfs-windows-installer.ps1`) are **not released**: the first Authenticode-signed release is waiting on signing credentials ([TODO.md](TODO.md), F1).

The CLI alone is released. Download [feanorfs-client-x86_64-pc-windows-msvc.zip](https://github.com/rapm94/feanorfs/releases/latest/download/feanorfs-client-x86_64-pc-windows-msvc.zip) (not code-signed), put `feanorfs.exe` on your `PATH`, and run `feanorfs start`. Building [from source](#from-source) also works.

### From source

Needs Rust 1.100 (`1.100.1`) or later. The [Quick start commands](#1-install-on-both) install the CLI, without the tray. To build without installing, run `cargo build --release -p feanorfs-client` in the clone; the binary is `target/release/feanorfs`.

### Release downloads, containers, and SDKs

- [GitHub Releases](https://github.com/rapm94/feanorfs/releases) has the Linux packages and CLI-only archives. Check a download with `gh attestation verify <artifact> --repo rapm94/feanorfs` ([verification guide](SECURITY.md#verifying-release-artifacts)).
- Containers and headless hosts need no tray or login manager: [docs/containers.md](docs/containers.md) and [examples/containers/](examples/containers/README.md).
- The Node package `@feanorfs/agent` (not published to npm; build it from [bindings/ts/](bindings/ts/README.md)) and the `feanorfs-ffi` C ABI expose core sync and agent-workspace operations only. Coordination is available through the CLI, MCP, and the Rust crate.
- The self-hosted relay image is `ghcr.io/rapm94/feanorfs-relay:<version>` ([deploy the relay](docs/deploy-relay.md)). There is no default hosted relay.

## Architecture

One binary hides the normal sync-client and private-hub lifecycle behind `start`. `feanorfs serve` remains available for [dedicated servers and custom deployments](docs/usage.md#dedicated-server-and-advanced-self-hosting). `start --local` uses a non-portable in-process hub.

```
┌─────────────────────────────────────────────────────────────┐
│  feanorfs (single install)                                  │
│  ┌─────────────┐    native TLS       ┌──────────────────┐  │
│  │ sync client │ ──────────────────▶ │ managed private │  │
│  │ start/sync  │                    │ hub + SQLite    │  │
│  └─────────────┘                    └──────────────────┘  │
│       │ ~/.feanorfs/workspaces/<opaque-id>/                 │
│       └── local mode: hub_state.json + blobs/               │
└───────┼─────────────────────────────────────────────────────┘
        │ encrypted objects + compare-and-swap head
        ▼
   (remote hub or embedded LocalHub)
```

The hub keeps Blake3-addressed encrypted blobs and compare-and-swap workspace heads. Crate layout and internals are described in [AGENTS.md](AGENTS.md) and the per-crate `AGENTS.md` files.

## Security

- **Encryption is always on.** ChaCha20-Poly1305 with per-file keys derived from the workspace key and path. A 256-bit key is generated for you, and every computer in a workspace shares it.
- **The hub authenticates clients** with a generated bearer token over native TLS, using its own private CA or your certificate. `--allow-open` is for development; `--allow-http` is for development or behind your own TLS proxy.
- **Pairing codes are single-use** and expire after five minutes. The invite travels encrypted between the two computers (SPAKE2).
- **Keys and tokens** live in the OS credential store when one is available, otherwise in a private file (including macOS source builds). Treat your user account as part of the trust boundary.
- **Recovery kits.** `feanorfs recovery export <file>` writes a passphrase-encrypted access kit. Keep the kit and passphrase apart. It holds access, not file data, so the hub must still have that.
- **Lost or stolen computer?** [Cut it off](docs/usage.md#remove-a-lost-or-stolen-computer) by replacing the hub token and the encryption key. Secrets already on it, such as `.env`, must be revoked where they were issued.

Limits:

- The hub cannot read contents or (format v3) names, but it sees ciphertext sizes, object counts, repeated blobs, and access timing.
- Agent workspaces are data isolation, **not process sandboxing**. `agent run --jail` / `--readonly` only confine writes (macOS Seatbelt, Linux Landlock).
- Conflicts are never auto-merged.
- FeanorFS is pre-1.0. Format-v1 workspaces still decrypt legacy XOR blobs; run `feanorfs migrate`.

Full analysis: [threat model](docs/threat-model.md). To report a vulnerability, see [SECURITY.md](SECURITY.md).

## More documentation

- [Usage and CLI reference](docs/usage.md)
- [Agent coordination](docs/agent-communication.md) and [agent JSON API](docs/agent-api.md)
- [Sync scope](docs/sync-scope.md), [containers](docs/containers.md), [relay deployment](docs/deploy-relay.md), [mesh transport](docs/mesh-transport.md)
- [Threat model](docs/threat-model.md) and [security policy](SECURITY.md)
- [Agent loop demo](scripts/demo-agent-loop.sh)
- [Contributing](CONTRIBUTING.md), [changelog](CHANGELOG.md), and [open work](TODO.md)

## License

[MIT](LICENSE) © 2026 Raul Puigbó
