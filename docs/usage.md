# Usage

Full reference for the FeanorFS CLI (`feanorfs`) — one binary for sync client
and blob hub (`feanorfs serve`).

## Install

On Linux, use the platform-aware installer:

```bash
curl --proto '=https' --tlsv1.2 -LsSf \
  https://raw.githubusercontent.com/rapm94/feanorfs/main/scripts/install.sh | sh
```

On x86-64 or ARM64 it prefers a checksummed native `.deb` for Debian/Ubuntu or
`.rpm` for Fedora/RHEL, letting `apt`, `dnf`, or `yum` resolve the tray
dependencies. The installer verifies package identity and architecture and
rejects embedded install scripts. A checked tar bundle is retained for custom
install prefixes. If a release has no desktop product for your platform, the
installer stops with an error and installs nothing.

**macOS** has no released package yet, so the same installer stops there. Build
[from source](../README.md#from-source).

**Windows** has no released desktop installer yet. Use the CLI-only
`feanorfs-client-x86_64-pc-windows-msvc.zip` from
[GitHub Releases](https://github.com/rapm94/feanorfs/releases/latest), or build
from source.

Desktop products install the CLI and tray together. After verification succeeds, an interactive desktop install opens
the tray with equal native choices to **Start Mirroring a Folder…**, **Join
Another Computer…**, or continue later. Both setup paths reuse the existing
secure tray actions without opening Terminal. Existing workspaces never
re-prompt. Root/headless sessions and
`FEANORFS_NO_LAUNCH=1` skip launch and print the CLI setup command instead.
The tray delegates its folder picker to the same `feanorfs start` engine.

## Normal setup

On the first computer, install FeanorFS, choose **Start Mirroring a Folder…**,
and select the project. On another computer, choose **Join Another
Computer…**, paste the one-time capability, and select the destination folder.
The tray delegates both flows to the same secure CLI engine.
When something is unhealthy, choose **Check System Health…**. The tray reads
only check names and statuses from `feanorfs --json doctor`, maps them to
generic human labels, and discards diagnostic messages that may contain local
workspace identifiers or endpoints. **Repair Mirroring** is explicit and
delegates to the existing `feanorfs start -- <folder>` lifecycle; it reuses the
workspace's encryption and conflict safeguards while normal synchronization
and service repair remain CLI-owned.

With no saved workspace or hub, `start` creates a private network hub in
`~/.feanorfs/hub-data`, enables native TLS and bearer authentication, installs
the hub and workspace watcher as per-user login services, performs the initial
sync, and registers the desktop tray when installed. Use **Pair Another
Computer…** in the tray to display the one-time code in a native dialog without
opening Terminal (or run `feanorfs pair`). On the other computer choose **Join
Another Computer…**, paste the code, and select the destination folder. Both
sides stay in the tray; the receiving capability crosses only bounded stdin
into the ordinary `start` path.

The terminal equivalents are:

```bash
feanorfs start ~/projects/my-app
feanorfs start fnp1-… ~/projects/my-app
```

The normal path does not require Terminal, `serve`, `scp`, `nohup`, PID files,
service commands, or credentials/capabilities in process arguments. Use `start --host` to explicitly
make this computer the private hub when a different saved hub exists.

## What FeanorFS is (and isn't)

FeanorFS is a working-directory mirror for developers who use more than one machine — think **Dropbox for the folder you are actively working in**, not for your git history. It keeps current files in sync across machines, including paths that are not in version control.

**It is not version control.** It has append-only recovery history, but no branches,
commits, or content-merge UI. Use a VCS for intentional history and collaboration.

A synchronized folder is best understood as one **shared work-in-progress
overlay** on top of independently managed Git baselines:

```text
working tree = local Git baseline + shared FeanorFS WIP
```

Both machines keep normal Git clones. When Linux edits a tracked file, Git on
macOS correctly shows that same file as modified — both clones are looking at
the same unfinished change. That dirty state is expected, not a synchronization
error. FeanorFS never hides, stages, commits, resets, pulls, merges, or
synchronizes Git metadata; `.git`/`.jj` stay hard-excluded. Git remains the
publication and history layer.

## Reading project status

`feanorfs status`, MCP `status` (legacy `sync_status`), and the tray expose the worker's last
reported agent and resolution health. JSON includes `reported_at_ms`,
`continuous`, and `resolution` when observed (MCP uses `null` when unknown).
These are cached observations, not proof that a process is still running.
An up-to-date mirror means agreement with the hub at the observation, not
confirmation that every other computer has downloaded it. Agent completion
and file delivery are separate facts.

Terminal status prints read-only next commands when cached activity needs
attention; MCP includes them in `next_actions`. In the tray, use **Review
Resolutions…** for pending questions or candidates.

## Git across machines

FeanorFS transports unfinished working state; Git publishes it. The two
boundaries stay separate.

### Both clones stay normal Git repositories

A build-only replica is allowed, but the primary model keeps a full Git clone
on every machine: local history, blame, diff, editor integration, and the
ability to become the publication machine. Removing `.git` from a secondary
machine would prevent it from naturally becoming the active development
environment.

### Changing the active editing machine

1. Let FeanorFS synchronization settle.
2. Stop editing on the previous active machine.
3. Continue editing the already-dirty shared WIP on the other machine.
4. Do not create a handoff commit merely to change machines.

### Publishing the shared WIP to Git

1. Let agents finish or explicitly report that they are blocked.
2. Choose **one** machine as the Git-history writer for this publication
   boundary.
3. Review the complete shared WIP and resolve FeanorFS conflicts.
4. Commit and push through ordinary Git.
5. On the other machines, fetch and advance the corresponding Git baseline
   through ordinary Git.

If the synchronized tracked files exactly match the published commit and the
remote commit is a fast-forward, you may perform a metadata-only mixed reset
after verifying those conditions. Use the guarded form, substituting your real
remote and branch for `origin/main`:

```bash
if git fetch origin &&
   git merge-base --is-ancestor HEAD origin/main &&
   git diff --cached --quiet HEAD -- &&
   git diff --quiet origin/main --; then
  git reset --mixed origin/main
else
  printf '%s\n' 'Baseline not advanced: inspect the Git divergence first.' >&2
fi
```

The reset is appropriate only when all checks succeed: the published commit
is a fast-forward from your local `HEAD`, you have no staged changes, and your
tracked working tree already equals that published commit. If you have staged
work, preserve or publish that staging intentionally before retrying; a mixed
reset would otherwise erase your staging choices. `--mixed` advances `HEAD` and the index
while preserving working files and ignored/untracked files (`.env` stays in
place). If either check fails, inspect the divergence with Git — FeanorFS
never performs or suggests a destructive reset, and it never marks leftover
tracked WIP clean or discards it.

### Changing Git branches

A FeanorFS workspace is **not a branch selector**. Independent branch switches
would make one clone's files appear as a large remote WIP change on the other
clones. Before changing the shared baseline:

1. Settle or preserve the current shared WIP.
2. Pause editing and automatic synchronization as needed.
3. Use Git to align the intended branch/commit on every participating clone.
4. Resume FeanorFS only after the participating clones share the same
   baseline.

FeanorFS detects the mismatch for you. Each sync snapshot carries, inside its
encryption, the commit and branch the publishing clone sat on (read-only from
`.git/HEAD` and the ref it names; FeanorFS never writes `.git` or runs Git).
When this clone's commit differs, `feanorfs status` prints a warning, and
`--json status` / MCP `status` include `git_baseline_mismatch` with the
`local` and `shared` baselines. `feanorfs log` shows each sync's baseline as
`(git main@1a2b3c4)`.

Teams that intentionally maintain simultaneous branch work should use
separate folders and FeanorFS workspace identities; FeanorFS does not model
Git branches.

### Parallel branches with Git worktrees

Create a sibling folder for each branch, then mirror that folder separately:

```bash
git worktree add ../app-search -b feature/search
feanorfs start ../app-search
```

On the other computer, fetch the branch if it has been published, create its
own worktree at the same Git commit, and join that folder using the pairing
code for `app-search`. For an unpublished branch, create a local branch from
the same base commit first. Each worktree has its own local Git index; staging
does not travel between computers. FeanorFS excludes the `.git` worktree file
as well as `.git` directories.

Keep worktrees as siblings, outside other mirrored folders. Share each folder
with its own pairing code; never attach different branches to the same
FeanorFS workspace. Agents working on a branch use that branch's mirrored
folder as their shared root.

The publication guard above is exercised against staged changes, remaining
WIP, divergent commits, ignored/untracked files, and separate worktrees by
`sh scripts/test-git-workflow.sh`. This verifies the Git recipe locally;
cross-machine transport is covered separately by the sync tests.

## Remove a lost or stolen computer

Every computer in a workspace holds the same encryption key and the same hub
token, so one computer cannot be switched off alone. Replace both instead: a new
hub identity locks the lost computer out at once, and a new encryption key makes
everything you sync afterwards unreadable to it.

**Treat everything already on that computer as leaked**, including `.env` files.
No step below takes it back. Revoke those passwords, tokens, and keys at the
services that issued them now; step 5 says when to put the new values in the
folder.

1. **Stop automatic sync** on every computer you still have, for each FeanorFS
   folder. Land or clean agent workspaces first. If you can spare a minute, run
   `feanorfs sync --no-watch` in the folder before stopping it, so that fewer
   files need a decision in step 4.

   ```bash
   feanorfs stop ~/projects/my-app
   ```

2. **Replace the hub's identity**, on the computer that runs the hub. For the
   private hub that `feanorfs start` creates, first stop the background job:

   | System | Command |
   |---|---|
   | macOS | `launchctl bootout gui/$(id -u)/com.feanorfs.agent` |
   | Linux | `systemctl --user stop feanorfs-agent` |
   | Windows | `schtasks /End /TN "FeanorFS\Agent"` |

   Then rotate, and run the hub in this terminal until step 3 says to stop it.
   Use the port in `~/.feanorfs/hub-data/listen-port`, or 3030 if there is no
   such file:

   ```bash
   feanorfs serve recovery rotate ~/feanorfs-hub-rotated.recovery --data-dir ~/.feanorfs/hub-data
   feanorfs serve --data-dir ~/.feanorfs/hub-data --port 3030
   ```

   For a [dedicated hub](#start-the-secure-blob-hub), stop it your usual way,
   run the same `rotate` command with its own `--data-dir`, and start it again.

   The hub copies a new `fnh1-…` invite to the clipboard. From here on the lost
   computer can no longer read from or write to the hub.

3. **Replace the encryption key**, on one computer that has the folder. Use the
   hub's computer if it has one. With the `fnh1-…` invite still on the clipboard,
   run this in another terminal:

   ```bash
   pbpaste | feanorfs start --invite-stdin --no-watch ~/projects/my-app
   cd ~/projects/my-app
   feanorfs migrate --rekey
   ```

   `pbpaste` is for macOS. Use `wl-paste` or `xclip -o -selection clipboard` on
   Linux, and `Get-Clipboard` in Windows PowerShell.

   If you started a private hub by hand in step 2, stop it now with Ctrl-C.
   Then resume automatic sync before you edit anything in the folder. This also
   brings the private hub back in the background:

   ```bash
   feanorfs start ~/projects/my-app
   ```

   If the hub used a relay, add `--relay <HTTPS-URL>` to that last command.

4. **Reconnect each other computer** to the folder it already has. The new key
   travels inside the encrypted pairing, so you never copy it by hand. Create one
   code per computer:

   ```bash
   feanorfs pair                                 # on the computer from step 3
   feanorfs start fnp1-… ~/projects/my-app       # on the other computer
   ```

   Files in that folder are kept, and files that exist only there are uploaded.
   The old comparison point cannot be read with the new key, so a file that
   differs from the mirror becomes a [conflict](#conflicts--list-compare-resolve)
   with both versions saved, even if only one side changed it. A file you deleted
   there without syncing comes back.

5. **Put the new secrets in place.** Once every computer is reconnected, write
   the replacement values into `.env` and similar files.

6. **Replace your backups.** Run `feanorfs recovery export` for a new workspace
   kit, and keep the hub bundle written in step 2. Destroy older kits, older hub
   bundles, and saved `fnr1-…` or `fnh1-…` invites: they hold the old key or
   token.

Repeat steps 3 to 5 for every folder the lost computer had. The key of a folder
it never had is safe, but the hub token has changed for that folder too: on each
computer, run the first command of step 3 on it, without `--no-watch`.

What this does not do:

- Data encrypted with the old key stays on the hub until garbage collection
  removes it: every snapshot that used it must be more than 30 days old, with at
  least 50 newer ones. Until then, and in any backup of the hub's disk, the old
  key still opens it. The lost computer cannot download it, because its token no
  longer works.
- `feanorfs log` and `feanorfs undo` do not reach back past the new key.
- If the lost computer **was the hub**, it holds that hub's data and identity,
  and you cannot rotate them. Copy your files into a new folder on another
  computer, run `feanorfs start --host <new-folder>` there, and pair the others
  into new folders.

## Dedicated server and advanced self-hosting

### Start the secure blob hub

```bash
feanorfs serve
feanorfs serve --gc-only --data-dir server-data
feanorfs serve --mdns
```

The hub listens on `0.0.0.0:3030` with native Rustls HTTPS by default. For a
private/self-hosted hub it creates a durable CA, refreshes a leaf certificate
for current network interfaces at startup, and prints an `fnh1-…` secure hub
invite. The first client consumes that capability with one `start` command.

The data directory contains:

```text
server-data/
├── auth-token     # generated hub bearer token (0600 on Unix)
├── db.sqlite      # metadata database
├── blobs/         # content-addressed ciphertext blobs
└── tls/           # private CA + refreshed server certificate (0700/0600 on Unix)
```

Back up the complete data directory for ciphertext and metadata. Separately,
create an encrypted identity bundle so a restore keeps the same private CA and
bearer token—existing clients then retain trust without receiving new invites:

```bash
# Stop the hub first; the command refuses an active data directory.
feanorfs serve recovery export ~/Backups/feanorfs-hub.recovery \
  --data-dir server-data

# After restoring db.sqlite and blobs/ (or onto a replacement host):
feanorfs serve recovery import ~/Backups/feanorfs-hub.recovery \
  --data-dir server-data
```

The passphrase is read from the terminal, never argv or an environment
variable. The bundle uses Argon2id plus XChaCha20-Poly1305, is written
atomically with `0600` permissions on Unix, and contains no leaf certificate;
the next `serve` regenerates the leaf for the replacement machine. Import
validates the CA/key pair and leaves a durable startup fence if interrupted;
rerun the same import to resume. `--replace` is required to overwrite a
different existing hub identity.

After a suspected CA-key or bearer-token compromise, rotate both while the hub
is stopped. Rotation preserves `db.sqlite`, blobs, opaque heads, manifests, and
all E2EE ciphertext, but intentionally invalidates every old client connection:

```bash
feanorfs serve recovery rotate ~/Backups/feanorfs-hub-rotated.recovery \
  --data-dir server-data
```

The command generates a fresh private CA and 256-bit token, requires a new
Argon2id/XChaCha20-Poly1305 recovery bundle to be written successfully first,
requires that backup to live outside the hub data directory, then fences the
multi-file identity replacement so the same command and bundle path can resume
after interruption. Restart the hub to emit its replacement
`fnh1-…` invite. On every existing client, run:

```bash
feanorfs start fnh1-… /path/to/existing/folder
```

The client authenticates the replacement HTTPS CA/token and existing opaque
workspace head before changing connection trust. Its workspace ID, E2EE key,
files, refs, and encrypted history remain unchanged. Rotation alone does not
replace that key: after losing a computer, follow
[Remove a lost or stolen computer](#remove-a-lost-or-stolen-computer). Do not restore the old
identity after compromise; retain the new recovery bundle and its passphrase in
separate secure locations.

| Flag | Description | Default |
|---|---|---|
| `--token <TOKEN>` | Rotate/set the persisted bearer token. `--password` is an alias. | generated 64-hex token |
| `--allow-open` | Disable bearer authentication | off; development only |
| `--allow-http` | Disable native TLS | off; reverse proxy/development only |
| `--tls-cert`, `--tls-key` | Use a supplied PEM certificate chain and private key | auto-generated private CA |
| `--tls-ca` | Private CA certificate to include in hub/workspace invites | none for public CA chains |
| `--public-url` | URL embedded in the `fnh1` hub invite | first non-loopback IPv4 address |
| `--show-invite` | Expose the secret-bearing hub invite when stdout is redirected | off |
| `--port <PORT>` | Port to listen on. Use different ports for multi-instance deployments. | `3030` |
| `--data-dir <DIR>` | Data directory for SQLite DB and blob storage. Each instance should have its own. | `./server-data` |
| `--mdns` | Enable mDNS service advertisement for LAN discovery | off |
| `--relay` | Enable public opaque routes for `fnp2` pairing and inner-TLS private-hub tunnels (`--pair-relay` compatibility alias) | off |
| `--gc-only` | Run blob/tombstone GC once and exit (no HTTP listener) | off |
| `--gc-interval <SECS>` | Periodic GC while serving (`feanorfs serve` only) | off |

GC also drops the redundant object lists that each synced snapshot adds to the
database. Without GC, a workspace reaches its 1 GiB or 10,000-list cap and the
hub answers `507 Insufficient Storage`; syncing resumes after the next GC. The
private hub that `feanorfs start` creates runs GC hourly. On a dedicated server,
set `--gc-interval 3600`.

All flags can also be set via environment variables: `FEANORFS_TOKEN`, `FEANORFS_PORT`, `FEANORFS_DATA_DIR`.

### Internet deployment

Native TLS can use a publicly trusted certificate directly:

```bash
feanorfs serve \
  --tls-cert /etc/letsencrypt/live/sync.example.com/fullchain.pem \
  --tls-key /etc/letsencrypt/live/sync.example.com/privkey.pem \
  --public-url https://sync.example.com
```

A TLS-terminating proxy remains supported, but disabling native TLS must be
explicit and the HTTP listener must not be exposed directly:

```bash
feanorfs serve --allow-http
caddy reverse-proxy localhost:3030
```

mDNS is off by default — it's only useful on LAN and can't cross routers.

### Multi-instance deployment (SaaS-ready)

```bash
feanorfs serve --port 3001 --data-dir /data/alice
feanorfs serve --port 3002 --data-dir /data/bob
```

Caddy or another gateway can route subdomains to private `--allow-http` ports:
```
alice.feanorfs.app { reverse_proxy localhost:3001 }
bob.feanorfs.app   { reverse_proxy localhost:3002 }
```

Each instance is fully isolated: separate SQLite DB, separate blob storage, separate auth token. This is the deployment model for the managed SaaS — same binary, no code changes needed.

### LAN deployment

For local-only setups, `serve` prints a secure `fnh1` capability containing the
URL, bearer token, and public CA certificate. Paste it into the first client:

```bash
feanorfs start fnh1-… ~/projects/my-app
```

mDNS advertises only the HTTPS endpoint and public CA fingerprint. Because mDNS
is unauthenticated, `start --lan` refuses private-CA trust-on-first-use and asks
for the `fnh1` capability. Publicly trusted HTTPS hubs can still be discovered.
Automatic private hubs advertise a CA-derived `feanorfs-….local` hostname whose
addresses track interface and DHCP changes. The capability-pinned public CA,
not mDNS, remains the trust anchor.

Log verbosity can be tuned via `RUST_LOG` (see [Environment](#environment) below).

## Client

### Visible commands

| Command | Purpose |
|---|---|
| `start` | Create, join, or resume a workspace — then sync and enable automatic background sync |
| `overview` | Glanceable summary of local state, background services, agents, conflicts, peers, and fleet presence |
| `stop` | Stop mirroring a folder and remove it from the tray while preserving files and encrypted setup |
| `sync` | Upload/download changes; enters watch mode by default |
| `status` | Read-only diff vs the mirror |
| `hydrate` / `cat` | Materialize lazy placeholders / print a file |
| `summary` | What changed since your last session |
| `config` | Inspect workspace config (`--key` for full key + invite) |
| `recovery` | Export or restore a passphrase-encrypted workspace access kit |
| `service` | Inspect or repair automatic per-workspace background sync |
| `pair` | Share this configured workspace with another computer using a single-use LAN code |
| `doctor` | Troubleshoot lifecycle/config or collect privacy-safe migration evidence |
| `update` | Check the official stable release; `--apply` replaces a standalone binary after checksum verification |
| `serve` | Run a blob hub |
| `migrate` | Upgrade legacy workspaces to format v3 encrypted snapshots |
| `agent` | Isolated agent workspaces (`run`, `status`, `next`, `claim`, `done`, …) |
| `conflicts` | List and resolve sync conflicts (`keep`, `show`) |
| `peer` | Read, search, diff, and watch linked workspaces without a checkout |
| `fleet` / `flow` | Build or join a cross-workspace fleet manifest, or render its flow graph |
| `disk` / `gc` | Report local storage, deduplicate blobs, and hibernate idle agents |

Hidden aliases remain for scripts: `push`, `pull`, `watch`, `prune-ignored`, `events`, `mcp`, `conflicts open`, `conflicts history`. The former `setup`/`init`, `join`, `attach`, `connect`, `show-key`, and `workspaces` aliases are gone; use `feanorfs start` instead (plus `config --key`, `agent status`, and `agent land` for their narrower jobs).

### Containers and headless embedding

`feanorfs` runs without a desktop session or tray. In a container, set
`FEANORFS_HOME` to a writable volume outside the project, use
`FEANORFS_CREDENTIAL_STORE=file` when no OS credential store exists, bootstrap
non-interactively with `feanorfs start --invite-file <PATH>` or
`--invite-stdin`, and prefer `feanorfs start … --foreground`,
`feanorfs sync --no-watch`, or a one-shot `feanorfs agent run` instead of a
login service. For sidecar isolation, serve MCP over a private Unix socket
(`feanorfs mcp --code-mode --socket <PATH>`) and connect from an unprivileged
agent container with `feanorfs mcp --connect <PATH>`. Embedders can link
`feanorfs-agent-core`, `@feanorfs/agent`, or the `feanorfs-ffi` C ABI. See
[containers.md](containers.md) and
[examples/containers/](../examples/containers/README.md) for the four supported
patterns, ready-to-run Compose stacks, and the rule that capabilities, keys,
and tokens never go into container `ENV` or `CMD` argv.

### `start` — create, join, or resume (recommended entry point)

```bash
feanorfs start                                    # resume existing workspace
feanorfs start ~/projects/my-app                  # first use: host privately; later: resume
feanorfs start --host ~/projects/my-app           # explicitly host on this computer
feanorfs start --relay https://relay.example ~/projects/my-app # private hub reachable off-LAN
feanorfs start fnh1-… ~/projects/new-app          # create from secure hub invite
feanorfs start fnh1-… ~/projects/existing-app     # refresh trust after hub identity rotation
feanorfs start https://my-server.com:3030         # create on server
feanorfs start 127.0.0.1:3030                     # unambiguous bare host:port (https:// added)
feanorfs start fnr1-…                             # join from invite
feanorfs start --invite-file /run/secrets/feanorfs-invite ~/projects/my-app --accept-join
feanorfs start --invite-stdin ~/projects/my-app < /run/secrets/feanorfs-invite
feanorfs start fnp1-… ~/projects/my-app           # secure LAN pair + join + run at login
feanorfs start fnp2-… ~/projects/my-app           # secure off-LAN pair through embedded relay URL
feanorfs start fnr1-… ~/projects/my-app           # join into folder + run at login
feanorfs start --local                            # embedded local hub
feanorfs start --local --workspace existing --encryption-key <KEY>
feanorfs start --lan                              # mDNS discovery + create
feanorfs start --no-watch                         # sync once, no watch loop
feanorfs start --foreground                       # keep watcher attached to terminal
```

| Flag / positional | Description |
|---|---|
| `target` (first positional) | Server URL, unambiguous `localhost`/IP/dotted `host:port`, `fnh1-…` hub invite, `fnp1-…` LAN or `fnp2-…` off-LAN pairing capability, `fnr1-…` workspace invite, or folder path (or destination folder when `--invite-file`/`--invite-stdin` is set). Use `https://` for a custom single-label server name. |
| `folder` (second positional) | Destination folder when the target is a server, pairing code, or invite (default: current directory) |
| `--invite-file <PATH>` | Read one `fnr1-…`, `fnh1-…`, or `fnp1/fnp2` capability from a secret file (up to 16 KiB; follows symlinks) instead of argv or env |
| `--invite-stdin` | Read one invite or pairing capability line from bounded stdin instead of argv or env |
| `--workspace`, `-w` | Explicit workspace ID for advanced/manual setup; new mirrors receive an opaque random `fsw1-…` ID when omitted |
| `--encryption-key` | Manual re-link with the existing 64-character lowercase-hex recovery key (requires `--workspace`; human passphrases are rejected before configuration is written) |
| `--server-token`, `--token` | Server access token |
| `--lan` | Discover server via mDNS |
| `--local` | Embedded in-process hub (no remote server) |
| `--host` | Create/reuse this computer's secure private hub and run it automatically at login |
| `--relay <HTTPS-URL>` | Create/reuse this computer's private hub and persist an outbound opaque relay route (`FEANORFS_RELAY`) |
| `--accept-join` | Accept the displayed non-empty-folder join plan without prompting |
| `--no-watch` | Sync once and exit (no watch loop) |
| `--foreground` | Keep the watcher attached to the terminal instead of installing a user service |

`feanorfs start` is the only onboarding and re-link path: it configures, runs the initial sync, installs the automatic service, and registers the desktop tray when installed. Re-link an existing workspace with `feanorfs start --workspace <ID> --encryption-key <KEY> <server-or-folder>`; there is no separate configure-only command.

The automatic private hub prefers port 3030. On a fresh profile, if another
application already owns that port, `start` scans a bounded stable fallback
range, selects an available port, and persists it in the protected hub data directory; pairing, mDNS, the tray,
diagnostics, and login restarts reuse that endpoint automatically. Existing
hubs retain their historical port. Explicit `feanorfs serve --port` behavior
is unchanged.

Each implicitly created folder receives its own opaque random workspace ID.
This prevents a second `feanorfs start ~/another-folder` from accidentally
joining the first folder's mirror. Pair codes and full invites preserve the
existing workspace ID; `--workspace` is reserved for explicit/manual setups.

When the destination folder is already configured, an `fnh1-…` target refreshes
only its hub URL, bearer token, and TLS trust. The command requires HTTPS and an
authenticated token, verifies the replacement CA and existing opaque workspace
head before persisting anything, then preserves the workspace ID, E2EE key,
local files, Merkle refs, and encrypted history. If authentication fails, the
old connection remains intact. This is the client re-pairing path after an
intentional hub identity rotation; offline server-side rotation remains an
advanced operation that must preserve the hub database and blobs.

By default, `start` installs one credential-free service command per workspace.
The service receives only the canonical folder path and reads the protected
workspace configuration itself. Signed macOS releases use Keychain; Windows
uses Credential Manager and Linux uses Secret Service when available. JSON
then contains only a random credential reference. Unsigned macOS/source builds
or unavailable stores retain the atomic private-file fallback (`0600` on Unix).
Set `FEANORFS_CREDENTIAL_STORE=file` only for an intentional headless fallback.
Services use launchd on macOS, the native user service manager on Linux, and
Task Scheduler on Windows.

The first-machine path also installs one global private-hub login service. Its
command contains only the protected hub data-directory path. It generates or
reads the bearer token and TLS material inside that directory, runs periodic
retained-snapshot GC, and never receives credentials, capabilities, or recovery
passphrases through argv or the environment. The host workspace uses loopback;
exported invites use the managed hub's stable CA-bound `.local` hostname after
verifying that the public CA matches the durable CA on disk. Existing numeric
LAN configurations migrate only after an authenticated, CA-verified probe.

### `stop` — stop mirroring without deleting the folder

```bash
feanorfs stop                       # current folder
feanorfs stop ~/projects/my-app     # explicit folder
feanorfs --json stop ~/projects/my-app
```

`stop` removes the workspace's automatic sync service and tray registration,
then selects the next recent workspace in the tray. It preserves working files,
`.feanorfs` encrypted setup, OS-stored credentials, remote encrypted snapshots,
and any private hub that other folders or computers may still use. Open the
folder and run `feanorfs start` to resume. If an unmanaged `feanorfs sync`
process is running in a terminal, `stop` refuses until that process exits rather
than claiming that mirroring stopped while it is still active.

If a listed folder was moved, deleted, or is on a disconnected drive, the tray
shows it as unavailable and disables switching to it. **Remove Unavailable
Folders…** asks for confirmation—so a temporarily disconnected drive can be
reconnected instead—then removes only those tray-list records. It does not
delete files, encrypted setup, credentials, services, hub data, or remote
snapshots.

### `retire` — explicitly remove leftover workspace state (hidden)

```bash
feanorfs retire ~/projects/old-app --grace 604800   # tombstone; 7 days default
feanorfs retire ~/projects/old-app --grace 0        # quarantine immediately
feanorfs retire --sweep                             # process expired tombstones only
```

When a mirrored folder is deleted, its encrypted global workspace state stays
under `~/.feanorfs/workspaces/` because FeanorFS never infers orphanhood.
`retire <folder>` explicitly tombstones that state: the request records the
slot's filesystem identity and canonical path, refuses when the folder is
still live or another process holds the slot, and keeps the bytes in place
for a grace period (7 days by default) so the decision is reversible. After
grace, a sweep moves the slot into `~/.feanorfs/quarantine/`; after the
quarantine retention window (24 h, `FEANORFS_RETIRE_QUARANTINE_SECS`
override), it is deleted only after re-verifying that the recorded folder is
still gone under an exclusive state lease. State without a recorded identity
or without an explicit tombstone is never retired or deleted.

### `recovery` — encrypted workspace access backup and restore

From a mirrored folder:

```bash
feanorfs recovery export ~/FeanorFS-recovery.fnrk
feanorfs recovery export --replace ~/FeanorFS-recovery.fnrk
```

Export prompts twice for a passphrase of at least 12 characters. The resulting
versioned kit contains the full portable workspace capability—server location,
workspace ID, bearer token when present, E2EE key, public private-hub CA, and
optional opaque relay route—only as authenticated ciphertext. Argon2id (64 MiB,
three iterations, one lane) derives a key for XChaCha20-Poly1305. Unix writes
are atomic and `0600`; an existing destination is refused unless `--replace`
is explicit.

On another computer:

```bash
feanorfs recovery import ~/FeanorFS-recovery.fnrk ~/projects/my-app
```

Import prompts once, decrypts and validates in-process, and makes no workspace
or global configuration write when the passphrase is wrong, the kit is
modified, or its E2EE key is invalid. A successful import delegates to the
ordinary `start` path: initial sync, protected credential storage, automatic
workspace service, and tray registration all remain unified. `--no-watch` and
`--foreground` retain their normal advanced meanings.

The tray's **Recovery → Export Encrypted Recovery Kit…** and **Restore From
Recovery Kit…** actions use native file and masked-passphrase dialogs. The
passphrase crosses only a bounded local stdin pipe to the CLI child; neither it
nor the decrypted capability appears in process arguments, environment
variables, or logs. The tray owns no cryptography.

A workspace kit is an access backup, not a copy of file blobs. The hub must
still be reachable and retain the encrypted snapshot. A self-hosted deployment
also needs an opaque hub-data backup and, separately, `feanorfs serve recovery
export` for its private CA and bearer-token identity. Losing the workspace-kit
passphrase is unrecoverable without another configured client or invite.

### `service` — automatic sync lifecycle

```bash
feanorfs service status [folder]
feanorfs service install [folder]
feanorfs service stop [folder]
feanorfs service start [folder]
feanorfs service uninstall [folder]
```

These are recovery and diagnostics commands; normal setup and offboarding use
`feanorfs start` and `feanorfs stop`. Advanced `service uninstall` removes
automatic startup without changing tray registration or deleting the workspace,
encryption key, or mirrored files.

FeanorFS runs exactly one per-user background job (macOS/Linux
`com.feanorfs.agent`, Windows Task Scheduler `FeanorFS\Agent`) that supervises
the private hub, every registered workspace watcher, and the tray, so consumer
background-item lists show a single entry. `service install|start` registers a
folder with that job; `service stop` pauses it; `service uninstall` forgets it.
Upgrades migrate legacy per-component jobs into the supervisor automatically.

**Machine A — create and host privately:**
```bash
feanorfs start ~/projects/my-project --workspace my-project
# → fnr1-… invite + encryption key on clipboard
```

**Machine B — join:**
```bash
feanorfs start fnr1-...
```

Interactive setup prints a `fnr1-…` workspace invite. Redirected output hides
recovery keys and capability invites; use explicit `config --key` to export
them. Local-hub workspaces (`--local`) are not portable via invite—share the
embedded data through the workspace hub directory shown by `feanorfs config` first.

### `pair` — add another computer on this LAN

On an already configured and synchronized computer:

```bash
feanorfs pair                    # five-minute, single-use code
feanorfs pair --expires 120      # 30–900 seconds
```

The command copies an `fnp1-…` code and waits. On the other computer, choose
**Join Another Computer…** in the tray, paste the code, and choose a folder.
The terminal equivalent is:

```bash
feanorfs start fnp1-… ~/projects/my-app
```

The second command discovers the matching ephemeral session over mDNS,
authenticates the code with SPAKE2, decrypts the full `fnr1` invite (including
its public hub CA) with ChaCha20-Poly1305, performs the initial sync, installs background sync, and
returns. mDNS never contains the pairing secret, server token, E2EE key,
workspace ID, or hub URL. A code works once, permits at most three online
attempts, and cannot cross routed networks; configure an owned private hub with
`start --relay`, use `pair --relay` as the combined configure-and-pair shortcut,
or transfer a full invite outside one LAN.

When this computer owns the automatic private hub, the pairing payload uses its
stable CA-bound `.local` hostname. The hub advertises current interface
addresses automatically, so moving a laptop or receiving a new DHCP lease does
not change the invite, CA, or bearer token. Custom loopback hubs retain a
connection-local IP fallback.

### Off-LAN pairing and private-hub transport

A public relay enables both bounded pairing rendezvous and opaque inner-TLS
tunnels. It can run independently from the hub:

```bash
feanorfs serve --relay --public-url https://relay.example.com
```

On a computer that owns an automatic private hub, configure it through the same
consumer entry point:

```bash
feanorfs start --relay https://relay.example.com ~/projects/my-app
```

This generates a random 256-bit route, stores it in protected workspace/global
config plus atomic `0600` hub-local state, and
restarts the credential-free hub login service. The hub keeps four outbound WSS
offers available. **Pair Another Computer…** and `feanorfs pair` then reuse the
stored relay automatically; `pair --relay <URL>` remains a one-step way to
configure it while opening a pairing session.

The command and tray emit an `fnp2-…` capability. It contains a public 128-bit
session ID, relay URL, and an 80-bit single-use secret; the long value stays in
the clipboard in the tray instead of filling the native dialog. On the other
computer the ordinary entry point is unchanged:

```bash
feanorfs start fnp2-… ~/projects/my-app
```

Both clients connect outbound over WSS. The relay keeps at most 1,024 pending
offers for fifteen minutes, forwards at most eight 16-KiB binary frames during a
30-second exchange, and stores no payload. It sees only the public session ID,
network metadata, timing, and opaque frame sizes. SPAKE2 prevents an offline
test of the pairing secret; ChaCha20-Poly1305 and explicit key confirmation
protect the full invite.

For synchronization, the remote client binds an ephemeral loopback bridge while
retaining the private hub's CA-bound hostname as TLS SNI. The relay forwards
only binary chunks from that inner Rustls stream. It allows at most 4,096
pending host offers, eight per route, 1,024 active tunnels, 64-KiB frames,
16 GiB per connection, and 24 hours per connection. Readiness uses WebSocket
control frames before the TLS ClientHello is consumed, so a startup race retries
without weakening TLS.

The tunnel route is an unguessable reachability capability, not hub
authentication. A relay or anyone who learns it can deny service and observe
IP addresses, timing, connection counts, and sizes. They still cannot complete
the inner TLS/bearer handshake, read or modify accepted traffic, or learn API
paths, workspace IDs, object names, tokens, or file ciphertext. There is no
deployed default relay yet, and direct NAT traversal remains separate work.
For the non-root, read-only-capable OCI deployment, reverse-proxy logging
constraints, and provenance verification, see
[Deploy the opaque relay](deploy-relay.md).

### `config` — show configuration

```bash
feanorfs config
feanorfs config --key    # full E2EE key + invite, copied to clipboard
```

Prints global connection (`~/.feanorfs/global.json`) and the private workspace config under `~/.feanorfs/workspaces/<opaque-id>/`. Default output truncates the key; `--key` shows the full value.

### `doctor` — diagnose connection issues

```bash
feanorfs doctor
feanorfs --json doctor
feanorfs doctor --migration-report
feanorfs --json doctor --migration-report
```

Desktop users can run the same lifecycle checks from **Check System Health…**
in the tray. Healthy and warning results are read-only. When a required check
fails, the dialog can explicitly retry the existing secure `start` lifecycle;
FeanorFS never resolves conflicts automatically.

Runs non-destructive health checks for workspace/global config, E2EE,
format-v3 encrypted Merkle snapshots, the automatic workspace service, tray
registration, authenticated mirror reachability, local sync state, executable
version coherence (all registered background-job executables must report the
same version as the CLI), throttled release awareness, and—when
this computer owns the private hub—the hub login service. It therefore catches
a workspace that is reachable but no longer syncing automatically, or a hub
that works only because a manual process happens to be running.

Human output states what failed, what was preserved, and the next recovery
command. `--json` returns `{ "ok": boolean, "checks": [...] }`; each check has
a stable `name`, `status` (`ok`, `info`, `warning`, or `failure`), `message`, and
optional `action`. No key, bearer token, invite, or recovery secret is emitted.

`--migration-report` is a separate, offline evidence mode for any future,
separately approved legacy-format retirement decision. It reads only
`format_version` from the current and recent workspace config files,
deduplicates folders, and reports aggregate v1/v2/v3, unsupported, and
unreadable-or-missing counts. It does not open OS credentials, contact a hub,
or emit paths, labels, workspace IDs, endpoints, credential references, relay
routes, keys, tokens, or capabilities. A profile is marked ready only when it
contains at least one workspace, the recent-workspace registry is readable,
and every entry is a readable supported v2/v3 config. This local result is
field evidence, not permission by itself to remove legacy decryption. JSON
includes `"report_version": 1` so collectors can reject incompatible schemas.

### `update` — check the official stable release

```bash
feanorfs update
feanorfs --json update
feanorfs update --periodic        # throttled: reuse the last result for 24 h
feanorfs update --apply           # opt-in: verify SHA-256, then replace this binary
```

The command makes one bounded, eight-second, HTTPS-only, no-redirect request to GitHub's
official latest-release API. It caps the response at 256 KiB, parses versions
with the standard `semver` crate, rejects drafts, prereleases, malformed tags,
and every release URL except the exact matching
`github.com/rapm94/feanorfs/releases/tag/v…` page. JSON returns `status`
(`up_to_date`, `update_available`, or `development_build`), current/latest
versions, and the validated public release URL.

`update --periodic` stores the typed result in the secret-free per-machine
`~/.feanorfs/update-state.json` and reuses it for 24 hours, so scheduled checks
never hammer the release API. The tray's periodic offer and `doctor`'s
`update_available` check read the same cached result and report the same
version. `doctor` also reports executable-version divergence across registered
background jobs with one repair action.

The tray's **Check for Updates…** delegates to this command and repeats the
exact URL check before offering **Open Release Page**; its periodic daily check
uses `--periodic` and only ever opens that page after an explicit choice.
`--apply` is a separate explicit opt-in: it downloads only the canonical
platform archive for the running target from the validated release, verifies
its published SHA-256, and replaces the running binary in place (Windows keeps
a `.old-<pid>` backup). It refuses root, Homebrew, and cargo-managed installs.
When background services are installed, the new binary then restarts them, so
the private hub, folder sync, and tray menu run the new version right away. A
folder whose automatic sync you stopped or removed stays that way, and nothing
is installed on a computer without background services. JSON reports the outcome
as `services`: `restarted`, `not_installed`, or `failed`. On `failed` the update
itself is still installed; run `feanorfs service refresh-installation` to
restart the services. Only the `feanorfs` binary is replaced: the tray app keeps
its own version until you install a newer package.
Silent and scheduled updates remain prohibited; package signatures, checksums,
attestations, and the platform installers remain the release trust boundary.

### `status` — show local vs. remote differences

```bash
feanorfs status
```

Read-only scan + server diff. Does not modify files.

### `sync` — upload, download, watch

```bash
feanorfs sync [--lazy] [--no-watch]
feanorfs sync --up [--no-watch]      # upload only
feanorfs sync --down [--lazy]        # download only
```

| Flag | Description |
|---|---|
| `--up` / `--down` | One direction only (replaces hidden `push` / `pull`) |
| `--lazy` | Metadata only; 0-byte placeholders |
| `--no-watch` | Single pass and exit (scripts/CI) |

By default, `sync` enters real-time watch after the initial pass. File events use adaptive bounded debounce: a `120 ms` quiet settle, capped at `500 ms` under continuous bursts.

### `hydrate` / `cat`

```bash
feanorfs hydrate [PATH]     # materialize lazy placeholder(s)
feanorfs cat <PATH>         # print file (auto-hydrates)
```

### `summary` — session catch-up diff

```bash
feanorfs summary [--summarize] [--no-remember]
```

| Flag | Description |
|---|---|
| `--summarize` | Pipe paths/metadata to `FEANORFS_SUMMARY_CMD` (default `feanorfs-llm`) |
| `--no-remember` | Do not update the session baseline |

`FEANORFS_SUMMARY_CMD` must be a path to an executable file (e.g. `/usr/local/bin/feanorfs-llm`). It is invoked directly — not interpreted by a shell — so arguments like `--model` must be wrapped in a shell script.

### Upgrade to format v3 with `migrate`

```bash
feanorfs migrate [--rekey]
```

Re-seals legacy blobs with authenticated encryption, creates the initial snapshot tree, sets the workspace head, and bumps `format_version` to 3. A durable migration journal and server fence make retries safe after interruption. Run the same command again to resume. `--rekey` also replaces the encryption key with a new generated 256-bit one, on a format-v3 workspace too. Use it for a historical human-chosen key, or to [remove a lost or stolen computer](#remove-a-lost-or-stolen-computer). Run `feanorfs stop` and land or clean agent workspaces first. The new key is not printed: run `feanorfs start` in this folder, then `feanorfs pair` for each other computer, which keeps the files it already has. `feanorfs config --key` shows the key if you need it.

### Inspect and restore snapshots with `log` and `undo`

```bash
feanorfs log [--limit 20]
feanorfs undo snapshot_id
```

`log` prints the short ID, age, author, changed-path count, and message. Add `--json` for full IDs and structured paths. Recognized agent signals render concisely (`signal <from> -> <to> <kind> about <short-id>: <body>`) instead of raw protocol JSON; the `--json` history shape is unchanged. `undo` accepts a reachable full ID or an unambiguous prefix with at least eight characters, then records the restored tree as a new snapshot.

The files in the current folder are always kept. Versions that are no longer in the folder are kept up to 1 GiB per workspace. Above that, a syncing computer stops protecting the files of the oldest snapshots, once a day. The hub deletes such a version when every snapshot that protected it is more than 30 days old and at least 50 newer ones exist, so a recent large deletion can still be undone. A file still used as the starting point of an agent workspace on the syncing computer is kept as well.

After that, `log` ends at the first snapshot whose files are gone, and `undo` cannot restore it. Syncing and signals always continue. The oldest snapshots are treated the same way past 250,000 stored objects, or about 16 million folder entries on a computer publishing for the first time after joining or updating.

Update every computer that syncs the folder: an older release protects its whole history again each time it syncs.

### Global flags

| Flag | Description |
|---|---|
| `--json` | Structured JSON. `status` includes `mirror_state` for tray clients. |

### `agent` — isolated workspace copies

The everyday loop is **claim, edit, exit**:

```bash
feanorfs agent run <NAME> -- <COMMAND>   # create or reuse a private worktree

# the agent, inside that run:
feanorfs agent claim <PATH>...           # waits until the paths are yours
# edit, test, exit: a clean exit finishes the claim
```

`claim` exits 0 when held or accepted, 3 when still pending, 4 when
deadlocked, and 1 when rejected. Once every edit has landed, a clean exit under `agent run` settles
and completes the work. `feanorfs agent done --verification passed --summary
'<s>'` does the same by hand (it waits for the edits to land first); call it
outside `agent run`, or to report checks you actually ran.

To accept non-overlapping claims for `human` on one machine, use
`feanorfs agent coordinate --enable` in a watched folder. The setting is local
and persists until `feanorfs agent coordinate --disable`. A sync pass applies
the policy. For a foreground coordinator use `feanorfs agent coordinate --watch`.
Overlapping claims stay pending. Only an explicit decision can reject them.

Agents that each hold a file and claim the other's would wait forever, so one
of them, always the one whose name sorts last, is told at once (exit 4, or a
refused write from the claiming hook). It should run `feanorfs agent done`,
which lands and releases what it holds, then claim every path it still needs in
one call. FeanorFS never releases scope for it; the other agents just keep
waiting, and its own claim stays queued. Claiming every path in one call from
the start avoids this.

Claude Code can run all of it for the agent:
`feanorfs integrate --host claude --auto-claim` adds a claiming PreToolUse
hook (`Edit|Write|MultiEdit|NotebookEdit`) and a Stop hook that finishes the
work to `.claude/settings.json`, so agents spend no turns on coordination.
`--guard-hook` installs only the deny-only guard. `feanorfs integrate
uninstall --host claude` removes only FeanorFS's entries. Codex reads the same
hooks: `--host codex` writes them to `.codex/hooks.json` (Codex matches its
`apply_patch` edits as `Edit`/`Write`), and Codex asks you to trust new hooks
once. Installed skills
are copies: after upgrading FeanorFS, `feanorfs integrate status` reports a
host whose skill differs from the new binary's as partially configured, and
`feanorfs integrate` refreshes it.

```bash
feanorfs agent                    # list agents (one-line state when online)
feanorfs agent spawn <NAME> [--no-sync] [--replace]
feanorfs agent run <NAME> [--capability <CAP>...] [--ephemeral] [--verify] [--child-exit] [--jail|--readonly] -- <COMMAND> [ARGS...]
feanorfs agent claim <PATH>...               # claim scope and wait for the decision
feanorfs agent done [--inspected <SNAPSHOT>] [--verification passed] [--summary <S>]
feanorfs agent status [NAME]      # list all, or preview one agent
feanorfs agent next [--for <NAME>]           # what is in flight + the next command per actor
```

| Subcommand | Description |
|---|---|
| `spawn` | Copy-on-write clone on APFS, byte copy elsewhere, with server base hashes; top-level `node_modules/`, `.venv/`, `.next/`, and `target/` are cloned only where that copies no data; other ignored paths are left out |
| `run` | By default run a command in the agent dir with continuous reconciliation for the command's lifetime — data isolation only, never process isolation. Sets `FEANORFS_AGENT`, `FEANORFS_AGENT_DIR`, and the absolute shared control root in `FEANORFS_WORKSPACE_ROOT`. `--capability` announces a machine capability; `--jail` confines child writes to the agent worktree, temp dirs, and any shared `CARGO_TARGET_DIR`; `--readonly` denies writes; `--ephemeral` removes the worktree only after a clean settled run. When the command exits 0 with every edit settled, it finishes the agent's claimed work as `agent done` would (verification `skipped`). |
| `claim` | Claim the paths you are about to edit and wait for the coordinator's decision. Exits 0 when held or accepted, 3 when still pending, 4 when you and another agent wait for each other's scope (run `done`, then claim again), 1 when rejected. |
| `done` | Wait for your edits to land, then settle and complete every task you hold. `agent run` does this on a clean exit. |
| `status` | List all agents (enriched when server reachable; names-only offline). Use `agent status <NAME>` to preview one agent's changes. |
| `next` | One lifecycle over work intent, integrator offers, conflicts, and resolution jobs, with the exact next command (and MCP call) for each actor. The loop above does not need it; run it when asked for something or when work is waiting on you. |

**Isolation caveat:** data isolation only — see [threat-model.md](threat-model.md). When running untrusted or parallel agent commands locally, pass `feanorfs agent run --jail <name> -- <command>` to confine child filesystem writes to `$FEANORFS_AGENT_DIR`, temp directories, and any shared `CARGO_TARGET_DIR` (or `--readonly` to deny filesystem writes), enforced via macOS Seatbelt or Linux Landlock and failing closed on unsupported platforms as defense in depth.

### Completion and recovery

`feanorfs --json agent run worker -- <command>` writes one report to stdout.
Child output goes to stderr in JSON mode. On a zero child exit, `completed` and
`verified` return 0, `pending` returns 3, `blocked` returns 4, and `ambiguous`
returns 5. A failing command returns its own code. Read `outcome` to disambiguate
overlapping codes. `--child-exit` preserves child-only exit codes for wrappers.
`--ephemeral` removes a worktree only after confirmed completion.

Run `feanorfs --json agent run check --verify -- cargo test --locked` to check
a settled snapshot in a disposable directory. A failed command, changed input,
conflict or different file tree prevents verification. Message-only heads may
advance. Added build outputs are discarded. For a check performed elsewhere,
`agent done --inspected <full-id> --verification passed --summary <text>`
pins the caller's report. Omitting `--inspected` retains the legacy self-report.

For a pending run, inspect `agent status <name>`, restore connectivity and
resolve outstanding claims or conflicts. Use `agent land <name>` to publish
preserved edits after review. Use `agent next --for <name>` to check delivery
before `agent done --for <name>`. Never replay a command solely because its
acknowledgement was lost. Preserve incomplete worktree state for manual repair.

### Continuous active agents

While an agent is **active**, FeanorFS reconciles it automatically. Activation
is explicit and process-lifetime: `feanorfs agent run <name> -- <command>`, or
an enabled configured runner for that agent. `agent spawn` alone never
activates anything, and upgrading FeanorFS never activates a dormant agent.

```text
agent edits files
    -> adaptive debounce (120 ms quiet settle, 500 ms max burst)
    -> automatic land (clean=false, propose=false) advances shared WIP
    -> other active agents wake on the opaque head change
    -> automatic refresh applies paths they have not touched
```

- **No transfer commands.** An active agent never runs `sync`, `push`, `pull`,
  `land`, or `refresh` during normal operation; those remain diagnostics and
  recovery tools. No Git repository or Git command is required or used.
- **Shared WIP, not approval.** Every automatically published snapshot is
  unfinished transport state. Only an explicit `result` signal referencing a
  settled snapshot claims that code was inspected or tested.
- **Conflicts stay explicit.** Overlapping edits pause automatic mutation and
  materialize `.original`/`.local`/`.cloud` legs in private global state.
  Resolve with `feanorfs conflicts keep`; FeanorFS never merges content.
- **Signals wake, never activate.** A snapshot-linked `ffmsg1` signal wakes
  event/runner consumers immediately, but never starts a model.

While the command is alive, watch the live projection:

```bash
feanorfs agent status <name>    # "Live: idle head=… settled=…" when active
feanorfs events                 # agent_reconcile_started/reconciled/deferred/attention
```

On child exit FeanorFS drains the final burst and makes one bounded final
reconciliation attempt, then prints the honest outcome:

```text
Agent 'worker' settled (snapshot <64-hex>).        # everything reconciled
Agent 'worker' stopped before reconciliation was confirmed. … # inspect the retained worktree
Agent 'worker' needs attention (pending_conflicts) # explicit resolution required
```

An interactive controller stops with its child, including after an offline
final attempt. If the child leaves changes outside the agent's accepted scope,
the controller first waits up to 30 seconds for them to be accepted.
Final reconciliation has a 30-second budget. If the exit probe confirms that
only inbound changes remain, it allows up to 60 seconds total to catch up.
SIGTERM and Ctrl+C retain a single bounded pass.
Inspect `agent status` and `agent next` when connectivity returns. Review the
preserved edits before landing them. Avoid replaying an already completed command. An enabled configured runner continues retrying only while
its worker/controller remains active.

An active controller rechecks a conflict pause when the shared head or local
files change. After explicit resolution it safely refreshes and resumes;
you do not need to stop its watcher. Edits made after the captured conflict
remain protected and may still require attention. Corrupt state, unsafe paths,
and other attention reasons are not cleared by a resolution.

Failure semantics are bounded: filesystem bursts coalesce into one dirty
generation, one operation mutates one agent at a time, retryable transport
failures retry with backoff, and conflicts/corrupt state/unsafe layouts stop
for attention instead of looping. If a duplicate owner is started, the second
one fails before any mutation; exiting the owner is the rollback and always
preserves the worktree, base ref, snapshots, and credentials.

Head-change waiting rides the existing authenticated `GET /api/head` route
with optional bounded wait parameters; old hubs ignore them, and clients
detect that and keep bounded periodic polling — never a busy loop. Continuous
reconciliation requires a format-v3 workspace.

### Advanced agent commands

Workspace upkeep and the protocol underneath the loop. An agent needs these
only when someone asks it for something or a command tells it to.
`feanorfs agent --help` names them; `feanorfs agent <command> --help`
documents each one.

```bash
feanorfs agent refresh <NAME> [--replace]
feanorfs agent land <NAME> [--clean] [--propose]
feanorfs agent clean <NAME>
feanorfs agent hibernate <NAME>
feanorfs agent prune [--idle-minutes 30]
feanorfs agent send <TO> --kind <request|status|result|blocked> [--about <SNAPSHOT>] [--about-workspace <ALIAS>] [--reply-to <MSG-ID>] [--from <NAME>] "<BODY>"
feanorfs agent inbox [--for <NAME>] [--after <HEAD>] [--limit <N>]
feanorfs agent notify <SUMMARY> [--downstream] [--upstream] [--about <SNAPSHOT>] [--about-workspace <ALIAS>]
feanorfs agent ask [TARGET] <QUESTION> [--upstream] [--downstream] [--wait]
feanorfs agent presence [--paths <PATH>...]
feanorfs agent capabilities [--for <NAME>] [--set <CAP>...]
feanorfs agent coordinate [--watch]          # auto-accept non-overlapping scope for human
feanorfs agent guard <PATH>... [--for <NAME>] [--require-scope] [--hook]
```

| Subcommand | Description |
|---|---|
| `refresh` | Pull cloud changes the agent hasn't touched. `--replace` discards agent-local edits after preserving them as a parent snapshot. |
| `land` | Apply clean work, upload, register conflicts |
| `clean` | Remove agent dir and snapshot rows |
| `hibernate` | Remove regeneratable build artifacts from one dormant agent worktree without deleting its snapshots. |
| `prune` | Hibernate every agent idle for at least `--idle-minutes` (default 30). |
| `send` | Publish one encrypted signal tied to a snapshot; sender defaults to `FEANORFS_AGENT`, then `human`. `--about-workspace <ALIAS>` names a foreign peer workspace. |
| `workers` | Probe live workers, inspect their available task profiles or follow a full request ID with `--request ID --wait 60`. |
| `queue` | List shared work, submit a named task with optional paths and routing filters, or cancel your unclaimed request with `--cancel ID`. |
| `inbox` | Read signals addressed to you (or `*` broadcasts); pass `--after` the previous cursor for new-signal deltas; a reset cursor means older signals may have been missed |
| `notify` | Record and route a bounded WIP summary to downstream consumers (`--downstream`) or upstream providers (`--upstream`); `--about-workspace` defaults to the local workspace. |
| `ask` | Ask one target, or every upstream/downstream peer, a bounded question; `--wait` waits up to 300 seconds for an answer. |
| `presence` | Record the paths this agent is touching, or display active fleet presence when no `--paths` are given. |
| `guard` | Advisory pre-edit check: exits 2 when a path is inside another agent's accepted scope or your integrator attempt was superseded; warns on pending conflicts and open proposals. `--hook` reads a Claude Code PreToolUse payload from stdin and allows the edit on any internal error. |

`work`, `integrator`, `resolution`, and `runner` are the protocols themselves:
see [agent communication](agent-communication.md) for `work`,
[the dispatcher](#multi-agent-authority-agent-integrator-dispatcher) for
`integrator`, [reviewing a resolution](#reviewing-a-resolution) for
`resolution`, and [the runner runbook](#agent-runner) for `runner`.

Agent signals are encrypted snapshots with no file-tree changes: they create
no project files, never dirty Git, and keep the hub opaque. See
[agent-communication.md](agent-communication.md) for the protocol, JSON
contracts, and safety rules.

#### Route work to the machine that can do it

Agents on different machines have different tools. Each machine announces
what it can do, and work that needs a capability goes to that machine:

```bash
# On the Mac (Xcode, iOS simulator)
feanorfs agent run mac-test --capability ios-build -- claude

# On Linux: write code, then ask the Mac to verify it
feanorfs agent send cap:ios-build --kind request "Run the iOS simulator tests for src/parser"
feanorfs agent capabilities            # who advertises what
```

`cap:<capability>` resolves to the one agent advertising it and refuses to
guess when several do; `feanorfs agent integrator assign --require ios-build`
(no `--candidate`) chooses fairly among every capable agent instead.

#### Multi-agent authority: `agent integrator` (dispatcher)

When several agents produce overlapping work, one authorized **dispatcher**
orchestrator picks one temporary **integrator** per batch by auditable random
draw and coordinates through encrypted signals. Assignment is advisory, not a
security claim; the hub never selects an integrator; FeanorFS never merges
file content.

```bash
feanorfs agent integrator assign --about <SNAPSHOT> \
  --candidate <AGENT>... [--require <CAP>...] [--exclude <AGENT>...] \
  [--exclude-author <AGENT>...] [--ack-timeout <DURATION>] "<TASK SUMMARY>"
feanorfs agent integrator status [<ASSIGNMENT-ID>]
feanorfs agent integrator revoke <ASSIGNMENT-ID> --reason "<SUMMARY>"
feanorfs agent integrator resume [--ack-timeout <DURATION>] [--fallback-on-blocked]
```

| Subcommand | Description |
|---|---|
| `assign` | Filter the explicit roster (capabilities, availability, exclusions, neutral-author preference), draw 128-bit assignment id + 256-bit nonce from the OS CSPRNG, rank with domain-separated Blake3, offer the winner an `ffint1` request |
| `status` | Active assignment state, selected agent, fallback order, attempt audit trail, optional digest |
| `revoke` | Explicitly stop an integrator and record the reason; replaces an accepted/active integrator with the next recorded candidate when one remains |
| `resume` | Crash-safe observation pass: processes `ffint1` replies since the persisted cursor; never re-sends a recorded request; cursor reset stops automatic mutation |

Pre-acceptance timeout may advance to the next recorded candidate; after
acceptance, timeout alone never activates a fallback. A second dispatcher
fails closed on the workspace orchestration lock. Dispatcher state lives in
`~/.feanorfs/workspaces/<opaque-id>/orchestrator/integrator-state.json`
(schema-versioned, atomic, no secrets). See
[agent-communication.md](agent-communication.md) for the lifecycle,
troubleshooting, and `ffint1` details.

#### Agent runner

The optional agent runner is the local delivery path for one already-spawned
agent. This is the canonical operator runbook. It does not replace `ffmsg1`
signal transport: an ordinary signal remains passive until an external
orchestrator polls it or an operator explicitly configures and starts this
local runner. See [agent communication](agent-communication.md#local-runner-delivery)
for the delivery sequence and [agent API](agent-api.md#agent-runner-cli-only-current-projection)
for its current JSON projection.

In a trusted format-v3 mirror, run `feanorfs agent runner init NAME` once per
machine. Choose distinct names. This creates a missing agent, configures the
installed CLI itself and starts supervision. It offers the offline `check-paths`
task by default. Repeat init with the full desired option set to reconfigure
an idle worker. Repeating an approval can reuse the same local Rust tools
and Cargo cache. Explicit `CARGO_HOME` takes precedence. Pending jobs,
attention and a different worker block replacement.
No Python interpreter or worker script is required.

- Add `--opencode` to allow paid new-file drafts through signed-in OpenCode Go
  with DeepSeek V4.1 Flash. Enable a claim coordinator on one machine with
  `feanorfs agent coordinate --enable`. Install rustfmt for Rust drafts.
- To allow the remote model to **read and edit existing files**, inspect the
  synced local copies first. Run `feanorfs agent runner init NAME --opencode --edit-path src/main.rs`
  on each authorized worker. Repeat `--edit-path` for up to four exact files.
  Each approval binds its path and bytes. Changed files need fresh local
  approval. Omit the option on the next init to revoke access.
- Use `feanorfs agent workers` to see live tasks. Any participant can request
  `feanorfs agent queue edit "Rewrite the greeting to handle empty names" --path src/main.rs --wait 300`.
  OpenCode works on the named files in a disposable directory. Repeat
  `--path` for a coordinated edit. Use `code` for new files.
  Inspect every diff with `feanorfs agent review ID` and run the printed
  apply or reject command. Wait for sync before testing.
- To enable offline FeanorFS tests, review the synced `source/` tree and compare
  `feanorfs agent runner source` on both hosts. Add `--approve-common TREE_ID`
  to init on each test host. Only that tree may run. See the
  [two-machine walkthrough](../eval/README.md#shared-worker-pool).

To configure a custom command instead, run these controls at the workspace root.

```bash
feanorfs agent runner setup <agent> [--timeout <seconds>] [--capability <name>] [--verify] -- <program> [args...]
feanorfs agent runner start [--foreground]
feanorfs agent runner stop
feanorfs agent runner status
feanorfs agent runner recover <request-id> [--block | --resume]
feanorfs agent runner reset --discard-pending
feanorfs agent runner remove --discard-pending
```

For shared pickup add `--capability NAME` and repeat `--task NAME=DESCRIPTION`.
For a protocol adapter, optionally repeat `--profile TASK=HARNESS:AGENT:MODEL`
in local preference order. Only register profiles your adapter implements.
`--checkpointed` opts a trusted adapter into explicit checkpoint recovery.
Enforced work-intent admission remains separate from the queue.
See the [shared queue examples](remote-offload.md#shared-queue).

Repeat `--capability NAME` to advertise a runner at startup and opt it into
encrypted discovery. From another computer in the workspace run
`feanorfs agent workers`, then `feanorfs agent send live:NAME --kind request "check"`.
Track the full returned ID with `feanorfs agent workers --request ID --wait 60`.
Use `cap:NAME` to queue work even when the runner is offline. See the
[remote offload walkthrough](remote-offload.md).

For an ordinary command use `feanorfs agent runner setup ci --verify -- cargo test --locked`.
The checker gets no invocation on stdin. The runner produces a correlated
`result` only for a successful, unchanged selection from the requested tree.
The default protocol mode described below still needs an explicit terminal reply.

With `--verify`, repeat `--verify-path src/**` (quote globs in a shell) or
`--verify-path Cargo.toml` to restrict the files projected into the check.
An empty selection after filtering an explicit allowlist fails closed.
`--verify-for 3600` allows new launches for one hour from setup (1–604800
seconds). Expiry prevents a new launch. Stop the runner to cancel active work.
The policy limits files supplied to a trusted command. The worker host retains
its ordinary workspace key and OS permissions. See [threat model](threat-model.md).

Before the first `setup`, the workspace must already be a configured
format-v3 workspace with a current snapshot head, and `<agent>` must be a
real agent already created by `feanorfs agent spawn` with its base snapshot.
There is exactly one configured runner per workspace. `setup` resolves
`<program>` through `PATH` to a canonical executable, records that executable
and its fixed arguments, and, for a new runner, checks the current head. It
leaves the runner disabled and unregistered and does not launch a child. The
default timeout is 3600 seconds; accepted values are 60 through 86400 seconds.

Run `setup` again with the same agent to replace the program, fixed arguments,
or timeout while preserving runtime state such as queued request IDs and
checkpoints. It first disables and unregisters supervised execution, and it
refuses to reconfigure a launching or running request. It still does not
launch work. To configure a different agent, first run `remove
--discard-pending` for the existing runner.

##### Start, foreground, stop, and status

Normal `start` enables the runner, registers it with the existing FeanorFS
supervisor, and waits for that supervised worker to be running. The supervisor
owns restart of an idle worker; an idle worker restart is not itself an
attention condition.

`start --foreground` first disables and unregisters background execution, then
runs the same loop in the invoking terminal. That foreground runner is
terminal-owned: `feanorfs agent runner stop` controls the supervised runner and
does not terminate a foreground loop. On Unix, Ctrl-C or `SIGTERM` to the
foreground process requests shutdown; on Windows, Ctrl-C or Ctrl-Break does
the same. The runner then tears down the current child and its descendants,
publishes a correlated cancellation fallback when it can, and exits. A signal
or terminal event does not make a request eligible for automatic replay.

`stop` disables supervised admission and removes the runner from the
supervisor registry while preserving its configuration, queued request IDs,
active checkpoint, and agent workspace. `status` reports the redacted local
runner and supervisor state; it is safe to use while the hub is unavailable.

When a supervisor has authority for this workspace, `stop` waits for a durable
workspace-scoped reconciliation acknowledgement: the current registry
generation/digest must show this runner removed, and the acknowledgement must
belong to the live supervisor's exact native process identity. If the
supervisor has crashed, recovery uses the recorded native process-start
identity and, where the platform exposes it for orphan matching, the exact
executable and worker arguments before touching an orphan. An identity that
cannot be proved is left alone and the operation fails closed;
retry after repairing the supervisor state. A fresh or already-disabled,
unregistered runner with no supervisor authority has no child that could
acknowledge the change, so an unregistered, authority-free idempotent `stop`
and fresh `setup` skip this impossible acknowledgement wait.
A stale registry entry, status, or acknowledgement authority is not treated as
fresh and remains fail-closed.

The supervisor restarts hub, watcher, and runner workers after clean exits or
crashes with bounded backoff. On a new runner session, a persisted
`launching`/`running` checkpoint is marked `ambiguous_execution`; the request
is not relaunched. Stop/restart recovery therefore preserves the checkpoint
and asks for explicit inspection and discard rather than guessing whether a
child ran.

##### What the runner executes

The runner reads the normal agent inbox, so an operator can still read
broadcasts with `agent inbox`. It admits direct requests and its own winning
queue pickups. Ordinary broadcasts, other message kinds, duplicate IDs and
already completed request IDs are ignored. Accepted requests run one at a
time. Task instructions and paths are input data. They never select a shell
command or grant write access.

In default protocol mode, the runner refreshes the agent worktree and starts a
fresh child with the fixed configured executable and arguments. The child runs
in that agent's worktree, inherits the normal environment plus
`FEANORFS_AGENT`, `FEANORFS_AGENT_DIR`, and `FEANORFS_WORKSPACE_ROOT`, and
receives one bounded `RunnerInvocation` JSON document on stdin followed by EOF.
Its stdout and stderr are discarded, and its exit status is not a terminal
reply.

The child must publish one terminal `result` or `blocked` signal from the
configured agent to the requester's `from` identity, with `reply_to` set to
the request message ID. Set `about_snapshot` to the snapshot actually
inspected; do not claim a different snapshot. A `status` signal is optional.
The one-terminal child contract is not an exactly-once transport guarantee.
When a child process cannot start, its invocation cannot be delivered, it exits
without a correlated terminal, it times out, or it is cancelled, the runner
tries to publish a generic correlated `blocked` fallback. If it cannot
establish that one correlated terminal was observed or published, it stops for
attention instead of replaying the request.

Every child is owned as a process tree. Unix (including macOS) starts it in a
fresh process group and uses bounded `TERM` then `KILL` teardown. Windows
creates it suspended, assigns it to a private Job Object configured for
kill-on-close, verifies membership, and only then resumes it. Timeout,
cancellation, and direct-child exit all tear down admitted descendants before
the runner reports the cycle complete. This is process ownership, not process
sandboxing; `agent run` still isolates data only.

##### Attention and recovery

Runner runtime checkpoints retain cursors, request/session IDs, phases,
timestamps, and terminal IDs—not request bodies or child output. Public status
also redacts configured command/arguments and process metadata.

The runner stops and requires operator recovery for exactly these attention
reasons:

| Attention reason | Meaning | Recovery |
|---|---|---|
| `cursor_reset` | The bounded inbox delta may have omitted older signals. | Inspect the agent worktree, stop the supervised runner, then reset with explicit discard. |
| `pending_overflow` | A bounded direct-request queue could not admit the batch. | Inspect, stop, then reset with explicit discard. |
| `ambiguous_execution` | A persisted `launching` or `running` execution was found after its worker/session stopped, so it may already have run. | Inspect the worktree and run `agent runner recover ID`. |
| `delivery_unknown` | The runner could not establish a correlated terminal result or blocked delivery. | Reconcile the reply with `agent runner recover ID`. |
| `preparation_failed` | Local refresh/preparation failed before the child launch. No child was started, but the pending request and cursor checkpoint remain preserved. | Repair or inspect local workspace/agent state, stop the runner, then run `reset --discard-pending` (or remove with explicit discard) if the request should be abandoned; there is no automatic replay. |

Generic child failures do not automatically require attention when the runner
can publish and observe its generic `blocked` fallback. In contrast, only a
persisted `launching` or `running` execution becomes
`ambiguous_execution` after interruption; an idle worker can be restarted by
the supervisor.

`recover ID` holds the execution lease and checks for a unique terminal
reply before acting. With no reply, repeat with `--block` to close only this
request, or `--resume` for a locally authorized checkpoint-only continuation.
The latter must block if no matching draft exists. An enabled supervisor
restarts after successful recovery. A stopped runner still needs `start`.
Never assume that a missing reply means the command did no work.

`reset --discard-pending` is available only when the runner is stopped. It
reads the current workspace head, advances the runner cursor to that head, and
discards pending, active, and attention state. Discarded requests are never
replayed. `remove --discard-pending` also requires the explicit discard flag;
it removes runner state only and preserves the agent worktree, base snapshot,
and runtime. Remove a configured runner before `agent clean`, `agent spawn
--replace`, or `agent land --clean` for that agent.

There is no exactly-once delivery guarantee: inbox reads can redeliver, signal
history can be bounded or reset, and a terminal can be published but not be
observed by this runner. Durable IDs suppress ordinary duplicate admission;
they do not prove that an external child ran once. Treat every attention reason
as a human decision point and use explicit discard/reset before resuming.

### Cross-repo peers and fleets

`peer` links another local workspace or an `fnr1-…` invite so you can inspect
it without cloning or checking it out. `fleet` records a manifest for a
multi-service repository, and `flow` renders the resulting graph.

```bash
feanorfs peer add <ALIAS> <TARGET> [--direction upstream|downstream|peer] \
  [--watch <GLOB>] [--expose <GLOB>]
feanorfs peer remove <ALIAS>
feanorfs peer status
feanorfs peer ls <ALIAS> [PREFIX] [--at <SNAPSHOT>]
feanorfs peer find <ALIAS> <GLOB> [--at <SNAPSHOT>] [--limit 200]
feanorfs peer grep <ALIAS> <PATTERN> [--path <PATH>] [--at <SNAPSHOT>] [--limit 100]
feanorfs peer cat <ALIAS> <PATH> [--at <SNAPSHOT>] [--allow-secrets]
feanorfs peer diff <ALIAS> [PATH] [--since <SNAPSHOT>] [--wip]
feanorfs peer watch <ALIAS> [--timeout-secs 30]

feanorfs fleet init <FLEET_ID> [--signal-workspace <fsw1-…>]
feanorfs fleet join <MANIFEST_FILE> [--materialize <ALIAS>...] [--link <ALIAS=TARGET>...]
feanorfs fleet status
feanorfs flow
```

`peer cat` redacts credential-looking paths by default; `--allow-secrets` is
the explicit client-side override. `fleet join` auto-links already configured
sibling workspaces with a matching `workspace_id` and keeps
`fleet-manifest.json` secret-free. `--materialize` names services that should
get a local checkout; every other service stays virtual.

### Disk relief and worktree hygiene

```bash
feanorfs disk                         # working tree, agents, cache, local hub blobs
feanorfs gc [--idle-minutes 30]       # share build files; link duplicate blobs; hibernate idle agents
feanorfs agent hibernate <NAME>       # remove regeneratable build trees from one agent
feanorfs agent prune [--idle-minutes 30]
```

`disk` is read-only. `gc` hardlinks identical ciphertext blobs, hibernates
agents that have been idle for at least the requested window, and shares build
files between worktrees. Hibernation removes regeneratable build artifacts; it
never deletes snapshots or agent metadata.

**Build folders in worktrees.** Each Git worktree and agent checkout has its own
`node_modules/`, `target/`, or `.venv/`, usually almost identical to the one in
your project. FeanorFS makes identical files of 16 KiB or more in those folders
share the same disk blocks. No path is deleted: each keeps its contents,
permissions, and modification time, and later edits affect only the file you
edit. It works with any package manager or build tool.

- The background service does this 10 minutes after it starts and then every
  hour (not with `FEANORFS_MULTIPLEX_WATCHER=0`). Set
  `FEANORFS_SHARE_BUILD_FOLDERS=0` for the service to turn it off; `feanorfs gc`
  still does it on request.
- It covers worktrees inside the project (such as `.claude/worktrees/`), agent
  checkouts, and a mirrored folder that is itself a linked worktree, which is
  compared with the checkout it came from. Build folders in the project itself
  are read, never changed.
- Files changed in the last 10 minutes wait for a later pass. On macOS, files
  that a program can still write to, that were ever rewritten in place (such as
  databases and logs), or that carry access lists or quarantine flags are left
  as they are. Writers running as another user, such as through `sudo`, cannot be
  seen; only the 10 minutes protect their files.
- If a program writes to a file in the instant it is being shared and the edit
  cannot be put in place, that version is kept in
  `~/.feanorfs/build-share-kept-<time>/` and the service log says so. FeanorFS
  never deletes that folder; remove it yourself once you no longer need it.
- It needs APFS on the volume that holds `~/.feanorfs` (macOS), or Btrfs or XFS
  with reflink support (Linux). Elsewhere files stay as they are.
- `du` and Finder still count shared files in full; free disk space shows the
  difference. Local Time Machine snapshots can hold on to the reclaimed space
  until they expire.

`agent spawn` uses CoW reflink cloning where the filesystem supports it and
falls back to a byte copy otherwise.

### `conflicts` — list, compare, resolve

```bash
feanorfs conflicts                              # list pending paths
feanorfs conflicts keep <PATH> --local|--cloud|--both
feanorfs conflicts keep <PATH> --file <RECONCILED>
feanorfs conflicts show <PATH> [--open]
```

Version files use `.original`/`.local`/`.cloud` suffixes.

| Subcommand | Description |
|---|---|
| (bare) / `list` | Pending paths blocked from sync |
| `keep` | Resolve by keeping local, cloud, both, or a reconciled file |
| `show` | Unified diff; `--open` launches editor compare |
| `materialize` | Read-only cross-machine conflict triple materialization (`--about <snapshot>` selects the snapshot; `--path` restricts) |

### Orchestrator surfaces (hidden)

```bash
feanorfs events    # NDJSON: sync_state, folder_changed, conflict_risk, conflict_registered,
                   #        agent_message, agent_message_cursor_reset,
                   #        integrator_assigned/accepted/completed/blocked/requires_human, …
feanorfs mcp       # MCP: status, send, inbox, and op-routed agent, work, conflicts,
                   #      resolve, integrator, history (tools/list always lists these
                   #      17 compact tools; legacy names stay callable via tools/call)
feanorfs mcp --code-mode  # one bounded run_script JS meta-tool (+ describe_tools)
feanorfs mcp --code-mode --socket /run/feanorfs-mcp/mcp.sock  # serve over 0600 Unix socket
feanorfs mcp --connect /run/feanorfs-mcp/mcp.sock             # bridge stdio to Unix socket
```

File contents never leave the machine on either surface. MCP `status`
(and legacy `sync_status`) returns counts plus actionable pending paths
instead of the complete local file map, keeping routine agent checks small
even in large workspaces, and adds the unified coordination lifecycle with
ready-to-call `next_actions`.

`feanorfs mcp --code-mode` exposes one JavaScript meta-tool, `run_script`,
that dispatches into the same 17 compact handlers through `call(tool, args)`.
Limits are 32 KiB of script, 32 tool calls, 15 seconds, and 256 KiB of output;
there are no filesystem, network, process, or environment globals, and nested
`run_script` is unavailable. This is an interpreter boundary, not OS or
process isolation: the tools still act with the CLI's own permissions.
`describe_tools` returns the compact schemas on demand. The default
`feanorfs mcp` surface is unchanged.

`agent_message` wakeup records carry only `message_id`, `from`, `to`, `kind`,
and `about_snapshot` — never the body. An orchestrator that sees one calls
`feanorfs --json agent inbox` for the typed message. Wakeups are cursor-based
and deduplicated by snapshot ID within a bounded in-process cache. A reset or
overflow emits `agent_message_cursor_reset` with only the observed `cursor`
and `cursor_reset: true` before the bounded wakeups; older wakeups may have
been missed, so the orchestrator should re-read the typed inbox as needed.

## Examples

### First-time setup across two machines

```bash
# Machine A: private hub, sync watcher, and tray all persist at login
machine-a$ feanorfs start /path/to/project --workspace proj

# Machine A: create a single-use LAN pairing code
machine-a$ feanorfs pair

# Machine B: pair, join, and enable background sync
machine-b$ feanorfs start fnp1-... ~/projects/proj
machine-b$ cd ~/projects/proj
machine-b$ feanorfs status            # mirror is up to date
```

### Continuous sync while working

```bash
feanorfs start          # resume + automatic background sync
vim src/lib.rs          # auto-syncs after ~120 ms of quiet (500 ms burst cap)
```

### Check what changed before syncing

```bash
feanorfs status
# Output:
#   Local changes not yet on the mirror (run 'feanorfs sync --up'):
#     [modify/add] src/lib.rs
#   Changes on other machines to download (run 'feanorfs sync --down'):
#     [download]   README.md (2.3 KB)
```

## Synced files

FeanorFS syncs the **current contents** of the workspace folder — including hidden files and paths that git would ignore (`.env`, local config, scratch WIP). That is intentional: those files are often exactly what you want on another machine.

**Always skipped:** `.git/`, `.jj/`, and legacy FeanorFS metadata. FeanorFS creates no metadata or ignore file in the workspace.

**Default artifact ignores:** `target/`, `node_modules/`, `.venv/`, `__pycache__/`, `dist/`, `build/`, `.next/`, `.cache/`, plus editor swap files and `.DS_Store`. These are high-churn build/install trees — syncing them would hammer the watcher on every compile, not just slow the first sync.

**`.gitignore` is not read.** FeanorFS is not a git companion; workspaces need not be repos.

**Custom rules are optional** — run `feanorfs ignore <pattern>` for a project-specific exclusion. Rules are stored in private global state, not the project. Do not copy your entire `.gitignore` (that would exclude the files FeanorFS is for).

Full rationale: [sync-scope.md](sync-scope.md).

## Agent loop and reconciliation (orchestrators)

FeanorFS isolates **files**, not processes. An agent workspace is a normal worktree under the workspace's private global state — `feanorfs agent run` selects it without adding files to the project. It sets `FEANORFS_AGENT`, `FEANORFS_AGENT_DIR`, and the absolute shared control root in `FEANORFS_WORKSPACE_ROOT` on the child. Nested FeanorFS signal and MCP commands use that control root while the child remains cwd-scoped to the agent worktree. `agent run` does **not** sandbox the process — absolute-path writes can escape the agent dir (see [threat-model.md](threat-model.md)).

### Loop

```bash
feanorfs agent next                 # what to do now, per actor
feanorfs sync --no-watch          # optional: ensure folder is current
feanorfs agent spawn ci1
feanorfs agent run ci1 -- cargo test
feanorfs agent status ci1           # read-only preview
feanorfs agent refresh ci1          # pull cloud changes agent hasn't touched
feanorfs agent land ci1             # apply clean work; register needs-attention
feanorfs conflicts
feanorfs conflicts keep <path> --local | --cloud | --both | --file <reconciled>
```

### Reconciliation protocol (LLM harnesses)

1. `feanorfs --json agent land <name>` — read `conflicts[]` with `original_file`, `local_file`, `cloud_file`, `hint`.
2. Deprecated compatibility option `feanorfs agent land <name> --propose` writes `<path>.proposed` via diff3 (text only; never auto-applied).
3. Reconcile locally — human or agent writes a candidate file.
4. **Verify** in a spawned agent workspace: `agent spawn verify` → copy candidate → `agent run verify -- <tests>`.
5. Only a green run earns `feanorfs conflicts keep <path> --file <candidate>`.

**Tiered policy:** proactive `ffwork1` coordination first; engine-proven last resort with a causally-behind designated agent; typed human escalation only for a closed-enum ambiguity.

Resolution history: `feanorfs conflicts history --json` (records method, resolver from `FEANORFS_AGENT` or `human`).

### Reviewing a resolution

Choose **Review Resolutions…** in the tray to inspect a pending question or
candidate. **Open Preserved Versions…** authenticates the original/local/mirror
files and opens their folder. Save a reconciled replacement separately.
Choose an offered answer or replacement file; a later **Publish Resolution**
choice explicitly applies a ready result through the engine's conflict checks.
The tray preserves the question generation across the dialog and leaves
automatic watchers running. If the conflict changed, review it again.

The terminal equivalent starts with `feanorfs agent resolution review` (or add
a job ID). Answer with the full job ID and `--question-generation` from the
review, plus exactly one of `--defer`, `--keep-unresolved`, or
`--candidate <replacement-file>`. Answering records local state; it does not
publish file changes. Use `agent resolution apply <job-id>` for a ready result.
The tray then sends the saved answer through the encrypted signal stream.
If publication fails, choose **Review Resolutions… → Send Saved Answer** to
retry. In the terminal, use `agent resolution publish-answer <job-id>` with
no answer option to send or retry the exact saved answer, including after a
restart. Pending answers are retained until publication is confirmed. A
publication receipt is not a delivery acknowledgement from another agent.
Guarded publication includes a broadcast status notice in the resolved
snapshot itself. Both agents can read it in their inboxes; the notice's
message ID identifies the resulting snapshot. It does not acknowledge that
either agent has consumed the result.

### Demo script

```bash
./scripts/demo-agent-loop.sh
```

## Exit codes

| Code | Meaning |
|---|---|
| 0 | Success |
| 1 | Application error (config not found, network failure, IO error, etc.) |

## Environment

The server respects `RUST_LOG` for controlling log verbosity. The client writes bounded logs under `~/.feanorfs`, outside projects, regardless of `RUST_LOG`.

```bash
# Server: enable debug logging for the server crate and tower-http
RUST_LOG=feanorfs_server=debug,tower_http=debug feanorfs serve

# Server: silence everything except warnings
RUST_LOG=warn feanorfs serve
```

If `RUST_LOG` is unset, the server defaults to `feanorfs_server=info,tower_http=info`.

All other client configuration is stored under `~/.feanorfs`. These client
variables change normal behavior:

| Variable | Effect |
|---|---|
| `FEANORFS_HOME` | Override the `~/.feanorfs` state root for isolated automation, tests, and containers. |
| `FEANORFS_CREDENTIAL_STORE=file` | Use the explicit keyring-free private-file credential fallback instead of an OS credential store. |
| `FEANORFS_MULTIPLEX_WATCHER=0` | Opt out of the shared `service watch-all` watcher and run one supervised watcher per workspace instead (`false`/`no`/`off` are equivalent). |
| `FEANORFS_SHARE_BUILD_FOLDERS=0` | Stop the background service from sharing disk blocks between identical build files in worktrees (`false`/`no`/`off` are equivalent). |
| `FEANORFS_NO_LAUNCH=1` | Skip the installer's automatic tray launch and print the CLI setup path instead; intended for root, headless, and container installs. |
| `FEANORFS_AGENT` | Agent identity for signal senders and nested coordination commands. |
| `FEANORFS_WORKSPACE_ROOT` | Absolute shared control root set for an `agent run` child. |
