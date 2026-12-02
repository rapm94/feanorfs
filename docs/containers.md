# Containers and headless embedding

FeanorFS is a plain CLI, a Rust SDK, a Node addon, and a bounded C ABI. None of
them require a desktop session, a system tray, or a login manager. This page
covers the four supported ways to run it in containers, CI, or another
application, plus the operational limits that matter once the desktop
assumptions are gone.

| Pattern | Best for | Isolation |
|---|---|---|
| 1. Single CLI binary in an agent/dev container | CI jobs, agent containers, ephemeral builders | Container boundary |
| 2. In-process SDK embedding | Rust, Node/TypeScript, C/Zig/Go/Python applications | Host process boundary |
| 3. Host or sidecar FeanorFS + bind-mounted worktree | Untrusted or third-party agent containers | Strongest: the container never sees keys or tokens |
| 4. Containerized hub or relay | Self-hosted server deployment | Server boundary |

## Pattern 1 — Single CLI binary inside a container

`feanorfs` is a standalone binary with no GUI or tray dependency. It runs on
the same minimal runtime base as `Dockerfile.relay`: `debian:bookworm-slim`
plus `ca-certificates`. Container images only need the binary, a writable state
location, and normal CA trust for public HTTPS hubs.

Set the headless environment explicitly:

| Variable | Purpose |
|---|---|
| `FEANORFS_HOME=/var/lib/feanorfs` | Keep encrypted setup and local state on a writable volume or tmpfs, outside the project directory. |
| `FEANORFS_CREDENTIAL_STORE=file` | Select the explicit keyring-free file credential fallback; use it only when no OS credential store exists. |
| `FEANORFS_NO_LAUNCH=1` | Never try to launch the desktop tray from an installer or entrypoint. |

Prefer foreground and one-shot commands. Containers usually have no `systemd`
or `launchd` user session, so do not depend on automatic login services:

```bash
# First use: join from a mounted secret file or bounded stdin (never argv/ENV)
feanorfs start --invite-file /run/secrets/feanorfs-invite /workspace --accept-join --foreground
feanorfs start --invite-stdin /workspace --accept-join --no-watch < /run/secrets/feanorfs-invite

# Existing workspace: keep the watcher attached in this process
feanorfs start /workspace --foreground

# One-shot passes for jobs and CI
feanorfs sync --no-watch
feanorfs sync --down --lazy          # metadata now, bytes on hydrate/cat
feanorfs overview                    # fail-soft offline status, service, agent, and fleet summary

# Run one agent command to completion
feanorfs agent run <name> -- <command> [args...]

# Optional configured runner, attached to this process
feanorfs agent runner start --foreground

# MCP over stdio (17 compact tools, or the bounded code-mode meta-tool)
feanorfs mcp
feanorfs mcp --code-mode
```

A minimal non-root image and turnkey multi-container Compose stacks ship under
[`examples/containers/`](../examples/containers/README.md) (`Dockerfile.agent`,
`docker-compose.yml`, and `docker-compose.sidecar.yml`). Secrets are mounted as
read-only files at runtime; they are never baked into `ENV`, the image, or `CMD`
argv.

```dockerfile
# syntax=docker/dockerfile:1
FROM debian:bookworm-slim

RUN apt-get update \
    && apt-get install -y --no-install-recommends ca-certificates \
    && rm -rf /var/lib/apt/lists/* \
    && groupadd --gid 10001 feanorfs \
    && useradd --uid 10001 --gid 10001 --home-dir /var/lib/feanorfs \
        --create-home --shell /usr/sbin/nologin feanorfs

COPY feanorfs /usr/local/bin/feanorfs

ENV FEANORFS_HOME=/var/lib/feanorfs \
    FEANORFS_CREDENTIAL_STORE=file \
    FEANORFS_NO_LAUNCH=1

USER 10001:10001
WORKDIR /workspace
ENTRYPOINT ["/usr/local/bin/feanorfs"]
CMD ["sync", "--no-watch"]
```

Run it with the state volume, the checkout, and a read-only secret file:

```bash
docker run --rm -it \
  --user 10001:10001 \
  -v feanorfs-state:/var/lib/feanorfs \
  -v "$PWD:/workspace" \
  -v "$HOME/.config/feanorfs/invite:/run/secrets/feanorfs-invite:ro" \
  ghcr.io/example/feanorfs-dev \
  start --foreground
```

A first-run entrypoint reads `/run/secrets/feanorfs-invite` through
`--invite-file` or `--invite-stdin` (16 KiB single-line bounded, follows
symlinks for container/Kubernetes secret mounts, zeroized without echoing on
error). Never expand the file into `CMD` argv. `FEANORFS_CREDENTIAL_STORE=file`
keeps the workspace key in private state; the invite file is only for initial
adoption.

## Pattern 2 — In-process SDK embedding (no subprocess)

Applications that already own a process can link the engine directly.

- **Rust:** `feanorfs-agent-core` exposes `Runtime` and `Workspace`. Build with
  `--no-default-features` to drop the optional coordination protocols, then use
  `dispatch_core_operation` for core sync, conflict, and workspace operations
  without the work/integrator/resolution state machines.
- **Node / TypeScript:** `@feanorfs/agent` in `bindings/ts/` is a napi-rs
  native addon; see its README for build and package assembly.
- **C / Zig / Go / Python:** `feanorfs-ffi` plus the generated `feanorfs.h`
  provide a bounded JSON-in/JSON-out C ABI. See `examples/zig-agent` for a
  minimal caller.

Embedding still needs the same protected state directory and credential
source as the CLI. The library never starts the desktop tray or a login
service.

## Pattern 3 — Host or sidecar FeanorFS + bind-mounted agent worktree

When the agent process itself is untrusted, keep FeanorFS outside its
container. Run `feanorfs` on the host, or in a sidecar container that owns the
E2EE key, the hub bearer token, and `~/.feanorfs` state. Spawn the agent there:

```bash
feanorfs agent spawn <name>
```

Bind-mount only that agent's worktree folder into the untrusted container.
If the untrusted container also needs FeanorFS coordination or virtual peer
reads without holding credentials, expose only MCP over an owner-only (`0600`)
Unix socket from the trusted side:

```bash
# Trusted host or sidecar
feanorfs mcp --code-mode --socket /run/feanorfs-mcp/mcp.sock

# Networkless agent container
feanorfs mcp --connect /run/feanorfs-mcp/mcp.sock
```

See [`examples/containers/docker-compose.sidecar.yml`](../examples/containers/docker-compose.sidecar.yml)
and [`examples/containers/README.md`](../examples/containers/README.md) for a
complete working Compose setup. Then the container can edit its worktree (and
optionally call the sidecar's MCP tools) while never reading the E2EE key, the
hub token, the FeanorFS configuration, or other workspaces. Landing still goes
through the ordinary `feanorfs agent land <name>` path (or sidecar MCP `agent`
tool) on the trusted side.

There are two clean ways to run this boundary without weakening FeanorFS's
symlink checks:

- **Host FeanorFS + bind-mounted agent worktree (staged `spawn`/`land`):**
  On a trusted host, `feanorfs agent spawn <name>` creates a real
  `agents/<name>/worktree` directory; bind-mount only that `worktree`
  subdirectory into the networkless container (never symlink
  `$STATE_DIR/agents`, which FeanorFS rejects so `agents/<name>/state` stays
  private), then land edits via `feanorfs agent land <name>` or MCP `agent`.
- **Docker Compose sidecar (`examples/containers/docker-compose.sidecar.yml`):**
  The sidecar keeps `FEANORFS_HOME=/var/lib/feanorfs` inside private
  `sidecar-state` and shares only the plain `/workspace` checkout (which holds
  zero FeanorFS metadata or credentials) plus `/run/feanorfs-mcp/mcp.sock` with
  the networkless sandbox.

This is the strongest data boundary available without changing how FeanorFS
works: the untrusted container holds one worktree, not the credentials that
protect every snapshot.

## Pattern 4 — Containerized hub or relay

The repository ships `Dockerfile.relay` for the combined hub/relay image. It
runs as non-root UID/GID `10001`, keeps persistent state in
`/var/lib/feanorfs`, exposes the internal HTTP listener for a TLS reverse
proxy, and starts `feanorfs serve --allow-http --relay --gc-interval 3600`.

Use it for a dedicated server only. Deployment, the read-only runtime flags,
TLS termination, health checks, and provenance verification are covered in
[deploy-relay.md](deploy-relay.md). Do not publish the internal HTTP port to an
untrusted network.

## Operational and security caveats

- **Never put secrets in container metadata.** Invites, E2EE keys, and bearer
  tokens passed with `docker run -e`, Dockerfile `ENV`, or `CMD` argv are
  visible through `docker inspect` and `/proc`. Mount a `0600` file read-only
  or pass the value on stdin.
- **No login manager by default.** Use `--foreground`, `--no-watch`, or a
  one-shot `feanorfs sync --no-watch`; the supervisor still exists for host
  installs, but typical containers do not run it.
- **mDNS does not cross container bridge networks.** A `*.local` hub name that
  works on the LAN may not resolve inside a bridge or overlay network.
  Configure an explicit HTTPS hub URL, a Docker service hostname, or
  `host.docker.internal`, or use `--relay`.
- **`fs.inotify.max_user_watches` is shared.** Large repositories watched with
  `notify` inside Linux containers consume the host kernel watch limit; raise
  it on the host if a watcher reports exhaustion.
- **Data isolation is not process isolation.** FeanorFS isolates data and
  workspace state, not processes. The container boundary or an explicit OS
  write-boundary control such as `feanorfs agent run --jail` is what confines
  a child process; neither is a complete security sandbox. See
  [threat-model.md](threat-model.md).
