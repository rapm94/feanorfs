# Container reference stacks

Two turnkey Compose stacks for running FeanorFS next to containerized agents:

| File | Pattern | Trust boundary |
|---|---|---|
| `docker-compose.yml` | Each agent container runs `feanorfs` itself | Container boundary |
| `docker-compose.sidecar.yml` | FeanorFS runs in a sidecar; the agent sandbox has no network or secrets | Sidecar owns `$FEANORFS_HOME` |

Both build from the repository root and use the same non-root UID/GID
(`10001:10001`), file credential store, and headless defaults as
`Dockerfile.relay`.

## 1. Create the invite secret

Run this from `examples/containers`. The invite is a credential: it contains
the hub URL, CA/token material, workspace ID, and E2EE key. Never commit it,
paste it into `environment:`, or pass it on a command line.

```bash
cd examples/containers
umask 077
mkdir -p secrets

# From an existing, synced workspace on a trusted machine:
feanorfs config --key | grep -oE 'fnr1-[^[:space:]]+' | head -n1 > secrets/feanorfs-invite
chmod 600 secrets/feanorfs-invite
```

`fnr1-…` is the reusable workspace invite. You can also use an `fnh1-…` hub
invite or an `fnp1-…`/`fnp2-…` pairing code, but pairing codes are single-use,
so they are a poor fit for restarts. The invite must name a hub the containers
can reach: the bundled `hub` service is reachable as `http://hub:3030` from the
other services, and an external hub may need `host.docker.internal` or a relay.
To use the bundled hub, create the workspace against it from a client that can
resolve `hub:3030`; otherwise generate the invite from your own reachable hub.

Both entrypoints read the file through `feanorfs start --invite-file`, which
keeps the capability out of `argv` and the environment. The harness-side
equivalent for a pipe is `--invite-stdin`.

## 2. Direct container-embedded agents

```bash
docker compose -f docker-compose.yml up --build
```

- `hub` runs the opaque hub/relay image on `127.0.0.1:3030`.
- `agent-a` and `agent-b` each join with the read-only secret, keep private
  state in `agent-*-state`, and mirror the workspace into `agent-*-work`.
- After the one-time join, each entrypoint reuses its private state and runs
  `feanorfs start /workspace --foreground`, so restarts do not consume the
  invite again.

Inspect or run an agent command inside a container:

```bash
docker compose -f docker-compose.yml exec agent-a feanorfs status
docker compose -f docker-compose.yml exec agent-a feanorfs sync --no-watch
```

## 3. Sidecar with a networkless sandbox

```bash
docker compose -f docker-compose.sidecar.yml up --build
```

- `feanorfs-sidecar` keeps `/var/lib/feanorfs` (`sidecar-state`) completely
  private — config, E2EE key, hub token, refs, objects, and local state never
  leave that volume. It joins once, keeps the foreground watcher syncing plain
  project files in `workspace-share` (`/workspace`), and serves MCP on an
  owner-only Unix socket (`/run/feanorfs-mcp/mcp.sock`).
- `agent-sandbox` runs with `network_mode: none`, no secret mount, and no
  `sidecar-state` volume. It mounts only the plain `/workspace` checkout (zero
  FeanorFS metadata or credentials) and the MCP socket.

The sandbox edits files directly under `/workspace` and uses the sidecar's MCP
tools (`status`, `work`, `send`, `inbox`, `peer_*`, `conflicts`, `resolve`,
`flow`, `history`, `disk`) over the socket.

If you want staged per-agent worktrees (`agent spawn` / `agent land`) instead of
live workspace sync, run FeanorFS on a trusted host, spawn the agent natively
(`feanorfs agent spawn <name>`), and bind-mount only that agent's real
`~/.feanorfs/workspaces/<slot>/agents/<name>/worktree` directory into the
container. Never symlink `$STATE_DIR/agents` — FeanorFS rejects symlinks on
agent state directories to keep `agents/<name>/state` (`base-snapshot`,
`runtime`, and `runner` state) private and protected.

### Test MCP from the sandbox

`feanorfs mcp --connect` bridges the sandbox's stdio to the sidecar socket. A
harness or `docker compose exec` can use it directly:

```bash
docker compose -f docker-compose.sidecar.yml exec -T agent-sandbox \
  feanorfs mcp --connect /run/feanorfs-mcp/mcp.sock
```

The sandbox already exports `FEANORFS_MCP_SOCKET=/run/feanorfs-mcp/mcp.sock`
and starts in `/workspace`. The idle `sleep` entrypoint keeps the container
available for `docker compose exec` or for a harness that attaches over the
socket.

## Operational notes

- Keep `FEANORFS_CREDENTIAL_STORE=file` in headless containers; there is no OS
  keyring. The key lives in the private state volume.
- Never put invites, E2EE keys, or bearer tokens in Compose `environment:`,
  `command:`, Dockerfile `ENV`, or `docker run -e`. Mount them as `0600` files.
- The MCP socket is created with owner-only permissions. Do not mount the
  sidecar state volume into the sandbox; share only the worktree and socket.
- The bundled hub publishes its internal HTTP listener on loopback only. Put a
  TLS reverse proxy in front of it before exposing it to any untrusted network.
- Data isolation is not process isolation; the container boundary is the
  sandbox. See `docs/threat-model.md` and `docs/containers.md`.

Tear everything down, including volumes:

```bash
docker compose -f docker-compose.yml down -v
docker compose -f docker-compose.sidecar.yml down -v
```
