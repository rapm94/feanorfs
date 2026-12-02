#!/usr/bin/env bash
# Keep FeanorFS, its credentials, config, refs, objects, and hub token in this
# sidecar container's private state volume. Only the plain workspace checkout and
# the MCP socket are shared with the networkless sandbox.
set -euo pipefail

FEANORFS_HOME="${FEANORFS_HOME:-/var/lib/feanorfs}"
export FEANORFS_HOME
export FEANORFS_CREDENTIAL_STORE="${FEANORFS_CREDENTIAL_STORE:-file}"
export FEANORFS_NO_LAUNCH="${FEANORFS_NO_LAUNCH:-1}"

INVITE_FILE="${FEANORFS_INVITE_FILE:-/run/secrets/feanorfs-invite}"
WORKSPACE_DIR="${FEANORFS_WORKSPACE_DIR:-/workspace}"
MCP_SOCKET="${FEANORFS_MCP_SOCKET:-/run/feanorfs-mcp/mcp.sock}"

log() {
    printf 'feanorfs-sidecar: %s\n' "$*" >&2
}

die() {
    log "$*"
    exit 1
}

[[ -f "$INVITE_FILE" && -s "$INVITE_FILE" ]] || {
    die "invite file $INVITE_FILE is missing or empty"
}

mkdir -p "$WORKSPACE_DIR" "$(dirname "$MCP_SOCKET")"
WORKSPACE_DIR="$(cd "$WORKSPACE_DIR" && pwd -P)"

state_dir() {
    local location recorded
    [[ -d "$FEANORFS_HOME/workspaces" ]] || return 1
    for location in "$FEANORFS_HOME"/workspaces/*/location; do
        [[ -f "$location" ]] || continue
        recorded=""
        IFS= read -r recorded < "$location" || true
        if [[ "$recorded" == "$WORKSPACE_DIR" && -f "${location%/location}/config.json" ]]; then
            printf '%s\n' "${location%/location}"
            return 0
        fi
    done
    return 1
}

if ! state_dir >/dev/null; then
    log "joining $WORKSPACE_DIR from $INVITE_FILE"
    start_args=(start --invite-file "$INVITE_FILE" --no-watch --accept-join)
    if [[ "${FEANORFS_LAZY:-0}" == "1" ]] && feanorfs start --help 2>&1 | grep -q -- '--lazy'; then
        start_args+=(--lazy)
    fi
    feanorfs "${start_args[@]}" "$WORKSPACE_DIR"
fi

state_dir >/dev/null || die "workspace state for $WORKSPACE_DIR was not created"

log "starting foreground sync and MCP socket at $MCP_SOCKET"
(cd "$WORKSPACE_DIR" && exec feanorfs start "$WORKSPACE_DIR" --foreground) &
sync_pid=$!
(cd "$WORKSPACE_DIR" && exec feanorfs mcp --code-mode --socket "$MCP_SOCKET") &
mcp_pid=$!

cleanup() {
    trap - TERM INT
    kill "$sync_pid" "$mcp_pid" 2>/dev/null || true
    wait "$sync_pid" "$mcp_pid" 2>/dev/null || true
}

trap 'cleanup; exit 143' TERM
trap 'cleanup; exit 130' INT

status=0
wait -n "$sync_pid" "$mcp_pid" || status=$?
cleanup
exit "$status"
