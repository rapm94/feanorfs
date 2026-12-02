#!/usr/bin/env bash
# Join or resume a workspace, then keep its watcher in this process.
#
# The invite is read from a mounted secret file. It is never printed, expanded
# into argv, or copied into the environment.
set -euo pipefail

FEANORFS_HOME="${FEANORFS_HOME:-/var/lib/feanorfs}"
export FEANORFS_HOME
export FEANORFS_CREDENTIAL_STORE="${FEANORFS_CREDENTIAL_STORE:-file}"
export FEANORFS_NO_LAUNCH="${FEANORFS_NO_LAUNCH:-1}"

INVITE_FILE="${FEANORFS_INVITE_FILE:-/run/secrets/feanorfs-invite}"
WORKSPACE_DIR="${FEANORFS_WORKSPACE_DIR:-/workspace}"

log() {
    printf 'feanorfs-agent: %s\n' "$*" >&2
}

die() {
    log "$*"
    exit 1
}

[[ -f "$INVITE_FILE" && -s "$INVITE_FILE" ]] || {
    die "invite file $INVITE_FILE is missing or empty"
}

mkdir -p "$WORKSPACE_DIR"
WORKSPACE_DIR="$(cd "$WORKSPACE_DIR" && pwd -P)"

# FeanorFS keeps no metadata inside the workspace. Locate the private state
# slot by its recorded canonical path so restarts skip the one-time join
# without contacting the hub for a status probe.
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

if (($# > 0)); then
    # Keep sync attached while a harness command runs, then tear both down.
    feanorfs start "$WORKSPACE_DIR" --foreground &
    sync_pid=$!
    cleanup() {
        trap - TERM INT
        kill "$sync_pid" 2>/dev/null || true
        wait "$sync_pid" 2>/dev/null || true
    }
    trap 'cleanup; exit 143' TERM
    trap 'cleanup; exit 130' INT
    "$@"
    status=$?
    cleanup
    exit "$status"
fi

exec feanorfs start "$WORKSPACE_DIR" --foreground
