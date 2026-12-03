#!/bin/sh
# Entrypoint for the high-throughput-io container.
# Starts the Rust engine and the Go gRPC orchestrator, and shuts them down in
# order on SIGTERM/SIGINT: Go first (it drains its queue into Rust), then Rust
# (it drains its writer queue, flushes and fsyncs the log file).
#
# This script runs as PID 1, which ignores SIGTERM unless a handler is set, so
# the trap below is what makes `kubectl delete pod` / `docker stop` graceful.

set -eu

RUST_BIN="${RUST_BIN:-/bin/rust_engine}"
GO_SERVER_BIN="${GO_SERVER_BIN:-/bin/grpc-server}"
SOCKET_PATH="${RUST_SOCKET_PATH:-/tmp/io_rust_engine.sock}"
export RUST_SOCKET_PATH="$SOCKET_PATH"

RUST_PID=""
GO_PID=""

log() { echo "[entrypoint] $*"; }

# stop_process NAME PID: send SIGTERM and wait for exit. The orchestrator's and
# the engine's own shutdown deadlines bound how long this takes.
stop_process() {
    if [ -n "$2" ] && kill -0 "$2" 2>/dev/null; then
        log "stopping $1 (pid $2)"
        kill -TERM "$2" 2>/dev/null || true
        wait "$2" 2>/dev/null || true
    fi
}

shutdown() {
    trap - TERM INT
    log "shutdown requested"
    stop_process "go orchestrator" "$GO_PID"
    stop_process "rust engine" "$RUST_PID"
    log "shutdown complete"
    exit 0
}
trap shutdown TERM INT

log "starting rust engine"
"$RUST_BIN" &
RUST_PID=$!

log "waiting for rust socket at $SOCKET_PATH"
i=1
while [ "$i" -le 50 ]; do
    [ -S "$SOCKET_PATH" ] && break
    if ! kill -0 "$RUST_PID" 2>/dev/null; then
        log "rust engine exited unexpectedly" >&2
        exit 1
    fi
    sleep 0.2
    i=$((i + 1))
done
if [ ! -S "$SOCKET_PATH" ]; then
    log "timed out waiting for rust socket" >&2
    kill -TERM "$RUST_PID" 2>/dev/null || true
    exit 1
fi

log "starting go orchestrator"
"$GO_SERVER_BIN" &
GO_PID=$!

# Supervise: if either process dies on its own, stop the other and exit
# non-zero so the container restarts. `sleep & wait` keeps the shell
# responsive to signals between checks.
while kill -0 "$RUST_PID" 2>/dev/null && kill -0 "$GO_PID" 2>/dev/null; do
    sleep 1 &
    wait $! 2>/dev/null || true
done

trap - TERM INT
if ! kill -0 "$GO_PID" 2>/dev/null; then
    set +e; wait "$GO_PID"; code=$?; set -e
    log "go orchestrator exited unexpectedly (code $code)" >&2
    stop_process "rust engine" "$RUST_PID"
else
    set +e; wait "$RUST_PID"; code=$?; set -e
    log "rust engine exited unexpectedly (code $code)" >&2
    stop_process "go orchestrator" "$GO_PID"
fi
[ "$code" -eq 0 ] && code=1
exit "$code"
