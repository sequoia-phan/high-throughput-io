#!/usr/bin/env bash
# Local troubleshooting lab: run the Rust engine and the Go orchestrator on
# loopback-only ports, separate from the k3s deployment and scripts/run-local.sh.
#
#   scripts/lab/stack.sh start [BATCH_SIZE]   build if needed, start both (default batch 20000)
#   scripts/lab/stack.sh restart-go BATCH_SIZE  restart only the orchestrator
#   scripts/lab/stack.sh stop
#   scripts/lab/stack.sh status
#
# Ports: gRPC 127.0.0.1:50199, ops 127.0.0.1:18080 (/metrics /healthz /readyz),
# pprof 127.0.0.1:16060 (/debug/pprof/), Rust metrics 127.0.0.1:19090.
# Files (logs, socket, outputs) go to $LAB_DIR (default /tmp/hti-lab).
set -euo pipefail

REPO="$(cd "$(dirname "${BASH_SOURCE[0]}")/../.." && pwd)"
LAB_DIR="${LAB_DIR:-/tmp/hti-lab}"
GO_BIN="$REPO/bin/release/grpc-server"
RUST_BIN="$REPO/rust_engine/target/release/rust_engine"
mkdir -p "$LAB_DIR"

stop_proc() { # stop_proc <exact process name>
  local p
  for p in $(pgrep -x "$1" || true); do kill -INT "$p"; done
  while pgrep -x "$1" >/dev/null; do sleep 0.2; done
}

start_go() {
  local batch="${1:-20000}"
  (cd "$LAB_DIR" && RUST_SOCKET_PATH="$LAB_DIR/rust.sock" GRPC_ADDR=127.0.0.1:50199 \
    OPS_HTTP_ADDR=127.0.0.1:18080 PPROF_ADDR=127.0.0.1:16060 BATCH_SIZE="$batch" \
    nohup "$GO_BIN" >"$LAB_DIR/go.out" 2>&1 &)
  for _ in $(seq 50); do curl -sf 127.0.0.1:18080/readyz >/dev/null && break; sleep 0.1; done
  echo "orchestrator: batch_size=$batch  $(curl -s 127.0.0.1:18080/readyz)"
}

case "${1:-}" in
  start)
    [[ -x "$GO_BIN" ]] || (cd "$REPO" && go build -o "$GO_BIN" ./cmd/orchestrator)
    [[ -x "$RUST_BIN" ]] || (cd "$REPO/rust_engine" && cargo build --release)
    rm -f "$LAB_DIR/rust.sock"
    (cd "$LAB_DIR" && RUST_SOCKET_PATH="$LAB_DIR/rust.sock" RUST_METRICS_ADDR=127.0.0.1:19090 \
      nohup "$RUST_BIN" >"$LAB_DIR/rust.out" 2>&1 &)
    for _ in $(seq 50); do [[ -S "$LAB_DIR/rust.sock" ]] && break; sleep 0.1; done
    echo "rust engine: socket $LAB_DIR/rust.sock"
    start_go "${2:-20000}"
    ;;
  restart-go)
    stop_proc grpc-server
    start_go "${2:?usage: stack.sh restart-go BATCH_SIZE}"
    ;;
  stop)
    stop_proc grpc-server
    stop_proc rust_engine
    echo "stopped"
    ;;
  status)
    pgrep -ax 'grpc-server|rust_engine' || echo "not running"
    ;;
  *)
    sed -n 2,13p "$0"; exit 2
    ;;
esac
