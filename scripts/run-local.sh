#!/usr/bin/env bash
# Build and run the Rust engine and the Go orchestrator locally until Ctrl+C.
# Startup, supervision and shutdown order are those of the container
# (entrypoint.sh). Records go to rust_engine/logs/. Settings are read from the
# environment; see docs/CONFIGURATION.md.
set -euo pipefail

REPO="$(cd "$(dirname "${BASH_SOURCE[0]}")/.." && pwd)"

for tool in cargo go; do
  command -v "$tool" >/dev/null || { echo "error: $tool not found in PATH" >&2; exit 1; }
done

(cd "$REPO/rust_engine" && cargo build --release)
(cd "$REPO" && go build -o bin/release/grpc-server ./cmd/orchestrator)

cd "$REPO/rust_engine" # the engine writes to ./logs
export RUST_BIN="$REPO/rust_engine/target/release/rust_engine"
export GO_SERVER_BIN="$REPO/bin/release/grpc-server"
exec sh "$REPO/entrypoint.sh"
