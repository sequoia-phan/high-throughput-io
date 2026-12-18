# Skill: Go-to-Rust bridge

Guidance for AI agents changing the link between the orchestrator and the
storage engine. Background: `docs/architecture/arc42.md`, section 6.

## Where things are

- **Client (Go):** `internal/storage/uds.go`; record model in `internal/storage/storage.go`.
- **Server (Rust):** `rust_engine/src/conn.rs` (protocol) and `writer.rs` (file).
- **Socket:** `RUST_SOCKET_PATH`, default `/tmp/io_rust_engine.sock`, read by both processes and `entrypoint.sh`.

## Rules

- One JSON object per line, ending in `\n`. Rust answers every line, in order, with `OK` or `ERR <reason>`.
- Rust answers `OK` only after the line is written and flushed.
- Never reuse a connection after a failed exchange: a late answer would be matched to the wrong record.
- `BatchError.Acked` must be exact. The pipeline's loss counters depend on it.
- New record fields must be optional in Rust (`#[serde(default)]`).

## Debugging

1. `curl 127.0.0.1:8080/readyz` shows whether Go can reach the socket.
2. `curl 127.0.0.1:9090/readyz` shows whether Rust can write, and the last error.
3. `ingest_uds_failures_total{op=...}` shows which step fails.

Check changes with `make test`, then `make run-local` and `make run-agent`.
