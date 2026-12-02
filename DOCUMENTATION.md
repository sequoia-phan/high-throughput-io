# High-Throughput I/O Logging System — Detailed Documentation

This project experiments with Go-to-Rust ingestion, batching, Unix domain sockets and buffered file writes. The current runnable backend is the Go gRPC orchestrator and Rust engine; the Go agent runs separately.

## Current data flow

1. `cmd/agent/main.go` reads CPU and memory information from `/proc` and invokes unary `UploadMetric` once per entry. It waits for the response, logs it and sleeps 200 µs. The RPC has a two-second deadline. On failure it reconnects; failed TCP probes or readiness checks wait five seconds. `GRPC_SERVER_ADDR` defaults to `127.0.0.1:50099`, and `AGENT_CLIENT_ID` defaults to `vm-pve-host`. The declared sleep flag/environment setting is not used by the loop.
2. `internal/api/grpc_server.go` converts each request to a `LogEntry`, marks the client seen, and submits it to the batch processor. It returns success after `Submit` even if the queue was full and the entry was dropped. The requests/sec log counts unary submissions, including drops, rather than disk writes. A streaming handler also exists, but the bundled agent does not use it; the handler currently returns the receive error at stream end without sending a success response.
3. `internal/service/pipeline.go` uses a 200,000-entry channel with the orchestrator's hard-coded batch size of 20,000. Submission is nonblocking and drops when full. One goroutine collects entries and synchronously flushes at 20,000 entries or a 50 ms ticker; it cannot drain the channel during a flush. The declared `BATCH_SIZE`, `FLUSH_INTERVAL` and corresponding flags are not applied by the current `main`. Shutdown flushes the current batch but does not drain the channel.
4. `internal/storage/uds_engine.go` connects to `/tmp/io_rust_engine.sock` (the dial has no timeout) and keeps one persistent connection. Under a mutex, it serializes each entry as one line of newline-delimited JSON, writes it, then reads Rust's reply before sending the next entry. Each write-and-reply exchange has a deadline of two seconds or the batch context's deadline, whichever is sooner; the batch context (five seconds, from the pipeline) is also checked before each record. A write error, read error, timeout or any reply other than `OK` closes the connection and fails the batch: earlier records were acknowledged, the in-flight record's outcome is uncertain, and the remaining records are discarded. Failed batches are logged and not retried; the next flush reconnects. The pipeline's "Rust Engine acknowledged the write" log means every record in the batch received `OK`.
5. `rust_engine/src/main.rs` accepts UDS connections, validates each JSON line, sends it to a bounded 50,000-entry channel, waits for the writer, and replies `OK` or `ERR` before reading the next line on that connection. The single writer appends to a file through a 64 KiB `BufWriter` and flushes each entry. The file is named `./logs/app_YYYY-MM-DD.log` using the date at startup; it is not automatically rotated. Flush is not `fsync`, so a reply does not guarantee durable storage.

There are two independent Unix socket buffers, a Go channel, a current Go batch, and a Rust channel. Because Go waits for each reply and Rust waits for the writer before replying, exactly one record is in flight on the single Go connection at a time. UDS throughput is therefore bounded by the per-record round trip, and a 20,000-record batch must complete within the five-second batch deadline. Multiple connections would share the Rust channel.

## Other components

- `internal/service/health.go` tracks last-seen timestamps and logs clients that have timed out; it does not expose health metrics.
- `internal/api/log_handler.go` and `router.go` define an HTTP ingestion route, but the current orchestrator does not start that router. `cmd/benchmark` targets an HTTP endpoint, not the active gRPC path.
- `internal/config/config.go` defines `APP_ENV`, `APP_PORT` and `LOG_LEVEL` for its configuration loader; the current gRPC orchestrator does not use it.
- `pkg/telemetry` defines HTTP and UDS metrics, and `pkg/metrics` is a separate example HTTP server. They are not wired into the active orchestrator pipeline.
- Rust serves Prometheus metrics on `RUST_METRICS_ADDR` (default `0.0.0.0:9090`): `rust_write_bytes_total`, `rust_disk_flush_duration_seconds`, `rust_disk_write_failures_total`, `rust_disk_flush_failures_total`, and `rust_invalid_logs_total`. Both failure counters currently increment for either a write or flush failure; the duration histogram records successful flushes.

## Build and run

Requirements: Go 1.26.1 or newer, Rust/Cargo and Linux. The Makefile's Rust release target also needs the `x86_64-unknown-linux-musl` target and a suitable musl toolchain.

```bash
make build-agent build-server
make build-rust
```

From the repository root, start the components in separate terminals:

```bash
./rust_engine/target/x86_64-unknown-linux-musl/release/rust_engine
./bin/release/grpc-server
GRPC_SERVER_ADDR=127.0.0.1:50099 ./bin/release/grpc-agent
```

Alternatively, `scripts/run-local.sh` starts the Rust engine and orchestrator, but not an agent. It runs Rust from `rust_engine/`, so Rust's relative `./logs` directory is under that directory. When run from the repository root as above, logs are under the root's `logs/` directory. The Docker entrypoint starts Rust and the orchestrator with `/app` as working directory; the agent is not started automatically.

Rust's `RUST_SOCKET_PATH` can override its socket, but Go and the container entrypoint currently use the fixed default path. Changing only the Rust variable will prevent them from connecting. No authentication or encryption is configured for gRPC.

## Project structure

- `cmd/agent`, `cmd/orchestrator`: active Go agent and server entry points.
- `cmd/benchmark`: HTTP benchmark; `cmd/worker` is a placeholder.
- `internal/api`, `internal/service`, `internal/storage`, `internal/config`: handlers, pipeline, storage bridge and configuration helper.
- `rust_engine/`: UDS listener, file writer and Rust metrics.
- `deployments/k3s/`: Kustomize base, `homelab` overlay and Argo CD Application; `Dockerfile` and `entrypoint.sh` are at the root.
- `monitoring/prometheus/`: Argo CD Application and Helm values for Prometheus.
- `.github/workflows/ci.yaml`: test, image build/publish, and digest promotion into the homelab overlay. See the README's CI/CD and Monitoring sections.
- `scripts/run-local.sh`: local backend startup helper.
- [grpc_impl/IMPLEMENTATION_PLAN.md](grpc_impl/IMPLEMENTATION_PLAN.md): historical plan, including work still to be implemented.

For future changes, add fields consistently to Go and Rust log models or implement `storage.EngineBridge` for another backend. TLS, streaming-client improvements, load balancing and broader observability remain possible future work; see the preserved implementation plan.
