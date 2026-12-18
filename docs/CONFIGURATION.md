# Configuration

Settings come from environment variables. Where a flag exists, it wins over the
variable, which wins over the default. [`.env.example`](../.env.example) lists
every variable with its default, but nothing loads that file automatically.

## Orchestrator (`grpc-server`)

| Variable | Flag | Default | Meaning |
|---|---|---|---|
| `GRPC_ADDR` | | `0.0.0.0:50099` | gRPC listen address |
| `OPS_HTTP_ADDR` | | `0.0.0.0:8080` | address for `/metrics`, `/healthz` and `/readyz` |
| `RUST_SOCKET_PATH` | | `/tmp/io_rust_engine.sock` | engine socket |
| `BATCH_SIZE` | `-batch-size` | `20000` | records that trigger a flush |
| `QUEUE_CAPACITY` | `-queue-capacity` | 10 × batch size | records buffered before new ones are dropped |
| `FLUSH_INTERVAL` | `-flush-interval` | `50ms` | longest wait before a partial batch is flushed |
| `SHUTDOWN_TIMEOUT` | | `20s` | limit for a graceful stop |
| `LOG_LEVEL` | | `info` | `debug`, `info`, `warn` or `error` |
| `PPROF_ADDR` | | off | serve Go profiling at `/debug/pprof/` on this address; use localhost, e.g. `127.0.0.1:6060` |

Sizes must be positive whole numbers and durations need a unit (`50ms`, `20s`).
Any other value stops the process with exit code 2.

### Choosing batch and queue sizes

- A flush is cut off after 5 s (fixed in `internal/pipeline`) and the remaining records are lost. Keep `BATCH_SIZE` × round trip well below that. The round trip is `ingest_uds_roundtrip_duration_seconds`.
- Set `QUEUE_CAPACITY` yourself when you lower `BATCH_SIZE`, or the queue shrinks with it.
- A bigger queue absorbs longer bursts and uses more memory. It does not raise sustained throughput.

For example, `BATCH_SIZE=2000 QUEUE_CAPACITY=200000` keeps today's buffer while
letting a full batch finish in about 1 s at a 0.45 ms round trip.

## Rust engine (`rust_engine`)

| Variable | Default | Meaning |
|---|---|---|
| `RUST_SOCKET_PATH` | `/tmp/io_rust_engine.sock` | socket to listen on; must match the orchestrator |
| `RUST_METRICS_ADDR` | `0.0.0.0:9090` | address for `/metrics`, `/healthz` and `/readyz` |
| `RUST_SHUTDOWN_GRACE_SECS` | `10` | limit for each of the two shutdown phases; invalid values use the default |
| `RUST_LOG_LEVEL` | `info` | `debug`, `info`, `warn` or `error` |

Logs go to `./logs`, relative to the working directory: `/app/logs` in the
container, `rust_engine/logs` with `make run-local`.

## Agent (`grpc-agent`)

See the [agent guide](AGENT.md#2-options).

## Container entrypoint

`entrypoint.sh` uses `RUST_SOCKET_PATH`, plus `RUST_BIN` and `GO_SERVER_BIN` to
locate the two programs. `scripts/run-local.sh` sets the last two.
