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
| `BATCH_SIZE` | `-batch-size` | `2000` | records that trigger a flush |
| `QUEUE_CAPACITY` | `-queue-capacity` | `20000` | records buffered before new ones are refused |
| `FLUSH_INTERVAL` | `-flush-interval` | `50ms` | longest wait before a partial batch is flushed |
| `SHUTDOWN_TIMEOUT` | | `20s` | limit for a graceful stop |
| `LOG_LEVEL` | | `info` | `debug`, `info`, `warn` or `error` |
| `PPROF_ADDR` | | off | serve Go profiling at `/debug/pprof/` on this address; use localhost, e.g. `127.0.0.1:6060` |

Sizes must be positive whole numbers and durations need a unit (`50ms`, `20s`).
Any other value stops the process with exit code 2.

### Choosing batch and queue sizes

- A flush is cut off after 5 s (fixed in `internal/pipeline`) and the rest is retried. Keep `BATCH_SIZE` × round trip well below that. The round trip is `ingest_uds_roundtrip_duration_seconds`.
- The queue must drain within `SHUTDOWN_TIMEOUT`, or a restart under load loses the rest. At 2,000 records/s, the default 20,000 takes about 10 s.
- A crash loses whatever is queued. A bigger queue absorbs longer bursts but puts more at risk, and it does not raise sustained throughput.

## Rust engine (`rust_engine`)

| Variable | Default | Meaning |
|---|---|---|
| `RUST_SOCKET_PATH` | `/tmp/io_rust_engine.sock` | socket to listen on; must match the orchestrator |
| `RUST_METRICS_ADDR` | `0.0.0.0:9090` | address for `/metrics`, `/healthz` and `/readyz` |
| `RUST_SHUTDOWN_GRACE_SECS` | `10` | limit for each of the two shutdown phases; invalid values use the default |
| `RUST_LOG_FILE_MAX_MB` | `100` | start a new file when the current one reaches this size |
| `RUST_LOG_TOTAL_MAX_MB` | `1500` | delete the oldest files so that all log files stay within this size |
| `RUST_LOG_LEVEL` | `info` | `debug`, `info`, `warn` or `error` |

Logs go to `./logs`, relative to the working directory: `/app/logs` in the
container, `rust_engine/logs` with `make run-local`. The first file of a day is
`app_YYYY-MM-DD.log`, later ones are `app_YYYY-MM-DD.N.log`. Zero or invalid
sizes use the default. Keep the total below the size of the volume.

## Agent (`grpc-agent`)

See the [agent guide](AGENT.md#2-options).

## Container entrypoint

`entrypoint.sh` uses `RUST_SOCKET_PATH`, plus `RUST_BIN` and `GO_SERVER_BIN` to
locate the two programs. `scripts/run-local.sh` sets the last two.
