# Observability and Operations

This page lists every metric, endpoint, log format and shutdown behaviour the
backend exposes. The architecture is unchanged: agent → gRPC → Go
orchestrator → Unix socket → Rust engine → file.

## Endpoints

| Process | Default address | Path | Purpose |
|---|---|---|---|
| Go orchestrator | `0.0.0.0:50099` (`GRPC_ADDR`) | gRPC `metrics.MetricsService` | ingestion |
| Go orchestrator | `0.0.0.0:8080` (`OPS_HTTP_ADDR`) | `GET /metrics` | Prometheus metrics (Go + runtime + process) |
| | | `GET /healthz` | liveness |
| | | `GET /readyz` | readiness |
| Rust engine | `0.0.0.0:9090` (`RUST_METRICS_ADDR`) | `GET /metrics` | Prometheus metrics (Rust) |
| | | `GET /healthz` | liveness |
| | | `GET /readyz` | readiness |

Health endpoints return JSON with `200` when healthy or ready and `503` otherwise.
Unknown paths return `404`. Rust also returns `405` for any method other than `GET`.

### Go `/healthz` (liveness)

Fails only if the batch worker has stopped making progress for more than 30 s,
for example if it is stuck in a call that never returns. A restart is the right
fix in that case. During shutdown it keeps returning `200`.

```json
{"status":"ok"}
{"status":"unhealthy","reason":"batch worker has made no progress for 41s"}
```

### Go `/readyz` (readiness)

Ready only if **all** of these hold:

| Check | Fails when |
|---|---|
| `shutdown` | a SIGTERM/SIGINT was received (draining) |
| `grpc` | the gRPC server is not serving yet, or has stopped |
| `rust_engine` | the Rust socket does not accept a connection (cached for 1 s) |
| `pipeline` | 3 or more consecutive batch flushes have failed (clears on the next success) |

```json
{"status":"ready","checks":{"grpc":"ok","pipeline":"ok","rust_engine":"ok"}}
{"status":"not_ready","checks":{"grpc":"ok","pipeline":"3 consecutive batch flushes failed: uds rejected failed after 0 acknowledged records: rust rejected record 0: ERR flush: No space left on device","rust_engine":"ok"}}
```

### Rust `/healthz` and `/readyz`

- **Liveness** fails only if the disk-writer task has exited after starting, which leaves the process unable to write.
- **Readiness** fails while shutting down, before the socket is bound, when the log file could not be opened, or when the most recent write/flush failed. It recovers on the next successful write. The `reason` field carries the last error.

## Go metrics (`:8080/metrics`)

Every label has a small, fixed set of values. Client IDs, addresses and error
text are never used as labels.

| Metric | Type | Labels | Meaning |
|---|---|---|---|
| `ingest_grpc_requests_total` | counter | `method`, `code` | RPCs handled, by final gRPC status code (`OK`, `Unavailable`, …) |
| `ingest_grpc_request_errors_total` | counter | `method`, `code` | RPCs with a non-OK code, or OK with `success=false` (`code="rejected"`) |
| `ingest_grpc_request_duration_seconds` | histogram | `method` | handler latency; for `StreamMetrics`, the whole stream |
| `ingest_records_received_total` | counter | – | records received by the handlers |
| `ingest_records_enqueued_total` | counter | – | records accepted into the queue |
| `ingest_records_dropped_total` | counter | `reason` = `queue_full` \| `batch_failed` \| `shutdown` | records that never reached Rust |
| `ingest_records_written_total` | counter | – | records acknowledged `OK` by Rust (**end-to-end throughput**) |
| `ingest_records_failed_total` | counter | – | in-flight records of failed batches (outcome uncertain) |
| `ingest_queue_depth` | gauge | – | records waiting in the Go queue |
| `ingest_queue_capacity` | gauge | – | queue capacity (200,000) |
| `ingest_batches_total` | counter | `result` = `success` \| `failure` | batch flushes |
| `ingest_batch_flush_duration_seconds` | histogram | `result` | time to send a batch and receive every ACK |
| `ingest_batch_size_records` | histogram | – | records per batch |
| `ingest_uds_connect_attempts_total` | counter | `result` | dials to the Rust socket |
| `ingest_uds_failures_total` | counter | `op` = `dial` \| `write` \| `read_ack` \| `rejected` \| `marshal` \| `canceled` | UDS communication failures |
| `ingest_uds_connected` | gauge | – | 1 while a connection to Rust is open |
| `ingest_uds_roundtrip_duration_seconds` | histogram | – | per-record write → `OK` latency |
| `go_*`, `process_*` | – | – | standard Go runtime and process collectors |

How the record counters add up, for a running process (records still queued are not yet counted):
`received = enqueued + dropped{queue_full}` and
`enqueued = written + failed + dropped{batch_failed} + dropped{shutdown} + queue_depth + current batch`.

**Note:** unary `UploadMetric` still returns `success=true` when the queue is
full, as before. Those drops appear only in `ingest_records_dropped_total{reason="queue_full"}`.

## Rust metrics (`:9090/metrics`)

| Metric | Type | Labels | Meaning |
|---|---|---|---|
| `rust_write_bytes_total` | counter | – | bytes written and flushed |
| `rust_records_written_total` | counter | – | records written and flushed (each answered `OK`) |
| `rust_disk_flush_duration_seconds` | histogram | – | successful flush latency (buckets 10 µs–1 s) |
| `rust_disk_write_failures_total` | counter | – | failed writes into the buffer, including records rejected because the file could not be opened |
| `rust_disk_flush_failures_total` | counter | – | failed flushes |
| `rust_invalid_logs_total` | counter | – | lines rejected as invalid JSON |
| `rust_writer_queue_depth` | gauge | – | records waiting for the disk writer |
| `rust_uds_connections_active` | gauge | – | open UDS client connections (readiness probes appear briefly) |
| `rust_uds_connections_total` | counter | – | UDS connections accepted |
| `rust_uds_errors_total` | counter | `op` = `accept` \| `read` \| `reply` | UDS socket errors |

Changed from the previous version: the write and flush failure counters now
count only their own failure type (before, both increased on either kind of
failure), and the flush histogram uses finer buckets because flushes take
microseconds.

## Useful PromQL

```promql
# End-to-end throughput (records/s acknowledged by Rust)
rate(ingest_records_written_total[1m])

# Drops by reason
sum by (reason) (rate(ingest_records_dropped_total[5m]))

# gRPC error ratio
sum(rate(ingest_grpc_request_errors_total[5m])) / sum(rate(ingest_grpc_requests_total[5m]))

# p99 gRPC latency / p99 per-record UDS round trip / p99 disk flush
histogram_quantile(0.99, sum by (le) (rate(ingest_grpc_request_duration_seconds_bucket[5m])))
histogram_quantile(0.99, sum by (le) (rate(ingest_uds_roundtrip_duration_seconds_bucket[5m])))
histogram_quantile(0.99, sum by (le) (rate(rust_disk_flush_duration_seconds_bucket[5m])))

# Queue saturation (0–1)
ingest_queue_depth / ingest_queue_capacity

# UDS failures by operation
sum by (op) (rate(ingest_uds_failures_total[5m]))
```

## Structured logs

Both processes write one JSON object per line to stdout.

- **Go** (`log/slog`): `time`, `level`, `msg`, `service` (`orchestrator`/`agent`), `component` (`pipeline`, `uds`, `grpc`, `agent_health`) plus event fields such as `records`, `acked`, `discarded`, `duration_ms`, `consecutive_failures`, `error`.
- **Rust**: `time` (UTC), `level`, `msg`, `service` (`rust_engine`) plus event fields such as `path`, `error`, `consecutive_failures`, `signal`.

Levels are set by `LOG_LEVEL` (Go) and `RUST_LOG_LEVEL` (Rust): `debug`,
`info` (default), `warn`, `error`. Nothing is logged per record at `info`.
Per-batch success, per-push agent logs and UDS connect/disconnect are logged
at `debug`. Repeated failures are rate-limited:

- queue-full drops are summarised at most once a second (`"queue full, records dropped"`, with a count);
- disk-write failures are logged on the first failure and then every 1000th;
- agent offline/online is logged only when it changes.

Example messages to search for:

| Message | Meaning |
|---|---|
| `batch flush failed` | a batch did not get every ACK; see `acked`, `discarded`, `error` |
| `batch flush recovered` | first success after failures |
| `queue full, records dropped` | the Go queue overflowed |
| `closed rust engine connection after error` | UDS connection reset; the next flush reconnects |
| `disk write failed` / `disk writes recovered` | Rust file I/O errors |
| `agent offline: no push received` | an agent stopped pushing for 15 s |

## Graceful shutdown

The container's `entrypoint.sh` runs as PID 1. It handles SIGTERM/SIGINT and stops the processes in order:

1. **Go orchestrator** (SIGTERM):
   - readiness turns `503`;
   - the gRPC server stops accepting new RPCs and waits for in-flight ones;
   - the batch worker drains the **whole** queue to Rust;
   - the socket is closed;
   - the ops HTTP server stops last.

   Everything is bounded by `SHUTDOWN_TIMEOUT` (default `20s`). Records still undelivered at the deadline are counted in `ingest_records_dropped_total{reason="shutdown"}` and the process exits with code 1.
2. **Rust engine** (SIGTERM):
   - readiness turns `503`;
   - it stops accepting connections and removes the socket file;
   - each connection finishes the record it is processing, then closes;
   - the writer drains its queue, then flushes and **fsyncs** the file.

   Each phase is bounded by `RUST_SHUTDOWN_GRACE_SECS` (default `10`).

If either process exits on its own, the entrypoint stops the other one and
exits non-zero so the container is restarted.

With the defaults, a full stop can take up to about 20 s (Go) plus 2 × 10 s
(Rust) in the worst case. Kubernetes' default `terminationGracePeriodSeconds`
is 30 s, so in a pathological case Kubernetes can SIGKILL before Rust finishes.
In normal operation both stop in well under a second.

## Configuration (environment)

| Variable | Process | Default |
|---|---|---|
| `GRPC_ADDR` | orchestrator | `0.0.0.0:50099` |
| `OPS_HTTP_ADDR` | orchestrator | `0.0.0.0:8080` |
| `RUST_SOCKET_PATH` | orchestrator, Rust, entrypoint | `/tmp/io_rust_engine.sock` |
| `SHUTDOWN_TIMEOUT` | orchestrator | `20s` |
| `LOG_LEVEL` | orchestrator, agent | `info` |
| `RUST_METRICS_ADDR` | Rust | `0.0.0.0:9090` |
| `RUST_SHUTDOWN_GRACE_SECS` | Rust | `10` |
| `RUST_LOG_LEVEL` | Rust | `info` |

The orchestrator and the entrypoint now read `RUST_SOCKET_PATH` too, so one
variable changes the socket path everywhere.

## Kubernetes, Prometheus and Grafana

**Deployment** (`deployments/k3s/base/deployment.yaml`):

- container ports `grpc` 50099, `metrics` 9090 (Rust) and `ops` 8080 (Go);
- `livenessProbe` → `GET /healthz` on `ops`, `readinessProbe` → `GET /readyz` on `ops`;
- `terminationGracePeriodSeconds: 45`, so the worst-case shutdown above fits.

**Scraping** (`monitoring/prometheus/values.yaml`, read by the `prometheus` Argo app from the `dev` branch): the `high-throughput-io` job finds the running `app=high-throughput-io` pods in namespace `ingestion` and scrapes both the `metrics` and `ops` ports, adding the label `component` = `rust_engine` | `orchestrator`. The pod has no `prometheus.io/*` annotations, so nothing else scrapes it. The scrape interval is 30 s, so use windows of `[2m]` or more in `rate()`.

**Grafana** (`monitoring/grafana/`, Argo app `grafana`, chart `grafana-community/grafana`):

- UI: `http://<any node IP>:30300` (NodePort), user `admin`. The password is generated on first install:
  `kubectl -n monitoring get secret grafana -o jsonpath='{.data.admin-password}' | base64 -d`
- The Prometheus data source and the **High-Throughput IO** dashboard are provisioned from Git. Each JSON file in `monitoring/grafana/dashboards/` becomes a ConfigMap labelled `grafana_dashboard: "1"`, which the Grafana sidecar loads.
- Grafana has no volume, so changes made only in the UI are lost when the pod restarts. To change the dashboard, edit the JSON (or export it from the UI: *Share → Export → Save to file*), commit it to `dev` and sync the `grafana` app.

The dashboard rows:

| Row | Shows |
|---|---|
| Overview | targets up, Go → Rust socket, end-to-end throughput, drops in the time range, gRPC error ratio, Go queue saturation |
| Throughput | records/s received vs written (Go and Rust), disk bytes/s, gRPC requests by code |
| Errors and drops | drops by reason, socket failures by op, Rust disk/socket errors, gRPC errors, batch results, reconnects |
| Latency | p50/p95/p99 of gRPC handler, per-record round trip, Rust disk flush, batch flush; batch size |
| Saturation and resources | queue depths vs capacity, container and Go CPU/memory, Rust socket connections, goroutines |

The Rust engine exports no `process_*` metrics, so CPU and memory come from cAdvisor (`container_*` for the whole container) next to the Go process's own metrics.
