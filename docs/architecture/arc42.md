# Architecture: High-Throughput I/O

This follows the [arc42](https://arc42.org) outline. It describes what the code
does today; known gaps are in section 11.

## 1. Introduction and goals

The system collects small records from many hosts and appends them to a file. It
exists to study burst ingestion, batching, Unix sockets and buffered disk I/O.

| Quality goal | What it means here |
|---|---|
| Absorb bursts | gRPC handlers never wait for the disk; a bounded queue sits in between |
| No silent loss | a record is stored, refused with an error, or counted as lost |
| Clean shutdown | on SIGTERM, everything already queued reaches the file, within a deadline |
| Operable | health endpoints, metrics and JSON logs in both processes |

Durability against crashes is **not** a goal of the current design.

## 2. Constraints

- Linux only: the agent reads `/proc`, and the processes talk over a Unix socket.
- The orchestrator and the engine must share a filesystem for the socket, so they run in one container.
- The deployment target is a homelab k3s cluster on amd64 nodes.

## 3. Context and scope

```mermaid
flowchart LR
    agents["Agents<br/>on monitored hosts"] -->|"push records, gRPC"| sys["High-Throughput I/O"]
    prom["Prometheus"] -->|"scrape /metrics"| sys
    k8s["Kubernetes"] -->|"probe /healthz, /readyz"| sys
    sys -->|"append"| vol[("Log volume")]
```

| Interface | Contract |
|---|---|
| gRPC `metrics.MetricsService`, port 50099 | [`proto/metrics.proto`](../../proto/metrics.proto) |
| HTTP, ports 8080 (Go) and 9090 (Rust) | [Observability](../OBSERVABILITY.md) |
| Log file | one JSON object per line: `client_id`, `timestamp` (Unix seconds from the bundled agent), `level`, `message`, optional `payload` |

There is no interface for reading records back.

## 4. Solution strategy

- **Separate receiving from writing.** Handlers put records in a bounded Go channel. One worker moves them to the engine.
- **Refuse rather than drop.** When the queue is full, the sender gets an error and keeps the record.
- **Retry until stored.** Records the engine did not acknowledge are sent again.
- **Acknowledge each record.** The engine answers `OK` only after the record is written to the file, so the orchestrator knows exactly how much of a failed batch was stored.
- **One writer.** A single Rust task owns the file, so lines never interleave.

## 5. Building blocks

```mermaid
flowchart TB
    subgraph host["Monitored host"]
        agent["internal/agent"]
    end
    subgraph container["Container"]
        subgraph go["Go orchestrator"]
            api["internal/api<br/>gRPC service"]
            pipe["internal/pipeline<br/>queue and batch worker"]
            uds["internal/storage<br/>socket client"]
            pres["internal/presence<br/>agent online/offline"]
            api --> pipe --> uds
            api --> pres
        end
        subgraph rust["Rust engine"]
            conn["conn.rs<br/>one task per client"]
            writer["writer.rs<br/>single writer task"]
            conn -->|"channel, 50,000"| writer
        end
        uds -->|"Unix socket"| conn
    end
    agent -->|"gRPC"| api
    writer --> file[("logs/app_DATE.log")]
```

| Go package | Responsibility |
|---|---|
| `cmd/agent`, `cmd/orchestrator` | entry points: load settings, handle signals, set the exit code |
| `internal/agent` | sample CPU and memory, push records, reconnect |
| `internal/orchestrator` | settings, wiring, startup and shutdown order |
| `internal/api` | gRPC handlers and request metrics |
| `internal/pipeline` | bounded queue, batching, loss accounting, drain |
| `internal/storage` | record model, `EngineBridge` interface, Unix socket client |
| `internal/presence` | logs when an agent connects, goes quiet for 15 s, or returns |
| `internal/observability` | metrics, logger, health endpoints |
| `internal/metricspb` | generated from `proto/metrics.proto`; do not edit |

| Rust module | Responsibility |
|---|---|
| `main.rs` | startup, accept loop, shutdown order |
| `config.rs` | settings from the environment |
| `conn.rs` | socket protocol and record validation |
| `writer.rs` | append, flush and acknowledge; fsync on shutdown |
| `state.rs`, `http.rs` | health state and the HTTP endpoints |
| `metrics.rs`, `logging.rs` | Prometheus metrics and JSON logs |

## 6. Runtime view

### A record's path

```mermaid
sequenceDiagram
    participant A as Agent
    participant G as gRPC handler
    participant Q as Queue and worker
    participant R as Rust connection
    participant W as Rust writer
    A->>G: UploadMetric(record)
    G->>Q: Submit
    G-->>A: success, or RESOURCE_EXHAUSTED if the queue is full
    Note over Q: flush at 2,000 records or every 50 ms
    loop each record in the batch
        Q->>R: JSON line
        R->>W: validated line
        W->>W: write and flush (no fsync)
        W-->>R: result
        R-->>Q: OK or ERR reason
    end
```

Success means queued, not stored. If the queue is full, the agent keeps the
record and sends it again after a pause. `StreamMetrics` feeds the same queue and
stops reading while it is full; the bundled agent does not use it.

### Socket protocol

The orchestrator keeps one connection open. It sends one JSON line, then waits
for `OK` or `ERR <reason>` before sending the next. Each exchange is limited to
2 s, and a whole flush to 5 s.

If an exchange fails, the connection is closed and delivery is retried, with
pauses from 100 ms up to 2 s:

| Records | What happens | Counted as |
|---|---|---|
| before the failure | stored | `ingest_records_written_total` |
| the one in flight | retried; it may already be stored, so it can appear twice | `ingest_records_retried_total` |
| after it | retried | `ingest_records_retried_total` |
| an invalid one | discarded, so it cannot block the others | `ingest_records_failed_total` |

Delivery is therefore **at least once**. Meanwhile the queue fills up and agents
are told to wait.

### Shutdown

The orchestrator stops first and drains its queue into the engine; then the
engine drains, flushes and fsyncs. The steps and deadlines are in
[Observability](../OBSERVABILITY.md#graceful-shutdown).

## 7. Deployment view

One pod with one container runs `entrypoint.sh`, which starts the engine, waits
for its socket, starts the orchestrator and supervises both. If either dies, the
container exits and Kubernetes restarts it. Logs go to a persistent volume.
See [Deployment](../DEPLOYMENT.md).

The deployment runs one replica and uses the `Recreate` strategy, so a rollout
has a short gap in which agents cannot connect.

## 8. Cross-cutting concepts

- **Configuration:** environment variables, with flags for some Go settings. Invalid orchestrator and agent values stop the process at startup. See [Configuration](../CONFIGURATION.md).
- **Metrics:** labels come from small fixed sets. Client IDs and error texts are never labels.
- **Logging:** one JSON object per line on stdout, with nothing per record at `info`. Alloy sends pod logs and node journals to Loki, kept 7 days and searched in Grafana (`docs/LOGGING.md`).
- **Alerting:** 11 Prometheus rules, sent to Slack by Alertmanager, each with a runbook (`docs/ALERTING.md`).
- **Backpressure:** a slow engine slows the batch worker, the queue fills, and agents are told to wait.
- **Disk use:** log files rotate by day and size, and the oldest are deleted to respect a total limit.
- **Security:** no TLS, authentication or rate limit on gRPC. The container runs as a non-root user.

## 9. Architecture decisions

These choices are visible in the code, but the reasons were not recorded at the
time. Record new decisions as numbered files in `docs/architecture/decisions/`.

| Decision | Consequence |
|---|---|
| Two processes joined by a Unix socket | each can be changed alone; costs a round trip and JSON encoding per record |
| One record in flight | exact accounting after a failure; caps throughput at 1 / round trip |
| Refuse records when the queue is full | handlers stay fast and nothing is lost silently; agents fall behind under sustained overload |
| Retry until acknowledged | no loss when the engine is slow or the disk is full; rare duplicates |
| Flush per record, fsync only on shutdown | survives a process crash, but not a power loss |
| Images deployed by digest, from Git | the running version is always visible in Git |

## 10. Quality requirements

| Scenario | Expected |
|---|---|
| SIGTERM with records queued | all stored within `SHUTDOWN_TIMEOUT` (20 s), or the remainder counted as `shutdown` drops |
| Engine unreachable | readiness fails; flushing resumes by itself once the engine is back |
| Disk write fails | the record is answered `ERR` and retried; engine readiness fails until a write succeeds |
| Engine five times slower than arrivals | nothing that was accepted is lost |
| Batch worker stuck for over 30 s | liveness fails and Kubernetes restarts the pod |

The first is covered by `TestShutdownDrainsQueue` in `internal/orchestrator`.

## 11. Risks and technical debt

| # | Risk | Severity | Direction |
|---|---|---|---|
| 1 | **Throughput is capped** by waiting for each acknowledgement, not by CPU: between about 2,000 and 8,000 records/s in lab runs. | High | send ahead while reading acknowledgements in order, and group writes in the engine |
| 2 | **A crash loses the queue**, up to 20,000 records already confirmed to agents. | Medium | confirm only after storing, or write the queue to disk |
| 3 | **Retention deletes data** that exists nowhere else. | Medium | ship closed files to other storage |
| 4 | **gRPC is open to the network** through a NodePort, with no TLS or authentication. | Medium | TLS plus a token, or a network policy |
| 5 | **A retried record can be stored twice.** | Low | add a record ID and remove duplicates when reading |
| 6 | **Agents are never forgotten.** `presence` keeps one entry per client ID for the life of the process. | Low | evict entries that have been offline for long |

The throughput figures come from one machine, on 2026-12-06 and 2026-12-18.
Measure again on your own hardware.

## 12. Glossary

| Term | Meaning |
|---|---|
| Record | one log entry sent by an agent |
| Batch | records flushed together by the worker; still sent one by one |
| Flush (Go) | sending a batch to the engine |
| Flush (Rust) | handing buffered bytes to the operating system; not an fsync |
| Acknowledged | the engine answered `OK`: written to the file, not necessarily on physical disk |
| Drop | a record the system knows it lost |
| Engine | the Rust process |
