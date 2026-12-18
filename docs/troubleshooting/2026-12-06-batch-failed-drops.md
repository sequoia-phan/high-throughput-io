# Investigation: 4K `batch_failed` drops and the ~2K req/s ceiling

- **Date:** 2026-12-06 (incident at 02:26 UTC / 09:26 browser time)
- **Branch:** `troubleshooting`, merged to `main` in PR #10
- **Status:** loss fixed on 2026-12-18 (section 7); the throughput ceiling remains

## 1. Symptom

During a load test with 5 agents against the k3s cluster:

- **Throughput:** peaked at ~2.1K req/s, then settled at ~1.9K.
- **Drops:** the Grafana tile *Records dropped* turned red with **4K**. The reason was `batch_failed`, and a `write` spike showed in *Go → Rust socket failures*.

## 2. How the investigation went (the SRE loop)

| Step | Question | Where I looked | Answer |
|---|---|---|---|
| 1 | Is the server slow to answer? | `ingest_grpc_request_duration_seconds` p50/p99 | No: 30 µs / 90 µs. |
| 2 | Is anything lost? | `ingest_records_dropped_total` by `reason` | Yes: 4,156 `batch_failed`, all in one minute. |
| 3 | What exactly failed? | orchestrator logs (`kubectl logs`, `level=ERROR`) | Two flushes hit the 5 s `flushTimeout`; the unacknowledged part was discarded. |
| 4 | What changed in that minute? | cAdvisor CPU and throttling, queue depth, Rust flush time | Pod CPU at its **1-core limit** and **22–28% throttled**; Go queue jumped to 1,824. Disk was fine. |
| 5 | Can I reproduce it without Kubernetes? | local lab (section 4) | Yes, even with **no CPU limit**. |
| 6 | Where does the CPU go, and what limits throughput? | Go CPU profile (`pprof`) and code reading | See section 3. |

**Lesson 1:** start from the user-facing symptom (drops), follow the `reason` label to the log line, and only then look at resources. The first guess, "the agents are the limit", was wrong. The second, "the CPU limit is the cause", was only the trigger.

## 3. Root cause

### 3.1 The Go → Rust link is stop-and-wait

`internal/storage/uds_engine.go` `WriteBatch` works like this for each record:

```
Go:   marshal JSON → set deadline → write() ─────────────▶ Rust: read line → parse JSON
                                                                  → send to writer task
                                                                  → write + flush file
Go:   read() ◀── "OK\n" ───────────────────────────────── Rust: reply
      (next record only now)
```

Only **one record is in flight at a time**. Each one costs a full round trip: about 6 system calls and 4 thread wake-ups across two processes. That's **~0.4–0.5 ms per record**, so the link can't go above **~2,000 records/s**, no matter how much CPU is free. Rust uses only 0.2 cores and the UDS code only ~5% of Go's CPU: the link is **latency-bound, not CPU-bound**.

### 3.2 Above the ceiling, the timeout turns slowness into data loss

`cmd/orchestrator/main.go` uses `batchSize = 20000`, and `internal/service/pipeline.go` uses `flushTimeout = 5s`:

1. Records arrive faster than ~2K/s, so the batch worker falls behind and batches grow toward 20,000.
2. 20,000 × 0.45 ms ≈ **9 s**, which is more than the 5 s timeout, so the flush is cut off after ~8–9K records.
3. Everything after the cut is discarded (`batch_failed`).
4. The next batch already holds 5 s of new records, so it fails too. That repeats while the overload lasts. It's a **failure loop**, not a single error.

The settings are inconsistent with each other: **a full-size batch can never finish within the flush timeout.**

### 3.3 Why it showed up in the cluster at ~1.9K

- **The load:** 5 agents at `-interval 1ms` pushed ~1.9K/s, just below the ceiling.
- **The CPU limit:** the pod normally runs at ~0.86 of its 1-core limit, mostly gRPC work.
- **What tipped it:** for one minute it hit the limit. CFS throttling paused it about 25% of the time, which made each round trip slower and pushed the ceiling below the arrival rate.
- **The result:** the failure loop from 3.2 ran for two flushes, then the load fell back under the ceiling and it recovered by itself.

So the throttling was the **trigger**; the stop-and-wait link plus an over-sized batch was the **cause**.

### 3.4 Where the Go CPU goes

From the 30 s profile with 5 agents (1.2 cores in total):

| Share | What |
|---|---|
| ~25% | gRPC `loopyWriter`: one `write()` system call per unary response |
| ~23% | gRPC reading frames: `read()` system calls, HTTP/2 framing |
| ~10% | `runtime.newstack` / `copystack`: goroutine stacks growing for every RPC |
| ~6% | allocation and GC |
| ~5% | the UDS `WriteBatch` path |

That's about **260 µs of CPU per received record**. Unary RPCs carrying one tiny record each are expensive: the cost is per call, not per byte.

### 3.5 A silent loss: `queue_full` still answers `Success: true`

`internal/api/grpc_server.go` `UploadMetric` ignores the result of `Submit`. When the queue is full the record is dropped, but the agent is told it succeeded, so the agent's `pushed_total` overcounts. This is documented in the code as intentional. The drop is visible in `ingest_records_dropped_total{reason="queue_full"}`, but not to the client.

## 4. Reproduce it locally

The scripts rely on two orchestrator settings (see `docs/CONFIGURATION.md`):

- **`PPROF_ADDR`:** turns on `/debug/pprof/` on its own listener. It's off by default and never on the ops port.
- **`BATCH_SIZE`:** the default was 20000 at the time and is now 2000.

```bash
make build-agent
go build -o bin/release/grpc-server ./cmd/orchestrator
(cd rust_engine && cargo build --release)

scripts/lab/stack.sh start 20000          # loopback ports; files in /tmp/hti-lab
scripts/lab/bench.sh batch20000 5 30      # 5 agents, -interval 0, 30 s
go tool pprof -top -cum /tmp/hti-lab/batch20000/cpu.pprof | head -40
go tool pprof -http 127.0.0.1:8088 /tmp/hti-lab/batch20000/cpu.pprof   # flame graph in a browser

scripts/lab/stack.sh restart-go 2000      # same load, smaller batch
scripts/lab/bench.sh batch2000 5 30
scripts/lab/stack.sh stop
```

### Results (2026-12-06, Proxmox host, other VMs running)

| Run | Agents | Received/s | Written/s | Go CPU | Drops |
|---|---|---|---|---|---|
| `batch20000` | 5 | 4,812 | **1,759** | 1.24 cores | **51,930 `batch_failed`**, 5 failed flushes |
| `one-agent` (batch 20000) | 1 | 2,004 | 2,005 | 0.89 cores | 0 |
| `batch2000` | 5 | 4,834 | **1,774** | 1.27 cores | **87,742 `queue_full`**, 0 failed flushes |

What the three runs show:

- **The ceiling is fixed:** written/s stays at ~1.8–2.0K whatever the batch size or number of agents.
- **One agent is just under the ceiling,** so nothing drops.
- **A smaller batch stops the failure loop** (0 failed flushes), but the overload then turns into `queue_full` drops at the entrance. That's more honest, but just as lossy.

**Lesson 2:** tuning a knob (batch size) changes *where* the system drops data. Only raising the bottleneck's capacity changes *how much* it can take.

## 5. Possible fixes (not implemented)

Ordered by impact on the ceiling.

| # | Change | Effect | Risk / cost |
|---|---|---|---|
| A | **Pipeline the UDS link.** Go writes the whole batch through a buffered writer while a second goroutine reads the `OK`s in order. | Removes the per-record round trip; expected several times the throughput. | Moderate code change. ACK order and partial-failure accounting must stay exact. Needs a reader goroutine, or Rust's replies can deadlock against Go's writes. |
| B | **Rust: group writes.** The writer task drains every queued line, does one write and one flush, then acknowledges them all. | Fewer system calls per record on the Rust side; works best together with A. | Small change in `writer.rs`. Must keep "OK only after flush". |
| C | **Make the batch fit the timeout:** `batchSize ≤ flushTimeout / round-trip` with margin, e.g. 2,000, or a timeout that scales with batch size. | Stops the failure loop; overload becomes `queue_full`. | Config only; no throughput gain. |
| D | **Retry instead of discarding:** put the unacknowledged part of a failed batch back at the front. | A slow flush becomes a delay, not a loss. | Possible duplicates for the one record whose outcome is uncertain. |
| E | **Return an error on `queue_full`**, e.g. gRPC `RESOURCE_EXHAUSTED`. | Clients see the backpressure and can slow down or retry. | API behavior change; the agent must handle it. |
| F | **Raise or remove the pod CPU limit** (`deployments/k3s/base/deployment.yaml`). | Removes the trigger in the cluster. | Kubernetes manifest change; `kube-node1` has ~2 vCPU, already 75% busy. |
| G | **Client streaming or batching on the agent side** (the proto already has `StreamMetrics`). | Cuts gRPC per-call cost, the 260 µs per record. | Agent change. |

A sensible order: **C now** (config, stops the loss loop), then **A + B** (raise the ceiling, measured with `scripts/lab/bench.sh`), then **E** for honest backpressure.

## 6. What to watch in Grafana and Prometheus

| Signal | Query | Meaning |
|---|---|---|
| Arrivals vs writes | `sum(rate(ingest_records_received_total[1m]))` vs `sum(rate(ingest_records_written_total[1m]))` | A growing gap means you're above the ceiling. |
| Drops by reason | `sum by (reason)(rate(ingest_records_dropped_total[5m]))` | `batch_failed` = failure loop; `queue_full` = overload at the entrance. |
| Batch size | `sum(rate(ingest_batch_size_records_sum[1m])) / sum(rate(ingest_batch_size_records_count[1m]))` | Batches growing toward 20,000 is the early warning. |
| Per-record round trip | `histogram_quantile(0.99, sum by (le)(rate(ingest_uds_roundtrip_duration_seconds_bucket[1m])))` | The ceiling is ≈ 1 / round trip. |
| CPU throttling | `rate(container_cpu_cfs_throttled_periods_total{namespace="ingestion",container="ingestion"}[1m]) / rate(container_cpu_cfs_periods_total{namespace="ingestion",container="ingestion"}[1m])` | Above ~5% means the CPU limit is shaping latency. |

## 7. Resolution (2026-12-18)

Implemented from section 5:

- **C, batch size:** the default is 2,000, and the queue has its own size (20,000).
- **D, retry:** unacknowledged records are sent again instead of discarded. `batch_failed` no longer exists.
- **E, honest errors:** a full queue answers `RESOURCE_EXHAUSTED`, and the agent waits and re-sends the same record.

A and B (the throughput ceiling), F and G are still open.

**Check:** old and new versions ran side by side, each with 5 agents at
`-interval 0` for 20 s. The engine was paused for 80 ms of every 100 ms, to
imitate CPU throttling.

| | Told "accepted" | Stored | Lost |
|---|---|---|---|
| Before | 210,833 | 126,143 | **84,690 (40.2%)** |
| After | 63,004 | 63,004 | **0** |

The new version accepts fewer records because agents are slowed to what the
engine can store. In a second test the engine froze for 8 s: the old version lost
113 records; the new one lost none and stored 3 twice.
