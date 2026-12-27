# Runbooks

One section per alert in `monitoring/prometheus/values.yaml`. Each alert's
Slack message links here. Work top to bottom: **confirm**, **find the cause**,
**fix**, then **check it recovered**. Write down what you did and when: it
becomes the incident timeline.

**Logs first:** in Grafana, open *Explore → Loki* for the time of the alert, or
the **Logs (Loki)** row of the dashboard. Logs there survive restarts; more
queries in `docs/LOGGING.md`.

```logql
{namespace="ingestion"} | json | level=~"WARN|ERROR"          # the app's problems
{job="node/journal", node="<node>"}                             # a node's own services
```

Shortcuts used below:

```bash
NS=ingestion; APP=deploy/high-throughput-io
kubectl -n $NS logs $APP --since=30m | grep -E '"level":"(WARN|ERROR)"'   # recent problems, current pod only
kubectl -n $NS exec $APP -- wget -qO- 127.0.0.1:8080/readyz              # orchestrator checks
kubectl -n $NS exec $APP -- wget -qO- 127.0.0.1:9090/readyz              # Rust engine checks
```

Dashboards: Grafana → *High-Throughput IO* (`http://<node IP>:30300`).

| Alert | Severity | In short |
|---|---|---|
| [IngestTargetDown](#ingesttargetdown) | critical | a component stopped answering |
| [IngestRecordsLost](#ingestrecordslost) | critical | accepted records were not stored |
| [IngestDiskWriteErrors](#ingestdiskwriteerrors) | critical | the engine cannot write to disk |
| [IngestRefusingRecords](#ingestrefusingrecords) | warning | queue full; agents slowed down |
| [IngestFlushesFailing](#ingestflushesfailing) | warning | batches to the engine keep failing |
| [IngestCPUThrottled](#ingestcputhrottled) | warning | the pod hits its CPU limit |
| [NodeDown](#nodedown) | critical | a node stopped answering |
| [NodeDiskAlmostFull](#nodediskalmostfull) | critical | under 10% disk left |
| [NodeDiskFillsWithin24h](#nodediskfillswithin24h) | warning | disk on course to fill within a day |
| [NodeMemoryHigh](#nodememoryhigh) | warning | over 90% memory used |
| [PodCrashLooping](#podcrashlooping) | warning | a container keeps restarting |

## IngestTargetDown

**Means:** Prometheus cannot scrape the orchestrator (port 8080) or the Rust
engine (port 9090) for 2 minutes. Its other ingest alerts are muted meanwhile.

**Check:**
```bash
kubectl -n ingestion get pods -o wide
kubectl -n ingestion describe $APP | tail -20         # events: probes, OOMKilled, image pull
kubectl -n ingestion logs $APP --previous | tail -50  # why the last container died
```
In Loki, the last lines before the crash: `{namespace="ingestion"} | json | level=~"WARN|ERROR"`.
**Fix:** if the pod crash-loops, see [PodCrashLooping](#podcrashlooping). If a
new image caused it, roll back (`docs/DEPLOYMENT.md#roll-back`). If the pod is
fine but the scrape fails, check the Prometheus target page for the error.

**Recovered when:** `up{job="high-throughput-io"}` is 1 for both components.

## IngestRecordsLost

**Means:** records already confirmed to agents were not stored: undelivered at
a shutdown deadline (`dropped{reason="shutdown"}`) or rejected as invalid
(`ingest_records_failed_total`). This is data loss.

**Check:**
```promql
sum by (reason) (increase(ingest_records_dropped_total[1h]))
increase(ingest_records_failed_total[1h])
```
```bash
kubectl -n ingestion logs $APP --since=1h | grep -E 'shutdown deadline|discarded'
```
**Fix:**
- *shutdown:* the queue did not drain within `SHUTDOWN_TIMEOUT` during a restart. Was it a deploy under load? Check the throughput at that time, and lower `QUEUE_CAPACITY` or raise `SHUTDOWN_TIMEOUT` (`docs/CONFIGURATION.md`).
- *failed:* the engine rejected a record as invalid. Find it in the engine log (`invalid log entry rejected` at debug level) and fix the sender.

**Afterwards:** write a short postmortem; records cannot be recovered.

## IngestDiskWriteErrors

**Means:** the Rust engine's writes or flushes fail. Records are retried, so
the queue fills and agents slow down, but nothing is lost yet.

**Check:**
```bash
kubectl -n ingestion exec $APP -- wget -qO- 127.0.0.1:9090/readyz    # shows the last disk error
kubectl -n ingestion exec $APP -- df -h /app/logs
kubectl -n ingestion exec $APP -- ls -lh /app/logs
```
**Fix:** usually a full disk (`No space left on device`). Free space on the node
(see [NodeDiskAlmostFull](#nodediskalmostfull)) or lower `RUST_LOG_TOTAL_MAX_MB`.
Writes resume by themselves; no restart is needed.

## IngestRefusingRecords

**Means:** the Go queue has been full for 10 minutes, so the orchestrator answers
`RESOURCE_EXHAUSTED` and agents wait and retry. No data is lost, but agents fall
behind.

**Check:** on the dashboard, compare *Records per second* received with written.
If written dropped, the engine is slow: look for
[IngestDiskWriteErrors](#ingestdiskwriteerrors),
[IngestFlushesFailing](#ingestflushesfailing) or
[IngestCPUThrottled](#ingestcputhrottled). If written is steady, arrivals simply
exceed capacity (about 2,000–8,000 records/s).

**Fix:** remove the slowdown, or reduce load (fewer agents, a longer
`-interval`). A bigger queue only delays the problem.

## IngestFlushesFailing

**Means:** more than 3 batch flushes to the engine failed in 10 minutes. They
are retried, but repeated failures point to a problem.

**Check:**
```promql
sum by (op) (rate(ingest_uds_failures_total[10m]))
```
| `op` | Usual cause |
|---|---|
| `dial` | the engine is not running or its socket is missing |
| `read_ack` / `write` | the engine is too slow (timeouts) or restarted |
| `rejected` | the engine answered ERR: see the reason in the orchestrator log |

```bash
kubectl -n ingestion logs $APP --since=15m | grep 'batch flush failed' | tail -5
```
**Fix:** follow the cause above; the engine's own errors are in the same pod log.

## IngestCPUThrottled

**Means:** over 25% of the pod's CPU periods are throttled by its 1-CPU limit
for 10 minutes. In the 2026-12-06 incident, throttling slowed every record and
triggered losses (`docs/troubleshooting/2026-12-06-batch-failed-drops.md`).

**Check:** the *CPU (cores)* panel; and whether load rose:
```bash
kubectl -n ingestion top pod
```
**Fix:** reduce the load, or raise `resources.limits.cpu` in
`deployments/k3s/base/deployment.yaml` (through a pull request; it deploys
from `main`). Check that the node has spare CPU first: `kubectl top nodes`.

## NodeDown

**Means:** the node exporter on a node has not answered for 3 minutes: the node,
its network or the exporter is down.

**Check:**
```bash
kubectl get nodes -o wide
ping -c 3 <node IP>
ssh <node IP> 'uptime; systemctl --failed'
```
In Proxmox, check that the VM is running and look at its console. In Loki, the
node's last journal lines before it went quiet:
`{job="node/journal", node="<node>"}`.

**Fix:** start the VM if it stopped; if it runs but is unreachable, check its
network: bridge, IP address and host firewall. Pods on
that node are rescheduled after about 5 minutes.

## NodeDiskAlmostFull

**Means:** less than 10% of `/` is free on a node. Kubernetes starts evicting
pods at 10–15% free, and services that write (Prometheus, the engine) fail.

**Check (on the node):**
```bash
df -h /
sudo du -xh --max-depth=2 / 2>/dev/null | sort -h | tail -15
sudo du -sh /var/lib/rancher/k3s/storage/*          # local-path volumes, e.g. the engine's logs
sudo journalctl --disk-usage
```
**Fix:** remove what you do not need: old container images
(`sudo k3s crictl rmi --prune`), journal (`sudo journalctl --vacuum-size=500M`),
or old engine log files. Do not delete files a running pod is writing.

## NodeDiskFillsWithin24h

**Means:** at the rate of the last 6 hours, `/` will be full within a day.
Nothing is broken yet: this is the early warning for
[NodeDiskAlmostFull](#nodediskalmostfull).

**Check:** what is growing, with the commands above, twice a few minutes apart.
A load test filling the engine's logs is a common cause.

**Fix:** stop the growth or free space before it becomes critical.

## NodeMemoryHigh

**Means:** over 90% of a node's memory has been in use for 10 minutes. Next come
OOM kills and evictions.

**Check:**
```bash
kubectl top pods -A --sort-by=memory | head
ssh <node IP> 'free -h; ps aux --sort=-%mem | head'
```
**Fix:** find the process or pod that grew. Restart a leaking pod, set or lower
its memory limit, or move workloads to another node.

## PodCrashLooping

**Means:** a container restarted more than 3 times in 15 minutes.

**Check:**
```bash
kubectl -n <namespace> get pod <pod>
kubectl -n <namespace> describe pod <pod> | grep -A5 'Last State'   # exit code, OOMKilled
kubectl -n <namespace> logs <pod> -c <container> --previous | tail -50
```
| Last state | Usual cause |
|---|---|
| `OOMKilled` | memory limit too low, or a leak |
| exit code 2 | invalid setting: the orchestrator exits 2 on a bad environment variable |
| liveness probe failed | the app hangs; see its logs before the restart |

**Fix:** correct the cause; if a deploy started it, roll back.
