# Logging

Every pod's logs and every node's systemd journal go to **Loki**, and you search
them in **Grafana** with LogQL. Logs survive pod restarts and are kept for
7 days, so they are still there after an incident.

```mermaid
flowchart LR
    subgraph node["Each node"]
        pods["Pods on the node"] --> alloy["Grafana Alloy<br/>(DaemonSet)"]
        journal["systemd journal<br/>k3s, sshd, kernel"] --> alloy
    end
    alloy -->|push| loki["Loki<br/>7 days, 5 Gi volume"]
    loki --> grafana["Grafana<br/>Explore, dashboard"]
```

| Part | Where | Notes |
|---|---|---|
| Loki | `monitoring/loki/` | one instance (`loki:3100`), filesystem storage on a `local-path` volume |
| Alloy | `monitoring/alloy/` | one pod per node, including the control plane; each sends only its own node's pods, so no line is sent twice |
| Grafana data source | `monitoring/grafana/values.yaml` | `Loki`, uid `loki` |
| Dashboard | *High-Throughput IO* → row **Logs (Loki)** | warnings and errors per minute, and the lines themselves |

## Install (once)

The Argo CD apps `loki` and `alloy` are new, so create them once:

```bash
kubectl apply -f monitoring/loki/application.yaml -f monitoring/alloy/application.yaml
```

Like `prometheus` and `grafana`, they read their values from the **`dev`**
branch and sync by hand: sync `loki` first, then `alloy`, then `grafana` (for
the data source). Check:

```bash
kubectl -n monitoring get pods | grep -E 'loki|alloy'   # loki-0 and one alloy pod per node
kubectl -n monitoring logs ds/alloy | grep -iE 'error|level=warn' | tail
```

In Grafana: **Explore → Loki**, run `{namespace="ingestion"}`. Lines should
appear within a minute.

## Labels

Search by these. They are the only indexed fields: everything else is found by
filtering the text.

| Label | Example | On |
|---|---|---|
| `namespace` | `ingestion` | pod logs |
| `pod`, `container` | `high-throughput-io-56d8dd5dd6-m4nhh`, `ingestion` | pod logs |
| `app` | `high-throughput-io` | pod logs |
| `node` | `kube-node1` | pod logs and journal |
| `job` | `node/journal` | journal |
| `unit`, `level` | `k3s-agent.service`, `err` | journal |

Both of our services log JSON, so `| json` turns every field into something you
can filter on: `level`, `msg`, `component`, `error`, `records`, ...

## LogQL for incidents

```logql
# Everything the ingestion pod said, newest first
{namespace="ingestion"}

# Only warnings and errors, from both components
{namespace="ingestion"} | json | level=~"WARN|ERROR"

# Failed batches with their numbers
{namespace="ingestion"} | json | msg="batch flush failed" | line_format "{{.acked}} acked, {{.to_retry}} to retry: {{.error}}"

# Why did the last container stop? (still there after the restart)
{namespace="ingestion"} | json | msg=~"shutdown.*|orchestrator failed|rust engine failed"

# How many errors a minute, per component (also graphed on the dashboard)
sum by (service) (count_over_time({namespace="ingestion"} | json | level="ERROR" [1m]))

# A node: k3s itself, and the kernel (OOM kills, disk errors)
{job="node/journal", node="kube-node2", unit=~"k3s.*"}
{job="node/journal", node="kube-node2"} |~ "(?i)out of memory|oom-kill|i/o error"

# SSH logins to any node
{job="node/journal", unit="ssh.service"} |= "Accepted"
```

Tip: in a Grafana panel, pick the time range around the alert first, then
narrow down with filters. Start broad (`{namespace="ingestion"}`), then add one
condition at a time.

## Limits

- **Retention:** 7 days, enforced by Loki's compactor. Older logs are deleted.
- **Disk:** the 5 Gi volume is not a hard limit with `local-path`. At the
  services' normal `info` level, logs are small; a `debug` level under load is
  not. `NodeDiskFillsWithin24h` warns before the node fills.
- **Journal:** Alloy reads up to 12 hours back when it starts, so a node's
  history from before Loki was installed is mostly not included.
- Kubernetes events are not collected yet: use `kubectl get events`.
