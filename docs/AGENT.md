# Running the agent (`grpc-agent`)

The agent reads this machine's CPU and memory usage from `/proc` and pushes
one record per gRPC call to the orchestrator, as fast as the `-interval`
allows, until you stop it with **Ctrl+C**. Each record ends up as one JSON
line in the Rust engine's log file.

CPU usage covers the last full second. During the first second it is the
average since boot.

```
grpc-agent ──gRPC──▶ Go orchestrator ──UDS──▶ Rust engine ──▶ logs/app_<date>.log
```

## 1. Build

Run from the repo root (any branch that has `cmd/agent`):

```bash
make build-agent          # → bin/release/grpc-agent (static Linux binary)
```

After building, `make` prints example commands for running it. To build and
run in one step:

```bash
make run-agent SERVER=192.168.1.60:31099 ID=lab-agent-1
make run-agent SERVER=192.168.1.60:31099 ID=lab-agent-1 INTERVAL=1ms LOG_LEVEL=debug
```

Without building: `go run ./cmd/agent -server 192.168.1.60:31099`.

## 2. Options

Every option can be given as a flag or an environment variable. A flag beats
the environment variable, which beats the default.

| Flag | Environment variable | Default | Meaning |
|---|---|---|---|
| `-server` | `GRPC_SERVER_ADDR` | `127.0.0.1:50099` | orchestrator gRPC address `host:port` |
| `-id` | `AGENT_CLIENT_ID` | `vm-pve-host` | client ID stored in every record (`client_id`) |
| `-interval` | `AGENT_INTERVAL` | `200us` | pause after each push: `10ms`, `1ms`, `200us`, or `0` for no pause |
| `-log-level` | `LOG_LEVEL` | `info` | `debug`, `info`, `warn`, `error` |

`AGENT_SLEEP` (the old name) is still accepted when `AGENT_INTERVAL` isn't
set. `./bin/release/grpc-agent -h` prints this list.

## 3. Examples

### Send to the k3s cluster

The orchestrator is exposed on NodePort **31099** on every worker node
(`192.168.1.60`, `.61`, `.63`, `.65`):

```bash
./bin/release/grpc-agent -server 192.168.1.60:31099 -id lab-agent-1
```

### Send to a local stack

Terminal 1, start the Rust engine and the orchestrator:

```bash
scripts/run-local.sh
```

Terminal 2:

```bash
./bin/release/grpc-agent                 # defaults to 127.0.0.1:50099
```

### Choose the load

The agent waits for each reply before sending the next record, so the rate
also depends on the round-trip time. Measured with one agent against the
cluster, before the agent stopped re-reading `/proc/stat` for every record, so
treat these as approximate:

| `-interval` | records/s |
|---|---|
| `10ms` | ~89 |
| `1ms` | ~529 |
| `200us` (default) | ~701 |
| `0` | ~1,780 |

```bash
./bin/release/grpc-agent -server 192.168.1.60:31099 -interval 10ms   # light
./bin/release/grpc-agent -server 192.168.1.60:31099 -interval 0      # as fast as one agent can
```

### Several agents at once (more load)

Give each one its own `-id` so you can tell them apart in the log file:

```bash
for i in 1 2 3 4; do
  ./bin/release/grpc-agent -server 192.168.1.60:31099 -id lab-agent-$i -interval 0 \
    > /tmp/agent-$i.log 2>&1 &
done
# stop them all:
pkill -INT -f bin/release/grpc-agent
```

### Run for a fixed time

```bash
timeout -s INT 60 ./bin/release/grpc-agent -server 192.168.1.60:31099 -id lab-agent-1
```

`-s INT` makes it stop like Ctrl+C, so it still logs its total.

### Keep it running in the background

```bash
nohup ./bin/release/grpc-agent -server 192.168.1.60:31099 -id lab-agent-1 > agent.log 2>&1 &
tail -f agent.log
pkill -INT -f bin/release/grpc-agent        # stop
```

### Run it on another VM

The binary is static, so you can copy it to any Linux x86-64 machine and run it there:

```bash
scp bin/release/grpc-agent user@vm:/tmp/
ssh user@vm '/tmp/grpc-agent -server 192.168.1.60:31099 -id $(hostname)'
```

## 4. What you should see

The agent logs JSON lines. At the default `info` level there are only a few:

```json
{"level":"INFO","msg":"starting agent","client_id":"lab-agent-1","server":"192.168.1.60:31099","interval":"200µs"}
{"level":"INFO","msg":"probing server", ...}
{"level":"INFO","msg":"grpc connection established", ...}
{"level":"INFO","msg":"agent stopped", ...,"pushed_total":10515}
```

Nothing is printed per record unless you use `-log-level debug`. After Ctrl+C,
`pushed_total` is the number of calls the server answered with success.

To check the data arrived on the server side:

- **Grafana:** `http://192.168.1.60:30300` → *High-Throughput IO* dashboard → *Throughput* and *Records per second*.
- **Prometheus:** `rate(ingest_records_written_total[2m])` at `http://192.168.1.27:9091`.
- **The log file in the pod:**
  ```bash
  kubectl -n ingestion exec deploy/high-throughput-io -- sh -c 'tail -n 3 /app/logs/app_*.log'
  ```

## 5. Troubleshooting

| Agent log | Meaning | What to check |
|---|---|---|
| `tcp probe failed: server not accepting connections` | nothing is listening at `-server` | address and port; is the pod running (`kubectl -n ingestion get pods`)? Locally, is `scripts/run-local.sh` running? The agent retries every 5 s. |
| `grpc handshake failed: tcp open but http2/grpc not ready` | the port is open but isn't the gRPC server | wrong port (e.g. 8080 or 9090 instead of 50099/31099) |
| `server queue is full, slowing down` | the server cannot store records as fast as they arrive | nothing is lost: the agent waits (10 ms up to 1 s) and sends the same record again. If it lasts, check `ingest_queue_depth` and the engine |
| `push failed, reconnecting` | a call failed or took over 2 s | orchestrator logs: `kubectl -n ingestion logs deploy/high-throughput-io` |
| `grpc-agent: invalid interval "..."` | bad `-interval` / `AGENT_INTERVAL` value | use a Go duration: `1ms`, `200us`, `0` |
| `flag provided but not defined` | unknown flag | `./bin/release/grpc-agent -h` |

A successful push means the record is queued, not yet stored. Losses after that
point are counted on the server; see `ingest_records_dropped_total` in
`docs/OBSERVABILITY.md`.
