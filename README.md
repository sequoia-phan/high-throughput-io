# High-Throughput I/O

A Go and Rust pipeline for studying burst ingestion: agents push small records
over gRPC, a Go orchestrator batches them, and a Rust engine appends them to a
log file.

```mermaid
flowchart LR
    agent["grpc-agent<br/>(Go, on each host)"] -->|"gRPC :50099"| orch["orchestrator<br/>(Go)"]
    orch -->|"Unix socket<br/>one JSON line, one OK"| engine["rust_engine<br/>(Rust)"]
    engine --> file[("logs/app_DATE.log")]
```

The orchestrator and the engine run in one container. Agents run anywhere that
can reach the gRPC port.

## Quick start

You need Linux, Go 1.26.1+ and Rust with Cargo.

```bash
make run-local                                  # terminal 1: engine + orchestrator
make run-agent SERVER=127.0.0.1:50099 ID=me     # terminal 2: push records
tail -f rust_engine/logs/app_*.log              # terminal 3: watch them arrive
curl -s 127.0.0.1:8080/readyz                   # health of the whole chain
```

Or run the backend in a container:

```bash
docker build -t high-throughput-io .
docker run --rm -p 50099:50099 -p 8080:8080 -p 9090:9090 high-throughput-io
```

`make help` lists every target.

## Know before you rely on it

- **Records can be lost.** A full queue, a failed batch or a crash drops records, and the agent is still told the push succeeded.
- **Throughput tops out at roughly 2,000 records/s**, because every record waits for its own acknowledgement.
- **The log file is never rotated or deleted.** It grows until the disk is full.
- **gRPC has no TLS or authentication.** Keep it on a trusted network.

Causes and fixes: [Risks and technical debt](docs/architecture/arc42.md#11-risks-and-technical-debt).

## Documentation

| To... | Read |
|---|---|
| understand the design, guarantees and limits | [Architecture](docs/architecture/arc42.md) |
| run an agent or generate load | [Agent guide](docs/AGENT.md) |
| change a setting | [Configuration](docs/CONFIGURATION.md) |
| build, test or change the code | [Development](docs/DEVELOPMENT.md) |
| deploy to k3s or roll back | [Deployment](docs/DEPLOYMENT.md) |
| read metrics, logs, probes or dashboards | [Observability](docs/OBSERVABILITY.md) |
| understand the CI pipeline | [CI](docs/CI.md) |
