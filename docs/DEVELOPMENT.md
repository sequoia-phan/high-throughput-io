# Development

## Setup

You need Linux, Go 1.26.1+ and Rust with Cargo. Some tasks need more:

| Task | Also needs |
|---|---|
| `make build-rust` | `rustup target add x86_64-unknown-linux-musl` and musl tools |
| `make proto` | `protoc`, `protoc-gen-go`, `protoc-gen-go-grpc` on `PATH` |
| `make validate-config` | `docker`, `helm`, `kustomize` or `kubectl`, Python with PyYAML |

## Everyday commands

```bash
make run-local    # engine + orchestrator until Ctrl+C
make test         # Go (race detector) and Rust tests
make lint         # format, build, vet and clippy, as in CI
make fmt          # fix formatting
make build        # static binaries
```

`make run-local` uses the container's own `entrypoint.sh`, so local startup and
shutdown behave as they do in the cluster.

## Repository layout

| Path | Contents |
|---|---|
| `cmd/` | thin entry points for the two Go programs |
| `internal/` | Go packages |
| `proto/` | gRPC contract |
| `rust_engine/` | storage engine |
| `scripts/` | local run and CI validation |
| `deployments/` | Kubernetes manifests and the Argo CD app |
| `monitoring/` | Prometheus and Grafana configuration |

What each package does: [Building blocks](architecture/arc42.md#5-building-blocks).

## Common changes

### Add a record field

1. Add it to `MetricRequest` in `proto/metrics.proto` with a new field number, then run `make proto`.
2. Add it to `LogEntry` in `internal/storage/storage.go` and map it in `toEntry` in `internal/api/server.go`.
3. Add it to `LogEntry` in `rust_engine/src/conn.rs`. Make it optional with `#[serde(default)]`, or records without it will be rejected.

The engine stores the line exactly as received. Its struct only validates it.

### Add a setting

Add it to the program's config (`internal/orchestrator/config.go`,
`internal/agent/config.go` or `rust_engine/src/config.rs`) with a test, then to
`docs/CONFIGURATION.md` and `.env.example`.

### Use a different storage backend

Implement `storage.EngineBridge` and construct it in
`internal/orchestrator/orchestrator.go`. Return a `*storage.BatchError` on
failure so the pipeline can count what was stored. Readiness also calls the
engine's `Ping`.

### Add a metric

Go metrics live in `internal/observability/metrics.go`, Rust ones in
`rust_engine/src/metrics.rs`. Use only labels with a small fixed set of values,
and document the metric in `docs/OBSERVABILITY.md`. Renaming one breaks the
Grafana dashboard.

## Branches and pull requests

Work on a topic branch and open a pull request. CI runs on pull requests to
`dev` and `main`.

**Merging an application change to `main` deploys it** to the cluster. See
[Deployment](DEPLOYMENT.md).
