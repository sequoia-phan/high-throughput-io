# Continuous integration

Workflow: `.github/workflows/ci.yaml`. It runs on pull requests to `dev` and
`main`, on pushes to `main`, and manually ("Run workflow").

## Only affected jobs run

A first job (`changes`) looks at which files changed and turns jobs on or off:

| Changed files | Jobs that run |
|---|---|
| `cmd/`, `internal/`, `proto/`, `go.mod`, `go.sum` | Go tests, image build |
| `rust_engine/src/`, `rust_engine/Cargo.toml`, `rust_engine/Cargo.lock` | Rust tests, image build |
| `Dockerfile`, `entrypoint.sh`, `.dockerignore` | image build |
| `monitoring/`, `deployments/`, `scripts/ci/` | config validation |
| `.github/workflows/` | everything, including an image build (not published) |
| anything else (docs, Markdown) | basic checks only |

Basic checks always run.

The image is **published and promoted** only on `main` (push or manual run),
and only when something that goes into the image changed. Any change to app
code counts, however small: a skipped build would leave the deployed image
out of step with `main`. A merge that touches only monitoring config or docs
builds nothing and leaves the running pod alone.

To build anyway, for example to pick up a new base image, use **Actions → Go-Rust CI → Run workflow** on `main` with *force_build* ticked. That runs every check, then publishes and promotes.

## Jobs

| Job | What it does |
|---|---|
| `changes` | decides which jobs run (`dorny/paths-filter`) |
| `basic` | YAML/JSON syntax of tracked files, `bash -n` on shell scripts, `gofmt` |
| `test-go` | `go build ./...`, `go vet ./...`, `go test -race ./...` |
| `test-rust` | `cargo fmt --check`, `cargo clippy --all-targets -- -D warnings`, `cargo test` (cached with `Swatinem/rust-cache`) |
| `validate-config` | `scripts/ci/validate-config.sh` (below) |
| `build-and-publish` | Docker build; pushes `ghcr.io/sequoia-phan/high-throughput-io:sha-<commit>` only when publishing |
| `promote-image` | writes the new digest into `deployments/k3s/overlays/homelab/kustomization.yaml` on `main` |
| `ci-ok` | one overall result: fails if any job failed or was cancelled; skipped jobs are fine |

If you add branch protection, require **CI result** (`ci-ok`) only. Skipped
jobs never report a status, so requiring them would block the merge.

## Config validation

`scripts/ci/validate-config.sh` checks, without a cluster:

1. YAML/JSON syntax of every tracked file;
2. `kustomize build` of the app overlay and the Grafana dashboards, checked against Kubernetes schemas with `kubeconform`;
3. the Argo CD Applications in `monitoring/*/application.yaml`, against the Argo CD CRD schema;
4. `helm template` of each Argo-managed chart, at the chart version pinned in its `application.yaml`, with our values file, then `kubeconform`;
5. the rendered `prometheus.yml` with `promtool check config` (syntax only, since the in-cluster token files don't exist in CI), then the alert rules with `promtool check rules` and their unit tests with `promtool test rules`;
6. every Grafana dashboard: unique `uid`, and every panel's PromQL parsed by `promtool` (Grafana variables such as `$__rate_interval` are replaced first). On failure, the `dashboard:check:<n>` name in the error matches entry `[n]` in the list printed before it (dashboard, panel, query).

Run it locally from the repo root before pushing config changes:

```bash
scripts/ci/validate-config.sh
```

It needs `python3` with PyYAML, `helm`, `kustomize` (or `kubectl`) and
`docker`. `kubeconform` and `promtool` run from pinned container images.
