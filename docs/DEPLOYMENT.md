# Deployment

The backend runs on k3s, deployed by Argo CD from this repository.

## How a change reaches the cluster

```mermaid
flowchart LR
    merge["Merge to main"] --> ci["CI tests and<br/>builds the image"]
    ci --> ghcr["Push to GHCR"]
    ghcr --> commit["CI commits the new digest<br/>to the homelab overlay"]
    commit --> argo["Argo CD syncs<br/>automatically"]
    argo --> pod["Pod is replaced"]
```

Only changes that affect the image trigger this; see [CI](CI.md). The rollout
uses the `Recreate` strategy, so agents lose their connection for a moment and
then reconnect by themselves.

| Argo CD app | Watches | Branch | Sync |
|---|---|---|---|
| `high-throughput-io` | `deployments/k3s/overlays/homelab` | `main` | automatic, self-healing |
| `prometheus` | `monitoring/prometheus/values.yaml` | `dev` | manual |
| `grafana` | `monitoring/grafana/` | `dev` | manual |
| `loki` | `monitoring/loki/values.yaml` | `dev` | manual |
| `alloy` | `monitoring/alloy/values.yaml` | `dev` | manual |

Self-healing reverts manual edits to the app's resources, so change Git instead.

## Manifests

| Path | Contents |
|---|---|
| `deployments/k3s/base/` | Deployment, Service and the volume claim |
| `deployments/k3s/overlays/homelab/` | image digest and NodePort 31099 |
| `deployments/k3s/argocd/application.yaml` | the Argo CD app |

Preview what Argo CD will apply:

```bash
kubectl kustomize deployments/k3s/overlays/homelab
```

## First install

`pvc.yaml` is **not** part of the Kustomize base, so Argo CD does not create the
volume claim. Without it the pod stays `Pending`. Create it once, by hand:

```bash
kubectl create namespace ingestion
kubectl apply -f deployments/k3s/base/pvc.yaml
kubectl apply -f deployments/k3s/argocd/application.yaml
```

Keeping the claim outside Argo CD also means no sync can change or remove the
stored logs.

## Check a rollout

```bash
kubectl -n ingestion rollout status deploy/high-throughput-io
kubectl -n ingestion logs deploy/high-throughput-io --tail=50
kubectl -n ingestion exec deploy/high-throughput-io -- wget -qO- 127.0.0.1:8080/readyz
```

## Roll back

Revert the CI commit that promoted the bad digest, through a pull request to
`main`:

```bash
git log --oneline -- deployments/k3s/overlays/homelab/kustomization.yaml
git revert <commit>
```

Argo CD then deploys the previous image. Nothing is rebuilt, because only
`deployments/` changed. Revert the faulty code as well, or the next application
merge will ship it again.

## Disk space

The engine deletes its oldest log files to stay within `RUST_LOG_TOTAL_MAX_MB`
(1,500 MB), which leaves room in the 2 Gi volume. **Copy logs elsewhere if you
need to keep them.** At 2,000 records/s, 1,500 MB holds about two hours.

```bash
kubectl -n ingestion exec deploy/high-throughput-io -- ls -lh /app/logs
```

`local-path` does not enforce the 2 Gi, so other data can still fill the node's
disk. The engine then answers `ERR`, readiness fails, and agents wait until
there is space again.
