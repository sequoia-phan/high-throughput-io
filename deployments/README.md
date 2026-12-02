# Deployments

The container build and entrypoint are at the repository root (`Dockerfile` and `entrypoint.sh`). Kubernetes manifests are in `k3s/` here: a Kustomize `base/`, the `overlays/homelab/` overlay whose image digest CI updates, and the Argo CD Application in `argocd/`. The previously described `docker/`, `k8s/` and `local-dev/` directories are not present in this checkout; they may be considered future organization plans.
