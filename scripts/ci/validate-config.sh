#!/usr/bin/env bash
# Validates the cluster configuration in this repo without touching a cluster:
#   1. YAML/JSON syntax of every tracked .yaml/.yml/.json file
#   2. Kustomize builds (app overlay, Grafana dashboards) + kubeconform schemas
#   3. Helm renders of the Argo-managed charts with our values, at the chart
#      versions pinned in monitoring/*/application.yaml, + kubeconform
#   4. The rendered prometheus.yml with `promtool check config`
#   5. Grafana dashboards: unique uids and every PromQL expression parses
#
# Used by .github/workflows/ci.yaml; runs the same locally from the repo root:
#   scripts/ci/validate-config.sh
# Needs: bash, python3 (+PyYAML), helm, kustomize (or kubectl), docker
# (kubeconform and promtool run from pinned container images).

set -euo pipefail

KUBECONFORM_IMAGE="${KUBECONFORM_IMAGE:-ghcr.io/yannh/kubeconform:v0.8.0}"
PROMTOOL_IMAGE="${PROMTOOL_IMAGE:-prom/prometheus:v3.16.0}"
CRD_SCHEMAS='https://raw.githubusercontent.com/datreeio/CRDs-catalog/main/{{.Group}}/{{.ResourceKind}}_{{.ResourceAPIVersion}}.json'

cd "$(git rev-parse --show-toplevel)"
WORK="$(mktemp -d)"
trap 'rm -rf "$WORK"' EXIT
failures=0

step() { printf '\n==> %s\n' "$*"; }
fail() { printf 'FAIL: %s\n' "$*" >&2; failures=$((failures + 1)); }

kustomize_build() {
    if command -v kustomize >/dev/null; then kustomize build "$1"; else kubectl kustomize "$1"; fi
}

# kubeconform reads manifests from stdin. Argo CD Applications are checked
# against the CRDs catalog; anything without a schema is skipped, not failed.
kubeconform() {
    docker run --rm -i "$KUBECONFORM_IMAGE" -strict -summary \
        -schema-location default -schema-location "$CRD_SCHEMAS" \
        -ignore-missing-schemas -
}

step "YAML and JSON syntax"
git ls-files -z '*.yaml' '*.yml' '*.json' | python3 -c '
import json, sys, yaml
bad = 0
for path in sys.stdin.read().split("\0"):
    if not path:
        continue
    try:
        with open(path) as f:
            if path.endswith(".json"):
                json.load(f)
            else:
                list(yaml.safe_load_all(f))
    except Exception as e:
        print(f"  {path}: {e}")
        bad += 1
print(f"  checked, {bad} invalid")
sys.exit(1 if bad else 0)
' || fail "YAML/JSON syntax"

step "Kustomize: deployments/k3s/overlays/homelab"
if kustomize_build deployments/k3s/overlays/homelab > "$WORK/app.yaml"; then
    kubeconform < "$WORK/app.yaml" || fail "app manifests schema"
else
    fail "kustomize build deployments/k3s/overlays/homelab"
fi

step "Kustomize: monitoring/grafana/dashboards"
if kustomize_build monitoring/grafana/dashboards > "$WORK/dashboards.yaml"; then
    kubeconform < "$WORK/dashboards.yaml" || fail "dashboard ConfigMaps schema"
else
    fail "kustomize build monitoring/grafana/dashboards"
fi

step "Argo CD Applications"
for f in monitoring/*/application.yaml; do echo "---"; cat "$f"; echo; done | kubeconform ||
    fail "Argo CD Application schema"

# Render each Argo app's Helm chart exactly as Argo would: chart, repo and
# version from application.yaml, values file from this checkout.
for app in monitoring/*/application.yaml; do
    dir="$(dirname "$app")"
    name="$(basename "$dir")"
    read -r repo chart version release values < <(python3 - "$app" <<'PY'
import sys, yaml
app = yaml.safe_load(open(sys.argv[1]))
src = next(s for s in app["spec"]["sources"] if "chart" in s)
helm = src.get("helm", {})
values = helm.get("valueFiles", [""])[0].replace("$values/", "")
print(src["repoURL"], src["chart"], src["targetRevision"], helm.get("releaseName", src["chart"]), values)
PY
)
    step "Helm: $name ($chart $version from $repo, values $values)"
    if helm template "$release" "$chart" --repo "$repo" --version "$version" \
        --namespace "$(python3 -c 'import sys,yaml;print(yaml.safe_load(open(sys.argv[1]))["spec"]["destination"]["namespace"])' "$app")" \
        -f "$values" > "$WORK/helm-$name.yaml"; then
        kubeconform < "$WORK/helm-$name.yaml" || fail "$name chart output schema"
    else
        fail "helm template $name"
    fi
done

step "Prometheus: promtool check config"
if [ -s "$WORK/helm-prometheus.yaml" ]; then
    # Write the server ConfigMap's files to a dir mounted at /etc/config, the
    # path prometheus.yml uses for its rule files.
    mkdir -p "$WORK/etc-config"
    python3 - "$WORK/helm-prometheus.yaml" "$WORK/etc-config" <<'PY'
import os, sys, yaml
found = False
for doc in yaml.safe_load_all(open(sys.argv[1])):
    if doc and doc.get("kind") == "ConfigMap" and "prometheus.yml" in (doc.get("data") or {}):
        for name, body in doc["data"].items():
            with open(os.path.join(sys.argv[2], name), "w") as f:
                f.write(body)
        found = True
sys.exit(0 if found else "no ConfigMap with prometheus.yml in the rendered chart")
PY
    chmod -R a+rX "$WORK/etc-config"
    # --syntax-only: the in-cluster service-account token and CA files that
    # the kubernetes_sd jobs reference do not exist outside the cluster.
    docker run --rm -v "$WORK/etc-config:/etc/config:ro" --entrypoint promtool "$PROMTOOL_IMAGE" \
        check config --syntax-only /etc/config/prometheus.yml || fail "promtool check config"
    step "Prometheus: alert rules and their unit tests"
    docker run --rm -v "$WORK/etc-config:/etc/config:ro" -v "$PWD/monitoring/prometheus/tests:/tests:ro" \
        --entrypoint promtool "$PROMTOOL_IMAGE" check rules /etc/config/alerting_rules.yml || fail "promtool check rules"
    docker run --rm -v "$WORK/etc-config:/etc/config:ro" -v "$PWD/monitoring/prometheus/tests:/tests:ro" \
        --entrypoint promtool "$PROMTOOL_IMAGE" test rules /tests/alerting_rules_test.yml || fail "promtool test rules"
else
    fail "prometheus chart was not rendered"
fi

step "Grafana dashboards: uids and PromQL"
mkdir -p "$WORK/rules"
if python3 - "$WORK/rules/dashboards.yml" monitoring/grafana/dashboards/*.json <<'PY'
import json, re, sys, yaml

out, files = sys.argv[1], sys.argv[2:]
# Grafana variables are not PromQL; replace them with valid stand-ins.
SUBS = [
    (r"\$__rate_interval|\$__interval|\$__range|\$__auto", "5m"),
    (r"\$\{?__\w+\}?", "5m"),
    (r"\$\{?\w+(?::\w+)?\}?", "x"),
]

def panels(items):
    for p in items:
        yield p
        yield from panels(p.get("panels", []))

uids, rules, bad = {}, [], 0
for path in files:
    d = json.load(open(path))
    uid = d.get("uid")
    if not uid:
        print(f"  {path}: missing uid"); bad += 1
    elif uid in uids:
        print(f"  {path}: uid {uid!r} also used by {uids[uid]}"); bad += 1
    else:
        uids[uid] = path
    for p in panels(d.get("panels", [])):
        for t in p.get("targets", []):
            expr = t.get("expr")
            if not expr:
                continue
            # LogQL (Loki panels) is not PromQL: promtool cannot check it.
            if ((t.get("datasource") or p.get("datasource") or {}).get("type")) == "loki":
                print(f"  [skip] {path.split('/')[-1]} / {p.get('title')} / {t.get('refId')} (LogQL)")
                continue
            for pat, rep in SUBS:
                expr = re.sub(pat, rep, expr)
            rules.append({"record": f"dashboard:check:{len(rules)}", "expr": expr})
            print(f"  [{len(rules) - 1}] {path.split('/')[-1]} / {p.get('title')} / {t.get('refId')}")

yaml.safe_dump({"groups": [{"name": "dashboards", "rules": rules}]}, open(out, "w"))
print(f"  {len(uids)} dashboards, {len(rules)} queries")
sys.exit(1 if bad else 0)
PY
then
    chmod -R a+rX "$WORK/rules"
    docker run --rm -v "$WORK/rules:/rules:ro" --entrypoint promtool "$PROMTOOL_IMAGE" \
        check rules /rules/dashboards.yml || fail "dashboard PromQL (dashboard:check:<n> = entry [n] in the list above)"
else
    fail "dashboard uids"
fi

echo
if [ "$failures" -gt 0 ]; then
    echo "config validation FAILED ($failures check(s))"
    exit 1
fi
echo "config validation passed"
