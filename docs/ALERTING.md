# Alerting

Prometheus evaluates the alert rules, and Alertmanager sends firing and resolved
alerts to Slack. Each message links to its runbook.

```mermaid
flowchart LR
    rules["Prometheus<br/>11 alert rules"] -->|firing / resolved| am["Alertmanager<br/>group, mute, repeat"]
    am -->|webhook| slack["Slack<br/>#homelab-alerts"]
    slack --> rb["docs/RUNBOOKS.md"]
```

| File | Contents |
|---|---|
| `monitoring/prometheus/values.yaml` | the rules (`serverFiles`) and Alertmanager (`alertmanager`) |
| `monitoring/prometheus/tests/alerting_rules_test.yml` | unit tests: each alert fires when it should, and only then |
| `docs/RUNBOOKS.md` | what to do for each alert |

## Set up Slack (once)

1. Create a free Slack workspace and a channel named `#homelab-alerts`.
2. Create an app at <https://api.slack.com/apps> → *From scratch*, turn on
   **Incoming Webhooks**, and add a webhook for `#homelab-alerts`.
3. Store the webhook URL in the cluster. It is a password: never commit it.
   ```bash
   kubectl -n monitoring create secret generic alertmanager-slack \
     --from-literal=webhook-url='https://hooks.slack.com/services/...'
   ```
4. Sync the `prometheus` Argo CD app. It reads `values.yaml` from the **`dev`**
   branch, so the change must be on `dev` first.
5. Check that Alertmanager runs:
   ```bash
   kubectl -n monitoring get pods | grep alertmanager
   ```

Create the Secret before syncing: without it the Alertmanager pod cannot start.

## Send a test alert

```bash
kubectl -n monitoring port-forward svc/prometheus-alertmanager 9093:9093 &
amtool alert add --alertmanager.url=http://localhost:9093 \
  'alertname="TestAlert"' 'severity="warning"' --annotation='summary="Test from the homelab"'
```
Without `amtool`, run it inside the pod:
`kubectl -n monitoring exec prometheus-alertmanager-0 -- amtool alert add --alertmanager.url=http://localhost:9093 'alertname="TestAlert"' 'severity="warning"'`.
The message reaches Slack within about a minute; it resolves 5 minutes later.

## How alerts are routed

- Alerts with the same name and severity arrive together in one message.
- **Critical** alerts repeat every hour while firing, **warnings** every 4 hours.
- A **resolved** message follows when the problem is gone.
- While `IngestTargetDown` fires, the app's other alerts are muted: they would
  only repeat the same cause.

To silence an alert during planned work, open Alertmanager
(`kubectl -n monitoring port-forward svc/prometheus-alertmanager 9093:9093`,
then <http://localhost:9093>) and create a silence with an end time.

## Change or add an alert

1. Edit the rule in `monitoring/prometheus/values.yaml`. Give it `severity`
   (`critical` = act now, `warning` = act today), `summary`, `description` and
   a `runbook_url`.
2. Add a test case to `monitoring/prometheus/tests/alerting_rules_test.yml`.
3. Add its runbook section to `docs/RUNBOOKS.md`.
4. Run `scripts/ci/validate-config.sh`: it checks the rules and runs the tests.
