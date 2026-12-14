# Runbooks

One page per alert in [`deploy/helm/abplatform/files/alerts.yaml`](../../deploy/helm/abplatform/files/alerts.yaml) (phase 16). Each alert's `runbook_url` links here. The rules are unit-tested with `promtool test rules` (`make rules-check`, also in CI) and loaded into Prometheus by the chart's PrometheusRule when `metrics.prometheusRule.enabled` is on (`make monitoring-up` turns it on).

| Alert | Severity | Fires when | Metric (scraped from) | Runbook |
|---|---|---|---|---|
| `SinkConsumerLagGrowing` | warning | sink group > 10,000 records behind and not shrinking over 10 min, for 5 min | `redpanda_kafka_max_offset` − `redpanda_kafka_consumer_group_committed_offset` (Redpanda `/public_metrics`) | [sink-consumer-lag.md](sink-consumer-lag.md) |
| `SinkDeadLetters` | warning | any record dead-lettered in the last 10 min | `abp_sink_dead_lettered_total` (sink :9102) | [sink-dead-letters.md](sink-dead-letters.md) |
| `ResultsStale` | warning | a running experiment's newest results come from a run that finished > 26 h ago, for 10 min | `abp_results_latest_run_timestamp_seconds` (results API `/metrics`, read from `results` ⋈ `pipeline_runs`) | [results-stale.md](results-stale.md) |
| `PipelineRunFailed` | critical | the newest finished `abplatform_daily` run is `failed` in `pipeline_runs` | `abp_pipeline_last_run_success` (results API `/metrics`) | [pipeline-run-failed.md](pipeline-run-failed.md) |

Lag is measured on the broker, not by the sink's own `abp_sink_consumer_lag` gauge, because a stopped sink stops reporting its gauge while the broker keeps counting.

Alerts go to Alertmanager, which posts them to the `alert-receiver` webhook in the `monitoring` namespace (the repo's `pipeline/webhook.py` stub, standing in for Slack or PagerDuty):

```
kubectl -n monitoring exec deploy/alert-receiver -- cat /work/alerts.jsonl
```

## Not alerted on, and why

The v2 plan only keeps alerts whose metric is actually scraped in the cluster:

- **SDK dropped exposures:** the SDK runs inside client processes (e.g. the pricing service), not in the chart. There's nothing in the cluster to scrape.
- **Assignment config push errors / config propagation latency:** the assignment service exports only HTTP request metrics (D50). Propagation p99 is measured offline by `make bench` (see the SLO section of [DESIGN.md](../DESIGN.md)).
- **Guardrail job not checkpointing:** the guardrails job (`make run-guardrails`) isn't deployed by the chart. Its `abp_guardrails_*` metrics on :9103 would need a PodMonitor once it is.
- **Airflow task failures directly:** Airflow 3.4 exports StatsD/OpenTelemetry, not a Prometheus endpoint, so it isn't scraped. `PipelineRunFailed` covers a failed DAG run through `pipeline_runs`, which the DAG's `finish` task writes. Airflow's own failure callback still posts to `ABP_ALERT_WEBHOOK` when that's set.

## Common commands

```
kubectl -n abplatform logs deploy/abp-sink --tail 100
kubectl -n abplatform exec statefulset/abp-redpanda -- rpk group describe abp-sink
kubectl -n abplatform exec deploy/abp-airflow-scheduler -c airflow-scheduler -- airflow dags list-runs abplatform_daily
kubectl -n abplatform exec statefulset/abp-postgres -- psql -U abp abplatform -c \
  "SELECT id, run_date, status, trigger, started_at, finished_at FROM pipeline_runs ORDER BY id DESC LIMIT 10"
```
