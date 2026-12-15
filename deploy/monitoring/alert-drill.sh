#!/usr/bin/env bash
# `make alert-drill` (phase 16): fire PipelineRunFailed on purpose and save the
# evidence to docs/results/v2/alerts/. After `make k3d-up`, `make monitoring-up`
# and `make k3d-demo`.
#
#  1. abplatform_daily for $FAIL_DAY, a day with no events, under the default
#     3 h freshness limit: the blocking freshness check fails and the DAG's
#     finish task records the run as failed in pipeline_runs
#     (SKIP_DATA=1 FAIL_DAY=... deploy/k3d-demo.sh, which first re-runs $LAST);
#  2. waits until Prometheus has the alert firing and the alert receiver has the
#     Alertmanager payload;
#  3. with RESOLVE=1 (default), re-runs $LAST successfully and waits for the
#     resolved notification.
#
# Saves the run rows, Prometheus' alert state and every payload the receiver
# got, plus a timeline: run finished -> resultsapi scrape shows 0 -> alert
# active/firing -> payload received. Prometheus is reached through
# kubectl port-forward on $PROM_PORT.
set -euo pipefail
cd "$(dirname "$0")/../.."

OUT=${OUT:-docs/results/v2/alerts}
FAIL_DAY=${FAIL_DAY:-2026-11-30}
LAST=${LAST:-2026-11-22}
RESOLVE=${RESOLVE:-1}
PROM_PORT=${PROM_PORT:-19090}
mkdir -p "$OUT"

prom() { curl -sf "http://localhost:$PROM_PORT/api/v1/$1"; }
if ! prom status/buildinfo >/dev/null 2>&1; then
  kubectl -n monitoring port-forward svc/kps-kube-prometheus-stack-prometheus "$PROM_PORT:9090" >/dev/null 2>&1 &
  PF=$!; trap 'kill $PF 2>/dev/null || true' EXIT
  for _ in $(seq 30); do prom status/buildinfo >/dev/null 2>&1 && break; sleep 1; done
fi
received() { kubectl -n monitoring exec deploy/alert-receiver -- cat /work/alerts.jsonl 2>/dev/null || true; }
runs() {
  kubectl -n abplatform exec abp-postgres-0 -- psql -U abp abplatform -X -c \
    "SELECT id, run_date, status, trigger, started_at, finished_at FROM pipeline_runs ORDER BY id DESC LIMIT 4"
}
alert_state() { # firing | pending | inactive
  prom 'alerts' | python3 -c "
import json, sys
a = [x for x in json.load(sys.stdin)['data']['alerts'] if x['labels']['alertname'] == 'PipelineRunFailed']
print(a[0]['state'] if a else 'inactive')"
}
n_payloads() { received | python3 -c "
import json, sys
print(sum(1 for l in sys.stdin if l.strip() and any(a['labels']['alertname'] == 'PipelineRunFailed' and a['status'] == sys.argv[1] for a in json.loads(l)['alerts'])))" "$1"; }

before_firing=$(n_payloads firing)
before_resolved=$(n_payloads resolved)
echo "# alert drill: $(date -u +%FT%TZ)  (receiver already had $before_firing firing / $before_resolved resolved PipelineRunFailed payloads)"
echo "\$ SKIP_DATA=1 FAIL_DAY=$FAIL_DAY deploy/k3d-demo.sh"
SKIP_DATA=1 FAIL_DAY="$FAIL_DAY" LAST="$LAST" deploy/k3d-demo.sh

echo; echo "== pipeline_runs after the failed run"
runs
for _ in $(seq 120); do
  [[ $(alert_state) == firing && $(n_payloads firing) -gt $before_firing ]] && break; sleep 5
done
echo "PipelineRunFailed: $(alert_state); firing payloads received: $(n_payloads firing)"
prom 'alerts' | python3 -m json.tool > "$OUT/prometheus-alerts-firing.json"
received > "$OUT/receiver-alerts.jsonl"

if [[ "$RESOLVE" == 1 ]]; then
  echo; echo "== resolve: abplatform_daily for $LAST again (succeeds)"
  SKIP_DATA=1 LAST="$LAST" deploy/k3d-demo.sh | grep -E '^(run |== )'
  runs
  for _ in $(seq 120); do
    [[ $(n_payloads resolved) -gt $before_resolved ]] && break; sleep 5
  done
  echo "PipelineRunFailed: $(alert_state); resolved payloads received: $(n_payloads resolved)"
  received > "$OUT/receiver-alerts.jsonl"
fi

echo; echo "== timeline"
kubectl -n abplatform exec abp-postgres-0 -- psql -U abp abplatform -XAt -F ' ' -c \
  "SELECT id, run_date, status, to_char(finished_at AT TIME ZONE 'UTC', 'YYYY-MM-DD\"T\"HH24:MI:SS\"Z\"')
   FROM pipeline_runs WHERE finished_at IS NOT NULL ORDER BY finished_at DESC LIMIT 3" > "$OUT/.runs"
python3 deploy/monitoring/alert_timeline.py --runs "$OUT/.runs" --prometheus "http://localhost:$PROM_PORT" \
  --receiver "$OUT/receiver-alerts.jsonl" --fail-day "$FAIL_DAY" | tee "$OUT/timeline.txt"
rm -f "$OUT/.runs"
