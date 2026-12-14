#!/usr/bin/env bash
# `make k3d-demo` (phase 16): real data through the k3d cluster, so the Grafana
# dashboard has something to show. After `make k3d-up` and `make datasets`:
#
#  1. a pod from the pipeline image (deploy/k3d-demo-pod.yaml) gets the raw
#     Hillstrom and Cookie Cats files (kubectl cp), adapts them and replays them
#     into the cluster's Redpanda (deploy/demo-pipeline.sh datasets), then
#     registers them as imported experiments;
#  2. waits until the sink's consumer group has no lag and the sink has flushed;
#  3. runs abplatform_daily for $LAST with the freshness limit relaxed to 360 h
#     (the datasets end in November; same as `make demo`, D67) and the DAG's
#     window narrowed to that day (catchup creates no other runs);
#  4. prints the primary-metric results, then puts the chart's defaults back.
#
# Criteo is left out: 3.1 GB raw is too much to copy into a laptop cluster.
# SKIP_DATA=1 skips steps 1-2 (data already in the cluster; needs the pod).
# FAIL_DAY=YYYY-MM-DD additionally runs the DAG for a day with no data under the
# default freshness limit: the run fails (PipelineRunFailed fires if monitoring
# is up).
set -euo pipefail
cd "$(dirname "$0")/.."

NS=${NS:-abplatform}
LAST=${LAST:-2026-11-22}
DATASETS=${DATASETS:-hillstrom cookie_cats}
POD=abp-k3d-demo
T0=$(date +%s)
log() { printf '\n== %s (%d s)\n' "$1" $(( $(date +%s) - T0 )); }
k() { kubectl -n "$NS" "$@"; }
sched() { k exec deploy/abp-airflow-scheduler -c airflow-scheduler -- "$@" 2>&1 | { grep -v "Skipping masking" || true; }; }
api() { k exec deploy/abp-airflow-api-server -c airflow-api-server -- curl -s "http://localhost:8080/api/v2/$1"; }

kubectl config use-context k3d-abplatform >/dev/null

if [[ -z "${SKIP_DATA:-}" ]]; then
log "demo pod"
k delete pod "$POD" --ignore-not-found --wait >/dev/null
k apply -f deploy/k3d-demo-pod.yaml >/dev/null
k wait --for=condition=Ready "pod/$POD" --timeout 180s >/dev/null
for key in $DATASETS; do
  csv=(data/raw/"$key"/*.csv)
  [[ -f ${csv[0]} ]] || { echo "data/raw/$key missing: run make datasets" >&2; exit 1; }
  k exec "$POD" -- mkdir -p "/work/raw/$key"
  for f in "${csv[@]}"; do k cp "$f" "$POD:/work/raw/$key/$(basename "$f")"; done
done

log "adapt + replay into Redpanda: $DATASETS"
k exec "$POD" -- env DATASETS="$DATASETS" deploy/demo-pipeline.sh datasets
k exec "$POD" -- deploy/demo-pipeline.sh datasets-register

log "wait for the sink"
# Lag 0 on the broker, then two flush intervals for the open files to close.
for _ in $(seq 120); do
  lag=$(k exec statefulset/abp-redpanda -- rpk group describe abp-sink 2>/dev/null | awk '/^TOTAL-LAG/ {print $2}')
  [[ "$lag" == 0 ]] && break; sleep 5
done
echo "consumer group abp-sink: total lag ${lag:-?}"
sleep 70
fi

run_dag() { # run_dag DAY -> prints the final state
  # The DAG must stay unpaused until the run ends (the scheduler doesn't schedule
  # a paused DAG's tasks). With the window narrowed to DAY, unpausing makes
  # catchup create DAY's scheduled run (after any days it skipped since the
  # last scheduled run); if that run already exists, trigger one.
  local since id="" st=""
  since=$(date -u +%FT%TZ)
  newest() { # the newest run created since $since that analyses DAY
    api "dags/abplatform_daily/dagRuns?limit=200" | python3 -c "
import datetime as dt, json, sys
day, since = sys.argv[1], sys.argv[2]
fire = (dt.date.fromisoformat(day) + dt.timedelta(days=1)).isoformat() + 'T02:00:00'
r = [x for x in json.load(sys.stdin)['dag_runs'] if (x.get('queued_at') or '') >= since
     and ((x.get('conf') or {}).get('run_date') == day or (x.get('logical_date') or '').startswith(fire))]
print(max(r, key=lambda x: x['queued_at'])['dag_run_id'] if r else '')" "$1" "$since"
  }
  local scheduled_before
  scheduled_before=$(since=0000 newest "$1")   # DAY's scheduled run exists already?
  sched airflow dags unpause abplatform_daily >/dev/null
  [[ -n "$scheduled_before" ]] &&
    sched airflow dags trigger abplatform_daily -c "{\"run_date\": \"$1\"}" >/dev/null
  # Catchup may first run the days between the last scheduled run and DAY
  # (one at a time), so DAY's own run can take a while to appear.
  for _ in $(seq 100); do id=$(newest "$1"); [[ -n "$id" ]] && break; sleep 6; done
  if [[ -z "$id" ]]; then
    sched airflow dags trigger abplatform_daily -c "{\"run_date\": \"$1\"}" >/dev/null
    for _ in $(seq 30); do id=$(newest "$1"); [[ -n "$id" ]] && break; sleep 2; done
  fi
  [[ -n "$id" ]] || { echo "no run appeared" >&2; return 1; }
  for _ in $(seq 300); do
    st=$(api "dags/abplatform_daily/dagRuns/$id" | python3 -c "import json,sys; print(json.load(sys.stdin)['state'])")
    [[ "$st" == success || "$st" == failed ]] && break; sleep 4
  done
  sched airflow dags pause abplatform_daily >/dev/null
  echo "run $id ($1): $st  (finished $(date -u +%FT%TZ))"
}
set_window() { # set_window FIRST_DAY LAST_DAY FRESHNESS_HOURS
  helm upgrade abp deploy/helm/abplatform -n "$NS" --reuse-values \
    --set airflow.pipelineStart="$1" --set airflow.pipelineEnd="$2" \
    --set airflow.freshnessMaxLagHours="$3" --wait --timeout 10m >/dev/null
  k rollout status deploy/abp-airflow-scheduler --timeout 300s >/dev/null
  k rollout status deploy/abp-airflow-api-server --timeout 300s >/dev/null
  k rollout status deploy/abp-airflow-dag-processor --timeout 300s >/dev/null
  sleep 30   # the DAG processor re-parses the DAG with the new window
}

log "abplatform_daily for $LAST (freshness limit 360 h)"
set_window "$LAST" "$LAST" 360
run_dag "$LAST"

log "results as of $LAST"
k exec "$POD" -- env DATASETS_LAST="$LAST" deploy/demo-pipeline.sh print-results

if [[ -n "${FAIL_DAY:-}" ]]; then
  log "abplatform_daily for $FAIL_DAY (no data that day, freshness limit 3 h): expected to fail"
  set_window "$FAIL_DAY" "$FAIL_DAY" 3
  run_dag "$FAIL_DAY"
fi

log "chart defaults back (pipelineStart 2026-11-16, no end, freshness 3 h)"
set_window 2026-11-16 "" 3
log "done"
