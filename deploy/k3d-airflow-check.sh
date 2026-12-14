#!/usr/bin/env bash
# After `make k3d-up`: check that Airflow in the cluster imports the DAGs and that a
# triggered run of abplatform_daily executes its tasks (task execution API, logs and
# the data volume's permissions). `make k3d-up` loads no data (D68): on an empty
# volume the run passes `begin` and stops at the blocking freshness check (run
# failed); on a volume that holds events (e.g. the phase 7 demo data) it runs
# through. Either way every task that ran shows its state.
# Leaves abplatform_daily paused. Needs kubectl and the release from `make k3d-up`.
set -euo pipefail
NS=${NS:-abplatform}
DAY=${DAY:-2026-11-16}
sched() { kubectl -n "$NS" exec deploy/abp-airflow-scheduler -c airflow-scheduler -- "$@" 2>&1 | { grep -v "Skipping masking" || true; }; }
api() { kubectl -n "$NS" exec deploy/abp-airflow-api-server -c airflow-api-server -- curl -s "http://localhost:8080/api/v2/$1"; }

echo '$ airflow dags list-import-errors'
sched airflow dags list-import-errors
echo '$ airflow dags list'
sched airflow dags list | cut -c1-90
echo "\$ airflow dags trigger abplatform_daily -c '{\"run_date\": \"$DAY\"}'   (unpaused for the run, paused after)"
since=$(date -u +%FT%TZ)
sched airflow dags unpause abplatform_daily >/dev/null
sched airflow dags trigger abplatform_daily -c "{\"run_date\": \"$DAY\"}" >/dev/null
# Unpausing also lets catchup create scheduled runs; pause again once ours has started.
id=""
for _ in $(seq 60); do
  id=$(api "dags/abplatform_daily/dagRuns?run_type=manual&order_by=-run_after&limit=1" |
       python3 -c "import json,sys; r=json.load(sys.stdin)['dag_runs']; print(r[0]['dag_run_id'] if r and r[0]['run_after'] >= sys.argv[1] else '')" "$since")
  [[ -n "$id" ]] && break; sleep 2
done
[[ -n "$id" ]] || { echo "the triggered run did not appear" >&2; exit 1; }
st=""
for _ in $(seq 90); do
  st=$(api "dags/abplatform_daily/dagRuns/$id" | python3 -c "import json,sys; print(json.load(sys.stdin)['state'])")
  [[ "$st" == success || "$st" == failed ]] && break; sleep 4
done
sched airflow dags pause abplatform_daily >/dev/null
echo "  run $id: $st"
api "dags/abplatform_daily/dagRuns/$id/taskInstances?limit=50" | python3 -c "
import json, sys
for t in sorted(json.load(sys.stdin)['task_instances'], key=lambda t: t['task_id']):
    print(f\"    {t['task_id']:18s} {t['state']}\")"
echo "\$ ls /data/pipeline/date=$DAY; the freshness task's error, if any"
kubectl -n "$NS" exec deploy/abp-airflow-scheduler -c airflow-scheduler -- bash -c "
  ls /data/pipeline/date=$DAY /data/pipeline/date=$DAY/checks
  f=\$(find /data/airflow/logs -path '*run_id=$id*task_id=freshness*' -name '*.log' | head -1)
  grep -o '\"exc_type\":\"[^\"]*\",\"exc_value\":\"[^\"]*\"' \"\$f\" | head -1"
