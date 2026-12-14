#!/usr/bin/env bash
# `make pipeline-demo` (phase 13): the phase 5 demo through Airflow. 14 simulated
# days with late data run by the real scheduler; output in $OUT, in the shape of
# docs/results/phase5-pipeline/ (run log, per-run reports, alerts.jsonl).
#
#  1. Simulate simulator/configs/pipeline.toml (90k users, 14 days) and deliver
#     only what had arrived by $CUT (02:00 on day 12, when the run for day 11 fires).
#  2. Airflow with the last day = day 11; `make backfill` days 1-11.
#  3. Deliver the rest (later days and late events of the days already run).
#  4. List the stale dates (what the late-data DAG will re-run).
#  5. Days 12-14 close (the DAG's last day moves to day 14), the late-data DAG
#     runs once and re-runs the stale dates; the schedule catches up days 12-14.
#     Re-runs go first: the scheduler starts queued runs in run_after order.
#  6. Nothing is stale; the last day equals the analysis CLI on the full data.
#  7. `make backfill` of the last day again: same bytes, same Postgres rows
#     apart from computed_at.
#
# Uses its own databases (results: abp_pipeline_demo, Airflow metadata:
# airflow_pipeline_demo), recreated each time; needs `make up` and `make bins`.
set -euo pipefail
cd "$(dirname "$0")/.."

RUN=${RUN:-data/runs/airflow-pipeline}
CONFIG=${CONFIG:-simulator/configs/pipeline.toml}
CUT=${CUT:-2026-11-27T02:00:00Z}
FIRST=2026-11-16
CUT_DAY=2026-11-26
LAST=2026-11-29
OUT=${OUT:-docs/results/v2/airflow-pipeline}
DB=abp_pipeline_demo
META=airflow_pipeline_demo
COMPOSE=(docker compose -f deploy/docker-compose.yml)
export AIRFLOW_UID=${AIRFLOW_UID:-$(id -u)}

# An Airflow left running over $RUN (e.g. by a failed demo) keeps scheduling and
# writing into it: stop it first, and again if this run fails.
"${COMPOSE[@]}" --profile airflow stop airflow >/dev/null 2>&1 || true
trap 'rc=$?; (( rc == 0 )) || "${COMPOSE[@]}" --profile airflow stop airflow >/dev/null 2>&1; exit $rc' EXIT
if [[ -e "$RUN" ]]; then
  echo "pipeline-demo: $RUN already exists; remove it first (it is regenerated)" >&2
  exit 1
fi
mkdir -p "$OUT" "$RUN"
start=$(date +%s)
step() { echo; echo "\$ $*"; }
af() { "${COMPOSE[@]}" exec -T airflow "$@" 2>&1 | { grep -v "Skipping masking for a secret" || true; }; }
psql_db() { "${COMPOSE[@]}" exec -T postgres psql -U abp -d "$1" -X -q "${@:2}"; }

airflow_up() { # airflow_up LAST_DAY: (re)start Airflow over this run, last analysed day LAST_DAY
  ABP_AIRFLOW_META_DB=$META ABP_AIRFLOW_DB=$DB \
  ABP_AIRFLOW_DATA_ROOT=$RUN/data ABP_AIRFLOW_REGISTRY=$RUN/experiments.json \
  ABP_AIRFLOW_RESULTS_ROOT=$RUN/pipeline ABP_AIRFLOW_WEBHOOK=http://127.0.0.1:8765/ \
  ABP_AIRFLOW_START=$FIRST ABP_AIRFLOW_END=$1 ABP_AIRFLOW_SETTLE_SECONDS=0 \
    "${COMPOSE[@]}" --profile airflow up -d --wait --force-recreate airflow 2>&1 | grep -v -E "^ *Container .*(Running|Healthy|Waiting)" || true
  # The webhook stub runs in the Airflow container (the DAGs alert to 127.0.0.1:8765).
  "${COMPOSE[@]}" exec -d -T airflow python -m pipeline.webhook --port 8765 --out "$RUN/alerts.jsonl"
}
results_digest() { # rows of the results table without computed_at, as one hash
  psql_db "$DB" -tA -c "SELECT md5(string_agg((to_jsonb(r) - 'computed_at')::text, E'\n'
                          ORDER BY experiment_id, variant, metric, as_of_date)) FROM results r"
}

echo "== reset: databases $DB (results, pipeline_runs) and $META (Airflow metadata)"
"${COMPOSE[@]}" --profile airflow rm -sf airflow >/dev/null 2>&1 || true
psql_db postgres -c "DROP DATABASE IF EXISTS $DB WITH (FORCE)" -c "CREATE DATABASE $DB" \
  -c "DROP DATABASE IF EXISTS $META WITH (FORCE)"
PSQL="${COMPOSE[*]} exec -T postgres psql -U abp -d $DB" deploy/migrate.sh | tail -1

step "python -m simulator --config $CONFIG --mode parquet --out $RUN --arrived-before $CUT"
uv run python -m simulator --config "$CONFIG" --mode parquet --out "$RUN" --arrived-before "$CUT"

step "make airflow  # Airflow $(grep -m1 -o 'AIRFLOW_VERSION=[0-9.]*' deploy/docker/airflow.Dockerfile | cut -d= -f2), DAG days $FIRST..$CUT_DAY"
airflow_up "$CUT_DAY"

step "make backfill START=$FIRST END=$CUT_DAY"
REPORT="$OUT/backfill-1.json" deploy/airflow-backfill.sh "$FIRST" "$CUT_DAY"

step "python -m simulator ... --arrived-from $CUT --first-offset 1000000000   # the rest arrives"
uv run python -m simulator --config "$CONFIG" --mode parquet --out "$RUN" --arrived-from "$CUT" \
  --first-offset 1000000000

step "python -m pipeline stale"
af python -m pipeline stale

step "days 12-14 close: DAG days $FIRST..$LAST; trigger abplatform_late_data once"
af airflow dags pause abplatform_daily >/dev/null
airflow_up "$LAST"
since=$(date -u +%FT%TZ)
af airflow dags unpause abplatform_late_data >/dev/null
af airflow dags trigger abplatform_late_data | grep -o "manual__[^ |]*" | head -1 | sed 's/^/  late-data run: /'
# Wait for the late-data run to queue its re-runs, then let the daily DAG go.
for _ in $(seq 120); do
  st=$(curl -s "http://localhost:8080/api/v2/dags/abplatform_late_data/dagRuns?order_by=-run_after&limit=1" |
       python3 -c "import json,sys; r=json.load(sys.stdin)['dag_runs']; print(r[0]['state'] if r else '')")
  [[ "$st" == success || "$st" == failed ]] && break
  sleep 2
done
echo "  late-data run: $st"
af airflow dags unpause abplatform_daily >/dev/null
uv run python deploy/airflow_runs.py wait --since "$since" --last "$LAST" --report "$OUT/backfill-2.json"

step "python -m pipeline stale"
af python -m pipeline stale

step "python -m pipeline compare --date $LAST   # pipeline vs python -m analysis, full data"
ABP_DATA_ROOT=$RUN/data ABP_REGISTRY=$RUN/experiments.json ABP_RESULTS_ROOT=$RUN/pipeline \
  uv run python -m pipeline compare --date "$LAST" --work "$RUN/cli" 2>&1

step "make backfill START=$LAST END=$LAST   # a re-run: same bytes, same rows apart from computed_at"
f="$RUN/pipeline/date=$LAST/results.parquet/part-00000.parquet"
before_file=$(sha256sum "$f" | cut -c1-16); before_rows=$(results_digest)
REPORT="$OUT/backfill-3.json" deploy/airflow-backfill.sh "$LAST" "$LAST"
after_file=$(sha256sum "$f" | cut -c1-16); after_rows=$(results_digest)
echo "results.parquet sha256 $before_file -> $after_file: $([[ $before_file == "$after_file" ]] && echo identical || echo DIFFERENT)"
echo "results rows (all columns but computed_at) md5 ${before_rows:0:16} -> ${after_rows:0:16}: $([[ $before_rows == "$after_rows" ]] && echo identical || echo DIFFERENT)"

step "SELECT trigger, status, count(*) FROM pipeline_runs GROUP BY 1, 2"
psql_db "$DB" -c "SELECT trigger, status, count(*) AS runs, count(DISTINCT run_date) AS dates,
                         round(avg(extract(epoch FROM finished_at - started_at)), 1) AS avg_s
                    FROM pipeline_runs GROUP BY 1, 2 ORDER BY min(id)"

step "alerts received by the webhook stub ($OUT/alerts.jsonl)"
cp "$RUN/alerts.jsonl" "$OUT/alerts.jsonl"
uv run python -c "
import json, collections
a = [json.loads(x) for x in open('$OUT/alerts.jsonl')]
for (lvl, t), n in sorted(collections.Counter((x['level'], x['title'].split(' for ')[0]) for x in a).items()):
    print(f'{n:3d} x {lvl:5s} {t}')
"
echo
echo "pipeline demo: $(( $(date +%s) - start )) s"
