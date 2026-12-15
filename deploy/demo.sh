#!/usr/bin/env bash
# `make demo`: the whole platform on docker compose, from a clean clone.
#
#  1. build the images (deploy/docker/), start Postgres + Redpanda
#  2. reset: a fresh database $ABP_DEMO_DB, fresh topics and sink output
#  3. migrate, start assignment service, sink, results API (+ dashboard) and
#     Airflow (its metadata in database airflow_demo)
#  4. adapt the three real datasets downloaded by `make datasets` (data/raw/,
#     mounted read-only; Criteo sampled to 5%) and replay them into Kafka in
#     event-time order
#  5. wait until the sink has written and committed every record
#  6. register them as imported experiments, run abplatform_daily for the last
#     day with `airflow backfill create` and print the primary-metric results
#  7. print the URLs
# Needs Docker (with compose v2), bash, curl and uv, and `make datasets` first
# (it needs Kaggle credentials). The simulator is not part of the demo
# (D68); it drives `make validate` and the guardrail benches.
set -euo pipefail
cd "$(dirname "$0")/.."

DB=${ABP_DEMO_DB:-abp_demo}
export ABP_DEMO_DB=$DB
META=airflow_demo
LAST=2026-11-22  # Cookie Cats' last day; the others stop earlier
export AIRFLOW_UID=${AIRFLOW_UID:-$(id -u)}
found=$(find data/raw -mindepth 2 -maxdepth 2 -name '*.csv' 2>/dev/null | wc -l)
if (( found == 0 )); then
  echo "make demo uses the real datasets, and data/raw/ has none." >&2
  echo "Run 'make datasets' first (Kaggle credentials; without them it prints manual download steps)." >&2
  exit 1
fi
COMPOSE=(docker compose --progress quiet -f deploy/docker-compose.yml)
GROUP=abp-sink-demo
T0=$(date +%s)
declare -a TIMES=()

phase() { # phase NAME: print and remember the duration of the previous phase
  local now; now=$(date +%s)
  [[ -n "${PHASE:-}" ]] && TIMES+=("$(printf '%-34s %4d s' "$PHASE" $(( now - PSTART )))")
  PHASE=$1 PSTART=$now
  [[ "$1" == done ]] || printf '\n== %s\n' "$1"
}

wait_http() { # wait_http URL NAME
  for _ in $(seq 120); do curl -sf -o /dev/null "$1" && return 0; sleep 0.5; done
  echo "$2 did not come up ($1)" >&2; "${COMPOSE[@]}" logs --tail 50 >&2; exit 1
}

rpk() { "${COMPOSE[@]}" exec -T redpanda rpk "$@"; }

phase "build images"
"${COMPOSE[@]}" --profile app build --quiet

phase "start Postgres + Redpanda"
"${COMPOSE[@]}" up -d --wait postgres redpanda

phase "reset demo state"
# Stop the app containers, then drop everything the last demo left behind.
"${COMPOSE[@]}" --profile app rm -sf assignment sink resultsapi airflow >/dev/null
docker volume rm -f abplatform_demodata >/dev/null
"${COMPOSE[@]}" exec -T postgres psql -U abp -d postgres -X -q -v ON_ERROR_STOP=1 \
  -c "DROP DATABASE IF EXISTS $DB WITH (FORCE)" -c "CREATE DATABASE $DB" \
  -c "DROP DATABASE IF EXISTS $META WITH (FORCE)"
RPK="${COMPOSE[*]} exec -T redpanda rpk" deploy/topics.sh --reset
rpk group delete "$GROUP" >/dev/null 2>&1 || true
PSQL="${COMPOSE[*]} exec -T postgres psql -U abp -d $DB" deploy/migrate.sh

phase "start services"
"${COMPOSE[@]}" --profile app up -d assignment sink resultsapi
# Airflow over the sink's Parquet (the demodata volume) and the registry in
# Postgres, for the one day the demo analyses. Enrollment in the imported tests
# ends on day 7 while outcomes run to day 21, so the newest exposure hour is 14
# days before the run day; freshness allows that (D67).
mkdir -p data/runs/demo
ABP_AIRFLOW_DB=$DB ABP_AIRFLOW_META_DB=$META ABP_AIRFLOW_DATA_ROOT=/data/events \
ABP_AIRFLOW_REGISTRY=postgres ABP_AIRFLOW_RESULTS_ROOT=data/runs/demo/pipeline \
ABP_AIRFLOW_FRESHNESS_MAX_LAG_HOURS=360 ABP_AIRFLOW_START=$LAST ABP_AIRFLOW_END=$LAST \
  "${COMPOSE[@]}" --profile app up -d --wait airflow
wait_http http://localhost:8090/healthz "assignment service"
wait_http http://localhost:8091/api/healthz "results API"
wait_http http://localhost:9102/metrics "sink"

phase "adapt the real datasets, replay -> Kafka"
"${COMPOSE[@]}" run --rm -T pipeline deploy/demo-pipeline.sh datasets

phase "sink: wait until every record is in Parquet"
# The sink commits offsets only after the Parquet files holding those records
# are renamed into place, so committed lag 0 means everything is on disk.
# Lag counts only once every partition of both topics has a committed offset
# equal to its end offset.
lag() {
  rpk group describe "$GROUP" 2>/dev/null | awk '
    $1 == "TOPIC" { for (i = 1; i <= NF; i++) col[$i] = i; next }
    $1 ~ /^(exposures|metrics)\.v1$/ {
      n++; cur = $col["CURRENT-OFFSET"]; end = $col["LOG-END-OFFSET"]
      if (cur !~ /^[0-9]+$/) { missing++; next }
      lag += end - cur
    }
    END { if (n < 12 || missing) print "uncommitted"; else print lag + 0 }'
}
for i in $(seq 600); do
  l=$(lag)
  [[ "$l" == 0 ]] && break
  (( i % 10 == 0 )) && echo "  sink lag: $l"
  sleep 1
done
[[ "$l" == 0 ]] || { echo "the sink did not catch up (lag $l)" >&2; exit 1; }
curl -s http://localhost:9102/metrics | grep -E '^abp_sink_(rows|files)_written_total' |
  awk '{split($1, a, "{"); s[a[1]] += $2} END {for (k in s) printf "  %s %d\n", k, s[k]}'

phase "register, Airflow run for $LAST"
"${COMPOSE[@]}" run --rm -T pipeline deploy/demo-pipeline.sh datasets-register
NO_CASCADE=1 deploy/airflow-backfill.sh "$LAST" "$LAST"
"${COMPOSE[@]}" run --rm -T -e DATASETS_LAST="$LAST" pipeline deploy/demo-pipeline.sh print-results

phase done
echo
echo "== make demo: $(( $(date +%s) - T0 )) s"
printf '  %s\n' "${TIMES[@]}"
echo
cat <<EOF
Dashboard:     http://localhost:8091/   (three imported real experiments)
  hillstrom      e-mail campaign, 3 arms        -> both e-mails raise spend, visits, conversion
  cookie_cats    first gate at level 30 vs 40   -> gate_40 lowers day-7 retention; SRM p ~0.009
  criteo_uplift  ads vs a 15% holdout (5% sample) -> more visits and conversions
Airflow UI:    http://localhost:8080/   (DAG abplatform_daily, the run for $LAST)
Admin API:     http://localhost:8090/experiments
Stop with:     make demo-down
EOF
