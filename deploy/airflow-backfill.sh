#!/usr/bin/env bash
# `make backfill START=YYYY-MM-DD END=YYYY-MM-DD`: re-run abplatform_daily for the
# UTC days START..END with Airflow 3's backfill command, then wait for the runs.
#
#   airflow backfill create --dag-id abplatform_daily \
#       --from-date <START+1>T02:00:00+00:00 --to-date <END+1>T02:00:00+00:00 \
#       --reprocess-behavior completed --max-active-runs 1
#
# The dates are the runs' fire times (run_after): the run firing at 02:00 on
# D+1 analyses day D (pipeline/dagrun.py). --reprocess-behavior completed re-runs
# days that already succeeded, so a backfill really recomputes. Results are
# cumulative, so by default the range is extended to the newest analysed day in
# pipeline_runs (every later day read the days being re-run); NO_CASCADE=1 turns
# that off. A backfill only runs while its DAG is unpaused (Airflow 3.4), so this
# unpauses abplatform_daily. Needs `make airflow` (or the demo's Airflow).
# REPORT=path writes the per-run summary (deploy/airflow_runs.py).
set -euo pipefail
cd "$(dirname "$0")/.."

START=${1:?usage: airflow-backfill.sh START END}
END=${2:?usage: airflow-backfill.sh START END}
COMPOSE=(docker compose -f deploy/docker-compose.yml)
af() { "${COMPOSE[@]}" exec -T airflow "$@" 2>&1 | { grep -v "Skipping masking for a secret" || true; }; }

day() { date -u -d "$1" +%F >/dev/null 2>&1 || { echo "not a date: $1" >&2; exit 2; }; }
day "$START"; day "$END"
[[ "$END" < "$START" ]] && { echo "END is before START" >&2; exit 2; }

if [[ -z "${NO_CASCADE:-}" ]]; then
  last=$("${COMPOSE[@]}" exec -T airflow python -m pipeline last-analysed 2>/dev/null | tail -1)
  if [[ -n "$last" && "$last" > "$END" ]]; then
    echo "backfill: extending $END to $last, the newest analysed day (cumulative results)"
    END=$last
  fi
fi
from="$(date -u -d "$START + 1 day" +%F)T02:00:00+00:00"
to="$(date -u -d "$END + 1 day" +%F)T02:00:00+00:00"
since=$(date -u +%FT%TZ)

echo "\$ airflow backfill create --dag-id abplatform_daily --from-date $from --to-date $to --reprocess-behavior completed --max-active-runs 1"
af airflow dags unpause abplatform_daily >/dev/null
out=$(af airflow backfill create --dag-id abplatform_daily --from-date "$from" --to-date "$to" \
  --reprocess-behavior completed --max-active-runs 1) || { echo "$out" >&2; exit 1; }
n=$(grep -c "Created backfill Dag run" <<<"$out" || true)
(( n > 0 )) || { echo "$out" >&2; echo "backfill: no run created" >&2; exit 1; }
echo "backfill: $n run(s) created for $START..$END"
report=()
[[ -n "${REPORT:-}" ]] && report=(--report "$REPORT")
uv run python deploy/airflow_runs.py wait --since "$since" --last "$END" "${report[@]}"
