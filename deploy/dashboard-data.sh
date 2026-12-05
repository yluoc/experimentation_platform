#!/usr/bin/env bash
# Phase 6 dashboard data. Called by `make dashboard-data`.
#
#  1. Simulate simulator/configs/dashboard.toml (the phase 5 run plus
#     search_ranking, whose treatment loses 5% of its exposures) into $RUN,
#     unless $RUN/ground_truth.json is already there.
#  2. Register the simulated experiments in Postgres (simulator/register.py).
#  3. Run the Dagster job for the last day: it recomputes every daily snapshot
#     of the run (D27), loads them into `results` and sets trust_status.
set -euo pipefail
cd "$(dirname "$0")/.."

RUN=${RUN:-data/runs/dashboard}
CONFIG=${CONFIG:-simulator/configs/dashboard.toml}
LAST=${LAST:-2026-11-29}
: "${ABP_DATABASE_URL:?set ABP_DATABASE_URL}"
export ABP_DATA_ROOT=$RUN/data ABP_REGISTRY=$RUN/experiments.json ABP_RESULTS_ROOT=$RUN/pipeline
export ABP_ALERT_WEBHOOK=${ABP_ALERT_WEBHOOK:-}

if [[ -e "$RUN/ground_truth.json" ]] && cmp -s "$CONFIG" "$RUN/config.toml"; then
  echo "dashboard-data: reusing the simulated run in $RUN"
elif [[ -e "$RUN/ground_truth.json" ]]; then
  echo "dashboard-data: $RUN was simulated from a different config; remove it first" >&2
  exit 1
elif [[ -e "$RUN" ]]; then
  echo "dashboard-data: $RUN exists but has no ground_truth.json (interrupted run?); remove it first" >&2
  exit 1
else
  uv run python -m simulator --config "$CONFIG" --mode parquet --out "$RUN"
  cp "$CONFIG" "$RUN/config.toml"
fi
uv run python -m simulator.register --run "$RUN" --config "$CONFIG" --db "$ABP_DATABASE_URL"
uv run python -m orchestration backfill --start "$LAST" --end "$LAST" --no-cascade 2>&1 \
  | grep -v -E 'BetaWarning|return fn|WARN |setLogLevel'
psql "$ABP_DATABASE_URL" -X -q -c "
  SELECT experiment_id, experiment_key, count(DISTINCT as_of_date) AS days, max(as_of_date) AS last,
         bool_or(srm_flag) AS srm, string_agg(DISTINCT coalesce(trust_status, 'pending'), ',') AS trust
  FROM results WHERE experiment_id IN (SELECT id FROM experiments WHERE salt LIKE 'sim-%')
  GROUP BY 1, 2 ORDER BY 1"
