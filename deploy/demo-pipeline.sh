#!/usr/bin/env bash
# The data steps of `make demo` (compose) and `make k3d-up` (Kubernetes Job),
# run inside the pipeline image. The caller waits for the sink between them.
#
#   demo-pipeline.sh simulate   simulator --mode kafka: 14 days of exposure
#                               and metric events -> Redpanda ($BROKERS)
#   demo-pipeline.sh analyze    pqcheck the sink's Parquet against the ground
#                               truth, register the experiments in Postgres,
#                               run the Dagster job for the last day (it
#                               recomputes every daily snapshot, D27) and
#                               print what landed in `results`
#
# Environment: ABP_DATABASE_URL, BROKERS, RUN (run dir), EVENTS (the sink's
# Parquet root), CONFIG, LAST (last day), DAGSTER_HOME, WAIT_SECONDS.
set -euo pipefail
cd "$(dirname "$0")/.."

CONFIG=${CONFIG:-simulator/configs/demo.toml}
RUN=${RUN:-/data/runs/demo}
EVENTS=${EVENTS:-/data/events}
BROKERS=${BROKERS:-redpanda:9092}
LAST=${LAST:-2026-11-29}

step=${1:?usage: demo-pipeline.sh simulate|analyze}
t0=$(date +%s)
case "$step" in
simulate)
  rm -rf -- "${RUN:?}"
  mkdir -p "$RUN"
  python -m simulator --config "$CONFIG" --mode kafka --brokers "$BROKERS" --out "$RUN"
  cp "$CONFIG" "$RUN/config.toml"
  ;;
analyze)
  : "${ABP_DATABASE_URL:?set ABP_DATABASE_URL}"
  # With WAIT_SECONDS > 0 (Kubernetes, where nothing outside watches the
  # sink's consumer group), retry until the sink has written everything.
  deadline=$(( $(date +%s) + ${WAIT_SECONDS:-0} ))
  until bin/pqcheck -data "$EVENTS" -ground-truth "$RUN/ground_truth.json" >"$RUN/pqcheck.json"; do
    if (( $(date +%s) >= deadline )); then
      cat "$RUN/pqcheck.json"; echo "pqcheck FAILED" >&2; exit 1
    fi
    python -c 'import json, sys; p = json.load(open(sys.argv[1]))["problems"]
print(f"waiting for the sink: {len(p)} pqcheck problem(s), e.g. {p[0][:100] if p else None}")' "$RUN/pqcheck.json"
    sleep 10
  done
  echo "pqcheck OK: the sink's Parquet matches the simulator's ground truth"
  python -m simulator.register --run "$RUN" --config "$CONFIG" --db "$ABP_DATABASE_URL"
  mkdir -p "$DAGSTER_HOME"
  cp deploy/dagster.yaml "$DAGSTER_HOME/dagster.yaml"
  export ABP_DATA_ROOT=$EVENTS ABP_REGISTRY=$RUN/experiments.json ABP_RESULTS_ROOT=$RUN/pipeline
  export ABP_ALERT_WEBHOOK=${ABP_ALERT_WEBHOOK:-}
  python -m orchestration backfill --start "$LAST" --end "$LAST" --no-cascade 2>&1 \
    | grep -v -E 'BetaWarning|return fn|WARN |setLogLevel'
  # The decision-basis estimate (CUPED where available), as the dashboard shows it.
  psql "$ABP_DATABASE_URL" -X -q -c "
    SELECT experiment_key AS experiment, metric, decision_basis AS basis,
           round(100 * CASE WHEN c THEN cuped_rel_effect ELSE rel_effect END::numeric, 2) AS lift_pct,
           format('[%s, %s]',
             round(100 * CASE WHEN c THEN cuped_rel_ci_low ELSE rel_ci_low END::numeric, 2),
             round(100 * CASE WHEN c THEN cuped_rel_ci_high ELSE rel_ci_high END::numeric, 2)) AS ci_95_pct,
           to_char(CASE WHEN c THEN cuped_p_value ELSE p_value END, '9.9EEEE') AS p,
           to_char(srm_p_value, '9.9EEEE') AS srm_p, trust_status AS trust
    FROM (SELECT r.*, r.decision_basis = 'cuped' AND r.cuped_rel_effect IS NOT NULL AS c
          FROM results r JOIN experiments e ON e.id = r.experiment_id
          WHERE r.as_of_date = '$LAST' AND NOT r.is_control AND r.metric = e.primary_metric) x
    ORDER BY experiment_id, variant"
  ;;
*)
  echo "unknown step $step" >&2; exit 2 ;;
esac
echo "demo-pipeline $step: $(( $(date +%s) - t0 )) s"
