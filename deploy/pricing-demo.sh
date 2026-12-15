#!/usr/bin/env bash
# `make pricing-demo` (phase 17): the pricing integration kit end to end on
# docker compose (docs/INTEGRATION_PRICING.md).
#
#  1. a fresh database $DB, fresh topics and sink output; assignment service,
#     sink, results API and Airflow (metadata in airflow_pricing)
#  2. through the admin API: layers `pricing` and `pricing-aa`, experiment
#     surge_rule_v1 (control: today's rule; treatment: the demand-scaled rule
#     with +8% uplift) and an A/A experiment surge_rule_aa (both arms the same
#     rule) on the same riders, then start both
#  3. examples/pricing-sim in Kafka mode: the real SDK gets the config over
#     gRPC, calls GetVariant at every fare quote and sends exposures and
#     metric events (Track) to Kafka. Real time, today (UTC).
#  4. wait until the sink has committed every record
#  5. abplatform_daily for today, then the scorecard against the true effects
#     (deploy/pricing_report.py)
# Needs Docker (compose v2), Go, uv, curl. Writes data/runs/pricing/.
set -euo pipefail
cd "$(dirname "$0")/.."

DB=abp_pricing
META=airflow_pricing
RIDERS=${RIDERS:-40000}
SEED=${SEED:-1}
TODAY=$(date -u +%F)
RUN=data/runs/pricing
COMPOSE=(docker compose --progress quiet -f deploy/docker-compose.yml)
GROUP=abp-sink-demo
ADMIN=http://localhost:8090
export ABP_DEMO_DB=$DB AIRFLOW_UID=${AIRFLOW_UID:-$(id -u)}
T0=$(date +%s)
log() { printf '\n== %s (%d s)\n' "$1" $(( $(date +%s) - T0 )); }
rpk() { "${COMPOSE[@]}" exec -T redpanda rpk "$@"; }
wait_http() {
  for _ in $(seq 120); do curl -sf -o /dev/null "$1" && return 0; sleep 0.5; done
  echo "$2 did not come up ($1)" >&2; exit 1
}
post() { # post PATH JSON -> response body; fails on HTTP errors
  curl -sS --fail-with-body -X POST -H 'Content-Type: application/json' -H 'X-Actor: pricing-demo' \
    "$ADMIN$1" ${2:+-d "$2"}
}

log "build images and the sim"
"${COMPOSE[@]}" --profile app build --quiet
mkdir -p bin "$RUN"
(cd examples/pricing-sim && GOWORK=off go build -o ../../bin/pricing-sim .)

log "reset: database $DB, topics, sink output"
"${COMPOSE[@]}" up -d --wait postgres redpanda
"${COMPOSE[@]}" --profile app rm -sf assignment sink resultsapi airflow >/dev/null
docker volume rm -f abplatform_demodata >/dev/null
"${COMPOSE[@]}" exec -T postgres psql -U abp -d postgres -X -q -v ON_ERROR_STOP=1 \
  -c "DROP DATABASE IF EXISTS $DB WITH (FORCE)" -c "CREATE DATABASE $DB" \
  -c "DROP DATABASE IF EXISTS $META WITH (FORCE)"
RPK="${COMPOSE[*]} exec -T redpanda rpk" deploy/topics.sh --reset
rpk group delete "$GROUP" >/dev/null 2>&1 || true
PSQL="${COMPOSE[*]} exec -T postgres psql -U abp -d $DB" deploy/migrate.sh
rm -rf -- "${RUN:?}/pipeline"

log "start services (Airflow window: $TODAY only)"
"${COMPOSE[@]}" --profile app up -d assignment sink resultsapi
# Freshness: the newest hour is today's, up to 24 h before the end of the day.
ABP_AIRFLOW_DB=$DB ABP_AIRFLOW_META_DB=$META ABP_AIRFLOW_DATA_ROOT=/data/events \
ABP_AIRFLOW_REGISTRY=postgres ABP_AIRFLOW_RESULTS_ROOT=$RUN/pipeline \
ABP_AIRFLOW_FRESHNESS_MAX_LAG_HOURS=24 ABP_AIRFLOW_START=$TODAY ABP_AIRFLOW_END=$TODAY \
  "${COMPOSE[@]}" --profile app up -d --wait airflow
wait_http $ADMIN/healthz "assignment service"
wait_http http://localhost:8091/api/healthz "results API"

log "create and start the experiments (admin API)"
python3 - "$RUN/experiments.json" <<'EOF'
import json, sys
rule = lambda name, uplift: {"schema_version": 1, "rule": name, "base_fare": 3.0, "per_km": 1.6,
                             "surge_cap": 2.0, "uplift": uplift}
common = {"unit_type": "rider_id", "owner": "pricing-team", "primary_metric": "revenue_per_rider",
          "guardrails": ["cancellation_rate"],
          "metrics": ["revenue_per_rider", "booking_conversion", "fare_per_trip", "cancellation_rate"],
          "allocation": [{"start": 0, "end": 10000}]}
ab = {**common, "key": "surge_rule_v1",
      "description": "Demand-scaled surge rule vs today's rule",
      "hypothesis": "+8% fare per trip; booking conversion drops by at most 2 pp; revenue per rider not lower",
      "variants": [
          {"key": "control", "is_control": True, "split": {"start": 0, "end": 5000},
           "payload": rule("baseline", 1.0)},
          {"key": "treatment", "split": {"start": 5000, "end": 10000},
           "payload": rule("demand_scaled", 1.08)}]}
aa = {**common, "key": "surge_rule_aa", "description": "A/A: both arms on today's rule",
      "hypothesis": "no difference",
      "variants": [
          {"key": "control", "is_control": True, "split": {"start": 0, "end": 5000},
           "payload": rule("baseline", 1.0)},
          {"key": "treatment", "split": {"start": 5000, "end": 10000},
           "payload": rule("baseline", 1.0)}]}
json.dump({"surge_rule_v1": ab, "surge_rule_aa": aa}, open(sys.argv[1], "w"), indent=2)
EOF
for key in surge_rule_v1 surge_rule_aa; do
  layer=$( [[ $key == surge_rule_aa ]] && echo pricing-aa || echo pricing )
  lid=$(post /layers "{\"key\": \"$layer\", \"description\": \"pricing-demo\"}" | python3 -c 'import json,sys; print(json.load(sys.stdin)["id"])')
  body=$(python3 -c "import json,sys; d=json.load(open('$RUN/experiments.json'))['$key']; d['layer_id']=$lid; print(json.dumps(d))")
  eid=$(post /experiments "$body" | python3 -c 'import json,sys; print(json.load(sys.stdin)["id"])')
  post "/experiments/$eid/start" >/dev/null
  echo "$key: experiment $eid in layer $layer ($lid), started"
done

log "pricing-sim: $RIDERS riders through the SDK into Kafka (seed $SEED)"
bin/pricing-sim -mode kafka -riders "$RIDERS" -seed "$SEED" -assignment localhost:9090 \
  -brokers localhost:19092 -aa-experiment surge_rule_aa -truth "$RUN/truth.json"

log "sink: wait until every record is in Parquet"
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
  l=$(lag); [[ "$l" == 0 ]] && break
  (( i % 10 == 0 )) && echo "  sink lag: $l"
  sleep 1
done
[[ "$l" == 0 ]] || { echo "the sink did not catch up (lag $l)" >&2; exit 1; }

log "abplatform_daily for $TODAY"
since=$(date -u +%FT%TZ)
af() { "${COMPOSE[@]}" exec -T airflow "$@" 2>&1 | { grep -v "Skipping masking" || true; }; }
af airflow dags unpause abplatform_daily >/dev/null
af airflow dags trigger abplatform_daily -c "{\"run_date\": \"$TODAY\"}" >/dev/null
uv run python deploy/airflow_runs.py wait --since "$since" --last "$TODAY"
af airflow dags pause abplatform_daily >/dev/null

log "scorecard vs the true effects"
"${COMPOSE[@]}" exec -T postgres psql -U abp -d "$DB" -X -q -A -F $'\t' -c "
  SELECT r.experiment_key, r.variant, r.metric, r.metric_role, r.n, r.control_n, r.mean, r.control_mean,
         r.abs_effect, r.abs_ci_low, r.abs_ci_high, r.rel_effect, r.rel_ci_low, r.rel_ci_high,
         r.p_value, r.srm_p_value, r.guardrail_status, r.as_of_date
  FROM results r WHERE NOT r.is_control AND r.as_of_date = '$TODAY'
  ORDER BY r.experiment_key DESC, r.metric" > "$RUN/results.tsv"
uv run python deploy/pricing_report.py --results "$RUN/results.tsv" --truth "$RUN/truth.json"
log "done"
echo "Dashboard: http://localhost:8091/   (experiments surge_rule_v1 and surge_rule_aa)"
