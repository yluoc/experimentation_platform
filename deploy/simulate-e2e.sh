#!/usr/bin/env bash
# End-to-end pipeline run for `make validate-kafka` (validation §6):
#   simulator --(Protobuf via Kafka)--> Redpanda --> sink --> hourly Parquet
# then checks the Parquet tree against the simulator's ground truth.
#
# Starts from a clean state every time: topics recreated, consumer group
# deleted, output removed. Needs `make up`.
set -euo pipefail
cd "$(dirname "$0")/.."

CONFIG=${CONFIG:?set CONFIG to a simulator config, e.g. validation/configs/e2e.toml}
RUN=${RUN:-data/runs/e2e}
DATA=${DATA:-data/e2e}
GROUP=${GROUP:-abp-sink-e2e}
BROKERS=${BROKERS:-localhost:19092}
RPK=${RPK:-"docker compose -f deploy/docker-compose.yml exec -T redpanda rpk"}

deploy/topics.sh --reset
$RPK group delete "$GROUP" >/dev/null 2>&1 || true
rm -rf -- "${DATA:?}" "${RUN:?}"
mkdir -p "$RUN" "$DATA"

# The sink exits by itself (after a final flush and commit) once no record
# has arrived for 15 s.
bin/sink -brokers "$BROKERS" -out "$DATA" -group "$GROUP" -idle-exit 15s -metrics :9102 \
  -stats-out "$RUN/sink_stats.json" 2>"$RUN/sink.log" &
SINK=$!
trap 'kill $SINK 2>/dev/null || true' EXIT

uv run python -m simulator --config "$CONFIG" --mode kafka --brokers "$BROKERS" --out "$RUN"

echo "waiting for the sink to drain and exit (idle 15 s)..."
wait $SINK
trap - EXIT
grep "sink stopped" "$RUN/sink.log" || true

if bin/pqcheck -data "$DATA" -ground-truth "$RUN/ground_truth.json" -sink-stats "$RUN/sink_stats.json" >"$RUN/pqcheck.json"; then
  echo "pqcheck OK: Parquet under $DATA matches $RUN/ground_truth.json (see $RUN/pqcheck.json)"
else
  cat "$RUN/pqcheck.json"
  echo "pqcheck FAILED" >&2
  exit 1
fi
