#!/usr/bin/env bash
# `make datasets-kafka`: each adapted dataset replayed through Redpanda and
# the sink, analysed, and compared with the direct-mode results of
# `make datasets-check` (which must have run first).
#
#   NAMES    adapted run names (default: hillstrom cookie_cats criteo_uplift-s0.05)
#   REPLAY_FLAGS  e.g. "-speedup 2000" or "-rate 50000" (default: unlimited)
#   OUT      report directory (default docs/results/v2/datasets)
#   WORK     scratch root (default data/runs/datasets/kafka)
#   DIRECT   direct-mode root (default data/runs/datasets/direct)
#   SKIP_ANALYSIS=1  replay and sink only (make datasets-replay-bench)
#   SINK_IDLE  the sink exits after this long without records (default 15s;
#            a paced replay needs more: event-time gaps become wall-clock gaps)
#
# Per dataset, from a clean state (topics recreated, consumer group deleted;
# like make validate-kafka this wipes the local topics): start bin/sink (exits
# $SINK_IDLE after the last record), bin/replay -mode kafka, wait for the sink,
# python -m analysis on the sink's Parquet, python -m datasets compare
# against the direct mode -> $OUT/kafka_vs_direct_<name>.txt. Replay and sink
# summaries go to $WORK/<name>/{replay,sink_stats}.json.
set -euo pipefail
cd "$(dirname "$0")/.."

NAMES=${NAMES:-hillstrom cookie_cats criteo_uplift-s0.05}
OUT=${OUT:-docs/results/v2/datasets}
WORK=${WORK:-data/runs/datasets/kafka}
DIRECT=${DIRECT:-data/runs/datasets/direct}
BROKERS=${BROKERS:-localhost:19092}
GROUP=${GROUP:-abp-sink-datasets}
RPK=${RPK:-"docker compose -f deploy/docker-compose.yml exec -T redpanda rpk"}
mkdir -p "$OUT"

fail=0
for name in $NAMES; do
  src=data/datasets/$name
  [[ -f $src/events.tsv ]] || { echo "skip $name: $src/events.tsv missing" >&2; continue; }
  key=${name%%-s*}
  date=$(uv run python -c "from datasets.check import final_date; print(final_date('$key'))")
  if [[ -z "${SKIP_ANALYSIS:-}" && ! -d $DIRECT/$name/results ]]; then
    echo "skip $name: no direct-mode results (make datasets-check)" >&2; fail=1; continue
  fi
  run=$WORK/$name
  rm -rf -- "${run:?}"
  mkdir -p "$run"
  echo "== $name: Kafka mode (as of $date)"

  RPK=$RPK deploy/topics.sh --reset >/dev/null
  $RPK group delete "$GROUP" >/dev/null 2>&1 || true
  bin/sink -brokers "$BROKERS" -out "$run/events" -group "$GROUP" -idle-exit "${SINK_IDLE:-15s}" -metrics "" \
    -stats-out "$run/sink_stats.json" 2>"$run/sink.log" &
  sink=$!
  trap 'kill $sink 2>/dev/null || true' EXIT
  # shellcheck disable=SC2086
  bin/replay -mode kafka -brokers "$BROKERS" -in "$src/events.tsv" -restart \
    -checkpoint "$run/replay.ckpt" ${REPLAY_FLAGS:-} | tee "$run/replay.json"
  wait $sink
  trap - EXIT
  grep "sink stopped" "$run/sink.log" || true

  [[ -n "${SKIP_ANALYSIS:-}" ]] && continue
  uv run python -m analysis --data "$run/events" --registry "$src/registry.json" \
    --date "$date" --out "$run/results" --no-postgres ${ANALYSIS_FLAGS:-} 2>&1 | grep -E '^analysis ' || true
  uv run python -m datasets compare --a "$run/results" --b "$DIRECT/$name/results" --date "$date" \
    --out "$OUT/kafka_vs_direct_$name.txt" 2>/dev/null | head -2 || fail=1
  head -1 "$OUT/kafka_vs_direct_$name.txt" | grep -q MATCH || fail=1
done
exit $fail
