#!/usr/bin/env bash
# Create the Kafka topics (idempotent): exposures.v1 and metrics.v1 with 6
# partitions (keyed by unit_id), and the sink's dead-letter topic.
#
#   deploy/topics.sh           create missing topics
#   deploy/topics.sh --reset   delete and recreate them (used by deploy/simulate-e2e.sh)
#
# retention.ms=-1: the simulator replays weeks of history with record
# timestamps in the past; with time-based retention Redpanda could delete
# those segments before the sink reads them (DECISIONS.md D20).
set -euo pipefail
cd "$(dirname "$0")/.."

RPK=${RPK:-"docker compose -f deploy/docker-compose.yml exec -T redpanda rpk"}
TOPICS=("exposures.v1:6" "metrics.v1:6" "deadletter.v1:1")

if [[ "${1:-}" == "--reset" ]]; then
  for t in "${TOPICS[@]}"; do
    $RPK topic delete "${t%%:*}" >/dev/null 2>&1 || true
  done
fi

for t in "${TOPICS[@]}"; do
  name=${t%%:*} parts=${t##*:}
  if $RPK topic describe "$name" >/dev/null 2>&1; then
    echo "topic $name exists"
  else
    # A just-deleted topic can take a moment to disappear; retry briefly.
    for i in 1 2 3 4 5 6 7 8 9 10; do
      if $RPK topic create "$name" -p "$parts" -r 1 -c retention.ms=-1 >/dev/null 2>&1; then
        echo "created $name ($parts partitions)"
        break
      fi
      [[ $i == 10 ]] && { echo "could not create $name" >&2; exit 1; }
      sleep 1
    done
  fi
done
