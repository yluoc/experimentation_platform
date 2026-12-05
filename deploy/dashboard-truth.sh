#!/usr/bin/env bash
# `make dashboard-truth`: start the results API on a spare port, compare what
# it serves with the simulator's ground truth, stop it.
set -euo pipefail
cd "$(dirname "$0")/.."

RUN=${RUN:-data/runs/dashboard}
PORT=${PORT:-18191}
: "${DATABASE_URL:?set DATABASE_URL}"

bin/resultsapi -http "127.0.0.1:$PORT" -admin "" -db "$DATABASE_URL" 2>/dev/null &
api=$!
trap 'kill "$api"' EXIT
for _ in $(seq 50); do
  curl -sf "http://127.0.0.1:$PORT/api/healthz" >/dev/null && break
  sleep 0.1
done
echo "# make dashboard-truth ($(date -u +%Y-%m-%dT%H:%M:%SZ), commit $(git rev-parse --short HEAD)$(git diff --quiet || echo '-dirty'))"
echo "# run: $RUN"
uv run python deploy/dashboard_truth.py --run "$RUN" --api "http://127.0.0.1:$PORT"
