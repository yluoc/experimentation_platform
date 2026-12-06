#!/usr/bin/env bash
# make guardrail-demo: a treatment starts failing and the guardrail stops it.
#
# Starts the assignment service (:8090/:9090), results API + dashboard (:8091),
# webhook stub (:8765) and the guardrail job (:9103); creates an experiment with
# auto-kill on; runs bin/livesim (real SDK, 10x event time) whose treatment
# error rate goes from 1% to 5% after 15 event-minutes. Then it prints the
# kill and the dashboard URL, and keeps the services up until Ctrl-C
# (KEEP=0 to exit at once). Needs `make up`.
set -euo pipefail
cd "$(dirname "$0")/.."

DB=${DATABASE_URL:-postgres://abp:abp@localhost:5432/abplatform}
NODE_BIN=${NODE_BIN:-$HOME/.local/opt/node/bin}
LOGS=data/guardrail-demo
KEEP=${KEEP:-1}
mkdir -p "$LOGS"

for port in 8090 9090 8091 8765 9103; do
  if (exec 3<>/dev/tcp/127.0.0.1/$port) 2>/dev/null; then
    echo "port $port is in use; stop the service using it first" >&2
    exit 1
  fi
done

if [[ ! -f dashboard/dist/index.html ]]; then
  echo "== building the dashboard"
  PATH=$NODE_BIN:$PATH npm --prefix dashboard run build >"$LOGS/dashboard-build.log" 2>&1
fi

pids=()
cleanup() { for p in "${pids[@]}"; do kill "$p" 2>/dev/null || true; done; wait 2>/dev/null || true; }
trap cleanup EXIT
wait_http() { for _ in $(seq 100); do curl -sf "$1" >/dev/null && return 0; sleep 0.2; done; echo "timeout: $1" >&2; return 1; }

echo "== starting services (logs in $LOGS/)"
DATABASE_URL=$DB bin/assignment-server -resync 5s >"$LOGS/assignment.log" 2>&1 & pids+=($!)
wait_http http://127.0.0.1:8090/healthz
bin/resultsapi -http :8091 -static dashboard/dist -admin http://127.0.0.1:8090 -db "$DB" >"$LOGS/resultsapi.log" 2>&1 & pids+=($!)
uv run python -m orchestration.webhook --port 8765 --out "$LOGS/alerts.jsonl" >"$LOGS/webhook.log" 2>&1 & pids+=($!)
bin/guardrails -db "$DB" -webhook http://127.0.0.1:8765/ -dashboard http://localhost:8091 -job "demo-$(date +%s)" >"$LOGS/guardrails.log" 2>&1 & pids+=($!)
wait_http http://127.0.0.1:8091/api/healthz
wait_http http://127.0.0.1:9103/healthz

key="gr-demo-$(date -u +%m%d%H%M%S)"
id=$(bin/gbench new-experiment -key "$key")
echo "== experiment $id ($key): 50/50, auto_kill_enabled=true"
echo "   live health: http://localhost:8091/#/experiments/$id/live"
sleep 2

echo "== bin/livesim: 1000 req/s, 10x event time; treatment errors 1% -> 5% after 15 event-minutes (~90 s wall)"
bin/livesim -experiments "$key" -rps 1000 -speed 10 -fault-start-after 15m -treatment-error-rate 0.05 \
  -max-wall 5m -exit-after-recovery 30s -report "$LOGS/livesim.jsonl" 2>"$LOGS/livesim.log"

echo "== result"
grep -E '"event":"(fault_start|experiment_gone|recovered)"' "$LOGS/livesim.jsonl" | cut -c1-160
docker compose -f deploy/docker-compose.yml exec -T postgres psql -U abp -d abplatform -c \
  "SELECT action, check_name, detail->>'value' AS value, detail->>'p_value' AS p_value, stop_status, detected_at, stop_completed_at
     FROM guardrail_actions WHERE experiment_id = $id ORDER BY detected_at"
docker compose -f deploy/docker-compose.yml exec -T postgres psql -U abp -d abplatform -c \
  "SELECT ts, actor, action, reason->>'check' AS check FROM audit_log WHERE entity_type = 'experiment' AND entity_id = $id ORDER BY ts"

echo "live health: http://localhost:8091/#/experiments/$id/live"
if [[ "$KEEP" == 1 ]]; then
  echo "services are up; Ctrl-C to stop"
  wait
fi
