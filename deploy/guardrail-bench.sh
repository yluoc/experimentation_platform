#!/usr/bin/env bash
# make guardrail-bench: measurements of the real-time guardrails (extension A)
# -> docs/results/guardrails/. Needs `make up` (Postgres, Redpanda).
#
#   1. offline: false-kill rate (A/A, sequential vs naive) and detection power
#   2. ttk: time to kill, end to end, TRIALS trials on the live stack
#   3. incident: control degrades too -> no kill, one incident alert
#   (and statesize: join-state memory and checkpoint size by tracked units)
#
# It starts its own assignment service (:8090/:9090), webhook stub (:8765)
# and guardrail job (:9103), and stops them on exit.
set -euo pipefail
cd "$(dirname "$0")/.."

OUT=${OUT:-docs/results/guardrails}
TRIALS=${TRIALS:-20}
DB=${DATABASE_URL:-postgres://abp:abp@localhost:5432/abplatform}
LOGS=data/guardrail-bench
mkdir -p "$OUT" "$LOGS"
rm -f "$LOGS/alerts.jsonl"

for port in 8090 9090 8765 9103; do
  if (exec 3<>/dev/tcp/127.0.0.1/$port) 2>/dev/null; then
    echo "port $port is in use; stop the service using it first" >&2
    exit 1
  fi
done

pids=()
cleanup() { for p in "${pids[@]}"; do kill "$p" 2>/dev/null || true; done; wait 2>/dev/null || true; }
trap cleanup EXIT

wait_http() { for _ in $(seq 100); do curl -sf "$1" >/dev/null && return 0; sleep 0.2; done; echo "timeout: $1" >&2; return 1; }

# A fresh job name per run: no old checkpoint to restore (and replay from), so
# the job starts at the end of the topics.
RUN=$(date -u +%Y%m%d%H%M%S)
start_guardrails() {
  local name=$1; shift
  bin/guardrails -db "$DB" -webhook http://127.0.0.1:8765/ -job "bench-$name-$RUN" "$@" >"$LOGS/guardrails-$name.log" 2>&1 &
  gpid=$!
  pids+=("$gpid")
  wait_http http://127.0.0.1:9103/healthz
}

header() {
  echo "# produced by: make guardrail-bench ($1)"
  echo "# date: $(date -u +%Y-%m-%dT%H:%M:%SZ)  commit: $(git rev-parse --short HEAD)$(git diff --quiet || echo '-dirty')"
  echo "# cpu: $(grep -m1 'model name' /proc/cpuinfo | cut -d: -f2 | sed 's/^ //')  logical cpus: $(nproc)"
  echo "# os: $(uname -sr); Postgres and Redpanda (single node) in Docker"
  echo
}

if [[ -z "${SKIP_OFFLINE:-}" ]]; then
  { header offline; echo '$ bin/gbench offline'; bin/gbench offline -out "$OUT"; } | tee "$OUT/offline.txt"
  { header statesize; echo '$ bin/gbench statesize'; bin/gbench statesize; } | tee "$OUT/state_size.txt"
fi

DATABASE_URL=$DB bin/assignment-server -resync 5s >"$LOGS/assignment.log" 2>&1 &
pids+=($!)
uv run python -m orchestration.webhook --port 8765 --out "$LOGS/alerts.jsonl" >"$LOGS/webhook.log" 2>&1 &
pids+=($!)
wait_http http://127.0.0.1:8090/healthz

# Time to kill: every trial kills one experiment, so more than 3 trials in
# 10 minutes would open the circuit breaker (tested on its own in
# guardrails/actions); it is set out of reach for this measurement.
start_guardrails ttk -circuit-n 1000
{ header ttk; echo "\$ bin/gbench ttk -trials $TRIALS"; bin/gbench ttk -db "$DB" -out "$OUT" -trials "$TRIALS"; } | tee "$OUT/ttk.txt"
kill "$gpid"; wait "$gpid" 2>/dev/null || true

# A fresh job, so the incident alert cooldown starts clean.
start_guardrails incident
{ header incident; echo '$ bin/gbench incident'; bin/gbench incident -db "$DB" -out "$OUT"; } | tee "$OUT/incident.txt"
grep -h '"kind"' "$LOGS/alerts.jsonl" | python3 -c '
import sys, json, collections
c = collections.Counter(json.loads(l)["kind"] for l in sys.stdin)
print("webhook alerts received during the bench, by kind:", dict(c))' | tee -a "$OUT/incident.txt"
cp "$LOGS/alerts.jsonl" "$OUT/alerts.jsonl"
uv run python deploy/guardrail_plots.py "$OUT"
echo "wrote $OUT"
