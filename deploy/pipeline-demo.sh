#!/usr/bin/env bash
# Phase 5 demo: the 14-day simulated run through the Dagster pipeline, with
# late data. Called by `make pipeline-demo`; output in $OUT.
#
#  1. Simulate e2e.toml (90k users, 14 days) and deliver only what had
#     arrived by $CUT (02:00 on day 12, when the daily run for day 11 starts).
#  2. Backfill days 1-11 through Dagster.
#  3. Deliver the rest (later days and late events of the days already run).
#  4. List the stale partitions (what the late-data sensor would re-run).
#  5. Backfill from the first stale day: cascades to every later day.
#  6. Nothing is stale; the last day equals the analysis CLI on the full data.
set -euo pipefail
cd "$(dirname "$0")/.."

RUN=${RUN:-data/runs/pipeline}
CONFIG=${CONFIG:-simulator/configs/e2e.toml}
CUT=${CUT:-2026-11-27T02:00:00Z}
FIRST=2026-11-16
LAST=2026-11-29
OUT=${OUT:-docs/results/phase5-pipeline}

export ABP_DATA_ROOT=$RUN/data ABP_REGISTRY=$RUN/experiments.json ABP_RESULTS_ROOT=$RUN/pipeline
export ABP_ALERT_WEBHOOK=${ABP_ALERT_WEBHOOK:-http://127.0.0.1:8765/}

if [[ -e "$RUN" ]]; then
  echo "pipeline-demo: $RUN already exists; remove it first (it is regenerated)" >&2
  exit 1
fi
mkdir -p "$OUT" "$RUN"
: > "$OUT/alerts.jsonl"
uv run python -m orchestration.webhook --port 8765 --out "$OUT/alerts.jsonl" &
hook=$!
trap 'kill $hook 2>/dev/null || true' EXIT
start=$(date +%s)

step() { echo; echo "\$ $*"; }

step "python -m simulator --config $CONFIG --mode parquet --out $RUN --arrived-before $CUT"
uv run python -m simulator --config "$CONFIG" --mode parquet --out "$RUN" --arrived-before "$CUT"

step "python -m orchestration backfill --start $FIRST --end 2026-11-26"
uv run python -m orchestration backfill --start $FIRST --end 2026-11-26 \
  --report "$OUT/backfill-1.json" 2>&1 | grep -v -E 'BetaWarning|return fn|WARN |setLogLevel'

step "python -m simulator ... --arrived-from $CUT --first-offset 1000000000   # the rest arrives"
uv run python -m simulator --config "$CONFIG" --mode parquet --out "$RUN" --arrived-from "$CUT" \
  --first-offset 1000000000

step "python -m orchestration stale"
uv run python -m orchestration stale 2>&1 | grep -v -E 'BetaWarning|return fn'

first_stale=$(uv run python -m orchestration stale 2>/dev/null | head -1 | cut -d' ' -f1)
step "python -m orchestration backfill --start $first_stale --end $first_stale   # cascades to later days"
uv run python -m orchestration backfill --start "$first_stale" --end "$first_stale" \
  --report "$OUT/backfill-2.json" 2>&1 | grep -v -E 'BetaWarning|return fn|WARN |setLogLevel'
step "python -m orchestration backfill --start 2026-11-27 --end $LAST"
uv run python -m orchestration backfill --start 2026-11-27 --end $LAST \
  --report "$OUT/backfill-3.json" 2>&1 | grep -v -E 'BetaWarning|return fn|WARN |setLogLevel'

step "python -m orchestration stale"
uv run python -m orchestration stale 2>&1 | grep -v -E 'BetaWarning|return fn'

step "python -m orchestration.compare_cli --date $LAST   # pipeline vs python -m analysis on the full data"
uv run python -m orchestration.compare_cli --date $LAST --work "$RUN/cli" 2>&1 | grep -v -E 'BetaWarning|return fn|WARN |setLogLevel'

step "alerts received by the webhook stub ($OUT/alerts.jsonl)"
uv run python -c "
import json, collections, sys
a = [json.loads(x) for x in open('$OUT/alerts.jsonl')]
for (lvl, t), n in sorted(collections.Counter((x['level'], x['title'].split(' for ')[0]) for x in a).items()):
    print(f'{n:3d} x {lvl:5s} {t}')
"
echo
echo "pipeline demo: $(( $(date +%s) - start )) s"
