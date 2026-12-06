#!/usr/bin/env bash
# `make datasets-check`: every adapted dataset through the direct (Parquet)
# replay and the analysis job, then compared with the pandas reference.
#
#   NAMES   adapted run names (default: hillstrom cookie_cats criteo_uplift-s0.05;
#           add criteo_uplift for the full 14M rows)
#   OUT     report directory (default docs/results/datasets)
#   WORK    scratch root (default data/runs/datasets/direct)
#   ANALYSIS_FLAGS  extra flags for python -m analysis (full Criteo:
#           ANALYSIS_FLAGS="--shuffle-partitions 64" ABP_SPARK_DRIVER_MEMORY=8g)
#
# For each name: bin/replay -mode parquet -> python -m analysis --no-postgres
# (as of the experiment's last day) -> python -m datasets check, written to
# $OUT/check_<name>.txt. Exits 1 if any comparison is out of tolerance.
set -euo pipefail
cd "$(dirname "$0")/.."

NAMES=${NAMES:-hillstrom cookie_cats criteo_uplift-s0.05}
OUT=${OUT:-docs/results/datasets}
WORK=${WORK:-data/runs/datasets/direct}
mkdir -p "$OUT"

fail=0
for name in $NAMES; do
  src=data/datasets/$name
  [[ -f $src/events.tsv ]] || { echo "skip $name: $src/events.tsv missing (python -m datasets adapt)" >&2; continue; }
  key=${name%%-s*}
  date=$(uv run python -c "from datasets.check import final_date; print(final_date('$key'))")
  run=$WORK/$name
  rm -rf -- "${run:?}"
  mkdir -p "$run"
  echo "== $name (as of $date)"
  bin/replay -mode parquet -in "$src/events.tsv" -out "$run/events" | tee "$run/replay.json"
  uv run python -m analysis --data "$run/events" --registry "$src/registry.json" \
    --date "$date" --out "$run/results" --no-postgres ${ANALYSIS_FLAGS:-} 2>&1 | grep -E '^analysis ' || true
  uv run python -m datasets check --name "$name" --results "$run/results" \
    --out "$OUT/check_$name.txt" >/dev/null 2>&1 || fail=1
  head -1 "$OUT/check_$name.txt"
  grep -E '^(BAD|MISSING)' "$OUT/check_$name.txt" | head || true
done
exit $fail
