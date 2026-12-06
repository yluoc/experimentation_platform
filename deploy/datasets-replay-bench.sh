#!/usr/bin/env bash
# `make datasets-replay-bench`: replay and sink throughput on the FULL Criteo
# uplift dataset (13,979,592 exposures + 697,703 metric events), plus a paced
# replay showing --speedup. Writes docs/results/datasets/replay.txt.
#
#   1. direct mode: bin/replay -mode parquet (adapter TSV -> Parquet, no Kafka)
#   2. Kafka mode: bin/replay -mode kafka -> Redpanda -> bin/sink -> Parquet
#      (deploy/datasets-kafka.sh with SKIP_ANALYSIS=1; wipes the local topics)
#   3. paced: Hillstrom's event-time span (day -7 pre-period to day 14) at
#      -speedup 30000, i.e. about 21.7 days in about 62 s
# Needs `make up`, `make bins` and `python -m datasets adapt criteo_uplift hillstrom`.
set -euo pipefail
cd "$(dirname "$0")/.."

OUT=${OUT:-docs/results/datasets/replay.txt}
WORK=${WORK:-data/runs/datasets/bench}
DATASET=${DATASET:-criteo_uplift}
mkdir -p "$WORK" "$(dirname "$OUT")"

{
  echo "# produced by: make datasets-replay-bench"
  echo "# date: $(date -u +%Y-%m-%dT%H:%M:%SZ)  commit: $(git rev-parse --short HEAD)$(git diff --quiet || echo '-dirty')"
  echo "# cpu: $(grep -m1 'model name' /proc/cpuinfo | cut -d: -f2 | sed 's/^ //')  logical cpus: $(nproc)"
  echo "# os: $(uname -sr); Redpanda (single node) in Docker; Parquet on the local disk"
  echo "# input: data/datasets/$DATASET/events.tsv ($(wc -l <"data/datasets/$DATASET/events.tsv") lines, $(du -h "data/datasets/$DATASET/events.tsv" | cut -f1))"
  echo
  echo "## 1. direct mode (adapter output -> Parquet, the sink's writer, no Kafka)"
  rm -rf -- "${WORK:?}/direct"
  echo "\$ bin/replay -mode parquet -in data/datasets/$DATASET/events.tsv -out $WORK/direct"
  bin/replay -mode parquet -in "data/datasets/$DATASET/events.tsv" -out "$WORK/direct"
  echo
  echo "## 2. Kafka mode (replay -> Redpanda -> sink -> Parquet), unpaced"
  echo "\$ NAMES=$DATASET SKIP_ANALYSIS=1 deploy/datasets-kafka.sh"
  NAMES=$DATASET SKIP_ANALYSIS=1 WORK=$WORK/kafka deploy/datasets-kafka.sh 2>&1 | grep -v '^== '
  echo "sink summary ($WORK/kafka/$DATASET/sink_stats.json):"
  python3 -c 'import json,sys; s=json.load(open(sys.argv[1]))["summary"]; print("  " + json.dumps(s))' \
    "$WORK/kafka/$DATASET/sink_stats.json"
  echo
  python3 -c 'import json,sys; m=json.load(open(sys.argv[1])); s=(m["last_event"]-m["first_event"])/1e6
print(f"## 3. paced replay: hillstrom, {s/86400:.2f} days of event time at -speedup 30000 (expect {s/30000:.1f} s)")' \
    data/datasets/hillstrom/meta.json
  echo "# the 6-day gap between the pre-period history events and day 0 is ~17 s of wall-clock silence"
  echo "\$ NAMES=hillstrom SKIP_ANALYSIS=1 SINK_IDLE=120s REPLAY_FLAGS='-speedup 30000' deploy/datasets-kafka.sh"
  NAMES=hillstrom SKIP_ANALYSIS=1 SINK_IDLE=120s REPLAY_FLAGS='-speedup 30000' WORK=$WORK/paced deploy/datasets-kafka.sh 2>&1 | grep -v '^== '
} | tee "$OUT"
echo "wrote $OUT"
