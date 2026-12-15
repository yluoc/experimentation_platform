#!/usr/bin/env bash
# Measure the v2 "after" numbers (phase 14) into docs/results/v2/after/: make test
# and make demo, with the same commands as ../before/measure_before.sh. The image
# sizes and the Trivy scan (images.txt, trivy.txt) were recorded with the commands
# in their headers. Run with the k3d cluster stopped, as for the "before" numbers.
set -uo pipefail
cd "$(git rev-parse --show-toplevel)"
OUT=docs/results/v2/after
mkdir -p "$OUT"
commit="$(git rev-parse --short HEAD)$(git diff --quiet || echo -dirty)"
header() {
  echo "# produced by: $1"
  echo "# date: $(date -u +%FT%TZ)  commit: $commit (phase 14 tree, uncommitted)"
  echo "# cpu: $(grep -m1 'model name' /proc/cpuinfo | cut -d: -f2 | sed 's/^ //')  logical cpus: $(nproc)  ram: $(free -g | awk '/Mem:/{print $2}') GB"
  echo "# os: $(uname -sr); $(docker --version)"
}

# make test wall time (since phase 13 it includes test-airflow: the Airflow image build + DAG tests)
{ header "make test (unit tests; integration tests skip without ABP_TEST_* env; includes test-airflow)"
  echo; echo '$ time make test'
  s=$(date +%s.%N); make test 2>&1 | tail -60; rc=${PIPESTATUS[0]}
  echo; echo "exit $rc; wall $(echo "$(date +%s.%N) - $s" | bc) s"
} > "$OUT/make-test.txt" 2>&1
echo "test done"

# make demo wall time (images built)
{ header "make demo (real datasets; images already built)"
  echo; echo '$ make demo'
  s=$(date +%s); make demo 2>&1; rc=$?
  echo; echo "exit $rc; wall $(( $(date +%s) - s )) s"
} > "$OUT/demo.txt" 2>&1
echo "demo done"
