#!/usr/bin/env bash
# Measure the v2 "before" numbers at HEAD into docs/results/v2/before/.
set -uo pipefail
cd "$(git rev-parse --show-toplevel)"
OUT=docs/results/v2/before
mkdir -p "$OUT"
commit="$(git rev-parse --short HEAD)$(git diff --quiet -- . ':!docs' ':!CLAUDE.md' || echo -dirty)"
header() {
  echo "# produced by: $1"
  echo "# date: $(date -u +%FT%TZ)  commit: $commit (working tree differs only in docs/ and CLAUDE.md)"
  echo "# cpu: $(grep -m1 'model name' /proc/cpuinfo | cut -d: -f2 | sed 's/^ //')  logical cpus: $(nproc)  ram: $(free -g | awk '/Mem:/{print $2}') GB"
  echo "# os: $(uname -sr); $(docker --version)"
}

# 1. images + sizes
{ header "make images; docker image ls"
  echo; echo '$ make images'
  s=$(date +%s); make images >/dev/null 2>&1; rc=$?
  echo "exit $rc, $(( $(date +%s) - s )) s (layer cache as left by earlier builds)"
  echo; echo '$ docker image ls abplatform/*:dev'
  docker image ls --format '{{.Repository}}:{{.Tag}}\t{{.Size}}\t{{.ID}}' | grep '^abplatform/.*:dev' | sort
  echo; echo '$ docker image inspect -f {{.Size}} (bytes)'
  for i in assignment sink resultsapi pipeline; do
    echo "abplatform/$i:dev $(docker image inspect -f '{{.Size}}' abplatform/$i:dev)"; done
} > "$OUT/images.txt" 2>&1
echo "images done"

# 2. Trivy
{ header "make scan  (trivy $(trivy --version | head -1 | awk '{print $2}'))"
  echo "# policy: TRIVY_ARGS as in the Makefile; pipeline image gated on OS packages, libraries reported (D51)"
  echo; echo '$ make scan'; make scan; echo "exit $?"
} > "$OUT/trivy.txt" 2>&1
echo "trivy done"

# 3. make test wall time
{ header "make test (unit tests; integration tests skip without ABP_TEST_* env)"
  echo; echo '$ time make test'
  s=$(date +%s.%N); make test 2>&1 | tail -60; rc=${PIPESTATUS[0]}
  echo; echo "exit $rc; wall $(echo "$(date +%s.%N) - $s" | bc) s"
} > "$OUT/make-test.txt" 2>&1
echo "test done"

# 4. make demo wall time (images built)
{ header "make demo (real datasets; images already built)"
  echo; echo '$ make demo'
  s=$(date +%s); make demo 2>&1; rc=$?
  echo; echo "exit $rc; wall $(( $(date +%s) - s )) s"
} > "$OUT/demo.txt" 2>&1
echo "demo done"
