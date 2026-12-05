#!/usr/bin/env bash
# `make k3d-up`: a local Kubernetes cluster (k3d) running the whole platform
# from deploy/helm/abplatform, seeded with the demo data.
#
#  1. create the k3d cluster $CLUSTER (if missing), port $PORT -> ingress
#  2. build the images (unless SKIP_BUILD=1) and import them into the cluster
#  3. helm upgrade --install, wait for every Deployment and the setup Job
#  4. wait for the seed Job (simulate -> Kafka -> sink -> Dagster -> Postgres)
#  5. check the dashboard and the API through the ingress
# Needs Docker, k3d, helm, kubectl, curl.
set -euo pipefail
cd "$(dirname "$0")/.."

CLUSTER=${CLUSTER:-abplatform}
PORT=${PORT:-8088}
NS=${NS:-abplatform}
TAG=${TAG:-dev}
SEED=${SEED:-true}
T0=$(date +%s)
log() { printf '\n== %s (%d s)\n' "$1" $(( $(date +%s) - T0 )); }
on_error() {
  echo "k3d-up failed; pods and the last Job logs:" >&2
  kubectl -n "$NS" get pods -o wide >&2 || true
  for j in $(kubectl -n "$NS" get jobs -o name 2>/dev/null); do
    echo "--- $j" >&2; kubectl -n "$NS" logs "$j" --all-containers --tail 40 >&2 || true
  done
}
trap on_error ERR

for tool in docker k3d helm kubectl curl; do
  command -v "$tool" >/dev/null || { echo "k3d-up: $tool not found (see README, Kubernetes)" >&2; exit 1; }
done

log "cluster $CLUSTER"
if ! k3d cluster list "$CLUSTER" >/dev/null 2>&1; then
  k3d cluster create "$CLUSTER" --agents 0 -p "$PORT:80@loadbalancer" --wait --timeout 180s
fi
kubectl config use-context "k3d-$CLUSTER" >/dev/null

if [[ "${SKIP_BUILD:-0}" != 1 ]]; then
  log "build images"
  docker compose -f deploy/docker-compose.yml --profile app build --quiet
fi
IMAGES=()
for i in assignment sink resultsapi pipeline; do
  [[ "$TAG" == dev ]] || docker tag "abplatform/$i:dev" "abplatform/$i:$TAG"
  IMAGES+=("abplatform/$i:$TAG")
done
log "import images"
k3d image import -c "$CLUSTER" "${IMAGES[@]}" 2>&1 | sed 's/\x1b\[[0-9;]*m//g' | grep -E 'ERRO|Successfully' || true
for img in "${IMAGES[@]}"; do
  docker exec "k3d-$CLUSTER-server-0" crictl inspecti "docker.io/$img" >/dev/null ||
    { echo "k3d-up: $img is not in the cluster" >&2; exit 1; }
done

log "helm upgrade --install"
helm upgrade --install abp deploy/helm/abplatform -n "$NS" --create-namespace \
  --set image.tag="$TAG" --set seed.enabled="$SEED" \
  --wait --wait-for-jobs --timeout 15m "$@" 2>&1 | grep -v '^$'
kubectl -n "$NS" get pods -o wide

if [[ "$SEED" == true ]]; then
  log "seed job"
  job=$(kubectl -n "$NS" get jobs -l app.kubernetes.io/instance=abp -o name | grep seed | tail -1)
  kubectl -n "$NS" logs "$job" -c seed | grep -v -E '^\s*$' | tail -20
fi

log "check the dashboard through the ingress"
base=http://localhost:$PORT
for _ in $(seq 60); do curl -sf -o /dev/null "$base/api/healthz" && break; sleep 2; done
curl -sf "$base/" | grep -q '<div id="root">' && echo "dashboard HTML OK: $base/"
n=$(curl -sf "$base/api/experiments" | grep -o '"key":' | wc -l)
echo "experiments served by the results API: $n"
if [[ "$SEED" == true && "$n" -lt 3 ]]; then
  echo "k3d-up: expected the 3 demo experiments" >&2
  exit 1
fi
log "done"
cat <<EOF
Dashboard:   $base/
Dagster UI:  kubectl -n $NS port-forward svc/abp-dagster 3000:3000   then http://localhost:3000/
Remove:      make k3d-down
EOF
