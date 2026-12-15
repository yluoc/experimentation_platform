#!/usr/bin/env bash
# `make k3d-up`: a local Kubernetes cluster (k3d) running the whole platform
# from deploy/helm/abplatform. It loads no demo data (D68): experiments are
# created through the admin API, as in production.
#
#  1. create the k3d cluster $CLUSTER (if missing), port $PORT -> ingress
#  2. build the images (unless SKIP_BUILD=1) and import them into the cluster;
#     their image IDs go into the pod templates, so a rebuilt :dev image rolls its pods
#  3. helm upgrade --install, wait for every Deployment and the setup Job
#  4. check the dashboard and the API through the ingress
# Needs Docker, k3d, helm, kubectl, curl.
set -euo pipefail
cd "$(dirname "$0")/.."

CLUSTER=${CLUSTER:-abplatform}
PORT=${PORT:-8088}
NS=${NS:-abplatform}
TAG=${TAG:-dev}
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
else
  k3d cluster start "$CLUSTER" --wait --timeout 180s 2>&1 | grep -v '^$' || true  # a stopped cluster
fi
kubectl config use-context "k3d-$CLUSTER" >/dev/null

if [[ "${SKIP_BUILD:-0}" != 1 ]]; then
  log "build images"
  docker compose -f deploy/docker-compose.yml --profile app build --quiet
fi
IMAGES=() IDS=()
for i in assignment sink resultsapi pipeline airflow; do
  [[ "$TAG" == dev ]] || docker tag "abplatform/$i:dev" "abplatform/$i:$TAG"
  IMAGES+=("abplatform/$i:$TAG")
  IDS+=(--set-string "image.ids.$i=$(docker image inspect -f '{{.Id}}' "abplatform/$i:$TAG" | cut -c8-19)")
done
log "import images"
k3d image import -c "$CLUSTER" "${IMAGES[@]}" 2>&1 | sed 's/\x1b\[[0-9;]*m//g' | grep -E 'ERRO|Successfully' || true
for img in "${IMAGES[@]}"; do
  docker exec "k3d-$CLUSTER-server-0" crictl inspecti "docker.io/$img" >/dev/null ||
    { echo "k3d-up: $img is not in the cluster" >&2; exit 1; }
done

log "helm upgrade --install"
# MONITORING=1 keeps the monitoring objects of `make monitoring-up` (the values
# are not reused, so a plain upgrade switches them off again).
MON=()
[[ "${MONITORING:-0}" == 1 ]] && MON=(--set metrics.serviceMonitor.enabled=true
  --set metrics.prometheusRule.enabled=true --set metrics.grafanaDashboard.enabled=true)
helm upgrade --install abp deploy/helm/abplatform -n "$NS" --create-namespace \
  --set image.tag="$TAG" "${IDS[@]}" "${MON[@]}" \
  --wait --wait-for-jobs --timeout 15m "$@" 2>&1 | grep -v '^$'
kubectl -n "$NS" get pods -o wide

log "check the dashboard through the ingress"
base=http://localhost:$PORT
for _ in $(seq 60); do curl -sf -o /dev/null "$base/api/healthz" && break; sleep 2; done
curl -sf "$base/" | grep -q '<div id="root">' && echo "dashboard HTML OK: $base/"
curl -sf "$base/api/experiments" >/dev/null && echo "results API OK: $base/api/experiments"
log "done"
cat <<EOF
Dashboard:   $base/
Airflow UI:  kubectl -n $NS port-forward svc/abp-airflow-api 8080:8080   then http://localhost:8080/
Remove:      make k3d-down
EOF
