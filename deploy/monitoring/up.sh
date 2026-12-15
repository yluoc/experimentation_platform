#!/usr/bin/env bash
# `make monitoring-up`: kube-prometheus-stack in namespace monitoring on the
# k3d cluster of `make k3d-up` (phase 16), the alert receiver, and the
# abplatform release upgraded with its PodMonitors, PrometheusRule and Grafana
# dashboard switched on. Needs helm, kubectl and network access to the chart
# repository and the images.
set -euo pipefail
cd "$(dirname "$0")/../.."

CHART_VERSION=96.2.1          # kube-prometheus-stack (Prometheus v3.17.0, Grafana 13.4.0)
NS=monitoring
APP_NS=${APP_NS:-abplatform}
T0=$(date +%s)
log() { printf '\n== %s (%d s)\n' "$1" $(( $(date +%s) - T0 )); }

kubectl config use-context k3d-abplatform >/dev/null
helm repo list 2>/dev/null | grep -q '^prometheus-community' ||
  helm repo add prometheus-community https://prometheus-community.github.io/helm-charts >/dev/null
helm repo update prometheus-community >/dev/null

log "kube-prometheus-stack $CHART_VERSION"
helm upgrade --install kps prometheus-community/kube-prometheus-stack --version "$CHART_VERSION" \
  -n "$NS" --create-namespace -f deploy/monitoring/values.yaml --wait --timeout 10m 2>&1 | grep -v '^$' | tail -3

log "alert receiver"
kubectl -n "$NS" apply -f deploy/monitoring/alert-receiver.yaml
kubectl -n "$NS" rollout status deploy/alert-receiver --timeout 120s

log "abplatform: PodMonitors, PrometheusRule, Grafana dashboard"
helm upgrade abp deploy/helm/abplatform -n "$APP_NS" --reuse-values \
  --set metrics.serviceMonitor.enabled=true --set metrics.prometheusRule.enabled=true \
  --set metrics.grafanaDashboard.enabled=true --wait --timeout 10m 2>&1 | grep -v '^$' | tail -2
kubectl -n "$APP_NS" get podmonitors,prometheusrules,configmap -l app.kubernetes.io/instance=abp 2>/dev/null |
  grep -E 'podmonitor|prometheusrule|grafana' || true

log "done"
cat <<EOF2
Grafana:      kubectl -n $NS port-forward svc/kps-grafana 3000:80        then http://localhost:3000/d/abplatform (admin / abp)
Prometheus:   kubectl -n $NS port-forward svc/kps-kube-prometheus-stack-prometheus 9090:9090
Alerts:       kubectl -n $NS exec deploy/alert-receiver -- cat /work/alerts.jsonl
Remove:       make monitoring-down
EOF2
