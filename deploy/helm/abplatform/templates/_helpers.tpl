{{/* Image reference for one of the platform's images (assignment, sink, resultsapi, pipeline). */}}
{{- define "abp.image" -}}
{{ .root.Values.image.registry }}{{ .root.Values.image.prefix }}{{ .name }}:{{ .root.Values.image.tag }}
{{- end }}

{{- define "abp.labels" -}}
app.kubernetes.io/part-of: abplatform
app.kubernetes.io/instance: {{ .Release.Name }}
app.kubernetes.io/managed-by: {{ .Release.Service }}
helm.sh/chart: {{ .Chart.Name }}-{{ .Chart.Version }}
{{- end }}

{{- define "abp.selector" -}}
app.kubernetes.io/instance: {{ .root.Release.Name }}
app.kubernetes.io/name: {{ .name }}
{{- end }}

{{- define "abp.name" -}}
{{ .Release.Name }}
{{- end }}

{{- define "abp.dbHost" -}}{{ .Release.Name }}-postgres{{- end }}
{{- define "abp.brokers" -}}{{ .Release.Name }}-redpanda:9092{{- end }}

{{/* Environment for anything that talks to Postgres: DATABASE_URL from the secret. */}}
{{- define "abp.dbEnv" -}}
- name: PGPASSWORD
  valueFrom: { secretKeyRef: { name: {{ .Release.Name }}-postgres, key: password } }
- name: DATABASE_URL
  value: postgres://{{ .Values.postgres.user }}:$(PGPASSWORD)@{{ include "abp.dbHost" . }}:5432/{{ .Values.postgres.database }}
- name: ABP_DATABASE_URL
  value: $(DATABASE_URL)
{{- end }}

{{/* Non-root, read-only root filesystem, no privilege escalation. */}}
{{- define "abp.podSecurity" -}}
runAsNonRoot: true
runAsUser: 65532
runAsGroup: 65532
fsGroup: 65532
seccompProfile: { type: RuntimeDefault }
{{- end }}

{{- define "abp.containerSecurity" -}}
allowPrivilegeEscalation: false
readOnlyRootFilesystem: true
capabilities: { drop: [ALL] }
{{- end }}

{{/* Init container: wait until the newest migration has been applied by the setup Job. */}}
{{- define "abp.waitForSchema" -}}
- name: wait-for-schema
  image: {{ .Values.postgres.image }}
  env:
    {{- include "abp.dbEnv" . | nindent 4 }}
  command:
    - sh
    - -c
    - |
      until [ "$(psql "$DATABASE_URL" -tAc "SELECT 1 FROM schema_migrations WHERE version = '{{ .Values.migrations.latest }}'" 2>/dev/null)" = 1 ]; do
        echo "waiting for migration {{ .Values.migrations.latest }}"; sleep 2
      done
  securityContext:
    {{- include "abp.containerSecurity" . | nindent 4 }}
  resources:
    requests: { cpu: 10m, memory: 16Mi }
    limits: { cpu: 100m, memory: 64Mi }
{{- end }}

{{/* Init container: wait until the setup Job has created the topics (with 6
     partitions; an auto-created topic would have 1). */}}
{{- define "abp.waitForTopics" -}}
- name: wait-for-topics
  image: {{ .Values.redpanda.image }}
  command:
    - sh
    - -c
    - |
      until rpk topic describe exposures.v1 metrics.v1 -X brokers={{ include "abp.brokers" . }} >/dev/null 2>&1; do
        echo "waiting for topics"; sleep 2
      done
  env:
    - { name: HOME, value: /tmp }
  securityContext:
    {{- include "abp.containerSecurity" . | nindent 4 }}
  volumeMounts:
    - { name: tmp, mountPath: /tmp }
  resources:
    requests: { cpu: 10m, memory: 32Mi }
    limits: { cpu: 200m, memory: 128Mi }
{{- end }}

{{/* Environment of the pipeline image (Dagster, seed Job): where the data is. */}}
{{- define "abp.pipelineEnv" -}}
{{ include "abp.dbEnv" . }}
- { name: BROKERS, value: {{ include "abp.brokers" . | quote }} }
- { name: ABP_DATA_ROOT, value: /data/events }
- { name: ABP_REGISTRY, value: /data/runs/demo/experiments.json }
- { name: ABP_RESULTS_ROOT, value: /data/runs/demo/pipeline }
- { name: ABP_ALERT_WEBHOOK, value: "" }
- { name: DAGSTER_HOME, value: /data/dagster }
- { name: HOME, value: /home/abp }
{{- end }}
