{{/* Image reference for one of the platform's images (assignment, sink, resultsapi, pipeline, airflow). */}}
{{- define "abp.image" -}}
{{ .root.Values.image.registry }}{{ .root.Values.image.prefix }}{{ .name }}:{{ .root.Values.image.tag }}
{{- end }}

{{- /* A pod-template annotation with the image ID passed by deploy/k3d-up.sh
(image.ids.<name>). A rebuilt image keeps its tag (dev), so without this a
helm upgrade would leave the old pods running the old image. Empty when no ID
is set (CI and registries use a new tag per build). */ -}}
{{- define "abp.imageIdAnnotation" -}}
{{- with index (.root.Values.image.ids | default dict) .name }}
abplatform.io/image-id: {{ . | quote }}
{{- end }}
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

{{/* Environment of every Airflow container: Airflow's settings (LocalExecutor,
     metadata in its own database, shared secrets, logs on the data volume) and
     the pipeline's ABP_* variables (pipeline/config.py). */}}
{{- define "abp.airflowEnv" -}}
{{ include "abp.dbEnv" . }}
- name: AIRFLOW__DATABASE__SQL_ALCHEMY_CONN
  value: postgresql+psycopg2://{{ .Values.postgres.user }}:$(PGPASSWORD)@{{ include "abp.dbHost" . }}:5432/{{ .Values.airflow.database }}
- { name: AIRFLOW_HOME, value: /tmp/airflow }   # airflow.cfg is written here; the image is read-only
- { name: HOME, value: /tmp }
- { name: AIRFLOW__CORE__DAGS_FOLDER, value: /opt/airflow/dags }
- { name: AIRFLOW__CORE__EXECUTOR, value: LocalExecutor }
- { name: AIRFLOW__CORE__PARALLELISM, value: {{ .Values.airflow.parallelism | quote }} }
- { name: AIRFLOW__CORE__LOAD_EXAMPLES, value: "False" }
- { name: AIRFLOW__CORE__DAGS_ARE_PAUSED_AT_CREATION, value: "True" }
- name: AIRFLOW__CORE__EXECUTION_API_SERVER_URL
  value: http://{{ .Release.Name }}-airflow-api:8080/execution/
- { name: AIRFLOW__LOGGING__BASE_LOG_FOLDER, value: /data/airflow/logs }
- { name: AIRFLOW__SCHEDULER__ENABLE_HEALTH_CHECK, value: "True" }
# Local cluster only: every UI user is an admin, no login (simple auth manager).
- { name: AIRFLOW__CORE__SIMPLE_AUTH_MANAGER_ALL_ADMINS, value: "True" }
- name: AIRFLOW__API_AUTH__JWT_SECRET
  valueFrom: { secretKeyRef: { name: {{ .Release.Name }}-airflow, key: jwt-secret } }
- name: AIRFLOW__API__SECRET_KEY
  valueFrom: { secretKeyRef: { name: {{ .Release.Name }}-airflow, key: api-secret-key } }
- { name: ABP_DATA_ROOT, value: /data/events }
- { name: ABP_REGISTRY, value: postgres }
# Not /data/runs/pipeline: that is the v1 (phase 7) pipeline output on an upgraded volume,
# owned by uid 65532 and not group-writable.
- { name: ABP_RESULTS_ROOT, value: /data/pipeline }
- { name: ABP_ALERT_WEBHOOK, value: "" }
- { name: ABP_PIPELINE_START, value: {{ .Values.airflow.pipelineStart | quote }} }
- { name: ABP_PIPELINE_END, value: {{ .Values.airflow.pipelineEnd | default "" | quote }} }
- { name: ABP_SETTLE_SECONDS, value: {{ .Values.airflow.settleSeconds | quote }} }
- { name: ABP_FRESHNESS_MAX_LAG_HOURS, value: {{ .Values.airflow.freshnessMaxLagHours | quote }} }
- { name: ABP_DUCKDB_MEMORY_LIMIT, value: {{ .Values.airflow.duckdbMemoryLimit | quote }} }
- { name: ABP_DUCKDB_TEMP, value: /data/airflow/duckdb-tmp }
{{- end }}

{{/* Airflow pods: the image's airflow user (uid 50000) with gid 0, as the official
     image expects; fsGroup gives it the data volume's group (the sink's files are
     0750/0640). */}}
{{- define "abp.airflowPodSecurity" -}}
runAsNonRoot: true
runAsUser: 50000
runAsGroup: 0
fsGroup: 65532
seccompProfile: { type: RuntimeDefault }
{{- end }}

{{/* Init container for Airflow pods: wait until the setup Job has run `airflow db migrate`. */}}
{{- define "abp.waitForAirflowDb" -}}
- name: wait-for-airflow-db
  image: {{ include "abp.image" (dict "root" . "name" "airflow") }}
  imagePullPolicy: {{ .Values.image.pullPolicy }}
  command: [airflow, db, check-migrations, --migration-wait-timeout, "900"]
  env:
    {{- include "abp.airflowEnv" . | nindent 4 }}
  securityContext:
    {{- include "abp.containerSecurity" . | nindent 4 }}
  volumeMounts:
    - { name: tmp, mountPath: /tmp }
  resources:
    requests: { cpu: 50m, memory: 256Mi }
    limits: { cpu: 500m, memory: 512Mi }
{{- end }}
