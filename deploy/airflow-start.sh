#!/usr/bin/env bash
# Start Airflow for local use (the compose `airflow` service, DECISIONS.md D78):
# create the metadata database ($ABP_AIRFLOW_META_DB, default `airflow`) on
# the compose Postgres if it is missing, then `airflow standalone`, which
# migrates it and runs the API server (:8080), scheduler, DAG processor and
# triggerer in one container with the LocalExecutor. Kubernetes (phase 14) runs them as separate deployments.
set -euo pipefail

: "${ABP_AIRFLOW_ADMIN_URL:?postgres URL of a database to create the airflow database from}"
db=${ABP_AIRFLOW_META_DB:-airflow}
if [[ "$(psql "$ABP_AIRFLOW_ADMIN_URL" -X -tA -c "SELECT 1 FROM pg_database WHERE datname = '$db'")" != 1 ]]; then
  echo "airflow-start: creating database $db"
  psql "$ABP_AIRFLOW_ADMIN_URL" -X -q -v ON_ERROR_STOP=1 -c "CREATE DATABASE $db"
fi
exec airflow standalone
