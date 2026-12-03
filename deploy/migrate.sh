#!/usr/bin/env bash
# Apply assignment/migrations/*.sql in filename order, each in one transaction,
# recording applied versions in schema_migrations. Safe to re-run.
#
# By default it runs psql inside the compose Postgres container, so the host
# needs no psql. Override PSQL to target another server, e.g.
#   PSQL="psql postgres://abp:abp@localhost:5432/abplatform" deploy/migrate.sh
set -euo pipefail
cd "$(dirname "$0")/.."

PSQL=${PSQL:-"docker compose -f deploy/docker-compose.yml exec -T postgres psql -U abp -d abplatform"}

run() { $PSQL -v ON_ERROR_STOP=1 -q "$@"; }

run -c "SET client_min_messages = warning; CREATE TABLE IF NOT EXISTS schema_migrations (
          version    text PRIMARY KEY,
          applied_at timestamptz NOT NULL DEFAULT now())"

for f in assignment/migrations/*.sql; do
  v=$(basename "$f" .sql)
  if [[ "$(run -tA -c "SELECT 1 FROM schema_migrations WHERE version = '$v'")" == 1 ]]; then
    echo "migrate: $v already applied"
    continue
  fi
  echo "migrate: applying $v"
  { echo "BEGIN;"; cat "$f"; echo "INSERT INTO schema_migrations (version) VALUES ('$v');"; echo "COMMIT;"; } | run
done
