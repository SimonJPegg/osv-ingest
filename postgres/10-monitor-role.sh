#!/bin/sh
# Creates the read-only role the Postgres exporter logs in as. The image runs this once,
# on an empty data volume. It is safe to run by hand against a live database:
#   docker compose exec -T postgres sh /docker-entrypoint-initdb.d/10-monitor-role.sh
# pg_monitor is a built-in role that can read the statistics views and nothing else.
set -eu
psql -v ON_ERROR_STOP=1 -v pw="$POSTGRES_MONITOR_PASSWORD" \
     --username "$POSTGRES_USER" --dbname "$POSTGRES_DB" <<'SQL'
SELECT format('CREATE ROLE osv_monitor LOGIN PASSWORD %L', :'pw')
WHERE NOT EXISTS (SELECT FROM pg_roles WHERE rolname = 'osv_monitor') \gexec
-- Always set it, so changing the password in .env and re-running takes effect.
SELECT format('ALTER ROLE osv_monitor PASSWORD %L', :'pw') \gexec
GRANT pg_monitor TO osv_monitor;
SQL
