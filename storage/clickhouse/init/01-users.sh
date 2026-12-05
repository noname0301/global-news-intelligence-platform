#!/bin/bash
# Runs once, when the ClickHouse data volume is empty (docker-entrypoint-initdb.d).
# Two least-privilege users besides the admin:
#   gnip_writer : Spark Gold job (insert + read, gnip database only)
#   superset    : dashboards (read only, gnip database only)
set -euo pipefail
: "${CLICKHOUSE_WRITER_PASSWORD:?}" "${CLICKHOUSE_SUPERSET_PASSWORD:?}"

clickhouse client --user "$CLICKHOUSE_USER" --password "$CLICKHOUSE_PASSWORD" --multiquery <<SQL
CREATE DATABASE IF NOT EXISTS gnip;
CREATE USER IF NOT EXISTS gnip_writer IDENTIFIED WITH sha256_password BY '${CLICKHOUSE_WRITER_PASSWORD}';
GRANT SELECT, INSERT ON gnip.* TO gnip_writer;
CREATE USER IF NOT EXISTS superset IDENTIFIED WITH sha256_password BY '${CLICKHOUSE_SUPERSET_PASSWORD}'
    SETTINGS readonly = 2;   -- read only; may still change per-query settings (the driver sends some)
GRANT SELECT ON gnip.* TO superset;
SQL
echo "gnip users created"
