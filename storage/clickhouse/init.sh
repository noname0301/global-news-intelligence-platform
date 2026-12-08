#!/bin/bash
# One-shot ClickHouse setup (compose service clickhouse-init), run on every `docker compose up`.
# Idempotent, so it brings a new or an existing volume to the current state:
#   1. users and grants: besides the admin (CLICKHOUSE_USER on the server),
#        gnip_writer : Spark Gold job (insert + read, gnip database only)
#        superset    : dashboards (read only, gnip database only)
#      ALTER USER re-applies the passwords from .env, so a changed password takes effect too.
#   2. schema: storage/clickhouse/schema.sql (CREATE ... IF NOT EXISTS, CREATE OR REPLACE VIEW).
set -euo pipefail
: "${CH_USER:?}" "${CH_PASSWORD:?}" "${CLICKHOUSE_WRITER_PASSWORD:?}" "${CLICKHOUSE_SUPERSET_PASSWORD:?}"

ch() { clickhouse client --host clickhouse --user "$CH_USER" --password "$CH_PASSWORD" --multiquery "$@"; }

ch --query "
CREATE DATABASE IF NOT EXISTS gnip;
CREATE USER IF NOT EXISTS gnip_writer;
ALTER USER gnip_writer IDENTIFIED WITH sha256_password BY '${CLICKHOUSE_WRITER_PASSWORD}';
GRANT SELECT, INSERT ON gnip.* TO gnip_writer;
CREATE USER IF NOT EXISTS superset;
-- read only; may still change per-query settings (the Superset driver sends some)
ALTER USER superset IDENTIFIED WITH sha256_password BY '${CLICKHOUSE_SUPERSET_PASSWORD}' SETTINGS readonly = 2;
GRANT SELECT ON gnip.* TO superset;"
echo "users and grants applied"

ch --queries-file /init/schema.sql
echo "schema applied"
