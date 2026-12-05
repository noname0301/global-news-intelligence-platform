# Apache Superset with the drivers this project needs:
#   clickhouse-connect : ClickHouse (serving database); version pinned to Superset's supported range (<1.0)
#   psycopg2-binary    : PostgreSQL (Superset's own metadata database)
# Configuration and the dashboard bundle are mounted from ./superset (see compose.yaml).
FROM apache/superset:6.1.0

USER root
RUN uv pip install --python /app/.venv/bin/python --no-cache-dir \
        "clickhouse-connect==0.15.1" "psycopg2-binary==2.9.13"
USER superset
