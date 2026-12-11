"""Superset configuration for the GNIP stack (mounted read-only; SUPERSET_CONFIG_PATH points here).
Secrets come from the environment (.env via docker compose)."""
import os

SECRET_KEY = os.environ["SUPERSET_SECRET_KEY"]

# Metadata database (users, charts, dashboards). The data itself lives in ClickHouse.
SQLALCHEMY_DATABASE_URI = (
    f"postgresql+psycopg2://superset:{os.environ['SUPERSET_DB_PASSWORD']}@superset-db:5432/superset"
)

# Small local stack: in-process caches, no Celery workers (no async queries, no alerts/reports).
CACHE_CONFIG = {"CACHE_TYPE": "SimpleCache", "CACHE_DEFAULT_TIMEOUT": 60}
# Chart results are cached 10 s: no longer than the dashboard's auto-refresh, so every refresh of the
# live dashboard shows new Gold windows (ClickHouse answers these small queries in milliseconds).
DATA_CACHE_CONFIG = {"CACHE_TYPE": "SimpleCache", "CACHE_DEFAULT_TIMEOUT": 10}

FEATURE_FLAGS = {
    "DASHBOARD_RBAC": False,
    # Jinja in dataset SQL: the dashboard's Period filter is applied inside the window datasets
    # (superset/build_bundle.py, period_sql). Admin-only local stack.
    "ENABLE_TEMPLATE_PROCESSING": True,
}

# Only listens on 127.0.0.1 (compose port binding); keep the default security headers.
WTF_CSRF_ENABLED = True
