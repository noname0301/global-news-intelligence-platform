#!/bin/bash
# Superset setup, run by the `superset` service before the web server on every start. Idempotent.
#   1. migrate the metadata database   2. admin user   3. roles/permissions
#   4. import the GNIP bundle (ClickHouse connection, datasets, charts, dashboard), overwriting
set -euo pipefail

superset db upgrade
if superset fab list-users 2>/dev/null | grep -q "username:${SUPERSET_ADMIN_USER}"; then
  echo "admin user ${SUPERSET_ADMIN_USER} exists"
else
  superset fab create-admin --username "${SUPERSET_ADMIN_USER}" --firstname GNIP --lastname Admin \
    --email "admin@gnip.local" --password "${SUPERSET_ADMIN_PASSWORD}"
fi
superset init

bundle=$(mktemp -d)/gnip_bundle.zip
python /app/gnip/build_bundle.py "$bundle"
python /app/gnip/import_assets.py "$bundle" "${SUPERSET_ADMIN_USER}"   # overwrites: code is the source of truth
rm -f "$bundle"
echo "superset bootstrap complete"
