#!/usr/bin/env bash
# Idempotent MinIO setup, run by the minio-init container on every `docker compose up`:
#   - creates the lakehouse bucket (Iceberg warehouse)
#   - creates a least-privilege service account for Spark and the Iceberg REST catalog
#     (access to gnip-* buckets only; the root account is not used by any engine)
set -euo pipefail

log() { echo "[minio-init] $*"; }

for attempt in $(seq 1 30); do
  if mc alias set local "${MINIO_ENDPOINT}" "${MINIO_ROOT_USER}" "${MINIO_ROOT_PASSWORD}" >/dev/null 2>&1; then
    break
  fi
  [ "${attempt}" -eq 30 ] && { log "MinIO unreachable"; exit 1; }
  log "waiting for MinIO (${attempt}/30)"; sleep 2
done

for bucket in ${MINIO_BUCKETS}; do
  mc mb --ignore-existing "local/${bucket}"
done

policy_file=$(mktemp)
cat > "${policy_file}" <<'JSON'
{
  "Version": "2012-10-17",
  "Statement": [
    {
      "Effect": "Allow",
      "Action": ["s3:*"],
      "Resource": ["arn:aws:s3:::gnip-*", "arn:aws:s3:::gnip-*/*"]
    }
  ]
}
JSON
mc admin policy create local gnip-lakehouse-rw "${policy_file}"
rm -f "${policy_file}"

# `user add` also updates the secret if the user already exists.
mc admin user add local "${LAKEHOUSE_S3_ACCESS_KEY}" "${LAKEHOUSE_S3_SECRET_KEY}"
# The mc image has no grep, so use a bash pattern match.
if [[ "$(mc admin user info local "${LAKEHOUSE_S3_ACCESS_KEY}")" == *gnip-lakehouse-rw* ]]; then
  log "policy already attached to ${LAKEHOUSE_S3_ACCESS_KEY}"
else
  mc admin policy attach local gnip-lakehouse-rw --user "${LAKEHOUSE_S3_ACCESS_KEY}"
fi

mc ls local
log "done"
