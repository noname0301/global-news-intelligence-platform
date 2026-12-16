#!/bin/sh
# Init container of every Spark pod (streaming drivers, batch Jobs, the test and replay SQL pods):
#   1. spark-defaults.conf = the template next to this script + the Polaris credential (from the Secret,
#      via env), written to a pod-local volume: the credential is in no ConfigMap and on no command line
#   2. wait until Polaris is ready (realm bootstrapped, catalog "gnip" created)
#   3. wait until the given tables exist, so the start order is deterministic
#      spark-init.sh                                        # steps 1-2
#      spark-init.sh silver.events silver.events_quarantine # ... and these tables
# Polaris needs an OAuth token even to check a table, so one is requested (again on every try).
set -u
cp /spark-init/spark-defaults.conf /conf/spark-defaults.conf || exit 1
printf '\nspark.sql.catalog.lakehouse.credential %s:%s\n' "$POLARIS_ROOT_CLIENT_ID" "$POLARIS_ROOT_CLIENT_SECRET" >> /conf/spark-defaults.conf
echo "spark-defaults.conf written (catalog credential added)"

API=http://polaris:8181/api/catalog
token() {
  wget -qO- --header "Polaris-Realm: POLARIS" \
    --post-data "grant_type=client_credentials&scope=PRINCIPAL_ROLE:ALL&client_id=$POLARIS_ROOT_CLIENT_ID&client_secret=$POLARIS_ROOT_CLIENT_SECRET" \
    "$API/v1/oauth/tokens" 2>/dev/null | sed -n 's/.*"access_token" *: *"\([^"]*\)".*/\1/p'
}
until T=$(token) && [ -n "$T" ] && wget -qO- --header "Authorization: Bearer $T" "$API/v1/config?warehouse=gnip" >/dev/null 2>&1; do
  echo "waiting for the Polaris catalog"; sleep 3
done
for t in "$@"; do
  ns=${t%%.*}; name=${t#*.}
  until T=$(token) && wget -qO- --header "Authorization: Bearer $T" "$API/v1/gnip/namespaces/$ns/tables/$name" >/dev/null 2>&1; do
    echo "waiting for table $t"; sleep 5
  done
done
echo "catalog ready${*:+; tables: $*}"
