#!/bin/sh
# Init container: wait until Polaris is ready and, if given, until tables exist (namespace.table ...).
# Polaris needs an OAuth token even to check a table, so one is requested (again on every try).
#   wait-catalog.sh                          # Polaris ready, realm bootstrapped, catalog "gnip" set up
#   wait-catalog.sh ref.cameo_event_codes    # ... and these tables exist
set -u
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
