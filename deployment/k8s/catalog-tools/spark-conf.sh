#!/bin/sh
# Init container of every Spark pod: spark-defaults.conf = the ConfigMap template + the Polaris credential
# (from the Secret, via env), written to a pod-local volume. The credential is in no ConfigMap and on no
# command line, and spark-submit / spark-sql pick it up unchanged (also through kubectl exec).
set -eu
cp /conf-template/spark-defaults.conf /conf/spark-defaults.conf
printf '\nspark.sql.catalog.lakehouse.credential %s:%s\n' "$POLARIS_ROOT_CLIENT_ID" "$POLARIS_ROOT_CLIENT_SECRET" >> /conf/spark-defaults.conf
echo "spark-defaults.conf written (catalog credential added)"
