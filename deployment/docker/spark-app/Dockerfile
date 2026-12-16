# Spark application image for Kubernetes: the Spark base image (deployment/docker/spark) plus the
# project code. In Docker Compose the code is mounted from the repo; on Kubernetes the driver AND the
# executor pods need it inside the image (pandas UDFs run on the executors, ref_seed reads data/lookups).
# Build context: the repository root (see Dockerfile.dockerignore next to this file).
#   docker build -f deployment/docker/spark-app/Dockerfile -t gnip/spark-app:dev .
FROM gnip/spark:3.5.9-iceberg1.10.1

COPY --chown=spark:spark streaming/ /opt/app/streaming/
COPY --chown=spark:spark analytics/ /opt/app/analytics/
COPY --chown=spark:spark data/lookups/ /opt/app/data/lookups/
