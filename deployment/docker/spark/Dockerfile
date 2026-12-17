# Spark 3.5 (Scala 2.12, Java 17, Python 3) with:
#   - Apache Iceberg Spark runtime + AWS bundle (REST catalog, S3FileIO -> MinIO)
#   - Kafka source for Structured Streaming (spark-sql-kafka and its runtime deps)
#   - hadoop-aws (S3A) so streaming checkpoints can live on MinIO (shared by driver and executors)
# Versions are pinned together; change them only as a set (see PROGRESS.md).
FROM apache/spark:3.5.9-scala2.12-java17-python3-ubuntu

ARG SPARK_VERSION=3.5.9
ARG SCALA_BINARY=2.12
ARG ICEBERG_VERSION=1.10.1
# Dependency versions of spark-sql-kafka-0-10 3.5.9 (from its Maven POM):
ARG KAFKA_CLIENTS_VERSION=3.4.1
ARG COMMONS_POOL2_VERSION=2.11.1
# Must match Spark's bundled Hadoop (3.3.4) and the AWS SDK that hadoop-aws 3.3.4 was built with:
ARG HADOOP_AWS_VERSION=3.3.4
ARG AWS_SDK_BUNDLE_VERSION=1.12.262

USER root

# Download each jar from Maven Central and verify its published SHA-1.
RUN set -eux; \
    fetch() { \
      url="https://repo1.maven.org/maven2/$1"; dest="/opt/spark/jars/$(basename "$1")"; \
      curl -fsSL --retry 5 -o "$dest" "$url"; \
      echo "$(curl -fsSL --retry 5 "$url.sha1" | cut -c1-40)  $dest" | sha1sum -c -; \
    }; \
    fetch "org/apache/iceberg/iceberg-spark-runtime-3.5_${SCALA_BINARY}/${ICEBERG_VERSION}/iceberg-spark-runtime-3.5_${SCALA_BINARY}-${ICEBERG_VERSION}.jar"; \
    fetch "org/apache/iceberg/iceberg-aws-bundle/${ICEBERG_VERSION}/iceberg-aws-bundle-${ICEBERG_VERSION}.jar"; \
    fetch "org/apache/spark/spark-sql-kafka-0-10_${SCALA_BINARY}/${SPARK_VERSION}/spark-sql-kafka-0-10_${SCALA_BINARY}-${SPARK_VERSION}.jar"; \
    fetch "org/apache/spark/spark-token-provider-kafka-0-10_${SCALA_BINARY}/${SPARK_VERSION}/spark-token-provider-kafka-0-10_${SCALA_BINARY}-${SPARK_VERSION}.jar"; \
    fetch "org/apache/kafka/kafka-clients/${KAFKA_CLIENTS_VERSION}/kafka-clients-${KAFKA_CLIENTS_VERSION}.jar"; \
    fetch "org/apache/commons/commons-pool2/${COMMONS_POOL2_VERSION}/commons-pool2-${COMMONS_POOL2_VERSION}.jar"; \
    fetch "org/apache/hadoop/hadoop-aws/${HADOOP_AWS_VERSION}/hadoop-aws-${HADOOP_AWS_VERSION}.jar"; \
    fetch "com/amazonaws/aws-java-sdk-bundle/${AWS_SDK_BUNDLE_VERSION}/aws-java-sdk-bundle-${AWS_SDK_BUNDLE_VERSION}.jar"; \
    mkdir -p /opt/spark/work /opt/app; \
    chown -R spark:spark /opt/spark/work /opt/app

# Python libraries for driver and executors:
#   pandas + pyarrow : pandas UDFs (registered_domain, weighted_mean), toPandas (ClickHouse writes)
#   tldextract       : registered-domain extraction with its bundled Public Suffix List (no network at runtime)
#   pytest           : run the Spark transformation tests inside this image (python3 -m pytest)
#   clickhouse-connect: Gold job writes the ClickHouse serving copy (same version as Superset's driver)
#   prometheus-client: streaming metrics on Kubernetes (streaming/common.py, StreamingMetrics)
RUN python3 -m pip install --no-cache-dir \
        "pandas==2.2.3" "pyarrow==17.0.0" "tldextract==5.1.3" "pytest==8.3.5" \
        "clickhouse-connect==0.15.1" "prometheus-client==0.21.1"

COPY conf/ /opt/spark/conf/
# /opt/spark/python + py4j: makes `import pyspark` work in plain python3 (tests), not only via spark-submit.
ENV SPARK_CONF_DIR=/opt/spark/conf \
    PYTHONPATH=/opt/app:/opt/spark/python:/opt/spark/python/lib/py4j-0.10.9.7-src.zip

USER spark
