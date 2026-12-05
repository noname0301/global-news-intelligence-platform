"""Stage 2 smoke test: Spark <-> Iceberg REST catalog <-> MinIO, and Spark <-> Kafka.

Run inside the Spark master container:
    docker exec gnip-spark-master /opt/spark/bin/spark-submit /opt/app/streaming/jobs/smoke_test.py [--cleanup]

Checks:
  1. Create an Iceberg table, append rows, read them back, list its data files (MinIO paths).
  2. Batch-read the gdelt.events.raw topic (proves connectivity and zstd decompression).
  3. Run a streaming query from Kafka with its checkpoint on MinIO (s3a://), twice: the second
     run must read 0 new rows, which proves the checkpoint is durable and resumable.
Exits non-zero on the first failed check.
"""
from __future__ import annotations

import argparse
import sys
import uuid

from pyspark.sql import SparkSession, functions as F

TABLE = "lakehouse.smoke.check"
KAFKA = "kafka:29092"
TOPIC = "gdelt.events.raw"


def check(name: str, ok: bool, detail: str) -> None:
    print(f"[{'PASS' if ok else 'FAIL'}] {name}: {detail}", flush=True)
    if not ok:
        sys.exit(1)


def iceberg_roundtrip(spark: SparkSession) -> None:
    spark.sql("CREATE NAMESPACE IF NOT EXISTS lakehouse.smoke")
    spark.sql(f"""
        CREATE TABLE IF NOT EXISTS {TABLE} (id BIGINT, note STRING, ts TIMESTAMP)
        USING iceberg PARTITIONED BY (days(ts))""")
    run_id = uuid.uuid4().hex[:8]
    rows = [(i, f"run {run_id}", f"2026-01-0{i} 00:00:00") for i in (1, 2, 3)]
    (spark.createDataFrame(rows, "id BIGINT, note STRING, ts STRING")
        .withColumn("ts", F.to_timestamp("ts")).writeTo(TABLE).append())
    n = spark.table(TABLE).where(F.col("note") == f"run {run_id}").count()
    check("iceberg write/read", n == 3, f"{n} rows read back from {TABLE}")
    files = [r.file_path for r in spark.sql(f"SELECT file_path FROM {TABLE}.files").collect()]
    check("data files in MinIO", bool(files) and all(f.startswith("s3://gnip-lakehouse/") for f in files),
          f"{len(files)} files, e.g. {files[0] if files else '-'}")
    snaps = spark.sql(f"SELECT count(*) AS n FROM {TABLE}.snapshots").first().n
    check("iceberg snapshots", snaps >= 1, f"{snaps} snapshot(s)")


def kafka_batch(spark: SparkSession) -> int:
    df = (spark.read.format("kafka").option("kafka.bootstrap.servers", KAFKA)
          .option("subscribe", TOPIC).option("startingOffsets", "earliest")
          .option("endingOffsets", "latest").load())
    n = df.count()
    sample = (df.select(F.col("key").cast("string").alias("key"),
                        F.get_json_object(F.col("value").cast("string"), "$.source_file").alias("source_file"))
              .first())
    check("kafka batch read", n > 0, f"{n} messages in {TOPIC}; first key={sample.key} file={sample.source_file}")
    return n


def kafka_stream_with_s3a_checkpoint(spark: SparkSession, expected: int) -> None:
    checkpoint = f"s3a://gnip-lakehouse/checkpoints/_smoke/{uuid.uuid4().hex[:8]}"
    counts: list[int] = []

    def run_once() -> int:
        counts.clear()
        q = (spark.readStream.format("kafka").option("kafka.bootstrap.servers", KAFKA)
             .option("subscribe", TOPIC).option("startingOffsets", "earliest").load()
             .writeStream.option("checkpointLocation", checkpoint)
             .foreachBatch(lambda batch, _id: counts.append(batch.count()))
             .trigger(availableNow=True).start())
        q.awaitTermination()
        return sum(counts)

    first = run_once()
    check("streaming from kafka", first == expected, f"first run read {first} rows (expected {expected})")
    second = run_once()
    check("checkpoint resume on MinIO", second == 0, f"second run read {second} new rows; checkpoint {checkpoint}")


def main() -> None:
    ap = argparse.ArgumentParser()
    ap.add_argument("--cleanup", action="store_true", help="drop the smoke table (and purge its files) at the end")
    a = ap.parse_args()
    spark = SparkSession.builder.appName("gnip-smoke-test").getOrCreate()
    spark.sparkContext.setLogLevel("WARN")
    print(f"Spark {spark.version}", flush=True)
    iceberg_roundtrip(spark)
    n = kafka_batch(spark)
    kafka_stream_with_s3a_checkpoint(spark, n)
    if a.cleanup:
        spark.sql(f"DROP TABLE IF EXISTS {TABLE} PURGE")
        spark.sql("DROP NAMESPACE IF EXISTS lakehouse.smoke")
        print("cleaned up smoke table", flush=True)
    print("ALL CHECKS PASSED", flush=True)
    spark.stop()


if __name__ == "__main__":
    main()
