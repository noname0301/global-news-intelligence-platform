"""Bronze streaming job: Kafka gdelt.events.raw -> Iceberg lakehouse.bronze.events (append only).

    spark-submit /opt/app/streaming/bronze_pipeline.py                      # live: micro-batch every 10 s
    spark-submit /opt/app/streaming/bronze_pipeline.py --available-now      # process the backlog, then exit
    spark-submit /opt/app/streaming/bronze_pipeline.py --max-offsets 50000  # cap rows per micro-batch

One Spark application, one streaming query (scope: Events only), checkpoint on MinIO. Bronze is
lossless:
- Every GDELT field is kept as a STRING exactly as in the source line (empty stays ""), so the
  original line is reproducible with concat_ws('\\t', <columns>). Typing and nulls are Silver's job.
- Messages that cannot be parsed (bad JSON, wrong field count, feed mismatch) are kept with
  _parse_ok = false and the whole Kafka value in _raw_unparsed; nothing is dropped.
- Metadata columns start with "_": envelope fields, Kafka coordinates, processing time.

Delivery: Kafka offsets are tracked in the checkpoint and the Iceberg sink commits each
micro-batch once (it skips batch IDs it already committed), so Kafka -> Bronze is exactly-once.
Duplicates created upstream (a re-sent file) are kept here and removed in Silver.
"""
from __future__ import annotations

import argparse
import logging
import sys

from pyspark.sql import Column, DataFrame, SparkSession, functions as F
from pyspark.sql.streaming import StreamingQuery

from streaming.common import (ProgressLogger, add_streaming_args, await_queries, ensure_table, setup_logging,
                              start_iceberg_append, trigger_description)
from streaming.schemas.gdelt import ENVELOPE_SCHEMA, EVENT_COLUMNS

log = logging.getLogger("bronze")

TOPIC = "gdelt.events.raw"
FEED = "events"                    # the envelope's "feed" value (message contract v1)
NAMESPACE = "lakehouse.bronze"
TABLE = f"{NAMESPACE}.events"
QUERY = "bronze_events"            # also the checkpoint folder name: keep it stable


def to_bronze(kafka_df: DataFrame) -> DataFrame:
    """Turn Kafka source rows (key, value, topic, partition, offset, timestamp) into Bronze rows."""
    columns = EVENT_COLUMNS
    value = F.col("value").cast("string")
    df = kafka_df.select(
        value.alias("_value"),
        F.from_json(value, ENVELOPE_SCHEMA).alias("env"),
        "topic", "partition", "offset", "timestamp",
    )
    # limit -1 keeps trailing empty fields (e.g. the always-empty Extras column).
    df = df.withColumn("_fields", F.split(F.col("env.raw"), "\t", -1))
    parse_ok: Column = (
        F.col("env.raw").isNotNull()
        & (F.size("_fields") == len(columns))
        & (F.col("env.feed") == F.lit(FEED))
    )
    df = df.withColumn("_parse_ok", F.coalesce(parse_ok, F.lit(False)))

    gdelt = [F.when(F.col("_parse_ok"), F.col("_fields")[i]).alias(name) for i, name in enumerate(columns)]
    meta = [
        F.col("_parse_ok"),
        F.when(~F.col("_parse_ok"), F.col("_value")).alias("_raw_unparsed"),
        F.col("env.v").alias("_envelope_version"),
        F.col("env.source_set").alias("_source_set"),
        F.col("env.source_file").alias("_source_file"),
        F.col("env.line_no").alias("_line_no"),
        F.to_timestamp("env.batch_ts", "yyyyMMddHHmmss").alias("_batch_ts"),  # GDELT 15-min batch (UTC)
        F.col("env.ingest_ts").cast("timestamp").alias("_ingest_ts"),          # producer read time
        F.col("topic").alias("_kafka_topic"),
        F.col("partition").alias("_kafka_partition"),
        F.col("offset").alias("_kafka_offset"),
        F.col("timestamp").alias("_kafka_timestamp"),
        F.current_timestamp().alias("_bronze_ingested_at"),                    # Spark processing time
    ]
    return df.select(*gdelt, *meta)


def start_query(spark: SparkSession, args: argparse.Namespace) -> StreamingQuery:
    source = (spark.readStream.format("kafka")
              .option("kafka.bootstrap.servers", args.bootstrap)
              .option("subscribe", TOPIC)
              .option("startingOffsets", args.starting_offsets)  # only used when no checkpoint exists
              .option("failOnDataLoss", "true"))
    if args.max_offsets:
        source = source.option("maxOffsetsPerTrigger", args.max_offsets)
    bronze = to_bronze(source.load())
    ensure_table(spark, TABLE, bronze, [F.days("_batch_ts")])  # partitioned by day of the GDELT batch
    return start_iceberg_append(QUERY, bronze, TABLE, args)


def main(argv: list[str] | None = None) -> int:
    ap = argparse.ArgumentParser(description=__doc__, formatter_class=argparse.RawDescriptionHelpFormatter)
    ap.add_argument("--bootstrap", default="kafka:29092")
    add_streaming_args(ap)
    ap.add_argument("--max-offsets", type=int, default=None, help="maxOffsetsPerTrigger (rows per micro-batch)")
    ap.add_argument("--starting-offsets", default="earliest", choices=["earliest", "latest"])
    args = ap.parse_args(argv)
    setup_logging()

    spark = SparkSession.builder.appName("gnip-bronze").getOrCreate()
    spark.sparkContext.setLogLevel("WARN")
    spark.streams.addListener(ProgressLogger())
    spark.sql(f"CREATE NAMESPACE IF NOT EXISTS {NAMESPACE}")

    queries = [start_query(spark, args)]
    log.info("started %d queries (%s)", len(queries), trigger_description(args))

    rc = await_queries(spark, queries, args.available_now)
    spark.stop()
    return rc


if __name__ == "__main__":
    sys.exit(main())
