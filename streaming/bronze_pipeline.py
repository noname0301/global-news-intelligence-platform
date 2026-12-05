"""Bronze streaming job: Kafka raw topics -> Iceberg bronze tables (append only).

    spark-submit /opt/app/streaming/bronze_pipeline.py                      # live: micro-batch every 10 s
    spark-submit /opt/app/streaming/bronze_pipeline.py --available-now      # process the backlog, then exit
    spark-submit /opt/app/streaming/bronze_pipeline.py --max-offsets 50000  # cap rows per micro-batch

One Spark application runs one streaming query per feed (events, mentions), each with its own
checkpoint on MinIO. Bronze is lossless:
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
import json
import logging
import sys

from pyspark.sql import Column, DataFrame, SparkSession, functions as F
from pyspark.sql.streaming import StreamingQuery, StreamingQueryListener

from streaming.schemas.gdelt import ENVELOPE_SCHEMA, FEED_COLUMNS

log = logging.getLogger("bronze")

TOPICS = {"events": "gdelt.events.raw", "mentions": "gdelt.mentions.raw"}
NAMESPACE = "lakehouse.bronze"
TABLE_PROPERTIES = {
    "format-version": "2",
    "write.parquet.compression-codec": "zstd",
    # Streaming commits often; keep the metadata folder bounded.
    "write.metadata.delete-after-commit.enabled": "true",
    "write.metadata.previous-versions-max": "50",
}


def to_bronze(kafka_df: DataFrame, feed: str) -> DataFrame:
    """Turn Kafka source rows (key, value, topic, partition, offset, timestamp) into Bronze rows."""
    columns = FEED_COLUMNS[feed]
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
        & (F.col("env.feed") == F.lit(feed))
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


def ensure_table(spark: SparkSession, table: str, df: DataFrame) -> None:
    """Create the Bronze table on first run, partitioned by day of the GDELT batch."""
    if spark.catalog.tableExists(table):
        return
    empty = spark.createDataFrame([], df.schema)
    writer = empty.writeTo(table).using("iceberg").partitionedBy(F.days("_batch_ts"))
    for k, v in TABLE_PROPERTIES.items():
        writer = writer.tableProperty(k, v)
    writer.create()
    log.info("created table %s", table)


class ProgressLogger(StreamingQueryListener):
    """One log line per micro-batch: rows in, throughput, duration."""

    def onQueryStarted(self, event):
        log.info("query started: %s (id=%s)", event.name, event.id)

    def onQueryProgress(self, event):
        p = json.loads(event.progress.json)
        log.info("%s batch=%s rows=%s in/s=%.0f proc/s=%.0f duration_ms=%s",
                 p.get("name"), p.get("batchId"), p.get("numInputRows"),
                 p.get("inputRowsPerSecond") or 0, p.get("processedRowsPerSecond") or 0,
                 p.get("durationMs", {}).get("triggerExecution"))

    def onQueryIdle(self, event):
        pass

    def onQueryTerminated(self, event):
        log.info("query terminated: id=%s exception=%s", event.id, event.exception)


def start_query(spark: SparkSession, feed: str, args: argparse.Namespace) -> StreamingQuery:
    table = f"{NAMESPACE}.{feed}"
    source = (spark.readStream.format("kafka")
              .option("kafka.bootstrap.servers", args.bootstrap)
              .option("subscribe", TOPICS[feed])
              .option("startingOffsets", args.starting_offsets)  # only used when no checkpoint exists
              .option("failOnDataLoss", "true"))
    if args.max_offsets:
        source = source.option("maxOffsetsPerTrigger", args.max_offsets)
    bronze = to_bronze(source.load(), feed)
    ensure_table(spark, table, bronze)

    writer = (bronze.writeStream.format("iceberg").outputMode("append")
              .queryName(f"bronze_{feed}")
              .option("checkpointLocation", f"{args.checkpoint_root}/bronze_{feed}")
              .option("fanout-enabled", "true"))  # no per-batch sort needed to write partitions
    writer = writer.trigger(availableNow=True) if args.available_now \
        else writer.trigger(processingTime=args.trigger)
    return writer.toTable(table)


def main(argv: list[str] | None = None) -> int:
    ap = argparse.ArgumentParser(description=__doc__, formatter_class=argparse.RawDescriptionHelpFormatter)
    ap.add_argument("--feeds", default="events,mentions")
    ap.add_argument("--bootstrap", default="kafka:29092")
    ap.add_argument("--checkpoint-root", default="s3a://gnip-lakehouse/checkpoints")
    ap.add_argument("--trigger", default="10 seconds", help="micro-batch interval in live mode")
    ap.add_argument("--available-now", action="store_true", help="process everything available, then exit")
    ap.add_argument("--max-offsets", type=int, default=None, help="maxOffsetsPerTrigger (rows per micro-batch)")
    ap.add_argument("--starting-offsets", default="earliest", choices=["earliest", "latest"])
    args = ap.parse_args(argv)
    logging.basicConfig(level=logging.INFO, format="%(asctime)s %(levelname)s %(name)s: %(message)s")

    feeds = [f.strip() for f in args.feeds.split(",") if f.strip()]
    unknown = set(feeds) - set(TOPICS)
    if unknown:
        ap.error(f"unknown feeds: {sorted(unknown)}")

    spark = SparkSession.builder.appName("gnip-bronze").getOrCreate()
    spark.sparkContext.setLogLevel("WARN")
    spark.streams.addListener(ProgressLogger())
    spark.sql(f"CREATE NAMESPACE IF NOT EXISTS {NAMESPACE}")

    queries = [start_query(spark, feed, args) for feed in feeds]
    log.info("started %d queries (%s)", len(queries),
             "available-now" if args.available_now else f"trigger every {args.trigger}")

    if args.available_now:
        for q in queries:
            q.awaitTermination()
    else:
        # Live mode: if any query fails, stop the others and exit non-zero (the container restarts).
        try:
            spark.streams.awaitAnyTermination()
        finally:
            for q in queries:
                if q.isActive:
                    q.stop()

    failed = [q for q in queries if q.exception() is not None]
    for q in failed:
        log.error("query %s failed: %s", q.name, q.exception())
    spark.stop()
    return 1 if failed else 0


if __name__ == "__main__":
    sys.exit(main())
