"""Helpers shared by the Spark jobs: table creation, job options and triggers, progress logging,
query supervision."""
from __future__ import annotations

import argparse
import json
import logging
import os
import time
from datetime import datetime

from pyspark.sql import Column, DataFrame, SparkSession
from pyspark.sql.streaming import DataStreamWriter, StreamingQuery, StreamingQueryListener
from pyspark.sql.types import StructField, StructType

log = logging.getLogger("gnip")

CHECKPOINT_ROOT = "s3a://gnip-lakehouse/checkpoints"

TABLE_PROPERTIES = {
    "format-version": "2",
    "write.parquet.compression-codec": "zstd",
    # Streaming commits often; keep the metadata folder bounded.
    "write.metadata.delete-after-commit.enabled": "true",
    "write.metadata.previous-versions-max": "50",
}


def setup_logging() -> None:
    logging.basicConfig(level=logging.INFO, format="%(asctime)s %(levelname)s %(name)s: %(message)s")


def ensure_table(spark: SparkSession, table: str, df: DataFrame, partitioned_by: list[Column],
                 properties: dict[str, str] | None = None) -> None:
    """Create an Iceberg table with the schema of `df` (batch or streaming) if it doesn't exist.
    Top-level columns are created nullable: Spark marks e.g. count() as NOT NULL, but a later write
    of the same column computed differently (sum() over a log table, a MERGE source) is nullable,
    and Iceberg rejects nullable values for a required column."""
    if spark.catalog.tableExists(table):
        return
    schema = StructType([StructField(f.name, f.dataType, True, f.metadata) for f in df.schema.fields])
    writer = spark.createDataFrame([], schema).writeTo(table).using("iceberg").partitionedBy(*partitioned_by)
    for k, v in {**TABLE_PROPERTIES, **(properties or {})}.items():
        writer = writer.tableProperty(k, v)
    writer.create()
    log.info("created table %s", table)


# ---------------------------------------------------------------------------
# Streaming job options, triggers and start-up (same for Bronze, Silver and Gold)
# ---------------------------------------------------------------------------

def add_streaming_args(ap: argparse.ArgumentParser) -> None:
    """Options every streaming job has."""
    ap.add_argument("--checkpoint-root", default=CHECKPOINT_ROOT)
    ap.add_argument("--trigger", default="10 seconds", help="micro-batch interval in live mode")
    ap.add_argument("--available-now", action="store_true", help="process everything available, then exit")


def with_trigger(writer: DataStreamWriter, args: argparse.Namespace) -> DataStreamWriter:
    return writer.trigger(availableNow=True) if args.available_now else writer.trigger(processingTime=args.trigger)


def trigger_description(args: argparse.Namespace) -> str:
    return "available-now" if args.available_now else f"trigger every {args.trigger}"


def start_iceberg_append(name: str, df: DataFrame, table: str, args: argparse.Namespace) -> StreamingQuery:
    """Append a stream to an Iceberg table with Iceberg's streaming sink (exactly-once per epoch)."""
    writer = (df.writeStream.format("iceberg").outputMode("append").queryName(name)
              .option("checkpointLocation", f"{args.checkpoint_root}/{name}")
              .option("fanout-enabled", "true"))   # no per-batch sort needed to write partitions
    return with_trigger(writer, args).toTable(table)


def wait_for_tables(spark: SparkSession, tables: list[str], producer: str, minutes: int = 5) -> None:
    """Upstream jobs create their tables when they first start; a downstream job may start at the
    same time, so it waits instead of failing."""
    missing = list(tables)
    for _ in range(minutes * 12):
        missing = [t for t in tables if not spark.catalog.tableExists(t)]
        if not missing:
            return
        log.info("waiting for %s", ", ".join(missing))
        time.sleep(5)
    raise RuntimeError(f"tables did not appear within {minutes} minutes: {missing} (is {producer} running?)")


# ---------------------------------------------------------------------------
# Progress logging and supervision
# ---------------------------------------------------------------------------

class StreamingMetrics:
    """Prometheus metrics of the streaming queries, served by the driver on GNIP_METRICS_PORT (set on
    Kubernetes, where Prometheus scrapes the driver pods; unset in Compose and tests: no server).
    Fed by ProgressLogger from the same progress events as the log lines, per query:
      gnip_streaming_input_rows_total / _output_rows_total / _batches_total     (counters)
      gnip_streaming_batch_duration_seconds, _processed_rows_per_second         (last batch)
      gnip_streaming_last_event_timestamp_seconds  wall-clock time of the last progress or idle
            event: Spark reports one per trigger, even idle, so if it stops advancing the query is
            stuck (e.g. a micro-batch waiting for hours on an external write)
      gnip_streaming_watermark_timestamp_seconds   event time (GDELT time) of the watermark
      gnip_streaming_state_rows, gnip_streaming_dropped_by_watermark_total
      gnip_kafka_offsets_behind_latest             Kafka source only: the backlog Spark reports
            (Spark keeps its own offsets, so Kafka's consumer-group lag does not apply)"""

    def __init__(self, port: int):
        from prometheus_client import Counter, Gauge, start_http_server   # only where metrics are on
        q = ["query"]
        self.input_rows = Counter("gnip_streaming_input_rows", "Rows read", q)
        self.output_rows = Counter("gnip_streaming_output_rows", "Rows written by the sink", q)
        self.batches = Counter("gnip_streaming_batches", "Micro-batches with data", q)
        self.duration = Gauge("gnip_streaming_batch_duration_seconds", "Duration of the last micro-batch", q)
        self.rate = Gauge("gnip_streaming_processed_rows_per_second", "Throughput of the last micro-batch", q)
        self.last_event = Gauge("gnip_streaming_last_event_timestamp_seconds", "Wall-clock time of the last progress or idle event", q)
        self.watermark = Gauge("gnip_streaming_watermark_timestamp_seconds", "Watermark (event time)", q)
        self.state_rows = Gauge("gnip_streaming_state_rows", "Rows in the state store", q)
        self.dropped = Counter("gnip_streaming_dropped_by_watermark", "Rows dropped by the watermark", q)
        self.kafka_behind = Gauge("gnip_kafka_offsets_behind_latest", "Kafka offsets not yet read (max over partitions)", q)
        start_http_server(port)

    def heartbeat(self, query: str) -> None:
        self.last_event.labels(query).set(time.time())

    def update(self, p: dict) -> None:
        q = p.get("name") or p.get("id") or "unknown"
        self.heartbeat(q)
        rows = p.get("numInputRows") or 0
        if rows:
            self.batches.labels(q).inc()
            self.input_rows.labels(q).inc(rows)
            self.duration.labels(q).set((p.get("durationMs", {}).get("triggerExecution") or 0) / 1000)
            self.rate.labels(q).set(p.get("processedRowsPerSecond") or 0)
        out = (p.get("sink") or {}).get("numOutputRows")
        if out and out > 0:
            self.output_rows.labels(q).inc(out)
        wm = (p.get("eventTime") or {}).get("watermark")
        if wm:
            self.watermark.labels(q).set(datetime.fromisoformat(wm.replace("Z", "+00:00")).timestamp())
        state = p.get("stateOperators") or []
        if state:
            self.state_rows.labels(q).set(sum(s.get("numRowsTotal", 0) for s in state))
            dropped = sum(s.get("numRowsDroppedByWatermark", 0) for s in state)
            if dropped:
                self.dropped.labels(q).inc(dropped)
        for src in p.get("sources") or []:
            behind = (src.get("metrics") or {}).get("maxOffsetsBehindLatest")
            if behind is not None:
                self.kafka_behind.labels(q).set(float(behind))


def _metrics_from_env() -> StreamingMetrics | None:
    port = os.environ.get("GNIP_METRICS_PORT")
    return StreamingMetrics(int(port)) if port else None


class ProgressLogger(StreamingQueryListener):
    """One log line per micro-batch: rows in, throughput, duration, watermark, state rows; and the
    same numbers as Prometheus metrics when GNIP_METRICS_PORT is set (StreamingMetrics)."""

    def __init__(self):
        super().__init__()
        self.metrics = _metrics_from_env()
        self._names: dict[str, str] = {}   # query id -> name (idle events carry only the id)

    def onQueryStarted(self, event):
        log.info("query started: %s (id=%s)", event.name, event.id)
        self._names[str(event.id)] = event.name or str(event.id)
        if self.metrics:
            self.metrics.heartbeat(self._names[str(event.id)])

    def onQueryProgress(self, event):
        p = json.loads(event.progress.json)
        if self.metrics:
            self.metrics.update(p)
        state = p.get("stateOperators") or []
        state_info = ""
        if state:
            rows = sum(s.get("numRowsTotal", 0) for s in state)
            dropped = sum(s.get("numRowsDroppedByWatermark", 0) for s in state)
            state_info = f" state_rows={rows} dropped_by_watermark={dropped}"
        wm = (p.get("eventTime") or {}).get("watermark")
        log.info("%s batch=%s rows=%s in/s=%.0f proc/s=%.0f duration_ms=%s%s%s",
                 p.get("name"), p.get("batchId"), p.get("numInputRows"),
                 p.get("inputRowsPerSecond") or 0, p.get("processedRowsPerSecond") or 0,
                 p.get("durationMs", {}).get("triggerExecution"),
                 f" watermark={wm}" if wm else "", state_info)

    def onQueryIdle(self, event):
        if self.metrics:   # idle is healthy: the query is alive and waiting for data
            self.metrics.heartbeat(self._names.get(str(event.id), str(event.id)))

    def onQueryTerminated(self, event):
        log.info("query terminated: id=%s exception=%s", event.id, event.exception)


def await_queries(spark: SparkSession, queries: list[StreamingQuery], available_now: bool) -> int:
    """Wait for the queries. Live mode: if any fails, stop the rest. Returns a process exit code."""
    if available_now:
        for q in queries:
            q.awaitTermination()
    else:
        try:
            spark.streams.awaitAnyTermination()
        finally:
            for q in queries:
                if q.isActive:
                    q.stop()
    failed = [q for q in queries if q.exception() is not None]
    for q in failed:
        log.error("query %s failed: %s", q.name, q.exception())
    return 1 if failed else 0
