"""Helpers shared by the Spark jobs: table creation, progress logging, query supervision."""
from __future__ import annotations

import json
import logging

from pyspark.sql import Column, DataFrame, SparkSession
from pyspark.sql.streaming import StreamingQuery, StreamingQueryListener
from pyspark.sql.types import StructField, StructType

log = logging.getLogger("gnip")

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


class ProgressLogger(StreamingQueryListener):
    """One log line per micro-batch: rows in, throughput, duration, watermark, state rows."""

    def onQueryStarted(self, event):
        log.info("query started: %s (id=%s)", event.name, event.id)

    def onQueryProgress(self, event):
        p = json.loads(event.progress.json)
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
        pass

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
