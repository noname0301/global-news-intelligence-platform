"""Helpers shared by the batch analytics jobs (A1, A2)."""
from __future__ import annotations

from pyspark.sql import DataFrame, SparkSession

from streaming.common import TABLE_PROPERTIES

NAMESPACE = "lakehouse.analytics"


def write_table(spark: SparkSession, df: DataFrame, table: str, partitioned_by=None, replace: bool = True) -> None:
    """Write an analytics Iceberg table. replace=True: swap the whole table atomically
    (createOrReplace; the previous version stays as a snapshot). replace=False: append (a run log),
    creating the table on the first run."""
    # fanout off: Iceberg sorts each task's rows by partition and keeps one file open at a time.
    # With fanout (Iceberg's default here) a task holds one Parquet writer per partition it touches;
    # event_locations at 6 months (~165 days x 16 buckets) ran the executors out of heap.
    writer = df.writeTo(table).using("iceberg").option("fanout-enabled", "false")
    if partitioned_by:
        writer = writer.partitionedBy(*partitioned_by)
    for k, v in TABLE_PROPERTIES.items():
        writer = writer.tableProperty(k, v)
    if replace:
        writer.createOrReplace()
    elif spark.catalog.tableExists(table):
        df.writeTo(table).append()
    else:
        writer.create()
