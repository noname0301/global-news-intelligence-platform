"""Reload the ClickHouse serving copy from the Gold Iceberg tables (batch, one-off).

    docker compose run --rm spark-serving-reload

For recovery only: when the ClickHouse volume was lost, or ClickHouse was added after Gold already
had rows. It copies Gold rows as they are and computes nothing, so it is not a batch layer
(Kappa rules in PROGRESS.md). Rows already in ClickHouse are replaced, not duplicated
(ReplacingMergeTree), so it is safe to run while the Gold job is running.
"""
from __future__ import annotations

import logging
import sys

from pyspark.sql import SparkSession, functions as F

from streaming.common import setup_logging
from streaming.serving import SERVING_TABLES, ClickHouseConfig, insert, sync_dimensions

log = logging.getLogger("serving_reload")


def main() -> int:
    setup_logging()
    cfg = ClickHouseConfig.from_env()
    if cfg is None:
        log.error("CLICKHOUSE_HOST is not set")
        return 1
    spark = SparkSession.builder.appName("gnip-serving-reload").getOrCreate()
    spark.sparkContext.setLogLevel("WARN")
    sync_dimensions(spark, cfg)
    for gold_table, (ch_table, keys) in SERVING_TABLES.items():
        if not spark.catalog.tableExists(gold_table):
            log.warning("%s does not exist yet, skipped", gold_table)
            continue
        df = spark.table(gold_table)
        days = [r[0] for r in df.select(F.to_date("window_start").alias("d")).distinct().orderBy("d").collect()]
        total = 0
        for day in days:   # one day at a time keeps the driver's memory bounded
            pdf = df.filter(F.to_date("window_start") == F.lit(day)).toPandas()
            insert(cfg, ch_table, pdf, keys)
            total += len(pdf)
        log.info("%s -> clickhouse %s: %d rows over %d days", gold_table, ch_table, total, len(days))
    spark.stop()
    return 0


if __name__ == "__main__":
    sys.exit(main())
