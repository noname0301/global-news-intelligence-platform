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
from streaming.serving import ClickHouseConfig, insert, sync_dimensions

log = logging.getLogger("serving_reload")

# Gold Iceberg table -> (ClickHouse table, key columns stored as '' when NULL, date column to chunk by)
RELOAD_TABLES = {
    "lakehouse.gold.events_15m": ("events_15m", ["country_iso3"], "window_start"),
    "lakehouse.gold.events_hourly_sliding": ("events_hourly_sliding", ["country_iso3"], "window_start"),
    "lakehouse.gold.data_quality_15m": ("data_quality_15m", ["code"], "window_start"),
    "lakehouse.gold.daily_by_event_date": ("daily_by_event_date", ["country_iso3", "event_root_code"], "event_date"),
    "lakehouse.gold.top_countries_daily": ("top_countries_daily", [], "event_date"),
    "lakehouse.gold.daily_by_event_date_wm": ("daily_by_event_date_wm", ["country_iso3"], "event_date"),
}


def main() -> int:
    setup_logging()
    cfg = ClickHouseConfig.from_env()
    if cfg is None:
        log.error("CLICKHOUSE_HOST is not set")
        return 1
    spark = SparkSession.builder.appName("gnip-serving-reload").getOrCreate()
    spark.sparkContext.setLogLevel("WARN")
    sync_dimensions(spark, cfg)
    for gold_table, (ch_table, keys, date_col) in RELOAD_TABLES.items():
        if not spark.catalog.tableExists(gold_table):
            log.warning("%s does not exist yet, skipped", gold_table)
            continue
        df = spark.table(gold_table)
        days = [r[0] for r in df.select(F.to_date(date_col).alias("d")).distinct().orderBy("d").collect()]
        total = 0
        for day in days:   # one day at a time keeps the driver's memory bounded
            pdf = df.filter(F.to_date(date_col) == F.lit(day)).toPandas()
            insert(cfg, ch_table, pdf, keys)
            total += len(pdf)
        log.info("%s -> clickhouse %s: %d rows over %d days", gold_table, ch_table, total, len(days))
    spark.stop()
    return 0


if __name__ == "__main__":
    sys.exit(main())
