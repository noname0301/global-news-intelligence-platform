"""Gold streaming job: lakehouse.silver.* -> dashboard tables (append-only, closed windows).

    spark-submit /opt/app/streaming/gold_pipeline.py                  # live: micro-batch every 10 s
    spark-submit /opt/app/streaming/gold_pipeline.py --available-now  # process the backlog, then exit

Design: docs/transformation_plan.md section 5. One streaming query per Gold table, each with its
own checkpoint. Implemented so far:

    gold_events_15m           G1  silver.events            -> gold.events_15m
    gold_events_hourly_sliding G2 silver.events            -> gold.events_hourly_sliding
    gold_data_quality_15m     G8  silver.events + quarantine -> gold.data_quality_15m
    gold_daily_by_event_date  G3  silver.events            -> gold.daily_by_event_date (+ _log,
                                                              gold.top_countries_daily), MERGE
    gold_daily_wm_1d / _7d    G4  silver.events            -> gold.daily_by_event_date_wm
G3 and G4 are in streaming/gold_event_date.py.

How rows are produced: Spark keeps each open window's running aggregates in state (RocksDB) and
writes a window's row once the watermark passes the window's end. Gold rows are never modified
(append mode); rows arriving after their window closed are dropped (numRowsDroppedByWatermark).

Where rows go: each micro-batch is written by streaming/serving.py (foreachBatch) to the Gold
Iceberg table and, when CLICKHOUSE_HOST is set, to the ClickHouse serving copy. Both writes are
retry-safe.
"""
from __future__ import annotations

import argparse
import logging
import sys
import time

import pandas as pd
from pyspark.sql import Column, DataFrame, SparkSession, functions as F
from pyspark.sql.streaming import StreamingQuery
from pyspark.sql.types import DoubleType

from streaming.common import ProgressLogger, await_queries, ensure_table, setup_logging
from streaming.gold_event_date import (WATERMARKS_DAYS, DailyByEventDateSink, daily_by_event_date_wm,
                                      daily_partials, top_countries, totals_from_log)
from streaming.serving import ClickHouseConfig, GoldSink, sync_dimensions

log = logging.getLogger("gold")

NAMESPACE = "lakehouse.gold"
SILVER_EVENTS = "lakehouse.silver.events"
SILVER_QUARANTINE = "lakehouse.silver.events_quarantine"

WINDOW = "15 minutes"
SLIDING_WINDOW, SLIDE = "1 hour", "15 minutes"   # G2: each event lands in 4 overlapping windows
WATERMARK = "30 minutes"   # DATEADDED arrives in order; this mainly decides when windows close

QUAD_COLUMNS = {1: "events_verbal_coop", 2: "events_material_coop",
                3: "events_verbal_conflict", 4: "events_material_conflict"}


# ---------------------------------------------------------------------------
# Custom aggregate (course requirement): weighted mean as a pandas grouped-aggregate UDF.
# Spark 3.5 runs it inside streaming windowed aggregations, but NOT in the same agg() as native
# aggregates (INVALID_PANDAS_UDF_PLACEMENT). G1 therefore uses the equivalent native expression
# (_weighted_avg); this UDAF is used where it can be the only aggregate (G3 foreachBatch, analytics).
# ---------------------------------------------------------------------------

@F.pandas_udf(DoubleType())  # type object: no SparkSession needed at import time
def weighted_mean(values: pd.Series, weights: pd.Series) -> float:
    """Σ(value · weight) / Σ weight, ignoring rows where either is null; None if no weight."""
    ok = values.notna() & weights.notna()
    w = weights[ok].astype("float64")
    total = w.sum()
    return float((values[ok].astype("float64") * w).sum() / total) if total > 0 else None


def _weighted_avg(value: str, weight: str) -> Column:
    """Native Σ(value · weight) / Σ weight over rows where both are present (null if no weight)."""
    both = F.col(value).isNotNull() & F.col(weight).isNotNull()
    num = F.sum(F.when(both, F.col(value) * F.col(weight)))
    den = F.sum(F.when(both, F.col(weight)))
    return F.when(den > 0, num / den)


# ---------------------------------------------------------------------------
# G1: events per 15-minute window x action country
# ---------------------------------------------------------------------------

def events_15m(silver: DataFrame, watermark: str = WATERMARK) -> DataFrame:
    """Windowed aggregate on dateadded_ts. Per-QuadClass counts are conditional sums: the
    streaming equivalent of a pivot (pivot itself is not allowed on streams)."""
    quad_counts = [F.count_if(F.col("quad_class") == q).alias(name) for q, name in QUAD_COLUMNS.items()]
    agg = (silver
           .withWatermark("dateadded_ts", watermark)
           .groupBy(F.window("dateadded_ts", WINDOW).alias("w"),
                    F.col("action_geo_country_iso3").alias("country_iso3"))
           .agg(F.count("*").alias("events"),
                *quad_counts,
                F.count_if("is_conflict").alias("conflict_events"),
                F.count_if("is_late").alias("late_events"),
                F.sum("num_articles").alias("articles"),
                F.sum("num_mentions").alias("mentions"),
                F.avg("avg_tone").alias("avg_tone"),
                _weighted_avg("avg_tone", "num_articles").alias("weighted_tone"),
                F.avg("goldstein_scale").alias("avg_goldstein"),
                _weighted_avg("goldstein_scale", "num_articles").alias("stability_index")))
    return agg.select(
        F.col("w.start").alias("window_start"),
        F.col("w.end").alias("window_end"),
        "country_iso3",
        "events", *QUAD_COLUMNS.values(), "conflict_events", "late_events",
        (F.col("conflict_events") / F.col("events")).alias("conflict_share"),
        (F.col("events_material_conflict") / F.col("events")).alias("material_conflict_share"),
        "articles", "mentions", "avg_tone", "weighted_tone", "avg_goldstein", "stability_index",
        F.current_timestamp().alias("_gold_processed_at"),
    )


# ---------------------------------------------------------------------------
# G2: events per 1-hour window sliding every 15 minutes x action country
# ---------------------------------------------------------------------------

def events_hourly_sliding(silver: DataFrame, watermark: str = WATERMARK) -> DataFrame:
    """Sliding window on dateadded_ts: a smoothed version of G1 (each 15-minute batch counts in four
    overlapping hourly windows), the input for trend and anomaly views. Ratios are computed per
    window from sums, so they are exact for each window (they must not be summed across windows)."""
    agg = (silver
           .withWatermark("dateadded_ts", watermark)
           .groupBy(F.window("dateadded_ts", SLIDING_WINDOW, SLIDE).alias("w"),
                    F.col("action_geo_country_iso3").alias("country_iso3"))
           .agg(F.count("*").alias("events"),
                F.count_if("is_conflict").alias("conflict_events"),
                F.count_if(F.col("quad_class") == 4).alias("material_conflict_events"),
                F.sum("num_articles").alias("articles"),
                _weighted_avg("avg_tone", "num_articles").alias("weighted_tone"),
                _weighted_avg("goldstein_scale", "num_articles").alias("stability_index")))
    return agg.select(
        F.col("w.start").alias("window_start"), F.col("w.end").alias("window_end"), "country_iso3",
        "events", "conflict_events", "material_conflict_events",
        (F.col("conflict_events") / F.col("events")).alias("conflict_share"),
        "articles", "weighted_tone", "stability_index",
        F.current_timestamp().alias("_gold_processed_at"),
    )


# ---------------------------------------------------------------------------
# G8: data quality per 15-minute window (union of two streams)
# ---------------------------------------------------------------------------

def data_quality_15m(silver: DataFrame, quarantine: DataFrame, watermark: str = WATERMARK) -> DataFrame:
    """Counts per outcome, by GDELT batch time (_batch_ts exists even when DATEADDED is bad).
    category: valid | flag (code = dq flag) | quarantined | reason (code = quarantine reason).
    Quarantined messages whose envelope JSON is unreadable have no batch time; they can't be placed
    in a GDELT-time window (Kafka arrival time is a different clock and would push the watermark
    ahead), so they are left out here and remain visible in silver.events_quarantine."""
    s = silver.select("_batch_ts", "dq_flags")
    q = quarantine.filter(F.col("_batch_ts").isNotNull()).select("_batch_ts", "reasons")
    outcomes = (
        s.select("_batch_ts", F.lit("valid").alias("category"), F.lit(None).cast("string").alias("code"))
        .unionByName(s.select("_batch_ts", F.lit("flag").alias("category"), F.explode("dq_flags").alias("code")))
        .unionByName(q.select("_batch_ts", F.lit("quarantined").alias("category"), F.lit(None).cast("string").alias("code")))
        .unionByName(q.select("_batch_ts", F.lit("reason").alias("category"), F.explode("reasons").alias("code")))
    )
    agg = (outcomes.withWatermark("_batch_ts", watermark)
           .groupBy(F.window("_batch_ts", WINDOW).alias("w"), "category", "code")
           .agg(F.count("*").alias("rows")))
    return agg.select(F.col("w.start").alias("window_start"), F.col("w.end").alias("window_end"),
                      "category", "code", "rows", F.current_timestamp().alias("_gold_processed_at"))


# ---------------------------------------------------------------------------
# Job
# ---------------------------------------------------------------------------

def wait_for_tables(spark: SparkSession, tables: list[str], minutes: int = 5) -> None:
    for _ in range(minutes * 12):
        missing = [t for t in tables if not spark.catalog.tableExists(t)]
        if not missing:
            return
        log.info("waiting for %s", ", ".join(missing))
        time.sleep(5)
    raise RuntimeError(f"tables did not appear within {minutes} minutes: {missing} (is spark-silver running?)")


def start_foreach(name: str, df: DataFrame, sink, args: argparse.Namespace) -> StreamingQuery:
    writer = (df.writeStream.outputMode("append").queryName(name)
              .option("checkpointLocation", f"{args.checkpoint_root}/{name}")
              .foreachBatch(sink))
    writer = writer.trigger(availableNow=True) if args.available_now else writer.trigger(processingTime=args.trigger)
    return writer.start()   # not toTable(): that would replace foreachBatch with a direct Iceberg sink


def start_query(name: str, df: DataFrame, table: str, partitioned_by: list[Column],
                args: argparse.Namespace, spark: SparkSession,
                serving: ClickHouseConfig | None) -> StreamingQuery:
    ensure_table(spark, table, df, partitioned_by)
    return start_foreach(name, df, GoldSink(table, serving), args)


def start_event_date_queries(spark: SparkSession, stream, args: argparse.Namespace,
                             serving: ClickHouseConfig | None) -> list[StreamingQuery]:
    """G3 (MERGE by event date) and G4 (one query per watermark length)."""
    log_table, table, top_table = (f"{NAMESPACE}.daily_by_event_date_log", f"{NAMESPACE}.daily_by_event_date",
                                   f"{NAMESPACE}.top_countries_daily")
    by_month = [F.months("event_date")]   # event dates span years (late reports): monthly partitions
    sample = daily_partials(spark.table(SILVER_EVENTS).limit(0))   # schemas only
    ensure_table(spark, log_table, sample, by_month)
    ensure_table(spark, table, totals_from_log(sample), by_month)
    ensure_table(spark, top_table, top_countries(totals_from_log(sample)), by_month)
    queries = [start_foreach("gold_daily_by_event_date", stream(SILVER_EVENTS),
                             DailyByEventDateSink(log_table, table, top_table, serving), args)]
    for days in WATERMARKS_DAYS:
        queries.append(start_query(f"gold_daily_wm_{days}d", daily_by_event_date_wm(stream(SILVER_EVENTS), days),
                                   f"{NAMESPACE}.daily_by_event_date_wm", by_month, args, spark, serving))
    return queries


def main(argv: list[str] | None = None) -> int:
    ap = argparse.ArgumentParser(description=__doc__, formatter_class=argparse.RawDescriptionHelpFormatter)
    ap.add_argument("--checkpoint-root", default="s3a://gnip-lakehouse/checkpoints")
    ap.add_argument("--trigger", default="10 seconds")
    ap.add_argument("--available-now", action="store_true")
    ap.add_argument("--watermark", default=WATERMARK)
    ap.add_argument("--no-serving", action="store_true", help="write Gold to Iceberg only")
    args = ap.parse_args(argv)
    setup_logging()

    spark = SparkSession.builder.appName("gnip-gold").getOrCreate()
    spark.sparkContext.setLogLevel("WARN")
    spark.streams.addListener(ProgressLogger())
    spark.sql(f"CREATE NAMESPACE IF NOT EXISTS {NAMESPACE}")
    wait_for_tables(spark, [SILVER_EVENTS, SILVER_QUARANTINE])

    serving = None if args.no_serving else ClickHouseConfig.from_env()
    if serving:
        log.info("serving copy: ClickHouse %s:%s/%s", serving.host, serving.port, serving.database)
        sync_dimensions(spark, serving)
    else:
        log.warning("serving copy disabled (CLICKHOUSE_HOST not set or --no-serving): Iceberg only")

    def stream(table: str) -> DataFrame:
        return spark.readStream.format("iceberg").load(table)

    queries = [
        start_query("gold_events_15m", events_15m(stream(SILVER_EVENTS), args.watermark),
                    f"{NAMESPACE}.events_15m", [F.days("window_start")], args, spark, serving),
        start_query("gold_events_hourly_sliding", events_hourly_sliding(stream(SILVER_EVENTS), args.watermark),
                    f"{NAMESPACE}.events_hourly_sliding", [F.days("window_start")], args, spark, serving),
        start_query("gold_data_quality_15m",
                    data_quality_15m(stream(SILVER_EVENTS), stream(SILVER_QUARANTINE), args.watermark),
                    f"{NAMESPACE}.data_quality_15m", [F.days("window_start")], args, spark, serving),
        *start_event_date_queries(spark, stream, args, serving),
    ]
    log.info("started %d queries (%s)", len(queries),
             "available-now" if args.available_now else f"trigger every {args.trigger}")
    rc = await_queries(spark, queries, args.available_now)
    spark.stop()
    return rc


if __name__ == "__main__":
    sys.exit(main())
