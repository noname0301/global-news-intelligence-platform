"""Gold streaming job: lakehouse.silver.* -> dashboard tables (update-mode G1 and G5, append-mode
windowed G2, G4, G6, G3 MERGE by event date).

    spark-submit /opt/app/streaming/gold_pipeline.py                  # live: micro-batch every 10 s
    spark-submit /opt/app/streaming/gold_pipeline.py --available-now  # process the backlog, then exit

Design: docs/transformation_plan.md section 5. One streaming query per Gold table, each with its
own checkpoint:

    gold_events_15m           G1  silver.events            -> gold.events_15m (update mode, MERGE)
    gold_dyads_daily          G5  silver.events            -> gold.dyads_daily (update mode, MERGE)
    gold_events_hourly_sliding G2 silver.events            -> gold.events_hourly_sliding
    gold_data_quality_15m     G6  silver.events + quarantine -> gold.data_quality_15m
    gold_daily_by_event_date  G3  silver.events            -> gold.daily_by_event_date (+ _log,
                                                              gold.top_countries_daily), MERGE
    gold_daily_wm_1d / _7d    G4  silver.events            -> gold.daily_by_event_date_wm
G3 and G4 are in streaming/gold_event_date.py.

How rows are produced: Spark keeps each open window's running aggregates in state (RocksDB),
bounded by the watermark (latest event time - 30 min for G1/G2/G5/G6).
- Update mode (G1, G5): every micro-batch re-emits the windows whose counts changed, so the
  dashboard sees the current 15-minute window filling up. A window's row is provisional until the
  watermark passes its end; then it is final and its state is dropped.
- Append mode (G2, G4, G6): a window's row is written once, when the watermark passes its end,
  and never modified.
In both modes rows arriving after their window closed are dropped (numRowsDroppedByWatermark).
G3 instead has no watermark and updates its tables by MERGE (see gold_event_date.py).

Where rows go: each micro-batch is written by a foreachBatch sink (MergeSink for update mode,
GoldSink for append mode, both in streaming/serving.py; G3's DailyByEventDateSink in
gold_event_date.py) to the Gold Iceberg table and, when CLICKHOUSE_HOST is set, to the ClickHouse
serving copy. Both writes are retry-safe.
"""
from __future__ import annotations

import argparse
import logging
import sys

from pyspark.sql import Column, DataFrame, SparkSession, functions as F
from pyspark.sql.streaming import StreamingQuery

from streaming.aggregations import weighted_avg
from streaming.common import (ProgressLogger, add_streaming_args, await_queries, ensure_table, setup_logging,
                              trigger_description, wait_for_tables, with_trigger)
from streaming.gold_event_date import (WATERMARKS_DAYS, DailyByEventDateSink, daily_by_event_date_wm,
                                      daily_partials, top_countries, totals_from_log)
from streaming.serving import ClickHouseConfig, GoldSink, MergeSink, sync_dimensions

log = logging.getLogger("gold")

NAMESPACE = "lakehouse.gold"
SILVER_EVENTS = "lakehouse.silver.events"
SILVER_QUARANTINE = "lakehouse.silver.events_quarantine"

WINDOW = "15 minutes"
DYAD_WINDOW = "1 day"      # G5
SLIDING_WINDOW, SLIDE = "1 hour", "15 minutes"   # G2: each event lands in 4 overlapping windows
WATERMARK = "30 minutes"   # DATEADDED arrives in order; this mainly decides when windows close.
# storage/clickhouse/schema.sql (v_events_15m.status) repeats it: change both together.

QUAD_COLUMNS = {1: "events_verbal_coop", 2: "events_material_coop",
                3: "events_verbal_conflict", 4: "events_material_conflict"}


# ---------------------------------------------------------------------------
# G1: events per 15-minute window x action country
# ---------------------------------------------------------------------------

def events_15m(silver: DataFrame) -> DataFrame:
    """Windowed aggregate on dateadded_ts. Per-QuadClass counts are conditional sums: the
    streaming equivalent of a pivot (pivot itself is not allowed on streams)."""
    quad_counts = [F.count_if(F.col("quad_class") == q).alias(name) for q, name in QUAD_COLUMNS.items()]
    agg = (silver
           .withWatermark("dateadded_ts", WATERMARK)
           .groupBy(F.window("dateadded_ts", WINDOW).alias("w"),
                    F.col("action_geo_country_iso3").alias("country_iso3"))
           .agg(F.count("*").alias("events"),
                *quad_counts,
                F.count_if("is_conflict").alias("conflict_events"),
                F.sum("num_articles").alias("articles"),
                weighted_avg("avg_tone", "num_articles").alias("weighted_tone"),
                weighted_avg("goldstein_scale", "num_articles").alias("stability_index")))
    return agg.select(
        F.col("w.start").alias("window_start"),
        F.col("w.end").alias("window_end"),
        "country_iso3",
        "events", *QUAD_COLUMNS.values(), "conflict_events",
        # Only additive measures and article-weighted means: ratios (conflict share) and plain means
        # can't be combined across windows, so dashboards compute them from these sums instead.
        "articles", "weighted_tone", "stability_index",
        F.current_timestamp().alias("_gold_processed_at"),
    )


# ---------------------------------------------------------------------------
# G2: events per 1-hour window sliding every 15 minutes x action country
# ---------------------------------------------------------------------------

def events_hourly_sliding(silver: DataFrame) -> DataFrame:
    """Sliding window on dateadded_ts: events per hour, recomputed every 15 minutes (each 15-minute
    batch counts in four overlapping hourly windows), a smoothed trend of G1. Windows overlap, so
    their values must never be summed across windows."""
    agg = (silver
           .withWatermark("dateadded_ts", WATERMARK)
           .groupBy(F.window("dateadded_ts", SLIDING_WINDOW, SLIDE).alias("w"),
                    F.col("action_geo_country_iso3").alias("country_iso3"))
           .agg(F.count("*").alias("events")))
    return agg.select(
        F.col("w.start").alias("window_start"), F.col("w.end").alias("window_end"), "country_iso3", "events",
        F.current_timestamp().alias("_gold_processed_at"),
    )


# ---------------------------------------------------------------------------
# G5: country -> country relations per day (dyads)
# ---------------------------------------------------------------------------

def dyads_daily(silver: DataFrame) -> DataFrame:
    """Events per publication day (dateadded_ts) x actor-1 country -> actor-2 country (ISO3, directed):
    who acts on whom, for the dashboard's country-pairs table.
    Only cross-border pairs between two known countries: same-country events and region actors
    ("Europe", no ISO3) are not relations between countries. Measures are additive (counts,
    articles) or article-weighted means, so days and pairs can be combined downstream; shares are
    computed from the counts. Run in update mode, so today's pairs appear before the day closes."""
    pairs = silver.filter(F.col("actor1_country_iso3").isNotNull() & F.col("actor2_country_iso3").isNotNull()
                          & (F.col("actor1_country_iso3") != F.col("actor2_country_iso3")))
    agg = (pairs
           .withWatermark("dateadded_ts", WATERMARK)
           .groupBy(F.window("dateadded_ts", DYAD_WINDOW).alias("w"),
                    F.col("actor1_country_iso3").alias("actor1_iso3"),
                    F.col("actor2_country_iso3").alias("actor2_iso3"))
           .agg(F.count("*").alias("events"),
                F.count_if("is_conflict").alias("conflict_events"),
                F.sum("num_articles").alias("articles"),
                weighted_avg("avg_tone", "num_articles").alias("weighted_tone"),
                weighted_avg("goldstein_scale", "num_articles").alias("stability_index")))
    return agg.select(
        F.col("w.start").alias("window_start"), F.col("w.end").alias("window_end"), "actor1_iso3", "actor2_iso3",
        "events", "conflict_events", "articles", "weighted_tone", "stability_index",
        F.current_timestamp().alias("_gold_processed_at"),
    )


# ---------------------------------------------------------------------------
# G6: data quality per 15-minute window (union of two streams)
# ---------------------------------------------------------------------------

def data_quality_15m(silver: DataFrame, quarantine: DataFrame) -> DataFrame:
    """Counts per outcome, by GDELT batch time (_batch_ts exists even when DATEADDED is bad).
    category: valid | flag (code = dq flag) | quarantined | reason (code = quarantine reason).
    Quarantined messages whose envelope JSON is unreadable have no batch time; they can't be placed
    in a GDELT-time window (Kafka arrival time is a different clock and would push the watermark
    ahead), so they are left out here and remain visible in silver.events_quarantine."""
    def outcomes_of(df: DataFrame, row_category: str, list_column: str, item_category: str) -> DataFrame:
        # One output row for the event itself plus one per flag (or reason), from ONE scan of the
        # stream: a union of two selects of the same stream would read every micro-batch twice.
        o = lambda category, code: F.struct(F.lit(category).alias("category"), code.cast("string").alias("code"))
        items = F.transform(F.coalesce(F.col(list_column), F.array().cast("array<string>")),
                            lambda c: o(item_category, c))
        return (df.select("_batch_ts", F.explode(F.concat(F.array(o(row_category, F.lit(None))), items)).alias("o"))
                .select("_batch_ts", "o.category", "o.code"))

    outcomes = outcomes_of(silver, "valid", "dq_flags", "flag").unionByName(
        outcomes_of(quarantine.filter(F.col("_batch_ts").isNotNull()), "quarantined", "reasons", "reason"))
    agg = (outcomes.withWatermark("_batch_ts", WATERMARK)
           .groupBy(F.window("_batch_ts", WINDOW).alias("w"), "category", "code")
           .agg(F.count("*").alias("rows")))
    return agg.select(F.col("w.start").alias("window_start"), F.col("w.end").alias("window_end"),
                      "category", "code", "rows", F.current_timestamp().alias("_gold_processed_at"))


# ---------------------------------------------------------------------------
# Job
# ---------------------------------------------------------------------------

def start_foreach(name: str, df: DataFrame, sink, args: argparse.Namespace,
                  output_mode: str = "append") -> StreamingQuery:
    writer = (df.writeStream.outputMode(output_mode).queryName(name)
              .option("checkpointLocation", f"{args.checkpoint_root}/{name}")
              .foreachBatch(sink))
    return with_trigger(writer, args).start()   # not toTable(): that would replace foreachBatch with a direct Iceberg sink


def start_query(name: str, df: DataFrame, table: str, partitioned_by: list[Column],
                args: argparse.Namespace, spark: SparkSession,
                serving: ClickHouseConfig | None) -> StreamingQuery:
    ensure_table(spark, table, df, partitioned_by)
    return start_foreach(name, df, GoldSink(table, serving), args)


def start_update_query(name: str, df: DataFrame, table: str, keys: list[str], partitioned_by: list[Column],
                       args: argparse.Namespace, spark: SparkSession,
                       serving: ClickHouseConfig | None) -> StreamingQuery:
    """Update-mode query: each micro-batch upserts (MERGE on `keys`) the rows that changed."""
    ensure_table(spark, table, df, partitioned_by)
    return start_foreach(name, df, MergeSink(table, keys, serving), args, output_mode="update")


def start_event_date_queries(spark: SparkSession, stream, args: argparse.Namespace,
                             serving: ClickHouseConfig | None) -> list[StreamingQuery]:
    """G3 (MERGE by event date) and G4 (one query per watermark length)."""
    ns = args.namespace
    log_table, table, top_table = (f"{ns}.daily_by_event_date_log", f"{ns}.daily_by_event_date",
                                   f"{ns}.top_countries_daily")
    by_month = [F.months("event_date")]   # event dates span years (late reports): monthly partitions
    sample = daily_partials(spark.table(SILVER_EVENTS).limit(0))   # schemas only
    ensure_table(spark, log_table, sample, by_month)
    ensure_table(spark, table, totals_from_log(sample), by_month)
    ensure_table(spark, top_table, top_countries(totals_from_log(sample)), by_month)
    queries = [start_foreach("gold_daily_by_event_date", stream(SILVER_EVENTS),
                             DailyByEventDateSink(log_table, table, top_table, serving), args)]
    for days in WATERMARKS_DAYS:
        queries.append(start_query(f"gold_daily_wm_{days}d", daily_by_event_date_wm(stream(SILVER_EVENTS), days),
                                   f"{ns}.daily_by_event_date_wm", by_month, args, spark, serving))
    return queries


def main(argv: list[str] | None = None) -> int:
    ap = argparse.ArgumentParser(description=__doc__, formatter_class=argparse.RawDescriptionHelpFormatter)
    add_streaming_args(ap)
    ap.add_argument("--no-serving", action="store_true", help="write Gold to Iceberg only")
    # Reprocessing (Kappa rule 4): run Gold again from the start of Silver into NEW tables, with its own
    # checkpoints (--checkpoint-root), next to the live Gold; then compare and switch. Only the live
    # namespace may feed ClickHouse, so another namespace requires --no-serving.
    ap.add_argument("--namespace", default=NAMESPACE, help=f"Iceberg namespace of the Gold tables (default {NAMESPACE})")
    args = ap.parse_args(argv)
    if args.namespace != NAMESPACE and not args.no_serving:
        ap.error(f"--namespace {args.namespace} needs --no-serving: ClickHouse serves the live Gold ({NAMESPACE}) only")
    setup_logging()

    spark = SparkSession.builder.appName("gnip-gold").getOrCreate()
    spark.sparkContext.setLogLevel("WARN")
    spark.streams.addListener(ProgressLogger())
    spark.sql(f"CREATE NAMESPACE IF NOT EXISTS {args.namespace}")
    wait_for_tables(spark, [SILVER_EVENTS, SILVER_QUARANTINE], producer="spark-silver")

    serving = None if args.no_serving else ClickHouseConfig.from_env()
    if serving:
        log.info("serving copy: ClickHouse %s:%s/%s", serving.host, serving.port, serving.database)
        sync_dimensions(spark, serving)
    else:
        log.warning("serving copy disabled (CLICKHOUSE_HOST not set or --no-serving): Iceberg only")

    def stream(table: str) -> DataFrame:
        # Whole Silver snapshots, never a row cap (streaming-max-rows-per-micro-batch): Iceberg applies
        # a cap file by file, also in the middle of a snapshot, and every file of a Silver snapshot
        # spans hours of publication time. A batch ending mid-snapshot moves the watermark to the
        # snapshot's latest time, and the rest of the snapshot then arrives "late" and is dropped by
        # the 30-minute windows (measured on Kubernetes: up to 91k events a day missing from G1).
        # Batch size is bounded upstream instead: Bronze's --max-offsets keeps each snapshot small.
        return spark.readStream.format("iceberg").load(table)

    queries = [
        # Update mode (open windows visible, upserted by MERGE): G1 per 15 minutes, G5 country pairs per day
        start_update_query("gold_events_15m", events_15m(stream(SILVER_EVENTS)),
                           f"{args.namespace}.events_15m", ["window_start", "country_iso3"],
                           [F.days("window_start")], args, spark, serving),
        start_update_query("gold_dyads_daily", dyads_daily(stream(SILVER_EVENTS)),
                           f"{args.namespace}.dyads_daily", ["window_start", "actor1_iso3", "actor2_iso3"],
                           [F.months("window_start")], args, spark, serving),
        # Append mode (a window is written once, when it closes)
        start_query("gold_events_hourly_sliding", events_hourly_sliding(stream(SILVER_EVENTS)),
                    f"{args.namespace}.events_hourly_sliding", [F.days("window_start")], args, spark, serving),
        start_query("gold_data_quality_15m",
                    data_quality_15m(stream(SILVER_EVENTS), stream(SILVER_QUARANTINE)),
                    f"{args.namespace}.data_quality_15m", [F.days("window_start")], args, spark, serving),
        *start_event_date_queries(spark, stream, args, serving),
    ]
    log.info("started %d queries (%s)", len(queries), trigger_description(args))
    rc = await_queries(spark, queries, args.available_now)
    spark.stop()
    return rc


if __name__ == "__main__":
    sys.exit(main())
