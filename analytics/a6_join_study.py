"""A6: join, pivot and plan study (batch, on demand). Evidence for the report's Spark requirements.

    docker compose run --rm spark-analytics a6 [--repeat N]

Outputs (namespace lakehouse.analytics):
- country_root_pivot   pivot: one row per country, one column per CAMEO root code (events).
- event_locations      unpivot: the 3 location groups of silver.events stacked into rows (stack),
                       written with the SAME layout as silver.events (days(dateadded_ts) +
                       bucket(16, global_event_id)) so the two can be joined without a shuffle.
- join_study           one row per experiment and run: strategy, physical join operators, number
                       of shuffles, rows, durations, and the executed plan. Appended, so runs on
                       different data volumes can be compared.
When CLICKHOUSE_HOST is set, the pivot and the study rows are also copied to ClickHouse
(gnip.analytics_country_root_pivot, gnip.analytics_join_study) for the Superset "analytics"
dashboard. Every run is kept, keyed by run_id; the ClickHouse views show the latest run.

Experiments:
  broadcast_join         locations x countries (small): the small side is copied to every executor
  sort_merge_same_join   the same join with broadcasting disabled: the large side is shuffled
  sort_merge_large       events x locations on (global_event_id, dateadded_ts): both sides shuffled
  storage_partitioned    the same join with Iceberg's storage-partitioned join (the "bucketed join"):
                         both tables share their partition layout, so no shuffle at all
  multi_join             events x locations x countries x event codes: one partitioned join plus
                         broadcast joins for the small tables
  scan_all_days / scan_one_day      partition pruning: files Iceberg plans to read, with and without
                                    a filter on the partition column
  aggregate_no_cache / cache_build / aggregate_cached     caching: the same aggregation, then cached

Adaptive query execution (AQE) is switched off for the study: with it on, Spark may replace a
sort-merge join by a broadcast join while the query runs, and the recorded plan would not be the
plan that ran. Each experiment is executed with a "noop" write, which runs the whole query
without storing the result. Timings on one machine are indicative; the plans are the evidence.
"""
from __future__ import annotations

import argparse
import logging
import re
import sys
import time
import uuid
from contextlib import contextmanager
from datetime import datetime, timezone

import pandas as pd
from pyspark.sql import DataFrame, Observation, SparkSession, functions as F
from pyspark.sql.types import (ArrayType, DoubleType, IntegerType, LongType, StringType, StructField,
                               StructType, TimestampType)

from streaming.common import TABLE_PROPERTIES, setup_logging
from streaming.serving import ClickHouseConfig, insert

log = logging.getLogger("a6")

NAMESPACE = "lakehouse.analytics"
SILVER_EVENTS = "lakehouse.silver.events"
G3_DAILY = "lakehouse.gold.daily_by_event_date"
ISO_COUNTRIES = "lakehouse.ref.iso_countries"
EVENT_CODES = "lakehouse.ref.cameo_event_codes"

ROOT_CODES = [f"{r:02d}" for r in range(1, 21)]   # CAMEO root codes 01..20
JOIN_KEYS = ["global_event_id", "dateadded_ts"]  # cover both partition transforms of silver.events
BUCKETS = 16                                     # same as silver.events (D9)

# Iceberg + Spark 3.5 storage-partitioned join: both sides report how their data is grouped by
# partition, and Spark skips the shuffle when the groupings match the join keys.
SPJ_ON = {
    "spark.sql.sources.v2.bucketing.enabled": "true",
    "spark.sql.sources.v2.bucketing.pushPartValues.enabled": "true",
    "spark.sql.iceberg.planning.preserve-data-grouping": "true",
    "spark.sql.requireAllClusterKeysForCoPartition": "false",
}
SPJ_OFF = {"spark.sql.sources.v2.bucketing.enabled": "false"}
NO_BROADCAST = {"spark.sql.autoBroadcastJoinThreshold": "-1"}
BROADCAST_DEFAULT = {"spark.sql.autoBroadcastJoinThreshold": str(10 * 1024 * 1024)}   # Spark's default, 10 MB

STUDY_SCHEMA = StructType([
    StructField("run_id", StringType()), StructField("run_at", TimestampType()),
    StructField("experiment", StringType()), StructField("strategy", StringType()),
    StructField("description", StringType()),
    StructField("events_rows", LongType()), StructField("locations_rows", LongType()),
    StructField("rows_out", LongType()),
    StructField("seconds_min", DoubleType()), StructField("seconds_runs", ArrayType(DoubleType())),
    StructField("join_operators", StringType()), StructField("shuffle_exchanges", IntegerType()),
    StructField("broadcast_exchanges", IntegerType()), StructField("cached_scans", IntegerType()),
    StructField("files_planned", LongType()), StructField("files_total", LongType()),
    StructField("plan", StringType()),
])


# ---------------------------------------------------------------------------
# Pure transformations (unit-tested)
# ---------------------------------------------------------------------------

def country_root_pivot(daily: DataFrame) -> DataFrame:
    """pivot: events per country (rows) x CAMEO root code (columns), from G3's daily totals.
    Listing the 20 values up front saves Spark a pass to find them and fixes the column order;
    pivot is a batch-only operation (Spark rejects it on streams, hence G1's conditional sums)."""
    wide = (daily.filter(F.col("country_iso3").isNotNull())
            .groupBy("country_iso3").pivot("event_root_code", ROOT_CODES).agg(F.sum("events")))
    roots = [F.coalesce(F.col(f"`{c}`"), F.lit(0)).cast("long").alias(f"root_{c}") for c in ROOT_CODES]
    return wide.select("country_iso3", *roots).withColumn("events", sum(F.col(f"root_{c}") for c in ROOT_CODES))


def event_locations(events: DataFrame) -> DataFrame:
    """unpivot: stack the three location groups of each event into one row per (event, role).
    Groups without a location (geo_type null; Silver nulls the whole group) are dropped."""
    parts = []
    for g, role in (("actor1_geo", "actor1"), ("actor2_geo", "actor2"), ("action_geo", "action")):
        parts += [f"'{role}'", f"{g}_type", f"{g}_country_iso3", f"{g}_lat", f"{g}_lon"]
    stacked = events.select(*JOIN_KEYS, F.expr(f"stack(3, {', '.join(parts)}) AS (role, geo_type, country_iso3, lat, lon)"))
    return stacked.filter(F.col("geo_type").isNotNull())


def plan_summary(plan: str) -> dict:
    """What a physical plan does, from its text: join operators, shuffles, broadcasts, cached scans."""
    joins = re.findall(r"\b(SortMergeJoin|BroadcastHashJoin|ShuffledHashJoin|BroadcastNestedLoopJoin|CartesianProduct)\b", plan)
    return {
        "join_operators": ", ".join(joins) if joins else "none",
        "shuffle_exchanges": len(re.findall(r"\bExchange (hashpartitioning|rangepartitioning|RoundRobinPartitioning|SinglePartition)", plan)),
        "broadcast_exchanges": len(re.findall(r"\bBroadcastExchange\b", plan)),
        "cached_scans": len(re.findall(r"\bInMemoryTableScan\b", plan)),
    }


# ---------------------------------------------------------------------------
# Experiment runner
# ---------------------------------------------------------------------------

@contextmanager
def temp_conf(spark: SparkSession, conf: dict[str, str]):
    """Set session configs for one experiment and restore the previous values afterwards."""
    old = {k: spark.conf.get(k, None) for k in conf}
    for k, v in conf.items():
        spark.conf.set(k, v)
    try:
        yield
    finally:
        for k, v in old.items():
            spark.conf.unset(k) if v is None else spark.conf.set(k, v)


def executed_plan(df: DataFrame) -> str:
    # The physical plan Spark will run (with AQE off this is the final plan).
    return df._jdf.queryExecution().executedPlan().toString()


def run(df: DataFrame, repeat: int) -> tuple[list[float], int]:
    """Execute the whole query `repeat` times with a noop write; returns durations and row count.
    The row count comes from an Observation, so counting adds no extra pass over the data."""
    seconds, rows = [], 0
    for _ in range(repeat):
        obs = Observation(f"a6_{uuid.uuid4().hex[:8]}")
        t0 = time.perf_counter()
        df.observe(obs, F.count(F.lit(1)).alias("rows")).write.format("noop").mode("overwrite").save()
        seconds.append(round(time.perf_counter() - t0, 3))
        rows = int(obs.get["rows"])
    return seconds, rows


class Study:
    def __init__(self, spark: SparkSession, repeat: int, events_rows: int, locations_rows: int):
        self.spark, self.repeat = spark, repeat
        self.events_rows, self.locations_rows = events_rows, locations_rows
        self.run_id = uuid.uuid4().hex[:12]
        self.run_at = datetime.now(timezone.utc).replace(tzinfo=None)
        self.rows: list[dict] = []

    def experiment(self, name: str, strategy: str, description: str, build, conf: dict[str, str] | None = None,
                   files: tuple[int, int] | None = None, repeat: int | None = None) -> dict:
        with temp_conf(self.spark, conf or {}):
            df = build()
            plan = executed_plan(df)
            seconds, rows = run(df, repeat or self.repeat)
        row = {"run_id": self.run_id, "run_at": self.run_at, "experiment": name, "strategy": strategy,
               "description": description, "events_rows": self.events_rows, "locations_rows": self.locations_rows,
               "rows_out": rows, "seconds_min": min(seconds), "seconds_runs": seconds,
               **plan_summary(plan), "files_planned": files[0] if files else None,
               "files_total": files[1] if files else None, "plan": plan}
        self.rows.append(row)
        log.info("%-22s %-28s rows=%-9d min=%6.2fs joins=[%s] shuffles=%d broadcasts=%d cached=%d",
                 name, strategy, rows, row["seconds_min"], row["join_operators"], row["shuffle_exchanges"],
                 row["broadcast_exchanges"], row["cached_scans"])
        return row


def write_table(spark: SparkSession, df: DataFrame, table: str, partitioned_by=None, replace: bool = True) -> None:
    writer = df.writeTo(table).using("iceberg")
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


def files_for_day(spark: SparkSession, day) -> tuple[int, int]:
    """Data files Iceberg plans to read for one day of silver.events, and in total (metadata table)."""
    total = spark.sql(f"SELECT count(*) FROM {SILVER_EVENTS}.files").first()[0]
    one = spark.sql(f"SELECT count(*) FROM {SILVER_EVENTS}.files "
                    f"WHERE partition.dateadded_ts_day = DATE'{day.isoformat()}'").first()[0]
    return one, total


# ---------------------------------------------------------------------------
# ClickHouse copy (for the analytics dashboard)
# ---------------------------------------------------------------------------

# Columns of gnip.analytics_join_study, in table order (storage/clickhouse/schema.sql).
SERVED_STUDY_COLUMNS = [f.name for f in STUDY_SCHEMA.fields]
NULLABLE_INT_COLUMNS = ["files_planned", "files_total"]


def served_study_rows(rows: list[dict]) -> pd.DataFrame:
    """The study rows as a pandas frame for ClickHouse: table column order, and nullable integer
    columns kept as integers (a None among integers would otherwise make pandas use floats)."""
    pdf = pd.DataFrame(rows, columns=SERVED_STUDY_COLUMNS)
    for c in NULLABLE_INT_COLUMNS:
        pdf[c] = pdf[c].astype("Int64")
    return pdf


def serve(spark: SparkSession, study: "Study", cfg: ClickHouseConfig) -> None:
    """Copy this run's pivot and study rows to ClickHouse. Keyed by (run_id, ...) in
    ReplacingMergeTree tables: a retried insert replaces the same rows, a new run adds rows, and the
    views pick the latest run, so the writer never needs DELETE."""
    pivot = spark.table(f"{NAMESPACE}.country_root_pivot").toPandas()
    pivot.insert(0, "run_id", study.run_id)
    pivot.insert(1, "run_at", study.run_at)
    insert(cfg, "analytics_country_root_pivot", pivot, [])
    insert(cfg, "analytics_join_study", served_study_rows(study.rows), [])
    log.info("ClickHouse: %d pivot rows, %d study rows (run_id=%s)", len(pivot), len(study.rows), study.run_id)


# ---------------------------------------------------------------------------
# Job
# ---------------------------------------------------------------------------

def main(argv: list[str] | None = None) -> int:
    ap = argparse.ArgumentParser(description=__doc__, formatter_class=argparse.RawDescriptionHelpFormatter)
    ap.add_argument("--repeat", type=int, default=2, help="runs per experiment (the minimum is reported)")
    args = ap.parse_args(argv)
    setup_logging()

    spark = SparkSession.builder.appName("gnip-a6-join-study").getOrCreate()
    spark.sparkContext.setLogLevel("WARN")
    spark.conf.set("spark.sql.adaptive.enabled", "false")   # recorded plan = executed plan (see docstring)
    spark.sql(f"CREATE NAMESPACE IF NOT EXISTS {NAMESPACE}")
    for t in (SILVER_EVENTS, G3_DAILY, ISO_COUNTRIES, EVENT_CODES):
        if not spark.catalog.tableExists(t):
            log.error("%s is missing: run the pipeline (and spark-ref-seed) first", t)
            return 1

    # 1. pivot
    pivot = country_root_pivot(spark.table(G3_DAILY))
    write_table(spark, pivot, f"{NAMESPACE}.country_root_pivot")
    log.info("country_root_pivot: %d countries x %d root codes", spark.table(f"{NAMESPACE}.country_root_pivot").count(),
             len(ROOT_CODES))

    # 2. unpivot, with silver.events' layout
    locations_table = f"{NAMESPACE}.event_locations"
    write_table(spark, event_locations(spark.table(SILVER_EVENTS)), locations_table,
                partitioned_by=[F.days("dateadded_ts"), F.bucket(BUCKETS, "global_event_id")])

    events = spark.table(SILVER_EVENTS).select(*JOIN_KEYS, "event_root_code", "quad_class", "num_articles",
                                               "action_geo_country_iso3")
    locs = spark.table(locations_table)
    countries = spark.table(ISO_COUNTRIES).select(F.col("iso3").alias("country_iso3"), "continent")
    codes = spark.table(EVENT_CODES).select(F.col("code").alias("event_root_code"), F.col("label").alias("root_label"))
    study = Study(spark, args.repeat, events.count(), locs.count())
    log.info("inputs: silver.events %d rows, event_locations %d rows", study.events_rows, study.locations_rows)

    # 3. joins
    small_join = lambda: locs.join(countries, "country_iso3", "left")
    study.experiment("broadcast_join", "broadcast hash join",
                     "event_locations x ref.iso_countries (unbalanced: small side copied to every executor)",
                     small_join, {**BROADCAST_DEFAULT, **SPJ_OFF})
    study.experiment("sort_merge_same_join", "sort-merge join",
                     "the same unbalanced join with broadcasting disabled: the large side is shuffled",
                     small_join, {**NO_BROADCAST, **SPJ_OFF})
    big_join = lambda: events.join(locs, JOIN_KEYS)
    study.experiment("sort_merge_large", "sort-merge join (shuffle)",
                     "silver.events x event_locations on (global_event_id, dateadded_ts): both sides shuffled",
                     big_join, {**NO_BROADCAST, **SPJ_OFF})
    study.experiment("storage_partitioned", "storage-partitioned join",
                     "the same join, both tables partitioned days(dateadded_ts) + bucket(16, global_event_id): "
                     "Iceberg reports the grouping and Spark skips the shuffle",
                     big_join, {**NO_BROADCAST, **SPJ_ON})
    # The `merge` hint keeps the large join a (storage-partitioned) sort-merge join at any data size:
    # without it, Spark broadcasts event_locations whenever it is under the 10 MB threshold, as on
    # small samples, and the experiment would show something different per data volume.
    study.experiment("multi_join", "partitioned + broadcast joins",
                     "events x locations (storage-partitioned, merge hint) x countries x event codes (broadcast)",
                     lambda: (events.join(locs.hint("merge"), JOIN_KEYS).join(countries, "country_iso3", "left")
                              .join(codes, "event_root_code", "left")),
                     {**BROADCAST_DEFAULT, **SPJ_ON})

    # 4. partition pruning: the same aggregation over all days and over one day
    day = spark.table(SILVER_EVENTS).select(F.max(F.to_date("dateadded_ts"))).first()[0]
    one_day, total = files_for_day(spark, day)
    by_country = lambda df: df.groupBy("action_geo_country_iso3").agg(F.count("*").alias("n"))
    study.experiment("scan_all_days", "full scan", "events per country, all days",
                     lambda: by_country(events), files=(total, total))
    study.experiment("scan_one_day", "partition pruning",
                     f"events per country, one day ({day}): the filter on the partition column lets Iceberg "
                     "skip the other days' files",
                     lambda: by_country(events.filter(F.to_date("dateadded_ts") == F.lit(day))), files=(one_day, total))

    # 5. caching: the same aggregation without and with a cached input
    agg = lambda df: df.groupBy("event_root_code", "quad_class").agg(F.count("*").alias("n"), F.sum("num_articles").alias("a"))
    study.experiment("aggregate_no_cache", "no cache", "events per root code and QuadClass, read from Iceberg",
                     lambda: agg(events))
    cached = events.cache()
    study.experiment("cache_build", "cache build", "first pass over the cached DataFrame: reads Iceberg and fills the cache",
                     lambda: cached, repeat=1)
    study.experiment("aggregate_cached", "cache hit", "the same aggregation over the cached DataFrame (InMemoryTableScan)",
                     lambda: agg(cached))
    cached.unpersist()

    write_table(spark, spark.createDataFrame(study.rows, STUDY_SCHEMA), f"{NAMESPACE}.join_study", replace=False)
    serving = ClickHouseConfig.from_env()
    if serving:
        serve(spark, study, serving)
    else:
        log.warning("CLICKHOUSE_HOST not set: results are in Iceberg only (no analytics dashboard)")
    log.info("A6 done: run_id=%s, %d experiments -> %s.join_study", study.run_id, len(study.rows), NAMESPACE)
    spark.stop()
    return 0


if __name__ == "__main__":
    sys.exit(main())
