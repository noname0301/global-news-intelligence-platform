"""Gold by EVENT date (GDELT `Day`): G3 (MERGE, accepts any lateness) and G4 (watermark).

GDELT keeps reporting events days to years after they happened, so a daily total by event date
is never final. Two ways to handle that, compared on the dashboard (late-data scenarios 1 and 2):

G3  gold.daily_by_event_date      event_date x action country x CAMEO root code
    foreachBatch (DailyByEventDateSink), no watermark, no streaming state:
      1. the micro-batch's partial totals per key are appended to gold.daily_by_event_date_log,
         once per batch (snapshot tagged with query id + batch id, like G1);
      2. the totals of the event dates touched by the batch are recomputed from that log and
         MERGEd into gold.daily_by_event_date (update or insert);
      3. gold.top_countries_daily (rank per event date) is recomputed for the same dates and
         MERGEd, deleting rows that dropped out of the top N.
    Every step is retry-safe: the log append is skipped if already committed, and steps 2-3 set
    values (never add), so running them twice gives the same result. Earlier days' totals keep
    rising as late reports arrive.
    Deviation from the plan: the plan recomputed touched dates from silver.events. Silver is
    partitioned by DATEADDED, not event date, so that would scan all of Silver on every batch at
    30 GB. The log is small (one row per key per batch) and partitioned by month of event date.

G4  gold.daily_by_event_date_wm   event_date x action country, one query per watermark length
    Streaming aggregation with a watermark on the event date (D6: 1 day and 7 days), append mode:
    a day's row is written once the watermark passes the day's end, and reports arriving after
    that are dropped (numRowsDroppedByWatermark). Comparing G4 with G3 measures what each watermark
    loses (completeness) against how soon its rows appear (freshness) and how much state it keeps.

Custom aggregate: the weighted_mean pandas UDAF computes the per-batch article-weighted tone (it
can't share an agg() with native aggregates, so it runs in its own aggregation and is joined back).
Weighted means are not additive, so the log also keeps the weight; totals recombine the batches
exactly: sum(tone_i * weight_i) / sum(weight_i).
"""
from __future__ import annotations

import logging

from pyspark.sql import DataFrame, SparkSession, Window, functions as F

from streaming.aggregations import weighted_mean   # the course's custom aggregate (UDAF)
from streaming.serving import ClickHouseConfig, iceberg_append_once, insert_served, served

log = logging.getLogger("gold.event_date")

KEY = ["event_date", "country_iso3", "event_root_code"]
TOP_N = 10
WATERMARKS_DAYS = (1, 7)   # D6

# Additive measures kept per batch in the log and summed into the totals.
SUM_COLUMNS = ["events", "conflict_events", "material_conflict_events", "late_events", "articles",
               "mentions", "goldstein_sum", "goldstein_n", "tone_weight"]


def _null_safe_join(left: DataFrame, right: DataFrame, keys: list[str]) -> DataFrame:
    """Join on keys that may be NULL (events without a location have country_iso3 = NULL)."""
    r = right.select(*[F.col(k).alias(f"_r_{k}") for k in keys],
                     *[c for c in right.columns if c not in keys])
    cond = [left[k].eqNullSafe(r[f"_r_{k}"]) for k in keys]
    return left.join(r, cond, "left").drop(*[f"_r_{k}" for k in keys])


# ---------------------------------------------------------------------------
# G3 building blocks (pure DataFrame functions, unit-tested)
# ---------------------------------------------------------------------------

def daily_partials(silver: DataFrame) -> DataFrame:
    """Partial totals of one micro-batch per (event_date, country, root code)."""
    base = silver.select("event_date", F.col("action_geo_country_iso3").alias("country_iso3"),
                         "event_root_code", "event_root_label", "quad_class", "is_conflict", "is_late",
                         "num_articles", "num_mentions", "avg_tone", "goldstein_scale")
    has_tone = F.col("avg_tone").isNotNull() & F.col("num_articles").isNotNull()
    sums = base.groupBy(*KEY).agg(
        F.max("event_root_label").alias("event_root_label"),
        F.count("*").alias("events"),
        F.count_if("is_conflict").alias("conflict_events"),
        F.count_if(F.col("quad_class") == 4).alias("material_conflict_events"),
        F.count_if("is_late").alias("late_events"),
        F.coalesce(F.sum("num_articles"), F.lit(0)).cast("long").alias("articles"),
        F.coalesce(F.sum("num_mentions"), F.lit(0)).cast("long").alias("mentions"),
        F.coalesce(F.sum("goldstein_scale"), F.lit(0.0)).alias("goldstein_sum"),
        F.count("goldstein_scale").alias("goldstein_n"),
        F.coalesce(F.sum(F.when(has_tone, F.col("num_articles"))), F.lit(0)).cast("long").alias("tone_weight"),
    )
    # UDAF in its own aggregation (INVALID_PANDAS_UDF_PLACEMENT otherwise), joined back on the key
    tone = base.groupBy(*KEY).agg(weighted_mean("avg_tone", "num_articles").alias("weighted_tone"))
    return (_null_safe_join(sums, tone, KEY)
            .select(*KEY, "event_root_label", *SUM_COLUMNS, "weighted_tone",
                    F.current_timestamp().alias("_gold_processed_at")))


def totals_from_log(log_df: DataFrame) -> DataFrame:
    """Combine any number of batch partials into totals (exact, including the weighted tone)."""
    agg = log_df.groupBy(*KEY).agg(
        F.max("event_root_label").alias("event_root_label"),
        *[F.sum(c).alias(c) for c in SUM_COLUMNS],
        F.sum(F.col("weighted_tone") * F.col("tone_weight")).alias("_tone_x_weight"),
    )
    return agg.select(
        *KEY, "event_root_label", "events", "conflict_events", "material_conflict_events", "late_events",
        (F.col("conflict_events") / F.col("events")).alias("conflict_share"),
        "articles", "mentions",
        F.when(F.col("tone_weight") > 0, F.col("_tone_x_weight") / F.col("tone_weight")).alias("weighted_tone"),
        F.when(F.col("goldstein_n") > 0, F.col("goldstein_sum") / F.col("goldstein_n")).alias("avg_goldstein"),
        F.current_timestamp().alias("_gold_processed_at"),
    )


def top_countries(totals: DataFrame, n: int = TOP_N) -> DataFrame:
    """Top n countries per event date. Window functions: rank (ties share a rank), row_number
    (the stable position used as the key) and each country's share of the day's events."""
    by_country = (totals.filter(F.col("country_iso3").isNotNull())
                  .groupBy("event_date", "country_iso3")
                  .agg(F.sum("events").alias("events"), F.sum("conflict_events").alias("conflict_events")))
    day = Window.partitionBy("event_date")
    ordered = day.orderBy(F.desc("events"), F.asc("country_iso3"))
    return (by_country
            .withColumn("rank", F.rank().over(day.orderBy(F.desc("events"))))
            .withColumn("position", F.row_number().over(ordered))
            .withColumn("share_of_day", F.col("events") / F.sum("events").over(day))
            .filter(F.col("position") <= n)
            .select("event_date", "position", "rank", "country_iso3", "events", "conflict_events",
                    (F.col("conflict_events") / F.col("events")).alias("conflict_share"), "share_of_day",
                    F.current_timestamp().alias("_gold_processed_at")))


# ---------------------------------------------------------------------------
# G3 sink (foreachBatch)
# ---------------------------------------------------------------------------

class DailyByEventDateSink:
    """foreachBatch for G3: log append (once) -> recompute touched dates -> MERGE -> top N."""

    def __init__(self, log_table: str, table: str, top_table: str, serving: ClickHouseConfig | None,
                 top_n: int = TOP_N):
        self.log_table, self.table, self.top_table = log_table, table, top_table
        self.serving = serving
        if serving:
            for t in (table, top_table):
                served(t)   # fail at start-up, not at the first batch, if a table isn't registered
        self.top_n = top_n

    def __call__(self, batch_df: DataFrame, batch_id: int) -> None:
        spark = batch_df.sparkSession
        query_id = spark.sparkContext.getLocalProperty("sql.streaming.queryId")
        if not query_id:
            raise RuntimeError("DailyByEventDateSink must run inside a streaming foreachBatch")
        partials = daily_partials(batch_df).persist()   # computed once, used for the log and the dates
        try:
            if partials.isEmpty():
                return
            iceberg_append_once(partials, self.log_table, query_id, batch_id)
            dates = sorted(r[0] for r in partials.select("event_date").distinct().collect())
        finally:
            partials.unpersist()
        self.refresh(spark, dates)
        log.info("G3 batch %s: %d event dates refreshed (%s .. %s)", batch_id, len(dates), dates[0], dates[-1])

    def refresh(self, spark: SparkSession, dates: list) -> None:
        """Recompute totals and top N for `dates` from the log and MERGE them (idempotent)."""
        date_list = ", ".join(f"DATE'{d.isoformat()}'" for d in dates)
        totals = totals_from_log(spark.table(self.log_table).filter(F.col("event_date").isin(dates))).persist()
        try:
            totals.createOrReplaceTempView("g3_source")
            spark.sql(f"""
                MERGE INTO {self.table} t USING g3_source s
                ON t.event_date = s.event_date AND t.country_iso3 <=> s.country_iso3
                   AND t.event_root_code <=> s.event_root_code
                WHEN MATCHED THEN UPDATE SET *
                WHEN NOT MATCHED THEN INSERT *""")
            top = top_countries(totals, self.top_n).persist()
            try:
                top.createOrReplaceTempView("g3_top_source")
                spark.sql(f"""
                    MERGE INTO {self.top_table} t USING g3_top_source s
                    ON t.event_date = s.event_date AND t.position = s.position
                    WHEN MATCHED THEN UPDATE SET *
                    WHEN NOT MATCHED THEN INSERT *
                    WHEN NOT MATCHED BY SOURCE AND t.event_date IN ({date_list}) THEN DELETE""")
                if self.serving:
                    # ClickHouse keys: (event_date, country, root) and (event_date, position). Counts
                    # only grow, so a date never has fewer positions than before: no deletes needed.
                    insert_served(self.serving, self.table, totals.toPandas())
                    pdf = top.toPandas()
                    if len(pdf):
                        insert_served(self.serving, self.top_table, pdf)
            finally:
                top.unpersist()
        finally:
            totals.unpersist()


# ---------------------------------------------------------------------------
# G4: watermark on the event date
# ---------------------------------------------------------------------------

def daily_by_event_date_wm(silver: DataFrame, watermark_days: int) -> DataFrame:
    """Daily totals by event date with a watermark of `watermark_days` on the event date.
    Future-dated events (event_date after the report date, flagged event_date_future in Silver)
    are left out: one of them would push the watermark ahead and drop everything else."""
    base = (silver.filter(F.col("event_date") <= F.to_date("dateadded_ts"))
            .withColumn("event_ts", F.col("event_date").cast("timestamp")))
    agg = (base.withWatermark("event_ts", f"{watermark_days} days")
           .groupBy(F.window("event_ts", "1 day").alias("w"),
                    F.col("action_geo_country_iso3").alias("country_iso3"))
           .agg(F.count("*").alias("events"),
                F.count_if("is_conflict").alias("conflict_events"),
                F.coalesce(F.sum("num_articles"), F.lit(0)).cast("long").alias("articles")))
    return agg.select(F.lit(watermark_days).alias("watermark_days"),
                      F.to_date(F.col("w.start")).alias("event_date"), "country_iso3",
                      "events", "conflict_events", "articles",
                      F.current_timestamp().alias("_gold_processed_at"))
