"""Silver streaming job: lakehouse.bronze.events -> typed, validated, deduplicated, enriched events.

    spark-submit /opt/app/streaming/silver_pipeline.py                    # live: micro-batch every 10 s
    spark-submit /opt/app/streaming/silver_pipeline.py --available-now    # process the backlog, then exit

Design: docs/transformation_plan.md section 4. One streaming query per output table, each reading
bronze.events with its own checkpoint (keeps the Iceberg sink exactly-once; writes inside
foreachBatch would only be at-least-once):

    silver_events             -> lakehouse.silver.events             (valid, deduplicated, enriched)
    silver_events_quarantine  -> lakehouse.silver.events_quarantine  (hard-rule failures + reasons)
    silver_event_locations    -> lakehouse.silver.event_locations    (unpivot of the 3 location groups)

All three use the same functions below, so a row's classification (valid or quarantined) is
decided by one piece of code. Reference tables (lakehouse.ref.*) are read and cached when the job
starts: restart Silver after re-seeding them.
"""
from __future__ import annotations

import argparse
import logging
import sys
import time

import pandas as pd
from pyspark.sql import Column, DataFrame, SparkSession, functions as F
from pyspark.sql.streaming import StreamingQuery
from pyspark.sql.types import StringType

from streaming.common import ProgressLogger, await_queries, ensure_table, setup_logging
from streaming.schemas.gdelt import EVENT_COLUMNS

log = logging.getLogger("silver")

# Approved decisions (docs/transformation_plan.md section 9)
DEDUP_WATERMARK = "1 day"      # D2
LATE_THRESHOLD_DAYS = 1        # D3: is_late = report lag > 1 day
TONE_NEGATIVE = -1.5           # D5
TONE_POSITIVE = 1.5            # D5
BUCKETS = 16                   # D9

BRONZE_TABLE = "lakehouse.bronze.events"
NAMESPACE = "lakehouse.silver"
REF_NAMESPACE = "lakehouse.ref"
REF_TABLES = ["cameo_event_codes", "quad_classes", "eventroot_quadclass", "cameo_countries",
              "cameo_actor_types", "fips_countries"]

GEO_GROUPS = {"actor1_geo": "Actor1Geo", "actor2_geo": "Actor2Geo", "action_geo": "ActionGeo"}
BRONZE_METADATA = ["_parse_ok", "_raw_unparsed", "_envelope_version", "_source_set", "_source_file",
                   "_line_no", "_batch_ts", "_ingest_ts", "_kafka_topic", "_kafka_partition",
                   "_kafka_offset", "_kafka_timestamp", "_bronze_ingested_at"]
LINEAGE = ["_source_set", "_source_file", "_line_no", "_kafka_partition", "_kafka_offset",
           "_batch_ts", "_ingest_ts", "_bronze_ingested_at"]


# ---------------------------------------------------------------------------
# Small column helpers
# ---------------------------------------------------------------------------

def _s(name: str) -> Column:
    """Trimmed string; empty -> null."""
    t = F.trim(F.col(name))
    return F.when(t != "", t)


def _int(name: str) -> Column:
    x = _s(name)
    return F.when(x.rlike(r"^-?\d+$"), x.cast("int"))


def _double(name: str) -> Column:
    return _s(name).cast("double")  # invalid text -> null (non-ANSI mode)


def _starts_with(value: Column, prefix: Column) -> Column:
    return value.substr(F.lit(1), F.length(prefix)) == prefix


def _array_of(pairs: list[tuple[str, Column]]) -> Column:
    """Array of the names whose condition is true (null conditions count as false)."""
    items = [F.when(F.coalesce(cond, F.lit(False)), F.lit(name)) for name, cond in pairs]
    return F.filter(F.array(*items), lambda x: x.isNotNull())


# ---------------------------------------------------------------------------
# Step 2 + 5a: hard rules on Bronze rows (decides Silver vs quarantine)
# ---------------------------------------------------------------------------

def hard_reasons(bronze: DataFrame) -> DataFrame:
    """Add `_reasons`: hard-rule violations (empty array = valid). Unparsed rows get only E01."""
    code, base, root = _s("EventCode"), _s("EventBaseCode"), _s("EventRootCode")
    hierarchy_ok = (code.rlike(r"^\d{2,4}$") & base.rlike(r"^\d{2,4}$") & root.rlike(r"^\d{2}$")
                    & _starts_with(code, base) & _starts_with(base, root))
    goldstein, tone = _double("GoldsteinScale"), _double("AvgTone")
    rules = [
        ("E02_bad_global_event_id", ~F.coalesce(_s("GlobalEventID").rlike(r"^\d+$"), F.lit(False))),
        ("E03_bad_event_date", F.to_date(_s("Day"), "yyyyMMdd").isNull()),
        ("E04_bad_dateadded", F.to_timestamp(_s("DATEADDED"), "yyyyMMddHHmmss").isNull()),
        ("E05_bad_quad_class", ~F.coalesce(_int("QuadClass").isin(1, 2, 3, 4), F.lit(False))),
        ("E06_bad_event_code", ~F.coalesce(hierarchy_ok, F.lit(False))),
        ("E07_value_out_of_range", ~F.coalesce(goldstein.between(-10, 10) & tone.between(-100, 100), F.lit(False))),
    ]
    reasons = F.when(~F.col("_parse_ok"), F.array(F.lit("E01_unparsed"))).otherwise(_array_of(rules))
    return bronze.withColumn("_reasons", reasons)


def quarantine(bronze: DataFrame) -> DataFrame:
    """Rows failing any hard rule: every Bronze column unchanged, plus reasons."""
    return (hard_reasons(bronze).filter(F.size("_reasons") > 0)
            .select(*EVENT_COLUMNS, *BRONZE_METADATA, F.col("_reasons").alias("reasons"),
                    F.current_timestamp().alias("_quarantined_at")))


# ---------------------------------------------------------------------------
# Steps 3-4: clean and cast valid rows
# ---------------------------------------------------------------------------

def typed(valid_bronze: DataFrame) -> DataFrame:
    cols: list[Column] = [
        _s("GlobalEventID").cast("long").alias("global_event_id"),
        F.to_date(_s("Day"), "yyyyMMdd").alias("event_date"),
        F.to_timestamp(_s("DATEADDED"), "yyyyMMddHHmmss").alias("dateadded_ts"),
    ]
    for n in (1, 2):
        a = f"Actor{n}"
        cols += [
            _s(f"{a}Code").alias(f"actor{n}_code"),
            _s(f"{a}Name").alias(f"actor{n}_name"),
            F.upper(_s(f"{a}CountryCode")).alias(f"actor{n}_country_code"),
            _s(f"{a}Type1Code").alias(f"actor{n}_type1_code"),
            _s(f"{a}Type2Code").alias(f"actor{n}_type2_code"),
            _s(f"{a}Type3Code").alias(f"actor{n}_type3_code"),
            _s(f"{a}KnownGroupCode").alias(f"actor{n}_known_group_code"),
            _s(f"{a}EthnicCode").alias(f"actor{n}_ethnic_code"),        # case-sensitive codes: kept as is
            _s(f"{a}Religion1Code").alias(f"actor{n}_religion1_code"),
            _s(f"{a}Religion2Code").alias(f"actor{n}_religion2_code"),
        ]
    cols += [
        F.when(_s("IsRootEvent") == "1", True).when(_s("IsRootEvent") == "0", False).alias("is_root_event"),
        _s("EventCode").alias("event_code"),
        _s("EventBaseCode").alias("event_base_code"),
        _s("EventRootCode").alias("event_root_code"),
        _int("QuadClass").alias("quad_class"),
        _double("GoldsteinScale").alias("goldstein_scale"),
        _int("NumMentions").alias("num_mentions"),
        _int("NumSources").alias("num_sources"),
        _int("NumArticles").alias("num_articles"),
        _double("AvgTone").alias("avg_tone"),
    ]
    for g, src in GEO_GROUPS.items():
        geo_type = _int(f"{src}_Type")
        present = geo_type.isNotNull() & (geo_type != 0)          # Geo_Type 0 = no location match
        lat, lon = _double(f"{src}_Lat"), _double(f"{src}_Long")
        out_of_range = present & ((F.abs(lat) > 90) | (F.abs(lon) > 180))
        keep_coords = present & ~F.coalesce(out_of_range, F.lit(False))
        cols += [
            F.when(present, geo_type).alias(f"{g}_type"),
            F.when(present, _s(f"{src}_Fullname")).alias(f"{g}_fullname"),
            F.when(present, F.upper(_s(f"{src}_CountryCode"))).alias(f"{g}_country_fips"),
            F.when(present, _s(f"{src}_ADM1Code")).alias(f"{g}_adm1_code"),
            F.when(present, _s(f"{src}_ADM2Code")).alias(f"{g}_adm2_code"),
            F.when(keep_coords, lat).alias(f"{g}_lat"),
            F.when(keep_coords, lon).alias(f"{g}_lon"),
            F.when(present, _s(f"{src}_FeatureID")).alias(f"{g}_feature_id"),
            F.coalesce(out_of_range, F.lit(False)).alias(f"_{g}_out_of_range"),
        ]
    cols += [_s("SOURCEURL").alias("source_url")] + [F.col(c) for c in LINEAGE]
    return valid_bronze.select(*cols)


# ---------------------------------------------------------------------------
# Step 7: enrichment with broadcast joins on the (cached) reference tables
# ---------------------------------------------------------------------------

def _lookup(df: DataFrame, ref: DataFrame, left_col: str, ref_key: str, mapping: dict[str, str]) -> DataFrame:
    key = f"__key_{left_col}"
    small = ref.select(F.col(ref_key).alias(key), *[F.col(c).alias(n) for c, n in mapping.items()])
    return df.join(F.broadcast(small), df[left_col] == small[key], "left").drop(key)


def enrich(df: DataFrame, refs: dict[str, DataFrame]) -> DataFrame:
    ec = refs["cameo_event_codes"]
    df = _lookup(df, ec, "event_code", "code", {"label": "event_label", "goldstein_scale": "_ref_goldstein"})
    df = _lookup(df, ec, "event_base_code", "code", {"label": "event_base_label"})
    df = _lookup(df, ec, "event_root_code", "code", {"label": "event_root_label"})
    df = _lookup(df, refs["quad_classes"], "quad_class", "quad_class", {"label": "quad_class_label"})
    df = _lookup(df, refs["eventroot_quadclass"], "event_root_code", "root_code", {"quad_class": "_expected_quad"})
    for n in (1, 2):
        df = _lookup(df, refs["cameo_countries"], f"actor{n}_country_code", "code",
                     {"label": f"actor{n}_country_label", "kind": f"actor{n}_country_kind",
                      "iso3": f"actor{n}_country_iso3"})
        df = _lookup(df, refs["cameo_actor_types"], f"actor{n}_type1_code", "code",
                     {"label": f"actor{n}_type1_label"})
    for g in GEO_GROUPS:
        df = _lookup(df, refs["fips_countries"], f"{g}_country_fips", "fips",
                     {"name": f"{g}_country_name", "iso3": f"{g}_country_iso3"})
    return df


# ---------------------------------------------------------------------------
# Step 8: soft flags, derived columns, custom UDF, final schema
# ---------------------------------------------------------------------------

_EXTRACTOR = None


@F.pandas_udf(StringType())  # type object: no SparkSession needed at import time
def registered_domain(hosts: pd.Series) -> pd.Series:
    """Custom UDF: registered domain via the Public Suffix List (news.bbc.co.uk -> bbc.co.uk).
    Uses tldextract's bundled list snapshot: no network access at runtime."""
    global _EXTRACTOR
    if _EXTRACTOR is None:
        import tldextract
        _EXTRACTOR = tldextract.TLDExtract(suffix_list_urls=(), cache_dir=None)
    return hosts.map(lambda h: (_EXTRACTOR(h).registered_domain or None) if isinstance(h, str) and h else None)


def _unknown(code: str, label: str) -> Column:
    return F.col(code).isNotNull() & F.col(label).isNull()


def finalize(df: DataFrame) -> DataFrame:
    added = F.to_date("dateadded_ts")
    df = df.withColumn("report_lag_days", F.datediff(added, F.col("event_date")))
    soft = [
        ("unknown_event_code", _unknown("event_code", "event_label") | _unknown("event_base_code", "event_base_label")
         | _unknown("event_root_code", "event_root_label")),
        ("unknown_actor_country", _unknown("actor1_country_code", "actor1_country_label")
         | _unknown("actor2_country_code", "actor2_country_label")),
        ("unknown_actor_type", _unknown("actor1_type1_code", "actor1_type1_label")
         | _unknown("actor2_type1_code", "actor2_type1_label")),
        ("unknown_geo_country", _unknown("actor1_geo_country_fips", "actor1_geo_country_name")
         | _unknown("actor2_geo_country_fips", "actor2_geo_country_name")
         | _unknown("action_geo_country_fips", "action_geo_country_name")),
        ("goldstein_mismatch", F.abs(F.col("goldstein_scale") - F.col("_ref_goldstein")) > 1e-6),
        ("quad_root_mismatch", F.col("quad_class") != F.col("_expected_quad")),
        ("coverage_inconsistent", ~((F.col("num_sources") <= F.col("num_articles"))
                                    & (F.col("num_articles") <= F.col("num_mentions")))),
        ("event_date_future", F.col("event_date") > added),
        ("event_date_far_past", F.col("report_lag_days") > 365),
        ("geo_out_of_range", F.col("_actor1_geo_out_of_range") | F.col("_actor2_geo_out_of_range")
         | F.col("_action_geo_out_of_range")),
    ]
    host = F.regexp_replace(F.lower(F.expr("parse_url(source_url, 'HOST')")), r"^www\.", "")
    df = (df
          .withColumn("dq_flags", _array_of(soft))
          .withColumn("is_late", F.col("report_lag_days") > LATE_THRESHOLD_DAYS)
          .withColumn("is_conflict", F.col("quad_class").isin(3, 4))
          .withColumn("is_material", F.col("quad_class").isin(2, 4))
          .withColumn("is_dyadic", F.col("actor1_code").isNotNull() & F.col("actor2_code").isNotNull())
          .withColumn("is_cross_border", F.col("actor1_country_code").isNotNull()
                      & F.col("actor2_country_code").isNotNull()
                      & (F.col("actor1_country_code") != F.col("actor2_country_code")))
          .withColumn("tone_category", F.when(F.col("avg_tone") < TONE_NEGATIVE, "negative")
                      .when(F.col("avg_tone") > TONE_POSITIVE, "positive")
                      .when(F.col("avg_tone").isNotNull(), "neutral"))
          .withColumn("source_domain", host)
          .withColumn("registered_domain", registered_domain(F.col("source_domain")))
          .withColumn("_silver_processed_at", F.current_timestamp()))

    actor = lambda n: [f"actor{n}_{c}" for c in (
        "code", "name", "country_code", "country_label", "country_kind", "country_iso3",
        "type1_code", "type1_label", "type2_code", "type3_code",
        "known_group_code", "ethnic_code", "religion1_code", "religion2_code")]
    geo = lambda g: [f"{g}_{c}" for c in (
        "type", "fullname", "country_fips", "country_name", "country_iso3",
        "adm1_code", "adm2_code", "lat", "lon", "feature_id")]
    columns = (
        ["global_event_id", "event_date", "dateadded_ts", "report_lag_days", "is_late"]
        + actor(1) + actor(2)
        + ["is_root_event", "event_code", "event_label", "event_base_code", "event_base_label",
           "event_root_code", "event_root_label", "quad_class", "quad_class_label", "goldstein_scale",
           "num_mentions", "num_sources", "num_articles", "avg_tone",
           "is_conflict", "is_material", "is_dyadic", "is_cross_border", "tone_category"]
        + geo("actor1_geo") + geo("actor2_geo") + geo("action_geo")
        + ["source_url", "source_domain", "registered_domain", "dq_flags"]
        + LINEAGE + ["_silver_processed_at"]
    )
    return df.select(*columns)


# ---------------------------------------------------------------------------
# Assembled pipelines
# ---------------------------------------------------------------------------

def silver_events(bronze: DataFrame, refs: dict[str, DataFrame], dedup_watermark: str = DEDUP_WATERMARK) -> DataFrame:
    """Steps 2-8: valid rows only, typed, deduplicated within the watermark, enriched, finalized."""
    valid = hard_reasons(bronze).filter(F.size("_reasons") == 0)
    rows = typed(valid)
    if rows.isStreaming:
        # State keeps each ID for `dedup_watermark` of event time, then forgets it (bounded state).
        deduped = (rows.withWatermark("dateadded_ts", dedup_watermark)
                   .dropDuplicatesWithinWatermark(["global_event_id"]))
    else:
        # Spark 3.5 rejects dropDuplicatesWithinWatermark on batch DataFrames (tests, ad-hoc runs).
        deduped = rows.dropDuplicates(["global_event_id"])
    return finalize(enrich(deduped, refs))


def event_locations(events: DataFrame) -> DataFrame:
    """Unpivot the three location groups into one row per (event, role); empty locations dropped."""
    parts = []
    for g, role in (("actor1_geo", "actor1"), ("actor2_geo", "actor2"), ("action_geo", "action")):
        parts += [f"'{role}'", f"{g}_type", f"{g}_country_fips", f"{g}_country_iso3", f"{g}_adm1_code",
                  f"{g}_lat", f"{g}_lon", f"{g}_feature_id"]
    stacked = events.select(
        "global_event_id", "dateadded_ts", "quad_class", "is_conflict",
        F.expr(f"stack(3, {', '.join(parts)}) AS (role, geo_type, country_fips, country_iso3, "
               "adm1_code, lat, lon, feature_id)"))
    return stacked.filter(F.col("geo_type").isNotNull()).select(
        "global_event_id", "dateadded_ts", "role", "geo_type", "country_fips", "country_iso3",
        "adm1_code", "lat", "lon", "feature_id", "quad_class", "is_conflict")


# ---------------------------------------------------------------------------
# Job
# ---------------------------------------------------------------------------

def load_refs(spark: SparkSession) -> dict[str, DataFrame]:
    refs = {}
    for name in REF_TABLES:
        table = f"{REF_NAMESPACE}.{name}"
        if not spark.catalog.tableExists(table):
            raise RuntimeError(f"{table} is missing: run `docker compose run --rm spark-ref-seed` first")
        refs[name] = spark.table(table).cache()   # small static tables, reused by every micro-batch
        log.info("cached %s: %d rows", table, refs[name].count())
    return refs


def start_query(name: str, df: DataFrame, table: str, partitioned_by: list[Column],
                args: argparse.Namespace, spark: SparkSession) -> StreamingQuery:
    ensure_table(spark, table, df, partitioned_by)
    writer = (df.writeStream.format("iceberg").outputMode("append").queryName(name)
              .option("checkpointLocation", f"{args.checkpoint_root}/{name}")
              .option("fanout-enabled", "true"))
    writer = writer.trigger(availableNow=True) if args.available_now else writer.trigger(processingTime=args.trigger)
    return writer.toTable(table)


def main(argv: list[str] | None = None) -> int:
    ap = argparse.ArgumentParser(description=__doc__, formatter_class=argparse.RawDescriptionHelpFormatter)
    ap.add_argument("--checkpoint-root", default="s3a://gnip-lakehouse/checkpoints")
    ap.add_argument("--trigger", default="10 seconds")
    ap.add_argument("--available-now", action="store_true")
    ap.add_argument("--max-rows", type=int, default=None,
                    help="cap Bronze rows per micro-batch (Iceberg streaming-max-rows-per-micro-batch)")
    ap.add_argument("--dedup-watermark", default=DEDUP_WATERMARK)
    args = ap.parse_args(argv)
    setup_logging()

    spark = SparkSession.builder.appName("gnip-silver").getOrCreate()
    spark.sparkContext.setLogLevel("WARN")
    spark.streams.addListener(ProgressLogger())
    spark.sql(f"CREATE NAMESPACE IF NOT EXISTS {NAMESPACE}")
    refs = load_refs(spark)
    # Bronze creates its table when it first starts; Silver may start at the same time.
    for _ in range(60):
        if spark.catalog.tableExists(BRONZE_TABLE):
            break
        log.info("waiting for %s to exist", BRONZE_TABLE)
        time.sleep(5)
    else:
        raise RuntimeError(f"{BRONZE_TABLE} did not appear within 5 minutes (is spark-bronze running?)")

    def bronze_stream() -> DataFrame:
        reader = spark.readStream.format("iceberg")
        if args.max_rows:
            reader = reader.option("streaming-max-rows-per-micro-batch", args.max_rows)
        return reader.load(BRONZE_TABLE)

    events = silver_events(bronze_stream(), refs, args.dedup_watermark)
    by_day_and_id = [F.days("dateadded_ts"), F.bucket(BUCKETS, "global_event_id")]
    queries = [
        start_query("silver_events", events, f"{NAMESPACE}.events", by_day_and_id, args, spark),
        start_query("silver_events_quarantine", quarantine(bronze_stream()), f"{NAMESPACE}.events_quarantine",
                    [F.days("_batch_ts")], args, spark),
        start_query("silver_event_locations", event_locations(silver_events(bronze_stream(), refs, args.dedup_watermark)),
                    f"{NAMESPACE}.event_locations", by_day_and_id, args, spark),
    ]
    log.info("started %d queries (%s)", len(queries),
             "available-now" if args.available_now else f"trigger every {args.trigger}")
    rc = await_queries(spark, queries, args.available_now)
    spark.stop()
    return rc


if __name__ == "__main__":
    sys.exit(main())
