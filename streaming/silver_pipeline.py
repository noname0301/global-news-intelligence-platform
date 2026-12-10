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

How a Bronze row travels through this file (function names in brackets):

    Bronze row (61 string columns + _metadata)
      |
      +-- hard_reasons()  adds `_reasons` = list of broken hard rules (E01..E07)
      |      |
      |      +-- _reasons not empty --> quarantine()  --> silver.events_quarantine (row kept as-is)
      |      |
      |      +-- _reasons empty -----> typed()        string -> int/double/date/timestamp, "" -> null
      |                                 |
      |                                 deduplicate   one row per global_event_id (watermark 1 day)
      |                                 |
      |                                 enrich()      labels from lakehouse.ref.* (broadcast joins)
      |                                 |
      |                                 finalize()    soft flags, derived columns, custom UDF
      |                                 |
      |                                 +--> silver.events
      |                                 +--> event_locations() --> silver.event_locations

Nothing here runs once per row in Python except the registered_domain UDF: every other function
only *describes* column expressions. Spark turns the description into one plan and runs it on
each micro-batch of new Bronze rows.
"""
from __future__ import annotations

import argparse
import logging
import sys

import pandas as pd
from pyspark.sql import Column, DataFrame, SparkSession, functions as F
from pyspark.sql.streaming import StreamingQuery
from pyspark.sql.types import StringType

from streaming.common import (ProgressLogger, add_streaming_args, await_queries, ensure_table, setup_logging,
                              start_iceberg_append, trigger_description, wait_for_tables)
from streaming.schemas.gdelt import EVENT_COLUMNS

log = logging.getLogger("silver")

# Approved decisions (docs/transformation_plan.md section 9). Changing one changes the meaning of
# Silver's output, so update the plan as well.
DEDUP_WATERMARK = "1 day"      # D2: how long (in GDELT event time) an event ID is remembered for dedup
LATE_THRESHOLD_DAYS = 1        # D3: is_late = report lag > 1 day
TONE_NEGATIVE = -1.5           # D5: avg_tone below this -> tone_category "negative"
TONE_POSITIVE = 1.5            # D5: avg_tone above this -> tone_category "positive"
BUCKETS = 16                   # D9: hash buckets on global_event_id in the table partitioning

BRONZE_TABLE = "lakehouse.bronze.events"
NAMESPACE = "lakehouse.silver"
REF_NAMESPACE = "lakehouse.ref"
# The lookup tables Silver joins against (written by streaming/ref_seed.py).
REF_TABLES = ["cameo_event_codes", "quad_classes", "eventroot_quadclass", "cameo_countries",
              "cameo_actor_types", "fips_countries"]

# Silver column prefix -> GDELT column prefix, for the three location groups of an event:
# where actor 1 is, where actor 2 is, and where the action happened.
GEO_GROUPS = {"actor1_geo": "Actor1Geo", "actor2_geo": "Actor2Geo", "action_geo": "ActionGeo"}
# Every metadata column Bronze adds. The quarantine table keeps all of them, so a rejected row
# can be traced and re-read exactly as it arrived.
BRONZE_METADATA = ["_parse_ok", "_raw_unparsed", "_envelope_version", "_source_set", "_source_file",
                   "_line_no", "_batch_ts", "_kafka_topic", "_kafka_partition",
                   "_kafka_offset", "_kafka_timestamp", "_bronze_ingested_at"]
# The subset carried into silver.events: enough to find the source file and line, the Kafka
# message, and when each stage handled the row (send time, Bronze time, Silver time).
LINEAGE = ["_source_set", "_source_file", "_line_no", "_kafka_partition", "_kafka_offset",
           "_batch_ts", "_kafka_timestamp", "_bronze_ingested_at"]


# ---------------------------------------------------------------------------
# Small column helpers
#
# Bronze stores every GDELT field as the original string ("" when empty). These helpers are the
# only place that turns those strings into values, so hard_reasons() (which decides valid or
# quarantined) and typed() (which builds the Silver columns) read every field the same way.
# Each returns a Column expression; nothing is computed until Spark runs the query.
# ---------------------------------------------------------------------------

def _s(name: str) -> Column:
    """Trimmed string; empty -> null."""
    t = F.trim(F.col(name))
    # F.when without .otherwise() returns null when the condition is false: "" and "   " -> null.
    return F.when(t != "", t)


def _int(name: str) -> Column:
    # Only whole numbers (optionally negative) become ints. "3.5", "abc" and "" become null instead
    # of being silently truncated or failing the job.
    x = _s(name)
    return F.when(x.rlike(r"^-?\d+$"), x.cast("int"))


def _double(name: str) -> Column:
    return _s(name).cast("double")  # invalid text -> null (non-ANSI mode)


def _starts_with(value: Column, prefix: Column) -> Column:
    # Column-to-column "startswith": compares the first len(prefix) characters.
    # Example: value "0841", prefix "084" -> "084" == "084" -> true.
    return value.substr(F.lit(1), F.length(prefix)) == prefix


def _array_of(pairs: list[tuple[str, Column]]) -> Column:
    """Array of the names whose condition is true (null conditions count as false)."""
    # Step 1: one array slot per rule: the rule's name if its condition is true, otherwise null.
    #         coalesce(cond, false) makes a null condition (e.g. comparing with a missing value)
    #         count as "not triggered".
    # Step 2: remove the nulls. Example: [null, "E05_bad_quad_class", null] -> ["E05_bad_quad_class"]
    items = [F.when(F.coalesce(cond, F.lit(False)), F.lit(name)) for name, cond in pairs]
    return F.filter(F.array(*items), lambda x: x.isNotNull())


# ---------------------------------------------------------------------------
# Step 2 + 5a: hard rules on Bronze rows (decides Silver vs quarantine)
# (step numbers follow docs/transformation_plan.md section 4)
#
# A hard rule means "this row cannot be used": no usable key, no usable time, or an impossible
# value. Such rows are not fixed or guessed; they go to the quarantine table with the reasons.
# ---------------------------------------------------------------------------

def hard_reasons(bronze: DataFrame) -> DataFrame:
    """Add `_reasons`: hard-rule violations (empty array = valid). Unparsed rows get only E01."""
    code, base, root = _s("EventCode"), _s("EventBaseCode"), _s("EventRootCode")
    # CAMEO codes are hierarchical: root "08" -> base "084" -> code "0841". All three must be digit
    # strings of the right length, and each must start with its parent.
    hierarchy_ok = (code.rlike(r"^\d{2,4}$") & base.rlike(r"^\d{2,4}$") & root.rlike(r"^\d{2}$")
                    & _starts_with(code, base) & _starts_with(base, root))
    goldstein, tone = _double("GoldsteinScale"), _double("AvgTone")
    # Each rule is (name, condition that is TRUE when the rule is BROKEN).
    # The pattern ~coalesce(<ok>, false) means "broken unless <ok> is definitely true", so a missing
    # or unreadable value breaks the rule instead of slipping through as null.
    rules = [
        ("E02_bad_global_event_id", ~F.coalesce(_s("GlobalEventID").rlike(r"^\d+$"), F.lit(False))),
        # to_date / to_timestamp return null for text that does not match the format.
        ("E03_bad_event_date", F.to_date(_s("Day"), "yyyyMMdd").isNull()),
        ("E04_bad_dateadded", F.to_timestamp(_s("DATEADDED"), "yyyyMMddHHmmss").isNull()),
        ("E05_bad_quad_class", ~F.coalesce(_int("QuadClass").isin(1, 2, 3, 4), F.lit(False))),
        ("E06_bad_event_code", ~F.coalesce(hierarchy_ok, F.lit(False))),
        # Goldstein is defined on -10..10 and tone on -100..100 (codebook). Missing values fail too.
        ("E07_value_out_of_range", ~F.coalesce(goldstein.between(-10, 10) & tone.between(-100, 100), F.lit(False))),
    ]
    # A row Bronze could not split (_parse_ok = false) has null GDELT columns, so every rule above
    # would fire. Report only the real cause, E01, instead of six misleading reasons.
    reasons = F.when(~F.col("_parse_ok"), F.array(F.lit("E01_unparsed"))).otherwise(_array_of(rules))
    return bronze.withColumn("_reasons", reasons)


def quarantine(bronze: DataFrame) -> DataFrame:
    """Rows failing any hard rule: every Bronze column unchanged, plus reasons."""
    # The rejected row is stored exactly as Bronze had it (strings, metadata), not the typed form:
    # the point is to see what arrived. Note: quarantine is not deduplicated, so a bad line that
    # is sent twice appears twice.
    return (hard_reasons(bronze).filter(F.size("_reasons") > 0)
            .select(*EVENT_COLUMNS, *BRONZE_METADATA, F.col("_reasons").alias("reasons"),
                    F.current_timestamp().alias("_quarantined_at")))


# ---------------------------------------------------------------------------
# Steps 3-4: clean and cast valid rows
#
# Only rows that passed every hard rule reach this point, so the key, the dates, QuadClass,
# the event codes, Goldstein and tone are known to be readable. Everything else may still be
# empty, and empty becomes null.
# ---------------------------------------------------------------------------

def typed(valid_bronze: DataFrame) -> DataFrame:
    # Build the list of output columns, then select them all at once at the end.
    # Silver names are snake_case; GDELT names (CamelCase) stay in Bronze.
    cols: list[Column] = [
        _s("GlobalEventID").cast("long").alias("global_event_id"),
        # Day: the date the event happened (as reported).
        F.to_date(_s("Day"), "yyyyMMdd").alias("event_date"),
        # DATEADDED: the 15-minute GDELT batch that published the event. Session time zone is UTC
        # (spark-defaults.conf), so the timestamp is read as UTC, as GDELT writes it.
        F.to_timestamp(_s("DATEADDED"), "yyyyMMddHHmmss").alias("dateadded_ts"),
    ]
    # MonthYear, Year and FractionDate are not carried over: they are derivable from event_date.
    for n in (1, 2):   # the same 10 fields for Actor1 and Actor2
        a = f"Actor{n}"
        cols += [
            _s(f"{a}Code").alias(f"actor{n}_code"),
            _s(f"{a}Name").alias(f"actor{n}_name"),
            # Uppercased so it matches the CAMEO country lookup keys in enrich().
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
        # "1" -> true, "0" -> false, anything else -> null.
        F.when(_s("IsRootEvent") == "1", True).when(_s("IsRootEvent") == "0", False).alias("is_root_event"),
        # Event codes stay strings: "08" must keep its leading zero to match the lookups.
        _s("EventCode").alias("event_code"),
        _s("EventBaseCode").alias("event_base_code"),
        _s("EventRootCode").alias("event_root_code"),
        _int("QuadClass").alias("quad_class"),          # 1 verbal coop, 2 material coop, 3 verbal conflict, 4 material conflict
        _double("GoldsteinScale").alias("goldstein_scale"),
        _int("NumMentions").alias("num_mentions"),
        _int("NumSources").alias("num_sources"),
        _int("NumArticles").alias("num_articles"),
        _double("AvgTone").alias("avg_tone"),
    ]
    # Location groups. g = Silver prefix (e.g. "action_geo"), src = GDELT prefix ("ActionGeo").
    for g, src in GEO_GROUPS.items():
        geo_type = _int(f"{src}_Type")
        present = geo_type.isNotNull() & (geo_type != 0)          # Geo_Type 0 = no location match
        lat, lon = _double(f"{src}_Lat"), _double(f"{src}_Long")
        # Coordinates that cannot exist on Earth. The place itself (name, codes) is still kept;
        # only the coordinates are dropped, and finalize() raises the geo_out_of_range flag.
        out_of_range = present & ((F.abs(lat) > 90) | (F.abs(lon) > 180))
        keep_coords = present & ~F.coalesce(out_of_range, F.lit(False))
        cols += [
            # F.when(present, x): x when GDELT matched a location, otherwise null for the whole group.
            F.when(present, geo_type).alias(f"{g}_type"),
            F.when(present, _s(f"{src}_Fullname")).alias(f"{g}_fullname"),
            # GDELT location country codes are FIPS 10-4 (e.g. "CH" = China), not ISO or CAMEO.
            F.when(present, F.upper(_s(f"{src}_CountryCode"))).alias(f"{g}_country_fips"),
            F.when(present, _s(f"{src}_ADM1Code")).alias(f"{g}_adm1_code"),
            F.when(present, _s(f"{src}_ADM2Code")).alias(f"{g}_adm2_code"),
            F.when(keep_coords, lat).alias(f"{g}_lat"),
            F.when(keep_coords, lon).alias(f"{g}_lon"),
            F.when(present, _s(f"{src}_FeatureID")).alias(f"{g}_feature_id"),
            # Temporary helper column (leading "_"): read by finalize(), not in the final schema.
            F.coalesce(out_of_range, F.lit(False)).alias(f"_{g}_out_of_range"),
        ]
    cols += [_s("SOURCEURL").alias("source_url")] + [F.col(c) for c in LINEAGE]
    return valid_bronze.select(*cols)


# ---------------------------------------------------------------------------
# Step 7: enrichment with broadcast joins on the (cached) reference tables
#
# Codes become human-readable labels and comparable keys (ISO3 country codes). Every join is a
# LEFT join: a code missing from the lookup keeps the row and gets a null label, which
# finalize() turns into an unknown_* flag.
# ---------------------------------------------------------------------------

def _lookup(df: DataFrame, ref: DataFrame, left_col: str, ref_key: str, mapping: dict[str, str]) -> DataFrame:
    # df[left_col] = ref[ref_key], bringing in ref columns renamed by `mapping` {ref column: new name}.
    # The key gets a unique temporary name so it cannot clash with df's columns, and is dropped after.
    key = f"__key_{left_col}"
    small = ref.select(F.col(ref_key).alias(key), *[F.col(c).alias(n) for c, n in mapping.items()])
    # broadcast: every executor gets a full copy of the small lookup table, so the large event
    # stream is joined where it already is (no shuffle across the cluster).
    return df.join(F.broadcast(small), df[left_col] == small[key], "left").drop(key)


def enrich(df: DataFrame, refs: dict[str, DataFrame]) -> DataFrame:
    ec = refs["cameo_event_codes"]   # one table holds all CAMEO levels (root, base and full codes)
    # Full code: its label, and the lookup's Goldstein score (kept to check the row's score later).
    df = _lookup(df, ec, "event_code", "code", {"label": "event_label", "goldstein_scale": "_ref_goldstein"})
    df = _lookup(df, ec, "event_base_code", "code", {"label": "event_base_label"})
    df = _lookup(df, ec, "event_root_code", "code", {"label": "event_root_label"})
    df = _lookup(df, refs["quad_classes"], "quad_class", "quad_class", {"label": "quad_class_label"})
    # The QuadClass the root code implies (e.g. root 19 "Fight" -> 4). Compared in finalize().
    df = _lookup(df, refs["eventroot_quadclass"], "event_root_code", "root_code", {"quad_class": "_expected_quad"})
    for n in (1, 2):
        # CAMEO actor country: label, kind (country / region / territory / city) and ISO3 code.
        df = _lookup(df, refs["cameo_countries"], f"actor{n}_country_code", "code",
                     {"label": f"actor{n}_country_label", "kind": f"actor{n}_country_kind",
                      "iso3": f"actor{n}_country_iso3"})
        df = _lookup(df, refs["cameo_actor_types"], f"actor{n}_type1_code", "code",
                     {"label": f"actor{n}_type1_label"})
    for g in GEO_GROUPS:
        # FIPS -> country name and ISO3. ISO3 is what Gold groups by (country_iso3), so actor
        # countries (CAMEO) and locations (FIPS) end up on the same country key.
        df = _lookup(df, refs["fips_countries"], f"{g}_country_fips", "fips",
                     {"name": f"{g}_country_name", "iso3": f"{g}_country_iso3"})
    return df


# ---------------------------------------------------------------------------
# Step 8: soft flags, derived columns, custom UDF, final schema
#
# Soft flags mark rows that are usable but unusual. Unlike hard rules they never remove a row:
# they are listed in `dq_flags`, and Gold G8 counts them per 15 minutes.
# ---------------------------------------------------------------------------

# One tldextract instance per Python worker process, created on first use (see below).
_EXTRACTOR = None


@F.pandas_udf(StringType())  # type object: no SparkSession needed at import time
def registered_domain(hosts: pd.Series) -> pd.Series:
    """Custom UDF: registered domain via the Public Suffix List (news.bbc.co.uk -> bbc.co.uk).
    Uses tldextract's bundled list snapshot: no network access at runtime."""
    # A pandas UDF gets a whole batch of values as a pandas Series (not one value per call),
    # which is much faster than a plain Python UDF. It runs in Python worker processes next to
    # the executors, so the extractor is built lazily inside the worker, not on the driver.
    # Why a library and not a regex: "the last two labels" is wrong for bbc.co.uk or abc.net.au;
    # the Public Suffix List knows which endings are public suffixes.
    global _EXTRACTOR
    if _EXTRACTOR is None:
        import tldextract
        # suffix_list_urls=() -> never download the list; use the copy shipped with the package.
        _EXTRACTOR = tldextract.TLDExtract(suffix_list_urls=(), cache_dir=None)
    # Missing or empty host -> None; a host with no registered domain (e.g. an IP address) -> None.
    return hosts.map(lambda h: (_EXTRACTOR(h).registered_domain or None) if isinstance(h, str) and h else None)


def _unknown(code: str, label: str) -> Column:
    # "The row has a code, but the lookup had no label for it." A missing code is not "unknown".
    return F.col(code).isNotNull() & F.col(label).isNull()


def finalize(df: DataFrame) -> DataFrame:
    added = F.to_date("dateadded_ts")   # the day GDELT published the event
    # How many days after the event it was reported. GDELT keeps reporting old events, so this can
    # be large; G3/G4 in Gold are about exactly this lateness.
    df = df.withColumn("report_lag_days", F.datediff(added, F.col("event_date")))
    # Soft rules: (flag name, condition that is TRUE when the flag applies).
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
        # Every CAMEO code has one fixed Goldstein score; the row should carry exactly that score.
        # 1e-6 tolerance: the values are decimals, so compare with a small margin, not with ==.
        ("goldstein_mismatch", F.abs(F.col("goldstein_scale") - F.col("_ref_goldstein")) > 1e-6),
        ("quad_root_mismatch", F.col("quad_class") != F.col("_expected_quad")),
        # Counting logic: each article has >= 1 mention, and each source has >= 1 article.
        ("coverage_inconsistent", ~((F.col("num_sources") <= F.col("num_articles"))
                                    & (F.col("num_articles") <= F.col("num_mentions")))),
        ("event_date_future", F.col("event_date") > added),        # happened after it was reported?
        ("event_date_far_past", F.col("report_lag_days") > 365),   # reported more than a year later
        ("geo_out_of_range", F.col("_actor1_geo_out_of_range") | F.col("_actor2_geo_out_of_range")
         | F.col("_action_geo_out_of_range")),
    ]
    # Host part of the URL, lowercased, without a leading "www.":
    # "https://www.BBC.co.uk/news/x" -> "bbc.co.uk". parse_url returns null for an unparsable URL.
    host = F.regexp_replace(F.lower(F.expr("parse_url(source_url, 'HOST')")), r"^www\.", "")
    df = (df
          .withColumn("dq_flags", _array_of(soft))   # e.g. [] or ["unknown_actor_type", "coverage_inconsistent"]
          # Boolean shortcuts so dashboards and Gold can count with count_if(...) instead of
          # repeating the logic.
          .withColumn("is_late", F.col("report_lag_days") > LATE_THRESHOLD_DAYS)
          .withColumn("is_conflict", F.col("quad_class").isin(3, 4))     # verbal or material conflict
          .withColumn("is_material", F.col("quad_class").isin(2, 4))     # material coop or conflict
          .withColumn("is_dyadic", F.col("actor1_code").isNotNull() & F.col("actor2_code").isNotNull())
          .withColumn("is_cross_border", F.col("actor1_country_code").isNotNull()
                      & F.col("actor2_country_code").isNotNull()
                      & (F.col("actor1_country_code") != F.col("actor2_country_code")))
          # Three buckets around 0 (D5). Null tone -> null category, not "neutral".
          .withColumn("tone_category", F.when(F.col("avg_tone") < TONE_NEGATIVE, "negative")
                      .when(F.col("avg_tone") > TONE_POSITIVE, "positive")
                      .when(F.col("avg_tone").isNotNull(), "neutral"))
          .withColumn("source_domain", host)
          .withColumn("registered_domain", registered_domain(F.col("source_domain")))
          .withColumn("_silver_processed_at", F.current_timestamp()))   # Spark processing time

    # The final schema, in a fixed order. Selecting an explicit list also drops the temporary
    # helper columns (_ref_goldstein, _expected_quad, _<group>_out_of_range).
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
    # Deduplication runs after typing (it needs dateadded_ts as a timestamp) and before the
    # joins (so duplicates are not enriched for nothing).
    if rows.isStreaming:
        # State keeps each ID for `dedup_watermark` of event time, then forgets it (bounded state).
        # How it works per micro-batch:
        #   - watermark = latest dateadded_ts seen so far - 1 day (updated after each micro-batch)
        #   - the first row with a given global_event_id is kept and its ID stored in the state
        #     store (RocksDB, spark-defaults.conf); later rows with that ID are dropped
        #   - IDs older than the watermark are removed from state, so memory does not grow with
        #     the whole dataset; rows older than the watermark are dropped as late
        # Result: a file re-sent within 1 day of GDELT time is deduplicated by the state; one
        # re-sent later is dropped as late. Either way silver.events gets each event once.
        deduped = (rows.withWatermark("dateadded_ts", dedup_watermark)
                   .dropDuplicatesWithinWatermark(["global_event_id"]))
    else:
        # Spark 3.5 rejects dropDuplicatesWithinWatermark on batch DataFrames (tests, ad-hoc runs).
        deduped = rows.dropDuplicates(["global_event_id"])
    return finalize(enrich(deduped, refs))


def event_locations(events: DataFrame) -> DataFrame:
    """Unpivot the three location groups into one row per (event, role); empty locations dropped."""
    # stack(3, a1, b1, ..., a2, b2, ..., a3, b3, ...) turns 3 groups of columns that sit side by
    # side in one row into 3 rows. Here, for each event:
    #   ('actor1', actor1_geo_type, actor1_geo_country_fips, ...)
    #   ('actor2', actor2_geo_type, ...)
    #   ('action', action_geo_type, ...)
    parts = []
    for g, role in (("actor1_geo", "actor1"), ("actor2_geo", "actor2"), ("action_geo", "action")):
        parts += [f"'{role}'", f"{g}_type", f"{g}_country_fips", f"{g}_country_iso3", f"{g}_adm1_code",
                  f"{g}_lat", f"{g}_lon", f"{g}_feature_id"]
    stacked = events.select(
        "global_event_id", "dateadded_ts", "quad_class", "is_conflict",
        F.expr(f"stack(3, {', '.join(parts)}) AS (role, geo_type, country_fips, country_iso3, "
               "adm1_code, lat, lon, feature_id)"))
    # typed() nulls a whole group when GDELT found no location, so geo_type null = no location.
    # quad_class and is_conflict are copied in so map queries need no join back to silver.events.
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
        # cache() is lazy; count() reads the table now, so it is in memory before the first
        # micro-batch (and the log shows how many rows each lookup has).
        log.info("cached %s: %d rows", table, refs[name].count())
    return refs


def start_query(name: str, df: DataFrame, table: str, partitioned_by: list[Column],
                args: argparse.Namespace, spark: SparkSession) -> StreamingQuery:
    # Create the Iceberg table from the DataFrame's schema on first run, then start a streaming
    # write to it. `name` is also the checkpoint folder name: keep it stable, or the query starts
    # again from the beginning of Bronze.
    ensure_table(spark, table, df, partitioned_by)
    return start_iceberg_append(name, df, table, args)


def main(argv: list[str] | None = None) -> int:
    ap = argparse.ArgumentParser(description=__doc__, formatter_class=argparse.RawDescriptionHelpFormatter)
    add_streaming_args(ap)   # --trigger, --available-now, --checkpoint-root (common.py)
    ap.add_argument("--max-rows", type=int, default=None,
                    help="cap Bronze rows per micro-batch (Iceberg streaming-max-rows-per-micro-batch)")
    ap.add_argument("--dedup-watermark", default=DEDUP_WATERMARK)
    args = ap.parse_args(argv)
    setup_logging()

    # The Iceberg catalog `lakehouse` (REST catalog + MinIO) comes from spark-defaults.conf in the
    # Spark image; nothing about the connection is set here.
    spark = SparkSession.builder.appName("gnip-silver").getOrCreate()
    spark.sparkContext.setLogLevel("WARN")
    spark.streams.addListener(ProgressLogger())   # one log line per micro-batch
    spark.sql(f"CREATE NAMESPACE IF NOT EXISTS {NAMESPACE}")
    refs = load_refs(spark)
    # Bronze creates its table when it first starts. If both jobs start together, wait for it
    # (up to 5 minutes) instead of failing.
    wait_for_tables(spark, [BRONZE_TABLE], producer="spark-bronze")

    def bronze_stream() -> DataFrame:
        # A new streaming read of Bronze each time it is called. readStream (not read): on every
        # trigger Spark asks Iceberg for snapshots committed since the position stored in the
        # query's checkpoint, and reads only the files those snapshots added.
        reader = spark.readStream.format("iceberg")
        if args.max_rows:
            reader = reader.option("streaming-max-rows-per-micro-batch", args.max_rows)
        return reader.load(BRONZE_TABLE)

    events = silver_events(bronze_stream(), refs, args.dedup_watermark)
    # Partitioning: by day of dateadded_ts (queries filter on time) and 16 hash buckets of the
    # event ID (spreads a day's rows over files; lookups by ID read one bucket).
    by_day_and_id = [F.days("dateadded_ts"), F.bucket(BUCKETS, "global_event_id")]
    # Three independent queries, each with its own Bronze read and its own checkpoint.
    queries = [
        start_query("silver_events", events, f"{NAMESPACE}.events", by_day_and_id, args, spark),
        # Quarantine is partitioned by _batch_ts: a quarantined row may have no readable DATEADDED.
        start_query("silver_events_quarantine", quarantine(bronze_stream()), f"{NAMESPACE}.events_quarantine",
                    [F.days("_batch_ts")], args, spark),
        # Builds the full silver_events pipeline again (its own dedup state) and unpivots it.
        # Same functions, so the result matches silver.events; the cost is doing the work twice.
        start_query("silver_event_locations", event_locations(silver_events(bronze_stream(), refs, args.dedup_watermark)),
                    f"{NAMESPACE}.event_locations", by_day_and_id, args, spark),
    ]
    log.info("started %d queries (%s)", len(queries), trigger_description(args))
    # Blocks here while the queries run. Live mode: if one query fails, the others are stopped
    # and the process exits 1, so Docker restarts the job (restart: unless-stopped).
    rc = await_queries(spark, queries, args.available_now)
    spark.stop()
    return rc


if __name__ == "__main__":
    sys.exit(main())
