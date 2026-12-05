"""G3 (MERGE by event date) and G4 (watermark on event date) tests (Spark image).
G3's sink runs against a local Iceberg Hadoop catalog; G4 runs as a real stream (file source,
several micro-batches) so the watermark actually drops late rows."""
from datetime import date

import pytest

pytest.importorskip("pyspark")

from sample_rows import FIGHT, bronze, line  # noqa: E402
from streaming.gold_event_date import (DailyByEventDateSink, daily_by_event_date_wm,  # noqa: E402
                                       daily_partials, top_countries, totals_from_log)
from streaming.silver_pipeline import silver_events  # noqa: E402

D1 = date(2025, 12, 31)   # VALID's Day


def silver(spark, refs, *lines):
    return silver_events(bronze(spark, *lines), refs)


def keyed(df):
    return {(r.event_date, r.country_iso3, r.event_root_code): r for r in df.collect()}


def test_partials_counts_and_udaf_tone(spark, refs):
    p = keyed(daily_partials(silver(spark, refs,
              line(GlobalEventID="1", NumArticles="10", AvgTone="-2.0"),
              line(GlobalEventID="2", NumArticles="30", AvgTone="-6.0", **FIGHT),
              line(GlobalEventID="3", ActionGeo_Type="0"))))                       # no action location
    a = p[(D1, "CHN", "08")]
    assert (a.events, a.conflict_events, a.tone_weight, a.weighted_tone) == (1, 0, 10, -2.0)
    b = p[(D1, "CHN", "19")]
    assert (b.events, b.conflict_events, b.material_conflict_events, b.goldstein_sum) == (1, 1, 1, -10.0)
    n = p[(D1, None, "08")]                                                     # NULL key kept, UDAF joined
    assert n.events == 1 and n.weighted_tone == pytest.approx(-0.86207961268171)


def test_totals_recombine_batches_exactly(spark, refs):
    rows = [line(GlobalEventID="1", NumArticles="10", AvgTone="-2.0"),
            line(GlobalEventID="2", NumArticles="30", AvgTone="1.0")]
    one_pass = keyed(totals_from_log(daily_partials(silver(spark, refs, *rows))))
    two_batches = keyed(totals_from_log(daily_partials(silver(spark, refs, rows[0]))
                                        .unionByName(daily_partials(silver(spark, refs, rows[1])))))
    k = (D1, "CHN", "08")
    assert two_batches[k].events == one_pass[k].events == 2
    assert two_batches[k].weighted_tone == pytest.approx(0.25) == one_pass[k].weighted_tone  # (-20+30)/40


def test_top_countries_rank_position_share(spark, refs):
    lines = [line(GlobalEventID=str(i), ActionGeo_CountryCode=c)
             for i, c in enumerate(["CH", "CH", "CH", "US", "US", "UK", "UK"])]
    top = top_countries(totals_from_log(daily_partials(silver(spark, refs, *lines))), n=2).collect()
    assert [(r.position, r.rank, r.country_iso3, r.events) for r in top] == [(1, 1, "CHN", 3), (2, 2, "GBR", 2)]
    assert top[0].share_of_day == pytest.approx(3 / 7)                       # USA tied at rank 2, position 3: cut


@pytest.fixture
def g3_tables(spark, refs, tmp_path):
    from pyspark.sql import functions as F

    from streaming.common import ensure_table
    spark.conf.set("spark.sql.catalog.g3cat", "org.apache.iceberg.spark.SparkCatalog")
    spark.conf.set("spark.sql.catalog.g3cat.type", "hadoop")
    spark.conf.set("spark.sql.catalog.g3cat.warehouse", f"file://{tmp_path}/wh")
    spark.conf.set("spark.sql.catalog.g3cat.cache-enabled", "false")
    names = ("g3cat.gold.log", "g3cat.gold.daily", "g3cat.gold.top")
    for n in names:
        spark.sql(f"DROP TABLE IF EXISTS {n}")
    sample = daily_partials(silver(spark, refs, line()).limit(0))          # schemas only
    by_month = [F.months("event_date")]
    ensure_table(spark, names[0], sample, by_month)
    ensure_table(spark, names[1], totals_from_log(sample), by_month)
    ensure_table(spark, names[2], top_countries(totals_from_log(sample)), by_month)
    spark.sparkContext.setLocalProperty("sql.streaming.queryId", "q-test")   # as inside foreachBatch
    yield names
    spark.sparkContext.setLocalProperty("sql.streaming.queryId", None)


def test_g3_sink_is_idempotent_and_late_reports_raise_old_days(spark, refs, g3_tables):
    log_t, daily_t, top_t = g3_tables
    sink = DailyByEventDateSink(log_t, daily_t, top_t, serving=None, top_n=3)
    b0 = silver(spark, refs, line(GlobalEventID="1"), line(GlobalEventID="2"),
                line(GlobalEventID="3", ActionGeo_Type="0"))                    # one with NULL country
    sink(b0, 0)
    sink(b0, 0)                                                                 # retry of the same batch
    assert spark.table(log_t).count() == 2                                     # (CHN, 08) + (NULL, 08)
    g3 = keyed(spark.table(daily_t))
    assert len(g3) == 2 and g3[(D1, "CHN", "08")].events == 2 and g3[(D1, None, "08")].events == 1

    # next batch: a late report about D1 (published a day later) + a new day's event
    b1 = silver(spark, refs, line(GlobalEventID="4", DATEADDED="20260102000000", ActionGeo_CountryCode="US"),
                line(GlobalEventID="5", Day="20260102", DATEADDED="20260102000000"))
    sink(b1, 1)
    g3 = keyed(spark.table(daily_t))
    assert g3[(D1, "CHN", "08")].events == 2 and g3[(D1, "USA", "08")].events == 1      # D1 grew
    assert g3[(date(2026, 1, 2), "CHN", "08")].events == 1
    top = sorted((r.event_date, r.position, r.country_iso3) for r in spark.table(top_t).collect())
    assert top == [(D1, 1, "CHN"), (D1, 2, "USA"), (date(2026, 1, 2), 1, "CHN")]


def test_g4_watermark_drops_late_rows_1d_but_not_7d(spark, refs, tmp_path):
    src = tmp_path / "silver"
    schema = silver(spark, refs, line()).schema

    def publish(*days):   # one Silver micro-batch of events with these event dates
        rows = [line(GlobalEventID=f"{d}{i}", Day=d, DATEADDED="20260110000000") for i, d in enumerate(days)]
        silver(spark, refs, *rows).write.mode("append").parquet(str(src))

    publish("20260105")
    queries = {}
    for days in (1, 7):
        df = daily_by_event_date_wm(spark.readStream.schema(schema).parquet(str(src)), days)
        queries[days] = (df.writeStream.format("memory").queryName(f"g4_{days}d").outputMode("append")
                         .option("checkpointLocation", str(tmp_path / f"ckpt{days}")).start())
    for q in queries.values():
        q.processAllAvailable()                     # watermark: 1d -> Jan 4, 7d -> Dec 29
    publish("20260102", "20260104")                 # Jan 2 is late for 1d (window ended Jan 3 <= Jan 4)
    for q in queries.values():
        q.processAllAvailable()
    publish("20260108")                             # 1d watermark -> Jan 7: closes Jan 4 and Jan 5
    for q in queries.values():
        q.processAllAvailable()
    dropped = {d: sum(s["numRowsDroppedByWatermark"] for p in q.recentProgress for s in p["stateOperators"])
               for d, q in queries.items()}
    out = {d: sorted((r.event_date, r.events) for r in spark.table(f"g4_{d}d").collect()) for d in queries}
    for q in queries.values():
        q.stop()
    assert dropped == {1: 1, 7: 0}
    assert out[1] == [(date(2026, 1, 4), 1), (date(2026, 1, 5), 1)]          # Jan 2 lost, closed days written
    assert out[7] == []                                                       # nothing closed yet: fresher vs complete
