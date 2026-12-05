"""Gold transformation tests (Spark image). Batch DataFrames: windows and aggregates behave as
in streaming; watermarks are a no-op on batch data (closing windows is covered by the e2e test)."""
from datetime import datetime

import pytest

pytest.importorskip("pyspark")

from sample_rows import FIGHT, bronze, line  # noqa: E402
from streaming.aggregations import weighted_mean  # noqa: E402
from streaming.gold_pipeline import data_quality_15m, events_15m, events_hourly_sliding  # noqa: E402
from streaming.silver_pipeline import quarantine, silver_events  # noqa: E402


@pytest.fixture
def silver(spark, refs):
    b = bronze(spark,
               line(GlobalEventID="1", DATEADDED="20260101000000", NumArticles="10", AvgTone="-2.0"),
               line(GlobalEventID="2", DATEADDED="20260101000000", NumArticles="30", AvgTone="-6.0", **FIGHT),
               line(GlobalEventID="3", DATEADDED="20260101001500", NumArticles="5", AvgTone="1.0"),
               line(GlobalEventID="4", DATEADDED="20260101000000", ActionGeo_Type="0"))   # no location
    return silver_events(b, refs)


def rows_by(df, *keys):
    return {tuple(r[k] for k in keys): r for r in df.collect()}


def test_events_15m_windows_and_counts(silver):
    g = rows_by(events_15m(silver), "window_start", "country_iso3")
    w0, w1 = datetime(2026, 1, 1, 0, 0), datetime(2026, 1, 1, 0, 15)
    assert set(g) == {(w0, "CHN"), (w1, "CHN"), (w0, None)}       # events without location grouped as null
    r = g[(w0, "CHN")]
    assert r.window_end == w1
    assert (r.events, r.events_material_coop, r.events_material_conflict) == (2, 1, 1)
    assert (r.events_verbal_coop, r.events_verbal_conflict) == (0, 0)
    assert r.conflict_events == 1 and r.conflict_share == 0.5 and r.material_conflict_share == 0.5
    assert r.articles == 40


def test_weighted_tone_and_stability_use_articles(silver):
    r = rows_by(events_15m(silver), "window_start", "country_iso3")[(datetime(2026, 1, 1), "CHN")]
    assert r.avg_tone == pytest.approx(-4.0)                       # plain mean of -2 and -6
    assert r.weighted_tone == pytest.approx((-2.0 * 10 + -6.0 * 30) / 40)   # = -5.0
    assert r.avg_goldstein == pytest.approx((7.0 - 10.0) / 2)
    assert r.stability_index == pytest.approx((7.0 * 10 + -10.0 * 30) / 40)


def test_window_totals_equal_silver_count(silver):
    assert events_15m(silver).groupBy().sum("events").first()[0] == silver.count()


def test_data_quality_counts_valid_flags_and_quarantine(spark, refs):
    b = bronze(spark,
               line(GlobalEventID="1"),
               line(GlobalEventID="2", GoldsteinScale="5.0"),             # soft flag: goldstein_mismatch
               line(GlobalEventID="3", QuadClass="9"),                     # hard: E05
               "1\tonly\tthree",                                           # hard: E01 (envelope OK)
               raw_values=[b"{broken"])                                    # E01 without batch time
    dq = rows_by(data_quality_15m(silver_events(b, refs), quarantine(b)), "category", "code")
    assert dq[("valid", None)].rows == 2
    assert dq[("flag", "goldstein_mismatch")].rows == 1
    assert dq[("quarantined", None)].rows == 2                             # unreadable envelope left out
    assert dq[("reason", "E05_bad_quad_class")].rows == 1 and dq[("reason", "E01_unparsed")].rows == 1
    assert all(r.window_start == datetime(2026, 1, 1) for r in dq.values())
    assert quarantine(b).count() == 3                                       # ...but still quarantined


def test_weighted_mean_udaf(spark):
    df = spark.createDataFrame([("a", -2.0, 10), ("a", -6.0, 30), ("a", None, 5), ("b", 1.0, 0)],
                               "k string, tone double, articles int")
    r = {x.k: x.w for x in df.groupBy("k").agg(weighted_mean("tone", "articles").alias("w")).collect()}
    assert r["a"] == pytest.approx(-5.0) and r["b"] is None


def test_events_hourly_sliding_each_event_in_four_windows(silver):
    """1-hour windows every 15 minutes: events at 00:00 (2) and 00:15 (1) for CHN."""
    g = rows_by(events_hourly_sliding(silver), "window_start", "country_iso3")
    chn = {k[0].strftime("%H:%M"): r.events for k, r in g.items() if k[1] == "CHN"}
    assert chn == {"23:15": 2, "23:30": 3, "23:45": 3, "00:00": 3, "00:15": 1}
    assert sum(chn.values()) == 3 * 4                                  # every event in exactly 4 windows
    r = g[(datetime(2026, 1, 1, 0, 0), "CHN")]
    assert r.window_end == datetime(2026, 1, 1, 1, 0) and r.conflict_events == 1
    assert r.conflict_share == pytest.approx(1 / 3)
