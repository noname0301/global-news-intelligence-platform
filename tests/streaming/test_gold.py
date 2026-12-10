"""Gold transformation tests (Spark image). Batch DataFrames: windows and aggregates behave as
in streaming; watermarks are a no-op on batch data (closing windows is covered by the e2e test)."""
from datetime import datetime

import pytest

pytest.importorskip("pyspark")

from sample_rows import FIGHT, bronze, line  # noqa: E402
from streaming.aggregations import weighted_mean  # noqa: E402
from streaming.gold_pipeline import data_quality_15m, dyads_daily, events_15m, events_hourly_sliding  # noqa: E402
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
    assert r.conflict_events == 1 and r.articles == 40
    assert not {"conflict_share", "material_conflict_share", "avg_tone", "avg_goldstein", "mentions"} & set(r.asDict())


def test_weighted_tone_and_stability_use_articles(silver):
    r = rows_by(events_15m(silver), "window_start", "country_iso3")[(datetime(2026, 1, 1), "CHN")]
    assert r.weighted_tone == pytest.approx((-2.0 * 10 + -6.0 * 30) / 40)   # = -5.0, plain mean would be -4.0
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
    assert r.events == 3 and "conflict_share" not in r.asDict()                # share = 1/3, computed downstream


def test_dyads_daily_directed_cross_border_pairs(spark, refs):
    """G5: per publication day x actor-1 country -> actor-2 country (ISO3). Same-country events,
    region actors (no ISO3) and events with one actor missing are not country relations."""
    b = bronze(spark,
               line(GlobalEventID="1", NumArticles="10", AvgTone="-2.0"),                      # USA -> CHN
               line(GlobalEventID="2", NumArticles="30", AvgTone="-6.0", **FIGHT),             # USA -> CHN, fight
               line(GlobalEventID="3", Actor1CountryCode="CHN", Actor2CountryCode="USA"),     # reverse direction
               line(GlobalEventID="4", Actor2CountryCode="USA"),                              # USA -> USA: out
               line(GlobalEventID="5", Actor2CountryCode="EUR"),                              # region: out
               line(GlobalEventID="6", Actor2Code="", Actor2Name="", Actor2CountryCode=""),   # one actor: out
               line(GlobalEventID="7", DATEADDED="20260102000000"))                           # USA -> CHN, next day
    g = rows_by(dyads_daily(silver_events(b, refs)), "window_start", "actor1_iso3", "actor2_iso3")
    d1, d2 = datetime(2026, 1, 1), datetime(2026, 1, 2)
    assert set(g) == {(d1, "USA", "CHN"), (d1, "CHN", "USA"), (d2, "USA", "CHN")}
    r = g[(d1, "USA", "CHN")]
    assert r.window_end == d2
    assert (r.events, r.conflict_events, r.material_conflict_events, r.articles) == (2, 1, 1, 40)
    assert r.weighted_tone == pytest.approx((-2.0 * 10 + -6.0 * 30) / 40)
    assert r.stability_index == pytest.approx((7.0 * 10 + -10.0 * 30) / 40)
    assert g[(d1, "CHN", "USA")].events == 1 and g[(d2, "USA", "CHN")].events == 1
