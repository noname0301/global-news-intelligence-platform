"""A6 (join, pivot and plan study) tests (Spark image). The storage-partitioned join test runs on a
local Iceberg Hadoop catalog, so it proves the configuration removes the shuffle without the stack."""
from datetime import datetime

import pytest

pytest.importorskip("pyspark")

from pyspark.sql import functions as F  # noqa: E402

from analytics.a6_join_study import (JOIN_KEYS, NO_BROADCAST, ROOT_CODES, SERVED_STUDY_COLUMNS,  # noqa: E402
                                     SPJ_OFF, SPJ_ON, country_root_pivot, event_locations, executed_plan,
                                     plan_summary, served_study_rows, temp_conf)
from sample_rows import bronze, line  # noqa: E402
from streaming.silver_pipeline import silver_events  # noqa: E402


def test_country_root_pivot(spark):
    daily = spark.createDataFrame(
        [("USA", "01", 5), ("USA", "19", 2), ("USA", "01", 1), ("CHN", "01", 3), (None, "01", 9)],
        "country_iso3 STRING, event_root_code STRING, events BIGINT")
    rows = {r.country_iso3: r for r in country_root_pivot(daily).collect()}
    assert set(rows) == {"USA", "CHN"}                                    # no location: left out
    usa = rows["USA"]
    assert (usa.root_01, usa.root_19, usa.root_02, usa.events) == (6, 2, 0, 8)
    assert len([c for c in usa.asDict() if c.startswith("root_")]) == len(ROOT_CODES) == 20


def test_event_locations_unpivot(spark, refs):
    events = silver_events(bronze(spark, line()), refs)        # actor1 + action located, actor2 not
    rows = {r.role: r for r in event_locations(events).collect()}
    assert set(rows) == {"actor1", "action"}
    assert (rows["actor1"].country_iso3, rows["action"].country_iso3) == ("USA", "CHN")
    assert rows["action"].geo_type == 4 and rows["action"].global_event_id == 1281735147


def test_plan_summary():
    smj = ("SortMergeJoin [k#1], [k#2], Inner\n:- Sort\n:  +- Exchange hashpartitioning(k#1, 8)\n"
           "+- Sort\n   +- Exchange hashpartitioning(k#2, 8)")
    assert plan_summary(smj) == {"join_operators": "SortMergeJoin", "shuffle_exchanges": 2,
                                 "broadcast_exchanges": 0, "cached_scans": 0}
    bhj = "BroadcastHashJoin [k#1], [k#2]\n+- BroadcastExchange HashedRelationBroadcastMode\n+- InMemoryTableScan"
    s = plan_summary(bhj)
    assert (s["join_operators"], s["shuffle_exchanges"], s["broadcast_exchanges"], s["cached_scans"]) == \
        ("BroadcastHashJoin", 0, 1, 1)


def test_storage_partitioned_join_removes_the_shuffle(spark, iceberg):
    """Two tables with silver.events' layout (days + bucket on the join keys): with the SPJ settings
    the sort-merge join has no Exchange; without them both sides are shuffled."""
    layout = "PARTITIONED BY (days(dateadded_ts), bucket(4, global_event_id))"
    for t in ("ev", "loc"):
        spark.sql(f"CREATE TABLE {iceberg}.a6.{t} (global_event_id BIGINT, dateadded_ts TIMESTAMP, x STRING) "
                  f"USING iceberg {layout}")
    rows = [(i, datetime(2026, 1, 1 + i % 2), f"v{i}") for i in range(40)]
    df = spark.createDataFrame(rows, "global_event_id BIGINT, dateadded_ts TIMESTAMP, x STRING")
    for t in ("ev", "loc"):
        df.writeTo(f"{iceberg}.a6.{t}").append()

    join = lambda: spark.table(f"{iceberg}.a6.ev").join(spark.table(f"{iceberg}.a6.loc"), JOIN_KEYS)
    with temp_conf(spark, {"spark.sql.adaptive.enabled": "false", **NO_BROADCAST, **SPJ_ON}):
        on = plan_summary(executed_plan(join()))
        assert join().count() == 40
    with temp_conf(spark, {"spark.sql.adaptive.enabled": "false", **NO_BROADCAST, **SPJ_OFF}):
        off = plan_summary(executed_plan(join()))
    assert on["join_operators"] == "SortMergeJoin" and on["shuffle_exchanges"] == 0
    assert off["join_operators"] == "SortMergeJoin" and off["shuffle_exchanges"] == 2


def test_served_study_rows_keep_integer_columns():
    """ClickHouse copy: table column order, and files_planned / files_total stay integers when some
    experiments have no value (pandas would otherwise turn the column into floats)."""
    base = {c: None for c in SERVED_STUDY_COLUMNS}
    rows = [{**base, "experiment": "scan_one_day", "files_planned": 16, "files_total": 160},
            {**base, "experiment": "broadcast_join"}]
    pdf = served_study_rows(rows)
    assert list(pdf.columns) == SERVED_STUDY_COLUMNS
    assert str(pdf["files_planned"].dtype) == "Int64"
    assert pdf["files_planned"].tolist()[0] == 16 and pdf["files_planned"].isna().tolist() == [False, True]
