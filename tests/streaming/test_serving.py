"""Gold sink tests (Spark image): row conversion for ClickHouse and the once-only Iceberg append.
Iceberg runs on a local Hadoop catalog in a temp folder, so no Compose stack is needed.
ClickHouse itself is covered by the e2e test."""
import math
from datetime import datetime, timezone

import pytest

pytest.importorskip("pyspark")

import pandas as pd  # noqa: E402

from streaming.serving import (BATCH_ID_PROPERTY, QUERY_ID_PROPERTY, GoldSink,  # noqa: E402
                               MergeSink, iceberg_append_once, to_rows)


@pytest.fixture
def table(spark, iceberg):
    spark.sql(f"CREATE TABLE {iceberg}.gold.t (id BIGINT, k STRING) USING iceberg")
    return f"{iceberg}.gold.t"


def snapshots(spark, table):
    return [r.summary for r in spark.sql(f"SELECT summary FROM {table}.snapshots ORDER BY committed_at").collect()]


def test_to_rows_keys_timestamps_and_nulls():
    pdf = pd.DataFrame({
        "window_start": pd.to_datetime(["2026-01-01 00:00:00", "2026-01-01 00:15:00"]),   # naive = UTC
        "country_iso3": ["USA", None],
        "events": [3, 4],
        "avg_tone": [1.5, float("nan")],
    })
    rows = to_rows(pdf, ["country_iso3"])
    assert rows[0][0] == datetime(2026, 1, 1, tzinfo=timezone.utc)
    assert rows[1][1] == "" and rows[0][1] == "USA"            # NULL key -> ''
    assert rows[1][3] is None and not isinstance(rows[1][3], float)   # NaN -> None
    assert rows[0][2] == 3 and not (isinstance(rows[0][3], float) and math.isnan(rows[0][3]))


def test_iceberg_append_once_skips_a_retried_batch(spark, table):
    df = spark.createDataFrame([(1, "a"), (2, "b")], "id BIGINT, k STRING")
    assert iceberg_append_once(df, table, "q-1", 7) is True
    assert iceberg_append_once(df, table, "q-1", 7) is False        # same query + batch: retry
    assert spark.table(table).count() == 2
    s = snapshots(spark, table)[-1]
    assert (s[QUERY_ID_PROPERTY], s[BATCH_ID_PROPERTY]) == ("q-1", "7")
    assert iceberg_append_once(df, table, "q-2", 7) is True         # new checkpoint, new query id
    assert spark.table(table).count() == 4


def test_gold_sink_needs_a_streaming_query(spark, table):
    with pytest.raises(RuntimeError, match="foreachBatch"):
        GoldSink(table, None)(spark.createDataFrame([(1, "a")], "id BIGINT, k STRING"), 0)


def test_gold_sink_in_a_streaming_query_tags_snapshots(spark, table, tmp_path):
    before = spark.table(table).count()
    src = tmp_path / "in"
    src.mkdir()
    (src / "part-0.json").write_text('{"id": 10, "k": "x"}\n{"id": 11, "k": null}\n')
    q = (spark.readStream.schema("id BIGINT, k STRING").json(str(src))
         .writeStream.foreachBatch(GoldSink(table, None))
         .option("checkpointLocation", str(tmp_path / "ckpt")).trigger(availableNow=True).start())
    q.awaitTermination()
    assert spark.table(table).count() == before + 2
    s = snapshots(spark, table)[-1]
    assert s[QUERY_ID_PROPERTY] == str(q.id) and s[BATCH_ID_PROPERTY] == "0"


def test_gold_start_query_uses_the_sink(spark, iceberg, tmp_path):
    """Regression: writeStream.foreachBatch(...).toTable() silently replaces foreachBatch with a
    direct Iceberg sink; start_query must use start() so every Gold batch goes through GoldSink."""
    import argparse

    from pyspark.sql import functions as F

    from streaming.gold_pipeline import start_query
    src = tmp_path / "in"
    src.mkdir()
    (src / "part-0.json").write_text('{"window_start": "2026-01-01T00:00:00", "n": 1}\n')
    df = spark.readStream.schema("window_start TIMESTAMP, n BIGINT").json(str(src))
    args = argparse.Namespace(checkpoint_root=str(tmp_path / "ckpt"), available_now=True, trigger="1 second")
    q = start_query("t_gold", df, f"{iceberg}.gold.t_gold", [F.days("window_start")], args, spark, None)
    q.awaitTermination()
    s = snapshots(spark, f"{iceberg}.gold.t_gold")[-1]
    assert s.get(BATCH_ID_PROPERTY) == "0" and "spark.sql.streaming.epochId" not in s


def test_merge_sink_upserts_by_key_and_is_retry_safe(spark, iceberg):
    table = f"{iceberg}.gold.live"
    spark.sql(f"CREATE TABLE {table} (w STRING, c STRING, events BIGINT) USING iceberg")
    sink = MergeSink(table, ["w", "c"], None)
    schema = "w STRING, c STRING, events BIGINT"
    sink(spark.createDataFrame([("00:00", "USA", 2), ("00:00", None, 1)], schema), 0)
    batch1 = spark.createDataFrame([("00:00", "USA", 5), ("00:00", None, 3), ("00:15", "USA", 1)], schema)
    sink(batch1, 1)
    sink(batch1, 1)                                        # retry of the same batch: same result
    rows = {(r.w, r.c): r.events for r in spark.table(table).collect()}
    assert rows == {("00:00", "USA"): 5, ("00:00", None): 3, ("00:15", "USA"): 1}   # NULL key matched too


def test_update_mode_stream_through_merge_sink(spark, iceberg, tmp_path):
    """A real update-mode query over two micro-batches: the key changed in both batches is re-emitted
    and must end up as one row with the latest count (an append would leave two versions)."""
    table = f"{iceberg}.gold.live_stream"
    spark.sql(f"CREATE TABLE {table} (k STRING, n BIGINT) USING iceberg")
    src = tmp_path / "in"
    src.mkdir()
    (src / "part-0.json").write_text('{"k": "a"}\n{"k": "a"}\n{"k": "b"}\n')
    (src / "part-1.json").write_text('{"k": "a"}\n')
    counts = (spark.readStream.schema("k STRING").option("maxFilesPerTrigger", 1).json(str(src))
              .groupBy("k").count().withColumnRenamed("count", "n"))
    q = (counts.writeStream.outputMode("update").foreachBatch(MergeSink(table, ["k"], None))
         .option("checkpointLocation", str(tmp_path / "ckpt")).trigger(availableNow=True).start())
    q.awaitTermination()
    assert len([p for p in q.recentProgress if p["numInputRows"] > 0]) == 2   # "a" really was re-emitted
    assert {r.k: r.n for r in spark.table(table).collect()} == {"a": 3, "b": 1}
    assert spark.table(table).count() == 2
