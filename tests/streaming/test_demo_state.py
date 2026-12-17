"""Demo snapshot / restore of Iceberg tables (streaming/jobs/demo_state.py), and the Gold sink's
once-only append after a rollback (streaming/serving.py). Local Hadoop catalog: no Compose stack."""
import pytest

pytest.importorskip("pyspark")

from streaming.jobs.demo_state import lakehouse_tables, rollback_table, tag_table  # noqa: E402
from streaming.serving import iceberg_append_once  # noqa: E402


@pytest.fixture
def tables(spark, iceberg):
    spark.sql(f"CREATE TABLE {iceberg}.bronze.t (id BIGINT) USING iceberg")
    spark.sql(f"CREATE TABLE {iceberg}.gold.empty (id BIGINT) USING iceberg")
    spark.sql(f"CREATE TABLE {iceberg}.gold_v2.t (id BIGINT) USING iceberg")
    spark.sql(f"INSERT INTO {iceberg}.bronze.t VALUES (1), (2)")
    return iceberg


def test_lists_tables_except_the_replay(spark, tables):
    assert lakehouse_tables(spark, tables) == ["bronze.t", "gold.empty"]


def test_rollback_restores_the_tagged_rows_and_expires_later_snapshots(spark, tables):
    tag_table(spark, tables, "bronze.t")
    spark.sql(f"INSERT INTO {tables}.bronze.t VALUES (3)")
    spark.sql(f"INSERT INTO {tables}.bronze.t VALUES (4)")
    assert rollback_table(spark, tables, "bronze.t") == 2
    assert sorted(r[0] for r in spark.table(f"{tables}.bronze.t").collect()) == [1, 2]
    assert spark.sql(f"SELECT count(*) FROM {tables}.bronze.t.snapshots").first()[0] == 1
    # a second restore (nothing new since) changes nothing
    assert rollback_table(spark, tables, "bronze.t") == 0


def test_an_empty_table_can_be_tagged_and_restored(spark, tables):
    tag_table(spark, tables, "gold.empty")
    spark.sql(f"INSERT INTO {tables}.gold.empty VALUES (9)")
    rollback_table(spark, tables, "gold.empty")
    assert spark.table(f"{tables}.gold.empty").count() == 0


def test_gold_batch_is_written_again_after_a_rollback(spark, tables):
    df = spark.createDataFrame([(5,)], "id BIGINT")
    tag_table(spark, tables, "bronze.t")
    assert iceberg_append_once(df, f"{tables}.bronze.t", "q", 1) is True
    rollback_table(spark, tables, "bronze.t")
    # the restored stream re-runs batch 1: it must be written, not skipped as already committed
    assert iceberg_append_once(df, f"{tables}.bronze.t", "q", 1) is True
    assert iceberg_append_once(df, f"{tables}.bronze.t", "q", 1) is False
    assert spark.table(f"{tables}.bronze.t").count() == 3
