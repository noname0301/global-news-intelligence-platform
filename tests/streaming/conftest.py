"""Shared fixtures for the Spark tests (run inside the Spark image).

One SparkSession for the whole test run (local mode, Spark's built-in catalog, so tests never
need the Compose stack), plus the real reference tables built from data/lookups.
pyspark is imported lazily, so on the host (no pyspark) the test modules are reported as skipped.
"""
from pathlib import Path

import pytest

LOOKUPS = Path(__file__).resolve().parents[2] / "data" / "lookups"


@pytest.fixture(scope="session")
def spark():
    from pyspark.sql import SparkSession
    s = (SparkSession.builder.master("local[1]").appName("gnip-tests")
         .config("spark.sql.session.timeZone", "UTC").config("spark.ui.enabled", "false")
         .config("spark.sql.defaultCatalog", "spark_catalog")   # never touch the Iceberg catalog
         .config("spark.sql.shuffle.partitions", "1").getOrCreate())
    yield s
    s.stop()


@pytest.fixture
def iceberg(spark, tmp_path):
    """A fresh local Iceberg catalog (Hadoop catalog in a temp folder) for one test; returns its
    name, e.g. f"{iceberg}.gold.t". No Compose stack needed."""
    name = f"ice_{tmp_path.name.replace('-', '_')}"
    prefix = f"spark.sql.catalog.{name}"
    spark.conf.set(prefix, "org.apache.iceberg.spark.SparkCatalog")
    spark.conf.set(f"{prefix}.type", "hadoop")
    spark.conf.set(f"{prefix}.warehouse", f"file://{tmp_path}/warehouse")
    # foreachBatch runs in a cloned session with its own catalog instance: without a table cache,
    # this session sees the sink's commits
    spark.conf.set(f"{prefix}.cache-enabled", "false")
    return name


@pytest.fixture(scope="session")
def refs(spark):
    from streaming.ref_seed import SCHEMAS
    from streaming.reference.lookups import build_all
    tables = build_all(LOOKUPS)
    return {name: spark.createDataFrame([tuple(r[f.name] for f in SCHEMAS[name].fields) for r in rows],
                                        SCHEMAS[name])
            for name, rows in tables.items()}
