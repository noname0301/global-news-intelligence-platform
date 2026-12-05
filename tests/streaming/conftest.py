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


@pytest.fixture(scope="session")
def refs(spark):
    from streaming.ref_seed import SCHEMAS
    from streaming.reference.lookups import build_all
    tables = build_all(LOOKUPS)
    return {name: spark.createDataFrame([tuple(r[f.name] for f in SCHEMAS[name].fields) for r in rows],
                                        SCHEMAS[name])
            for name, rows in tables.items()}
