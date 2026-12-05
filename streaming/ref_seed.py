"""Reference seed job (batch, one-off): data/lookups/*.txt -> lakehouse.ref.* Iceberg tables.

    docker compose run --rm spark-ref-seed

Static reference data, not part of the event stream, so a batch job is fine under the Kappa
rules. All parsing, fixes and assertions live in streaming/reference/lookups.py; this job only
writes the result. Each table is replaced atomically (createOrReplace), and Iceberg keeps the
previous snapshot, so a bad seed can be rolled back.

Streaming jobs read the ref tables when they start: restart Silver after re-seeding.
"""
from __future__ import annotations

import argparse
import logging
import sys
from pathlib import Path

from pyspark.sql import SparkSession
from pyspark.sql.types import (BooleanType, DoubleType, IntegerType, StringType, StructField,
                               StructType)

from streaming.common import TABLE_PROPERTIES, setup_logging
from streaming.reference.lookups import build_all

log = logging.getLogger("ref_seed")
NAMESPACE = "lakehouse.ref"

S, I, D, B = StringType(), IntegerType(), DoubleType(), BooleanType()


def _schema(*fields: tuple[str, object]) -> StructType:
    return StructType([StructField(name, t) for name, t in fields])


_CODE_LABEL = _schema(("code", S), ("label", S), ("is_ambiguous", B))
SCHEMAS = {
    "cameo_event_codes": _schema(("code", S), ("level", S), ("label", S), ("is_ambiguous", B),
                                 ("goldstein_scale", D), ("root_code", S), ("base_code", S), ("quad_class", I)),
    "quad_classes": _schema(("quad_class", I), ("label", S), ("is_conflict", B), ("is_material", B)),
    "eventroot_quadclass": _schema(("root_code", S), ("quad_class", I)),
    "cameo_countries": _schema(("code", S), ("label", S), ("is_ambiguous", B), ("kind", S), ("iso3", S)),
    "cameo_actor_types": _CODE_LABEL,
    "cameo_known_groups": _CODE_LABEL,
    "cameo_ethnic": _CODE_LABEL,
    "cameo_religions": _CODE_LABEL,
    "fips_countries": _schema(("fips", S), ("name", S), ("iso2", S), ("iso3", S), ("continent", S)),
    "iso_countries": _schema(("iso3", S), ("iso2", S), ("name", S), ("continent", S), ("continent_name", S)),
}


def main(argv: list[str] | None = None) -> int:
    ap = argparse.ArgumentParser(description=__doc__, formatter_class=argparse.RawDescriptionHelpFormatter)
    ap.add_argument("--lookup-dir", type=Path, default=Path("/opt/app/data/lookups"))
    args = ap.parse_args(argv)
    setup_logging()

    tables = build_all(args.lookup_dir)  # raises on any data problem, before anything is written
    if set(tables) != set(SCHEMAS):
        raise ValueError(f"schema/table mismatch: {sorted(set(tables) ^ set(SCHEMAS))}")

    spark = SparkSession.builder.appName("gnip-ref-seed").getOrCreate()
    spark.sparkContext.setLogLevel("WARN")
    spark.sql(f"CREATE NAMESPACE IF NOT EXISTS {NAMESPACE}")
    for name, rows in tables.items():
        df = spark.createDataFrame([tuple(r[f.name] for f in SCHEMAS[name].fields) for r in rows], SCHEMAS[name])
        writer = df.coalesce(1).writeTo(f"{NAMESPACE}.{name}").using("iceberg")
        for k, v in TABLE_PROPERTIES.items():
            writer = writer.tableProperty(k, v)
        writer.createOrReplace()
        log.info("wrote %s.%s: %d rows", NAMESPACE, name, len(rows))
    spark.stop()
    log.info("reference seed complete: %d tables", len(tables))
    return 0


if __name__ == "__main__":
    sys.exit(main())
