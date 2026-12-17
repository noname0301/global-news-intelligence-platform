"""Demo snapshot and restore of the Iceberg tables (batch, run by the demo control panel,
deployment/k8s/demo). Only the Iceberg part: the panel also copies the Spark checkpoints, Kafka's
volume, the ClickHouse database and the producer's ledger, with the streaming jobs stopped.

    spark-submit demo_state.py snapshot   # tag every table's current snapshot as demo_cutoff
    spark-submit demo_state.py restore    # roll every table back to its tag, drop what came after

Snapshot: every table in the lakehouse namespaces (bronze, silver, gold, ref, analytics; not the
replay's gold_v*) gets the tag demo_cutoff on its current snapshot. A table that has no snapshot yet
first gets an empty append, so it can be tagged too. The table list is written to
s3a://gnip-lakehouse/demo-snapshot/iceberg (JSON).
Restore: each listed table is set back to its tagged snapshot (metadata only: seconds, whatever the
data volume), then the snapshots no longer in its history are expired, which deletes the files only
they referenced (the streamed demo data). Tables created after the snapshot are left alone.
"""
from __future__ import annotations

import argparse
import logging
import sys

from pyspark.sql import SparkSession

from streaming.common import setup_logging

log = logging.getLogger("demo_state")

TAG = "demo_cutoff"
MANIFEST = "s3a://gnip-lakehouse/demo-snapshot/iceberg"
CATALOG = "lakehouse"


def lakehouse_tables(spark: SparkSession, catalog: str = CATALOG) -> list[str]:
    """'namespace.table' for every table, except the replay's namespaces (gold_v2, ...)."""
    out = []
    for (ns,) in spark.sql(f"SHOW NAMESPACES IN {catalog}").collect():
        if ns.startswith("gold_v"):
            continue
        out += [f"{ns}.{r.tableName}" for r in spark.sql(f"SHOW TABLES IN {catalog}.{ns}").collect()]
    return sorted(out)


def current_snapshot(spark: SparkSession, table: str) -> int | None:
    rows = spark.sql(f"SELECT snapshot_id FROM {table}.refs WHERE name = 'main'").collect()
    return rows[0][0] if rows else None


def tag_table(spark: SparkSession, catalog: str, table: str, tag: str = TAG) -> int:
    """Tag the table's current snapshot (creating an empty one if it has none); returns its id."""
    full = f"{catalog}.{table}"
    if current_snapshot(spark, full) is None:
        spark.table(full).limit(0).writeTo(full).append()   # Iceberg commits a snapshot even without files
    spark.sql(f"ALTER TABLE {full} CREATE OR REPLACE TAG `{tag}`")
    return current_snapshot(spark, full)


def rollback_table(spark: SparkSession, catalog: str, table: str, tag: str = TAG) -> int:
    """Set the table back to its tag and expire the snapshots that are no longer in its history.
    Returns the number of snapshots expired."""
    full = f"{catalog}.{table}"
    tagged = spark.sql(f"SELECT snapshot_id FROM {full}.refs WHERE name = '{tag}'").collect()
    if not tagged:
        raise RuntimeError(f"{full} has no tag {tag}: take a snapshot first")
    sid = tagged[0][0]
    if current_snapshot(spark, full) != sid:
        spark.sql(f"CALL {catalog}.system.set_current_snapshot(table => '{table}', snapshot_id => {sid})")
    orphans = [r[0] for r in spark.sql(
        f"SELECT snapshot_id FROM {full}.snapshots WHERE snapshot_id NOT IN "
        f"(SELECT snapshot_id FROM {full}.history WHERE is_current_ancestor) "
        f"AND snapshot_id NOT IN (SELECT snapshot_id FROM {full}.refs)").collect()]
    if orphans:
        ids = ", ".join(str(i) for i in orphans)
        spark.sql(f"CALL {catalog}.system.expire_snapshots(table => '{table}', snapshot_ids => array({ids}))")
    return len(orphans)


def main(argv: list[str] | None = None) -> int:
    ap = argparse.ArgumentParser(description=__doc__, formatter_class=argparse.RawDescriptionHelpFormatter)
    ap.add_argument("command", choices=["snapshot", "restore"])
    args = ap.parse_args(argv)
    setup_logging()
    spark = SparkSession.builder.appName(f"gnip-demo-{args.command}").getOrCreate()
    spark.sparkContext.setLogLevel("WARN")

    if args.command == "snapshot":
        rows = []
        for t in lakehouse_tables(spark):
            sid = tag_table(spark, CATALOG, t)
            rows.append((t, sid))
            log.info("tagged %s at snapshot %s", t, sid)
        spark.createDataFrame(rows, "table STRING, snapshot_id BIGINT").coalesce(1) \
            .write.mode("overwrite").json(MANIFEST)
        log.info("demo snapshot: %d tables tagged %s", len(rows), TAG)
    else:
        tables = [r[0] for r in spark.read.json(MANIFEST).select("table").collect()]
        for t in sorted(tables):
            n = rollback_table(spark, CATALOG, t)
            log.info("restored %s (%d later snapshots expired)", t, n)
        log.info("demo restore: %d tables back at %s", len(tables), TAG)
    spark.stop()
    return 0


if __name__ == "__main__":
    sys.exit(main())
