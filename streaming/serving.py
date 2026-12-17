"""Gold sink: each Gold micro-batch goes to Iceberg (system of record) and to ClickHouse (serving).

GoldSink is the foreachBatch function of every append-mode windowed Gold query (G2, G4, G6);
MergeSink upserts the update-mode queries (G1, G5); G3's sink (gold_event_date.py) reuses
iceberg_append_once and insert_served. Gold rows are computed once and
both stores get exactly the same rows. Nothing streams *from* Gold (Kappa rule in PROGRESS.md).

Retry safety (Spark may run a micro-batch again after a failure, with the same batch id):
- Iceberg: each append is tagged with snapshot properties gnip.query-id and gnip.batch-id. If a
  snapshot with the same pair exists, that batch was already committed and the append is skipped.
  The query id comes from the checkpoint, so it is stable across restarts; a new checkpoint gets a
  new id, so batch ids restarting at 0 are not confused with old ones.
- ClickHouse: ReplacingMergeTree keyed on the Gold grain; a second copy of a row replaces the first
  (storage/clickhouse/schema.sql).
Write order is Iceberg, then ClickHouse. If ClickHouse is down, the batch fails and is retried
when the job restarts, so the serving copy never misses a committed batch. Together these give
effectively-once results in both stores, not exactly-once delivery.
"""
from __future__ import annotations

import logging
import os
import threading
import time
from dataclasses import dataclass
from datetime import datetime, timezone

import pandas as pd
from pyspark.sql import DataFrame, SparkSession

log = logging.getLogger("serving")

QUERY_ID_PROPERTY = "gnip.query-id"
BATCH_ID_PROPERTY = "gnip.batch-id"
DIM_COUNTRY_SOURCE = "lakehouse.ref.iso_countries"   # copied to ClickHouse dim_country (sync_dimensions)


@dataclass(frozen=True)
class ServedTable:
    clickhouse: str                # table in the ClickHouse `gnip` database
    null_keys: tuple[str, ...]     # key columns whose NULL is stored as '' (sort keys aren't Nullable)
    date_column: str               # chunks the reload job (serving_reload.py) by day


# The one registry of Gold tables served by ClickHouse: used by the live sinks (GoldSink, MergeSink, G3's
# sink) and by the recovery reload. A new served Gold table is added here and in
# storage/clickhouse/schema.sql. Not served: G3's log and gold.top_countries_daily (no dashboard reads them).
SERVED_TABLES: dict[str, ServedTable] = {
    "lakehouse.gold.events_15m": ServedTable("events_15m", ("country_iso3",), "window_start"),
    "lakehouse.gold.events_hourly_sliding": ServedTable("events_hourly_sliding", ("country_iso3",), "window_start"),
    "lakehouse.gold.data_quality_15m": ServedTable("data_quality_15m", ("code",), "window_start"),
    "lakehouse.gold.daily_by_event_date": ServedTable("daily_by_event_date", ("country_iso3", "event_root_code"),
                                                      "event_date"),
    "lakehouse.gold.daily_by_event_date_wm": ServedTable("daily_by_event_date_wm", ("country_iso3",), "event_date"),
    "lakehouse.gold.dyads_daily": ServedTable("dyads_daily", (), "window_start"),   # keys never NULL (filtered)
}


def served(gold_table: str) -> ServedTable:
    if gold_table not in SERVED_TABLES:
        raise ValueError(f"no ClickHouse table registered for {gold_table} (SERVED_TABLES in serving.py)")
    return SERVED_TABLES[gold_table]


# ---------------------------------------------------------------------------
# ClickHouse
# ---------------------------------------------------------------------------

@dataclass(frozen=True)
class ClickHouseConfig:
    host: str
    port: int
    user: str
    password: str
    database: str

    @classmethod
    def from_env(cls) -> "ClickHouseConfig | None":
        """None when CLICKHOUSE_HOST is not set (Gold then writes Iceberg only)."""
        host = os.environ.get("CLICKHOUSE_HOST")
        if not host:
            return None
        return cls(host=host, port=int(os.environ.get("CLICKHOUSE_PORT", "8123")),
                   user=os.environ.get("CLICKHOUSE_USER", "gnip_writer"),
                   password=os.environ["CLICKHOUSE_PASSWORD"],
                   database=os.environ.get("CLICKHOUSE_DATABASE", "gnip"))


# One client per driver THREAD. Gold's streaming queries run their foreachBatch functions in parallel
# threads; a shared client means a shared ClickHouse session, and ClickHouse runs one query per session
# at a time ("Attempt to execute concurrent queries within the same session"): colliding inserts failed
# or waited for the session (micro-batches stalled for 2 hours on Kubernetes). Inserts need no session
# at all, and a request timeout turns a stuck request into a retry.
_local = threading.local()


def _clients() -> dict:
    if not hasattr(_local, "clients"):
        _local.clients = {}
    return _local.clients


def _client(cfg: ClickHouseConfig):
    import clickhouse_connect  # imported lazily: only the Gold driver needs it
    clients = _clients()
    if cfg not in clients:
        clients[cfg] = clickhouse_connect.get_client(
            host=cfg.host, port=cfg.port, username=cfg.user, password=cfg.password, database=cfg.database,
            autogenerate_session_id=False, send_receive_timeout=120)
    return clients[cfg]


def to_rows(pdf: pd.DataFrame, key_columns: list[str]) -> list[list]:
    """pandas (from Spark, session time zone UTC) -> rows for clickhouse-connect.
    NULL keys become ''; timestamps become timezone-aware UTC; NaN/NaT become None."""
    out = pdf.copy()
    for c in key_columns:
        out[c] = out[c].fillna("")
    for c in out.columns:
        if pd.api.types.is_datetime64_any_dtype(out[c]):
            s = out[c]
            out[c] = s.dt.tz_localize("UTC") if s.dt.tz is None else s.dt.tz_convert("UTC")
    out = out.astype(object).where(out.notna(), None)
    return [list(r) for r in out.itertuples(index=False, name=None)]


def insert_served(cfg: ClickHouseConfig, gold_table: str, pdf: pd.DataFrame) -> None:
    """Insert rows of a Gold table into its registered ClickHouse table."""
    t = served(gold_table)
    insert(cfg, t.clickhouse, pdf, list(t.null_keys))


def insert(cfg: ClickHouseConfig, table: str, pdf: pd.DataFrame, key_columns: list[str],
           retries: int = 4) -> None:
    rows = to_rows(pdf, key_columns)
    for attempt in range(1, retries + 1):
        try:
            _client(cfg).insert(table, rows, column_names=list(pdf.columns))
            return
        except Exception as e:  # network errors, server restarts: retry with a fresh client
            _clients().pop(cfg, None)
            if attempt == retries:
                raise
            log.warning("clickhouse insert into %s failed (attempt %d/%d): %s", table, attempt, retries, e)
            time.sleep(2 ** attempt)


def sync_dimensions(spark: SparkSession, cfg: ClickHouseConfig) -> None:
    """Copy the country dimension (reference data, not stream output) to ClickHouse."""
    if not spark.catalog.tableExists(DIM_COUNTRY_SOURCE):
        log.warning("%s missing: run spark-ref-seed; dashboards will show ISO3 codes only", DIM_COUNTRY_SOURCE)
        return
    pdf = spark.table(DIM_COUNTRY_SOURCE).toPandas()
    pdf["_loaded_at"] = datetime.now(timezone.utc).replace(tzinfo=None)
    insert(cfg, "dim_country", pdf, [])
    log.info("clickhouse dim_country: %d rows", len(pdf))


# ---------------------------------------------------------------------------
# Iceberg
# ---------------------------------------------------------------------------

def iceberg_append_once(batch_df: DataFrame, table: str, query_id: str, batch_id: int) -> bool:
    """Append unless this (query id, batch id) is already committed. True if it wrote.
    Only snapshots in the table's current lineage count: after a rollback (the demo's restore,
    streaming/jobs/demo_state.py) the discarded snapshots are no longer the table's data, and the
    re-run batches with the same ids must be written again."""
    spark = batch_df.sparkSession
    done = spark.sql(
        f"SELECT 1 FROM {table}.snapshots s JOIN {table}.history h ON s.snapshot_id = h.snapshot_id "
        f"WHERE h.is_current_ancestor AND s.summary['{QUERY_ID_PROPERTY}'] = '{query_id}' "
        f"AND s.summary['{BATCH_ID_PROPERTY}'] = '{batch_id}' LIMIT 1").count() > 0
    if done:
        log.warning("%s: batch %s of query %s already committed, skipping the Iceberg append",
                    table, batch_id, query_id)
        return False
    (batch_df.writeTo(table)
     .option(f"snapshot-property.{QUERY_ID_PROPERTY}", query_id)
     .option(f"snapshot-property.{BATCH_ID_PROPERTY}", str(batch_id))
     .append())
    return True


# ---------------------------------------------------------------------------
# foreachBatch function
# ---------------------------------------------------------------------------

class GoldSink:
    """foreachBatch(GoldSink(table, cfg)): Iceberg append (once), then ClickHouse insert."""

    def __init__(self, table: str, serving: ClickHouseConfig | None):
        self.table = table
        self.serving = serving
        if serving:
            served(table)   # fail at start-up, not at the first batch, if the table isn't registered

    def __call__(self, batch_df: DataFrame, batch_id: int) -> None:
        spark = batch_df.sparkSession
        query_id = spark.sparkContext.getLocalProperty("sql.streaming.queryId")
        if not query_id:
            raise RuntimeError("GoldSink must run inside a streaming foreachBatch")
        # The batch is used twice; persist so it is computed (and timestamped) once.
        batch_df = batch_df.persist()
        try:
            if batch_df.isEmpty():
                return
            iceberg_append_once(batch_df, self.table, query_id, batch_id)
            if self.serving:
                pdf = batch_df.toPandas()
                insert_served(self.serving, self.table, pdf)
                log.info("%s batch %s: %d rows -> Iceberg + ClickHouse", self.table, batch_id, len(pdf))
        finally:
            batch_df.unpersist()


class MergeSink:
    """foreachBatch for update-mode queries: MERGE (upsert) into Iceberg on `keys`, then ClickHouse.

    In update mode a micro-batch holds the latest values of every key that changed in it, and the
    same key comes again in later batches while it is still open (e.g. a window before the
    watermark closes it). An append would therefore pile up versions; MERGE keeps one row per key.
    Retry-safe: a retried batch sets the same values again (MERGE sets, never adds), and
    ClickHouse's ReplacingMergeTree keeps the newest version of each key."""

    def __init__(self, table: str, keys: list[str], serving: ClickHouseConfig | None):
        self.table, self.keys, self.serving = table, keys, serving
        self.view = "merge_src_" + table.replace(".", "_")
        if serving:
            served(table)   # fail at start-up, not at the first batch, if the table isn't registered

    def __call__(self, batch_df: DataFrame, batch_id: int) -> None:
        batch_df = batch_df.persist()   # used for MERGE and ClickHouse: compute (and timestamp) once
        try:
            if batch_df.isEmpty():
                return
            batch_df.createOrReplaceTempView(self.view)
            on = " AND ".join(f"t.{k} <=> s.{k}" for k in self.keys)   # <=>: keys may be NULL
            batch_df.sparkSession.sql(f"""
                MERGE INTO {self.table} t USING {self.view} s ON {on}
                WHEN MATCHED THEN UPDATE SET *
                WHEN NOT MATCHED THEN INSERT *""")
            if self.serving:
                pdf = batch_df.toPandas()
                insert_served(self.serving, self.table, pdf)
                log.info("%s batch %s: %d rows upserted -> Iceberg + ClickHouse", self.table, batch_id, len(pdf))
        finally:
            batch_df.unpersist()
