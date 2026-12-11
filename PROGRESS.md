# Progress: Global News Intelligence Platform

Last updated: 2026-12-11. This file describes the **current state**; the history of how it got here is in git. Design details: [docs/transformation_plan.md](docs/transformation_plan.md). Report and lessons learned: [docs/report.md](docs/report.md). How to run: [README.md](README.md).

**Scope:** GDELT 2.0 **Events**, English and translated feeds (Mentions and GKG are out of scope).

## Overview

| # | Stage | Status |
|---|---|---|
| 0 | Exploratory data analysis | ✅ Done ([eda/EDA_SUMMARY.md](eda/EDA_SUMMARY.md)) |
| 1 | Ingestion → Kafka | ✅ Done |
| 2 | MinIO + Iceberg REST catalog + Spark (Docker Compose) | ✅ Done |
| 3 | Bronze streaming job | ✅ Done |
| 4 | Reference data + Silver streaming job | ✅ Done |
| 5 | Gold (G1–G6) → ClickHouse → Superset | ✅ Done |
| 6 | Data download / 30 GB backfill | 🟡 Downloader done; 10 days downloaded (1,920 files, 1,524,281 events); backfill to ~16 months todo |
| 7 | Batch analytics (A1 join / pivot / plan study, A2 MLlib classifier) | ✅ Done; final numbers need the 10-day run |
| 8 | Kubernetes (Minikube) deployment | ⬜ Todo |
| 9 | Monitoring (Prometheus + Grafana) | ⬜ Todo |
| 10 | Demo and report | 🟡 Report drafted ([docs/report.md](docs/report.md)) |

---

## What is built

### Ingestion ([ingestion/](ingestion/))

- **Downloader** (`file_downloader.py`): batch timestamps → GDELT URLs; skips existing files, checks zip CRCs, writes `.part` then renames, logs GDELT's missing batches without failing.
- **Producer** (`ingestion_scheduler.py`, `file_parser.py`, `kafka_producer.py`, `pacing.py`): one Kafka message per GDELT line, keyed by `GlobalEventID`; envelope v2 `{v, feed, source_set, source_file, batch_ts, line_no, raw}`; structural checks only (field count, numeric ID, 14-digit `DATEADDED`, UTF-8), failures to `gdelt.dlq`; replay pacing (`--speed X` = GDELT time X× faster, `--rate N`, or unpaced); idempotent producer, zstd; a ledger (`state/ingestion_ledger.jsonl`) so a restart doesn't re-send finished files.
- **Topics** (`topics.py`): `gdelt.events.raw` (6 partitions, unlimited retention: the replayable log) and `gdelt.dlq` (1 partition, 14 days).

### Infrastructure ([compose.yaml](compose.yaml), [deployment/docker/](deployment/docker/))

Kafka (KRaft, single broker), MinIO, Iceberg REST catalog, Spark standalone master + 1 worker (6 cores / 6 GB), one container per streaming job (Bronze, Silver, Gold), ClickHouse, Superset (+ Postgres). Checkpoints on MinIO through S3A. Secrets only in `.env`; host ports bound to `127.0.0.1`.

**Pinned versions** (change only as a set):

| Component | Version |
|---|---|
| Spark | `apache/spark:3.5.9-scala2.12-java17-python3-ubuntu` |
| Iceberg Spark runtime + AWS bundle | 1.10.1 (`iceberg-spark-runtime-3.5_2.12`) |
| Iceberg REST catalog | `apache/iceberg-rest-fixture:1.10.1` |
| Kafka | `confluentinc/cp-kafka:8.4.1`; Spark Kafka source 3.5.9 with `kafka-clients` 3.4.1 |
| S3A (checkpoints) | `hadoop-aws` 3.3.4, `aws-java-sdk-bundle` 1.12.262 |
| Object storage | `pgsty/silo` / `pgsty/mc` `RELEASE.2026-10-26T00-00-00Z` (community build of MinIO) |
| Serving / dashboards | ClickHouse 26.8, Superset 6.1 |
| Python in the Spark image | pandas 2.2.3, pyarrow 17.0.0, tldextract 5.1.3 |

### Streaming layers ([streaming/](streaming/))

| Layer | Job | Output | Key points |
|---|---|---|---|
| Bronze | `bronze_pipeline.py` (1 query) | `bronze.events` (72 columns) | 61 GDELT fields as unchanged strings + 11 metadata columns; unparseable messages kept (`_parse_ok = false`); exactly-once from Kafka |
| Reference | `ref_seed.py` + `reference/lookups.py` (batch) | 6 `ref.*` tables | all fixes in code; fails before writing on any data problem |
| Silver | `silver_pipeline.py` (2 queries) | `silver.events` (83 columns), `silver.events_quarantine` | hard rules E01–E07 → quarantine; typing; deduplication within a 1-day watermark (RocksDB); 11 broadcast lookups; 10 soft `dq_flags`; derived columns; `registered_domain` pandas UDF |
| Gold | `gold_pipeline.py`, `gold_event_date.py`, `serving.py` (7 queries) | G1–G6 in `gold.*` + ClickHouse | update mode with `MERGE` (G1, G5); append (G2, G4, G6); `foreachBatch` + `MERGE` for any lateness (G3, with the pandas UDAF); every batch written to Iceberg and ClickHouse, retry-safe |

Gold tables: **G1** `events_15m` (15 min × country), **G2** `events_hourly_sliding` (1 h sliding every 15 min), **G3** `daily_by_event_date` (+ its log and `top_countries_daily`), **G4** `daily_by_event_date_wm` (1-day and 7-day watermarks), **G5** `dyads_daily` (country pairs per day), **G6** `data_quality_15m`. Columns and techniques: [transformation plan §5](docs/transformation_plan.md).

### Serving and dashboards ([storage/clickhouse/](storage/clickhouse/), [superset/](superset/))

- **ClickHouse:** one `ReplacingMergeTree` table per Gold table (newest version wins), `dim_country`, the analytics results, and `v_*` views (deduplicated, labelled; G1's view marks windows `provisional` / `final`). `clickhouse-init` reapplies the schema on every `up`. Users: `gnip_writer` (Spark: SELECT, INSERT) and `superset` (read-only).
- **Superset**, defined in code with stable IDs: *GDELT global news: live overview* (13 charts, 10-second refresh, a Period filter: latest hour / 24 hours / week / month / year of data, or all time) and *GNIP analytics: Spark study (A1) and conflict classifier (A2)* (3 tables, empty until the jobs have run).
- **Recovery:** `spark-serving-reload` copies Gold Iceberg → ClickHouse.

### Batch analytics ([analytics/](analytics/))

`docker compose run --rm spark-analytics a1|a2` (profile `jobs`). Results go to `lakehouse.analytics.*` and ClickHouse; every run is kept, keyed by `run_id`.

- **A1** join, pivot and plan study ([a1_join_study.py](analytics/a1_join_study.py)): `pivot` (country × CAMEO root code); unpivot (`stack`) of the three location groups; broadcast vs sort-merge vs storage-partitioned join; a multi-join; partition pruning; caching. Plans recorded with adaptive execution off.
- **A2** MLlib conflict classifier ([a2_conflict_classifier.py](analytics/a2_conflict_classifier.py)): `StringIndexer` → `OneHotEncoder` → `VectorAssembler` → `LogisticRegression` on event context; no label leakage; split by time; compared with the always-"no conflict" baseline.

### Tests

- **Host:** 35 tests (parser, pacing, lookup builders). `python -m pytest -q tests`
- **Spark image:** 58 tests (Bronze, Silver, Gold, sinks, A1, A2). `docker compose run --rm --no-deps spark-master python3 -m pytest -q /opt/app/tests/streaming`
- **End to end** ([scripts/e2e_test.ps1](scripts/e2e_test.ps1)): 48 checks from empty volumes, including restart, ledger re-run, full re-send, ClickHouse = Iceberg, and every chart's own query on both dashboards. `-Quick` runs 40 checks in about 2.5 minutes for development. Step timings are printed.

---

## Kappa rules (apply to every stage)

1. **One processing path.** Every hop Kafka → Bronze → Silver → Gold is a Spark Structured Streaming job. No scheduled batch job produces data the main dashboard uses.
2. **Same code for all data.** Backfill, demo replay and live data go through the same producer, topics and streaming jobs; only the pacing differs.
3. **The log is the source of truth.** The raw Kafka topic keeps the full history. If disk forces shorter retention for the backfill, replay from Bronze with a streaming read of the Iceberg table, never a batch rewrite.
4. **Reprocessing means replay.** To change logic, run the new version with a new checkpoint from the earliest offset into new tables, then switch serving.
5. **Event time is never rewritten.** `DATEADDED` drives windows and watermarks, so a replay gives the same results as live processing.
6. **Batch Spark is downstream only.** The analytics jobs (A1, A2) read the stream's output; they never compute the main dashboard's data.
7. **Bad data stays visible.** Structural rejects go to `gdelt.dlq`; content failures go to the Silver quarantine table; data-quality outcomes are counted in G6.

## Layer contract

```text
Kafka ──▶ Bronze ──▶ Silver ──▶ Gold ──▶ ClickHouse ──▶ Superset
      stream     stream     stream    foreachBatch
```

| Layer | Reads (as a stream) | Writes | Write mode |
|---|---|---|---|
| Bronze | Kafka `gdelt.events.raw` | `bronze.events` | append only |
| Silver | `bronze.events` (Iceberg snapshots) | `silver.events`, `silver.events_quarantine` | append only (an Iceberg streaming read rejects other changes) |
| Gold | Silver tables | `gold.*` and ClickHouse | append for closed windows; `MERGE` for update-mode tables and G3. Nothing streams from Gold |
| ClickHouse | Gold sinks | `gnip.*` | `ReplacingMergeTree`: retries and upserts never double-count |

- Gold never reads Bronze; cleaning and deduplication happen once, in Silver.
- Each streaming query has its own durable checkpoint on MinIO.
- **Two clocks, never mixed:** GDELT time (`Day`, `DATEADDED`) for windows and watermarks; wall-clock time (`_kafka_timestamp`, `_bronze_ingested_at`, `_silver_processed_at`, `_gold_processed_at`) for latency and operations.
- **Partitioning:** Bronze `days(_batch_ts)`; Silver `days(dateadded_ts)` + `bucket(16, global_event_id)`; Gold window tables `days(window_start)`, G5 `months(window_start)`, event-date tables `months(event_date)`.

---

## Measured results

**Latest end-to-end run** (2026-12-11, first 2 hours of `data/raw`: 16 files, both feeds): 48/48 checks in 4:43. Kafka = Bronze = 10,659; Silver 10,659 (0 quarantined); after a full re-send Bronze 21,318 and Silver unchanged. G1 10,659 events (7,215 in final windows = Silver in closed windows); G3 10,659; ClickHouse = Iceberg for every table; all dashboard charts return data.

**Last full run** (10 days, English feed only, before the translated feed was added): 979,990 events; Kafka = Bronze = Silver; Gold in closed windows = Silver; all checks passed.

**Late data, G3 vs G4** (10 days, English, paced replay):

| Event date | All reports (G3) | Kept, 1-day watermark | Kept, 7-day watermark |
|---|---|---|---|
| Dec 26–30 | 239–559 each | 0% | 100% |
| Dec 31 | 1,002 | 11.8% | 100% |
| Jan 1 | 63,259 | 98.4% (lost exactly its 1,003 late reports) | 100% |
| Jan 2 | 73,978 | 98.5% | 100% |
| Jan 3 | 70,584 | 99.0% | still open |

A watermark only moves between micro-batches, so these results depend on the replay pace; measure late data with a paced replay (`--speed 3600`). See report lesson 3. Read the numbers from the ClickHouse view `gnip.v_late_data_completeness` (not on the dashboard).

**Analytics on the 2-hour sample:** A1's plans are as designed (storage-partitioned join: 0 shuffles vs 2 for sort-merge; 25,379 identical rows for every join strategy). A2: accuracy 79.0% vs 78.4% baseline, AUC 0.690, conflict precision 52.6%, recall 28.3%. Rerun both on the 10-day data for the report.

## Spark 3.5 engine facts used in the design

- `pivot` and ranking window functions are rejected on streams (hence G1's conditional sums and G3's `foreachBatch`); unpivot, time windows (append and update), chained stateful operators and stream-static joins work.
- A pandas aggregate UDF works in a streaming aggregation, but not in the same `agg()` as native aggregates.
- `dropDuplicatesWithinWatermark` is rejected on batch DataFrames (tests fall back to `dropDuplicates`).
- `writeStream.foreachBatch(f).toTable(t)` silently ignores `f`; Gold uses `.start()` (a regression test covers it).
- Spark cannot drop a left join it doesn't need (it doesn't know the lookup keys are unique); check `explain()`.
- Iceberg's storage-partitioned join removes the shuffle when both tables share their partition layout and the join keys cover it.

---

## Open items and known limitations

- **Catalog:** the Iceberg REST reference server has no authentication; Apache Polaris is planned for the Kubernetes stage (Spark jobs unchanged; the catalog name `lakehouse` stays).
- **No Iceberg maintenance job:** snapshots and files replaced by `MERGE` accumulate; for long runs, expire them by hand (transformation plan §9).
- **DLQ messages stay in Kafka** (14 days) and don't reach the lakehouse.
- **The quarantine table is not deduplicated.**
- **Single broker, replication factor 1** in Compose; on Kubernetes, plan 3 brokers, replication 3, `min.insync.replicas=2`.
- **Changing a Gold or analytics column** needs a reset and replay (`docker compose down -v`); the ClickHouse schema has no migrations.
- **30 GB:** confirm whether it means unzipped text, zipped files or stored Parquet; unzipped text of both feeds ≈ 16 months.

## Next steps

1. Run the full 10 days of both feeds through the pipeline (`scripts/e2e_test.ps1 -Yes -Speed 3600 -TimeoutSec 3600`), then A1 (streaming jobs stopped) and A2 on that data; update the report's numbers.
2. Download and backfill ~16 months (watch disk).
3. Kubernetes (Minikube) with Apache Polaris.
4. Monitoring with Prometheus and Grafana (streaming progress: rows, watermark, state), including the data-quality counts of G6 (`gnip.v_data_quality_15m`: valid vs quarantined rows, flags, reasons), which are not on the Superset dashboard.
5. Demo: paced replay, a late batch, a re-send, and a reprocessing run (Kappa rule 4); finish the report.
