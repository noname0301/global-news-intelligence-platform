# Progress Log: Global News Intelligence Platform

Last updated: 2026-12-10

> **Scope change (2026-12-05): Events only.** The Mentions dataset was dropped to simplify the project: mention raw files deleted, `gdelt.mentions.raw` topic and `bronze.mentions` table removed, code and tests updated, pipeline rebuilt from scratch (e2e 12/12 passed). Sections below that report earlier results keep their mention numbers as history and say so.

## Overview

| # | Stage | Status |
|---|---|---|
| 0 | Exploratory data analysis (EDA) of sample data | ✅ Done |
| 1 | Ingestion → Kafka (local files) | ✅ Done |
| 2 | MinIO + Iceberg REST catalog + Spark in Compose | ✅ Done |
| 3 | Spark Bronze job (Kafka → Iceberg) | ✅ Done |
| 4 | Spark Silver job (clean, validate, deduplicate, lookups) | ✅ Done |
| 5 | Gold aggregates → ClickHouse → Superset | 🟡 G1 (update mode), G2, G3, G4, G5, G8 → ClickHouse → Superset done; G6 optional, G7 dropped |
| 6 | GDELT download / backfill mode (30 GB) | 🟡 Downloader done (10 days fetched, English + translated, 1,920 files); full backfill todo |
| 7 | Advanced Spark: analytics jobs A6 (pivot/unpivot, joins, plans), A2 (MLlib) | ✅ Done; report numbers need the 10-day run (A1, A3, A5, A8 dropped 2026-12-10; A4, A7 dropped 2026-12-11) |
| 8 | Kubernetes (Minikube) deployment | ⬜ Todo |
| 9 | Monitoring (Prometheus + Grafana), tests, performance | ⬜ Todo |
| 10 | Demo replay, live producer controls, reprocessing demo (Kappa rule 4) and report | ⬜ Todo |

Approach: build the whole pipeline end to end on Docker Compose with the sample batch first, then add data volume, features and the Kubernetes deployment.

---

## 0. EDA (done; redone 2026-12-08 on the full dataset, Events only)

- **Files:** [eda/eda_gdelt.py](eda/eda_gdelt.py), [eda/eda_output.txt](eda/eda_output.txt), [eda/EDA_SUMMARY.md](eda/EDA_SUMMARY.md). The script runs in about 1 minute inside the Spark image (pandas + pyarrow).
- **Data:** all of `data/raw`: 960 batches × **English + translated** feeds (2026-01-01 → 01-10, no gaps), 1,524,281 events (35.7% translated). The first EDA (one batch, Events + Mentions) is in the git history; Mentions are out of scope.
- **Main findings:**
  - Clean source: 61 fields on every line, `GlobalEventID` unique across all files, no duplicate content, `DATEADDED` = file stamp. Duplicates come only from replay.
  - Volume: ~152k events/day with both feeds (98k English + 54k translated), 2.1× daily cycle. ~400 bytes per event unzipped: **30 GB of unzipped text ≈ 16 months** of GDELT (both feeds; ~2 years English only).
  - The two feeds share **no `GlobalEventID`** and no article, so deduplication on the ID is safe for both. The translated feed supplies 75-91% of events for countries such as Brazil, Argentina, Indonesia and Sweden.
  - `DATEADDED` is the streaming event time. `Day` is late for ~2% of events (up to 10 years), and GDELT rounds vague past dates to exactly one month or one year earlier (97% of reports > 31 days late).
  - Actor countries are CAMEO alpha-3; geo countries are FIPS 10-4 (not ISO). `EventCode` must stay a string (70% leading zeros). Goldstein and QuadClass are fully determined by the codes.
  - Codes missing from GDELT's lookup files: `106`, `SSD`, `RB`, `OC`, `YI`, all handled as supplements.
- **Differences from the codebook:** `Geo_Type = 0` exists (no location; 2.7% of action locations); `Geo_FeatureID` is a string (39% non-numeric); `NumMentions` ≈ `NumArticles` (98% equal).
- The summary also maps the findings to Gold metrics, the Spark requirements and the Silver validation rules.

## 1. Ingestion → Kafka (done)

**Built:**
- [compose.yaml](compose.yaml): single-node Kafka (KRaft mode).
  - Pinned to `confluentinc/cp-kafka:8.4.1` with a valid cluster ID.
  - Two listeners: `127.0.0.1:9092` for the host, `kafka:29092` for other containers.
  - Automatic topic creation is off. Health check enabled.
- [ingestion/](ingestion/): `file_parser.py`, `kafka_producer.py`, `topics.py`, `ingestion_scheduler.py`, `config.py`.
- [tests/](tests/): 27 unit tests (file parser and pacing), all passing.
- `requirements.txt` / `requirements-dev.txt`, [README.md](README.md), `.gitignore` additions (`state/`, `checkpoints/`, `.env`, `.pytest_cache/`).

**Verified against the running Kafka:**
- `gdelt.events.raw` holds 1,562 messages across 6 partitions, matching the source file exactly. (A mentions topic was also verified at the time; removed in the scope change.)
- `gdelt.dlq` is empty for the sample. A deliberately malformed test line went to the DLQ with its line number and error.
- A re-run skips files that were already published, using the ledger.
- A client inside Docker can consume through `kafka:29092`, the address Spark will use.

**Design decisions:**

| Topic | Decision |
|---|---|
| Message value | JSON envelope `{v, feed, source_set, source_file, batch_ts, line_no, raw}` (envelope v2; v1 also had `ingest_ts`, removed 2026-12-10 because Kafka's own timestamp records the send time). `raw` is the original line, unchanged. Spark parses it with the explicit schema. |
| Message key | `GlobalEventID` in the raw topic `gdelt.events.raw`, so all records for an event stay in order within one partition. |
| Validation in ingestion | Structural only: field count, `GlobalEventID`, 14-digit timestamps, UTF-8. Content checks belong to Silver. |
| DLQ | `gdelt.dlq`, 1 partition, 14-day retention. Rejected lines carry an `error` field. |
| Partitions | 6 for the raw topic, matching the planned Spark parallelism. The count can be raised later but never lowered. |
| Retention | Unlimited for the raw topics in development, so the full history can be replayed (Kappa). Revisit before the 30 GB backfill. |
| Delivery | At-least-once. Producer idempotence plus zstd compression. The ledger (`state/ingestion_ledger.jsonl`) lets a restart resume without re-sending. Spark deduplicates on `GlobalEventID`. |
| Replay pacing | A continuous stream, one record at a time ([ingestion/pacing.py](ingestion/pacing.py)). `--speed X` runs GDELT time X times faster, spreading each batch over 900/X seconds and keeping gaps where batches are missing. `--rate N` sends a steady N messages per second, catching up at most 0.25 s of lost time so Windows timer jitter doesn't lower the rate. With no flag, speed is unlimited (backfill). Event timestamps are never changed; GDELT time only advances in 15-minute steps, so event-time windows should be 15 minutes or longer. Verified against Kafka: speed 900× gave 3 batches in 3.2 s; rate 3,000 and 500 msg/s were accurate. |
| Schema registry | Not used. There is one producer and one consumer, the GDELT schema lives in Spark, and the envelope has its own version field `v`. Revisit if messages move to Avro or other consumers appear. |

## 2. MinIO + Iceberg REST catalog + Spark (done)

**Built:**
- [compose.yaml](compose.yaml): new services `minio`, `minio-init` (one-shot), `iceberg-rest`, `spark-master`, `spark-worker`. All host ports are bound to `127.0.0.1`.
- [deployment/docker/spark/](deployment/docker/spark/): Spark image with pinned libraries, each checked against its Maven SHA-1, plus `spark-defaults.conf` (catalog `lakehouse` is the default).
- [storage/minio/init-buckets.sh](storage/minio/init-buckets.sh): creates the `gnip-lakehouse` bucket and a least-privilege service account (`gnip-*` buckets only). Engines never use the MinIO root account.
- [streaming/jobs/smoke_test.py](streaming/jobs/smoke_test.py): end-to-end check (see below).
- `.env.example` (committed) and `.env` (gitignored, random secrets); `.gitattributes` forces LF line endings for scripts and configs.

**Pinned version set** (change only as a set):

| Component | Version |
|---|---|
| Spark base image | `apache/spark:3.5.9-scala2.12-java17-python3-ubuntu` |
| Iceberg Spark runtime + AWS bundle | 1.10.1 (`iceberg-spark-runtime-3.5_2.12`) |
| Iceberg REST catalog | `apache/iceberg-rest-fixture:1.10.1` |
| Kafka source | `spark-sql-kafka-0-10_2.12` 3.5.9, `kafka-clients` 3.4.1, `commons-pool2` 2.11.1, token provider 3.5.9 (from the connector's POM) |
| S3A for checkpoints | `hadoop-aws` 3.3.4 (matches Spark's Hadoop), `aws-java-sdk-bundle` 1.12.262 |
| Object storage | `pgsty/silo` / `pgsty/mc` `RELEASE.2026-10-26T00-00-00Z`. MinIO stopped publishing free community images in 2025; this is a community build of the same server, also used in the previous project. |

This is the same set the previous version of this project used successfully. `kafka-clients` 3.4.1 works with the Kafka 4.x broker (cp-kafka 8.4.1), as the smoke test confirmed.

**Verified** (smoke test, all checks passed):
- Spark created an Iceberg table partitioned by `days(ts)`, wrote and read back 3 rows, and produced one snapshot.
- The Parquet data files and metadata are in MinIO under `s3://gnip-lakehouse/warehouse/...`.
- A batch read of `gdelt.events.raw` returned 1,562 messages (zstd decompression works).
- A streaming read from Kafka with its checkpoint on `s3a://gnip-lakehouse/checkpoints/...` read 1,562 rows; a second run read 0, so the checkpoint is durable and resumable.
- After restarting `iceberg-rest`, the table was still there (the catalog database is kept on a volume).
- The service account can only see `gnip-*` buckets.
- The smoke data was removed afterwards, so the lake is empty.

**Design decisions:**

| Topic | Decision |
|---|---|
| Catalog | Iceberg REST reference server with a JDBC catalog on SQLite. The file `/tmp/iceberg_catalog.db` is on the named volume `iceberg-catalog`, so metadata survives restarts. Apache Polaris (or Postgres-backed JDBC) is a later option. |
| Checkpoints | On MinIO via S3A (`s3a://gnip-lakehouse/checkpoints/<job>`). Driver and executors share them (state stores are written by executors), and the same path works unchanged on Kubernetes without a shared ReadWriteMany volume. S3 rename is copy + delete, but a single-object copy is atomic and MinIO is strongly consistent; checked by the resume test. |
| Spark topology | Standalone master + 1 worker in Compose (2 cores / 2 GB at first; 6 cores / 6 GB since stage 4). The smoke test runs `spark-submit` in client mode from the master container. Each streaming job will get its own service, which maps to one driver pod per job on Kubernetes. |
| Credentials | Only in `.env`; S3FileIO and S3A read them from `AWS_*` environment variables. Nothing is stored in config files or images. |

**UIs:** Spark master http://localhost:8080, worker http://localhost:8081, driver http://localhost:4040 (while a job runs), MinIO console http://localhost:9001, catalog API http://localhost:8181/v1/config.

## 3. Bronze streaming job (done)

**Built:**
- [streaming/schemas/gdelt.py](streaming/schemas/gdelt.py): the 61 event column names and the Kafka envelope schema. The single source of column names for all Spark jobs.
- [streaming/bronze_pipeline.py](streaming/bronze_pipeline.py): one Spark application with one streaming query per feed (now only `bronze_events`), checkpoint at `s3a://gnip-lakehouse/checkpoints/bronze_events`. The parsing is a pure function, `to_bronze()`. A listener logs one progress line per micro-batch.
- `spark-bronze` Compose service: one driver per job, `spark.cores.max=1`, Spark UI at http://localhost:4041, `restart: unless-stopped`.
- [tests/streaming/test_bronze.py](tests/streaming/test_bronze.py): 7 tests run inside the Spark image (`docker compose run --rm --no-deps spark-master python3 -m pytest -q /opt/app/tests/streaming`); skipped on the host. The image now includes pytest and puts `pyspark` on the Python path.

**Bronze table** `lakehouse.bronze.events`:
- GDELT columns keep the source names and are all **STRING**, unchanged; empty stays `""`. The original line can be rebuilt exactly with `concat_ws('\t', …)` (tested).
- Metadata columns: `_parse_ok`, `_raw_unparsed`, `_envelope_version`, `_source_set`, `_source_file`, `_line_no`, `_batch_ts`, `_kafka_partition`, `_kafka_offset`, `_kafka_timestamp`, `_bronze_ingested_at`.
- A message that can't be parsed (bad JSON, wrong field count, feed mismatch) is **kept** with `_parse_ok = false` and the whole Kafka value in `_raw_unparsed`.
- Partitioned by `days(_batch_ts)`. Iceberg format v2, zstd Parquet, old metadata files cleaned up automatically (keeps 50).

**Controls** (command-line options): `--trigger "10 seconds"` (live), `--available-now` (process the backlog, then exit; for backfills), `--max-offsets N` (cap per micro-batch). A first run (no checkpoint) always starts from the earliest Kafka offset; `--starting-offsets` and `_kafka_topic` were removed 2026-12-10. Start and stop it with `docker compose up -d spark-bronze` / `docker compose stop spark-bronze`. While it's stopped, Kafka holds the backlog.

**Verified:**
- First run: exactly **1,562** events, all with `_parse_ok`. `EventCode` leading zeros kept. (Mentions, 2,104 rows, were also verified before the scope change.)
- **Restart:** the queries resumed with the same IDs from their checkpoints; no new batches, row counts and snapshots unchanged. So delivery from Kafka into Bronze is exactly-once.
- **Live arrival:** downloaded the next real batch, `20260101001500`, into `data/raw` (kept zipped, which also tested the zip path) and published it with `--speed 300` while the job ran. 1,045 events reached Bronze **about 4.6 s** after the producer read them. Kafka and Bronze agree: 2,607 events.
- MinIO: one Parquet file per micro-batch per partition. Compression about **5×** (1.06 MB of raw event text → 206 KB Parquet).

**End-to-end test:** [scripts/e2e_test.ps1](scripts/e2e_test.ps1), with [scripts/e2e_helpers.py](scripts/e2e_helpers.py) for the counting.
- What it does: reset (deletes the volumes), start the stack, create topics, start Bronze, produce `data/raw`, then check:
  - Kafka counts equal the expected counts, computed from `data/raw` with the producer's own parser;
  - Bronze counts equal the expected counts, with every row parsed;
  - the catalog lists the tables, and MinIO holds Parquet files, metadata and checkpoint commits;
  - a Bronze restart adds no rows;
  - a second producer run is fully skipped by the ledger.
- After the scope change (events only): **12/12 checks passed** (2,607 events, about 2 minutes). The first run, before the change, passed 14/14 including mentions.
- Extend it with Silver and Gold checks in later stages.

**Observations for later:**
- **Micro-batch duration is 8–10 s for 1–2k rows** on 1 core, close to the 10 s trigger. Fixed overhead dominates: the Iceberg commit plus catalog and S3 round trips, with two queries sharing one core. Before the 30 GB backfill, use `--available-now` with a large `--max-offsets`, give the job more cores, and measure throughput.
- **Small files:** each micro-batch writes a new file per partition. Plan Iceberg compaction (`rewrite_data_files`) and snapshot expiry as maintenance; this belongs in the Data Storage lesson.

## 4. Reference data + Silver streaming job (done)

Design: [docs/transformation_plan.md](docs/transformation_plan.md), **approved 2026-12-05** with defaults D1–D9.

**Built:**
- **Reference data:**
  - [streaming/reference/lookups.py](streaming/reference/lookups.py): pure-Python builders for the `ref.*` tables (9 at this stage; 6 since 2026-12-10). All lookup fixes are explicit in code; it fails on duplicate keys or unclassified country codes.
  - [streaming/ref_seed.py](streaming/ref_seed.py): one-off batch job writing `lakehouse.ref.*` (`docker compose run --rm spark-ref-seed`).
  - [data/lookups/SOURCES.md](data/lookups/SOURCES.md): provenance of each file and the corrections applied.
  - `GEONAMES.countryInfo.txt` added (D1, CC BY 4.0) for FIPS → ISO. 262 of 274 FIPS codes map; the 12 that don't are oceans, undersea features and disputed or uninhabited areas.
- **Silver:** [streaming/silver_pipeline.py](streaming/silver_pipeline.py). One application with 3 streaming queries at the time (2 since 2026-12-10), each reading `bronze.events` with its own checkpoint:
  - `silver.events`: hard rules E01–E07 (failures go to quarantine), typing, `dropDuplicatesWithinWatermark` (1 day, **RocksDB** state store with changelog checkpointing), 11 broadcast lookups on cached ref tables (12 before 2026-12-10), 10 soft `dq_flags`, derived columns, and the `registered_domain` pandas UDF (tldextract, offline suffix list). Partitioned `days(dateadded_ts)`, `bucket(16, global_event_id)`.
  - `silver.events_quarantine`: Bronze rows unchanged, plus `reasons`.
  - `silver.event_locations`: `stack` unpivot of the 3 location groups. **Removed 2026-12-10** (see "Silver simplification").
- [streaming/common.py](streaming/common.py): shared table creation, progress logging (now including watermark, state rows and rows dropped by watermark) and query supervision. Bronze was refactored to use it, with unchanged behaviour.
- **Infrastructure:**
  - Spark image: added pandas 2.2.3, pyarrow 17.0.0 and tldextract 5.1.3.
  - Lookups mounted into the Spark containers.
  - Services `spark-ref-seed` (profile `jobs`) and `spark-silver` (UI :4042).
  - Worker raised to 6 cores / 6 GB.
- **Tests:**
  - 7 lookup tests on the host;
  - 23 Silver tests in the Spark image (every hard rule, every soft flag, deduplication, enrichment, derived columns, unpivot; 22 since the unpivot test was removed on 2026-12-10). Spark tests now use the built-in catalog, so they don't need the stack running.
  - The e2e test was extended to 22 checks.

**Verified** (e2e, 22/22):
- Ref keys are unique.
- Silver holds **2,607** events with 0 quarantined, 0 unknown codes, and unique IDs. `event_locations` has 6,228 rows, matching the EDA's 6,228 location country codes.
- A restart changes nothing.
- **Re-sending all data** (`--force`): Bronze 5,214, **Silver still 2,607** (deduplication works).
- RocksDB state files are present in the checkpoint.
- The progress log shows the watermark trailing the newest event time by 1 day, 2,607 IDs in deduplication state, and 0 rows dropped by the watermark.

**Engine findings (Spark 3.5.9), useful for the report:**
- `pivot` and `rank()` are rejected on streams; unpivot, windows, chained stateful operators and stream-static joins work.
- **A pandas aggregate UDF does work inside streaming windowed aggregations**, which resolves the plan's open point.
- `dropDuplicatesWithinWatermark` is **rejected on batch DataFrames**, so batch input (tests) falls back to `dropDuplicates`.
- A pandas UDF must declare its return type as a type object, not a string, so the module can be imported without a SparkSession.

**Sample observations:**
- 39 late events (report lag > 1 day).
- Tone: 1,601 negative, 617 neutral, 389 positive.
- No `dq_flags`. The 15 New Year events are exactly 365 days old, just under the "> 365 days" flag.

---

## Kappa rules (apply to every stage)

1. **One processing path.** Every hop from Kafka → Bronze → Silver → Gold is a Spark Structured Streaming job. No scheduled batch job produces data the dashboards use; that would be a batch layer (Lambda).
2. **Same code for all data.** Backfill, demo replay and live data go through the same producer, topics and streaming jobs. Only the pacing differs.
3. **The log is the source of truth.** Raw Kafka topics keep the full history (unlimited retention in dev). If disk space forces shorter retention for the 30 GB backfill, replay from Bronze with a **streaming** read of the Iceberg table using the same job code, never a batch rewrite.
4. **Reprocessing means replay.** To change logic, deploy a new job version with a new consumer group and checkpoint, read from the earliest offset, and write to versioned tables (`silver_v2`, `gold_v2`). When it has caught up, switch ClickHouse and Superset to the new tables and retire the old version. This is planned as a demo item.
5. **Event time is never rewritten.** `DATEADDED` drives windows and watermarks, so a replay gives the same results as live processing.
6. **Batch Spark is downstream only.** MLlib training and ad-hoc analysis read Iceberg tables as consumers of the stream's output; they never compute the dashboard data. Scoring new events with a trained model runs inside the stream.
7. **Bad data stays visible.** Structural rejects go to `gdelt.dlq` (Kafka). Rows failing content checks go to a Silver quarantine table. Nothing is silently dropped.

## Layer contract

```text
Kafka ──▶ Bronze ──▶ Silver ──▶ Gold ──▶ ClickHouse ──▶ Superset
      stream     stream     stream     load
```

| Layer | Reads (as a stream) | Does | Writes | Write mode |
|---|---|---|---|---|
| **Bronze** | Kafka `gdelt.events.raw` | Parse `raw` with the explicit 61-column schema; keep the envelope fields (`source_file`, `line_no`, `batch_ts`) and add Kafka metadata (partition, offset, timestamp) and processing time. No cleaning. | `bronze.events` | **Append only** |
| **Silver** | Bronze Iceberg tables | Types, empty → null, validation rules (failures → `silver.*_quarantine`), deduplication with `dropDuplicatesWithinWatermark` (`GlobalEventID`), broadcast lookups (CAMEO, QuadClass, FIPS → ISO), derived columns | `silver.events`, `silver.events_quarantine` | **Append only**: deduplicate *before* writing, never `MERGE` (an Iceberg streaming read rejects changes other than appends) |
| **Gold** | Silver Iceberg tables (several Gold jobs may read the same Silver stream) | Windowed aggregates on `DATEADDED` (15 minutes or longer), daily totals by event date (`Day`), metrics (conflict share, stability index, weighted tone, …) | `gold.*` | Append for closed windows; **`MERGE` (upsert) allowed** for totals that late data can change. **No Gold table is the streaming source of another job.** Exception by design: G3 reads its own bookkeeping table `gold.daily_by_event_date_log` in batch, inside its `foreachBatch`. That log is G3's internal state (like a state store), written and read only by G3. |
| **ClickHouse** | Gold | Serving copy for dashboards | Tables keyed by (time, dimensions…) | `ReplacingMergeTree` / deterministic keys, so retries and upserts don't double-count |

**Rules:**
- Gold never reads Bronze. Cleaning and deduplication happen once, in Silver.
- Each streaming job has its own durable checkpoint (persistent volume / MinIO), which is never deleted between runs except for a deliberate reprocessing or demo reset.
- Timestamps kept as separate columns from Bronze onward: `DATEADDED` (event time), `Day` (event date), `_kafka_timestamp` (producer send time), processing time (Spark). Only `Day` and `DATEADDED` are GDELT time; the system times are wall-clock times of the replay run.
- Partitioning: Silver `days(dateadded_ts)` + `bucket(16, global_event_id)`; Gold window tables (G1, G2, G8) `days(window_start)`; Gold event-date tables (G3, its log, top-10, G4) `months(event_date)`. Never partition by actor or event ID directly.
- Latency budget: each hop adds its trigger interval plus the Iceberg commit (about 10 s each). Measure end-to-end latency and report it.

## Late-data scenarios (for the Silver and Gold design and the demo)

`DATEADDED` advances in fixed 15-minute steps; it is when GDELT recorded the event, in effect its arrival time. Real lateness comes from the other time dimensions in the data, and controlled lateness from the replay producer.

| # | Scenario | Source of lateness | Technique shown | Needs |
|---|---|---|---|---|
| 1 | Daily totals by event date (`Day`) with a 1-day vs 7-day watermark | **Natural:** reports about past events keep arriving (EDA: 98.3% same day, ~1% 1–7 days late, 1% a year late) | Watermark trade-off: completeness vs freshness vs state size, with measured % of rows dropped per watermark length | Multi-day data |
| 2 | Gold upsert (`MERGE` in `foreachBatch`) of totals by event date | Natural, as #1 | Accepting arbitrarily late data without streaming state; earlier days' totals keep rising | Multi-day data |
| ~~3~~ | ~~Events ⋈ mentions join~~ | **Dropped with the Mentions scope change** | — | — |
| 4 | Inject a batch 2 h late (producer holds it back, then publishes it) | **Controlled** | Rows dropped by a 30-min watermark vs kept by a 3-h watermark, side by side | Live producer controls |
| 5 | Resend a batch | **Controlled** | Deduplication within the watermark (`dropDuplicatesWithinWatermark`) | Live producer controls |
| ~~6~~ | ~~Publish mentions 1 h behind events~~ | **Dropped with the Mentions scope change** | — | — |

**Making it visible:**
- Spark reports the current `watermark` and `numRowsDroppedByWatermark` for each micro-batch. Show them in the Spark UI and Grafana.
- Compare output modes: `update` revises a window as late rows arrive; `append` writes a window once, after the watermark passes it.
- Silver marks rows whose `Day` is more than 1 day before `DATEADDED` with `is_late` (a column in `silver.events`), so late rows can be inspected and counted (G1 `late_events`, G3).

**Design implications:** Silver keeps `Day` and `DATEADDED` as proper date/timestamp columns. Gold has two kinds of table: closed windows on `DATEADDED` (append) and upserted totals by event date (`MERGE`).

## Decisions affecting later stages

- **30 GB data requirement** (from the course; not stated in `milestone_project_guidelines.md`). Measured uncompressed sizes per day (96 batches): about 50–165 MB for English events and about 30–35 MB for translated events, so **about 80–200 MB/day for Events only**. **Plan (Events only):** English + translated Events over roughly **5–12 months** to reach 30 GB; measure exact sizes from GDELT's master file lists before choosing the range. Confirm whether "30 GB" means raw, zipped or stored Parquet size.
- **Demo:** backfill the history through the same Kafka → Spark path before the presentation, then replay from a fixed cutoff at a variable rate. Keep the original GDELT timestamps, so windows and watermarks work at any replay speed. Prepare a reset script: Iceberg snapshot rollback, Kafka offsets and Spark checkpoint copy.
- **Live producer controls (planned with stages 9–10):** an HTTP control API inside the producer plus a simple web page with buttons.
  - Controls: pause/resume, set speed or rate (speed mode re-anchors its clock, so the GDELT timeline doesn't jump), burst (e.g. ×10 for 30 s, then back automatically), step one batch, inject a late batch (watermark demo), resend a batch (deduplication demo), and a status display (GDELT time, actual msg/s, mode).
  - The same server provides `/metrics` for Prometheus.
  - Reachable only through localhost or `kubectl port-forward`.
  - Inject and Resend bypass the ledger on purpose and are logged.
- **Fault tolerance:** keep 1 broker with replication factor 1 in Compose. In Kubernetes use 3 brokers, replication factor 3 and `min.insync.replicas=2`, and raise the internal topics' replication factor too. On Minikube everything runs on one node, so this protects against pod failures, not machine failures.

## Open items and known issues

- [ ] **Producer partitioner:** consider `"partitioner": "murmur2_random"` so keys map to the same partitions as Java Kafka clients do. The current default, `consistent_random` (CRC32), only matters if a Java producer is added.
- [x] **Version set for Spark, Scala, Iceberg runtime and S3 bundle:** pinned and verified in stage 2.
- [ ] **Iceberg catalog:** the Iceberg REST reference server (`iceberg-rest-fixture`) is in use for development. It has no authentication or access control. **Plan:** switch to Apache Polaris (with Postgres) in the Kubernetes stage and use its role-based access control for the Security & Governance lesson.
  - Spark jobs won't change, because the catalog name `lakehouse` stays the same; only the catalog settings in `spark-defaults.conf` and a bootstrap script are added.
  - Move tables by `register_table`, or by replaying from Kafka (the Kappa way).
  - With MinIO, either turn off Polaris's credential vending or configure MinIO's STS.
- [x] **NoSQL requirement:** the instructor accepted ClickHouse as the serving-layer database (confirmed 2026-12-10). The architecture document's open question (its last section) is answered.
- [x] **Data download:** GDELT has missing batches (seen while sampling). `ingestion/file_downloader.py` logs a 404 as a gap and keeps going (no gaps in 2026-01-01..10).

## 5. Gold, part 1: G1 + G8 (done)

**Built:**
- [streaming/gold_pipeline.py](streaming/gold_pipeline.py): one application, one streaming query per Gold table (except G3: one query writes its log, totals and top-10 tables; G4: one query per watermark, both into one table), append mode on closed windows, RocksDB state.
  - **G1 `gold.events_15m`:** 15-minute tumbling window on `dateadded_ts` × `country_iso3` (action location), watermark 30 min. Columns: event count; count per QuadClass (conditional sums, the streaming stand-in for `pivot`); conflict and late counts; conflict and material-conflict shares; articles; mentions; average tone; article-weighted tone; average Goldstein; stability index. (Shares, mentions and the plain averages were dropped on 2026-12-10, see section 5f.)
  - **G8 `gold.data_quality_15m`:** union of the `silver.events` and quarantine streams, counted per 15-minute window of `_batch_ts` × category (`valid`, `flag`, `quarantined`, `reason`) × code.
- `spark-gold` Compose service (2 cores, RocksDB, UI :4043).
- Shared Spark test fixtures in [tests/streaming/conftest.py](tests/streaming/conftest.py) and [tests/streaming/sample_rows.py](tests/streaming/sample_rows.py); 5 new Gold tests (35 Spark tests in total).
- e2e extended to **28 checks**.
- Three more real batches (00:30, 00:45, 01:00) added to `data/raw`, so the watermark passes the first windows. Without them G1 would correctly stay empty. Sample now: 5 batches, 5,596 events.

**Deviations from the plan, and why:**
- **G1 grain is window × country** (the plan listed window × country × QuadClass *and* per-QuadClass columns, which contradict each other). Per-QuadClass counts are columns, which keeps conflict share meaningful.
- **Weighted tone and stability index in G1 use a native Σ(v·w)/Σw expression.** Spark rejects a pandas aggregate UDF in the same `agg()` as native aggregates (`INVALID_PANDAS_UDF_PLACEMENT`). The `weighted_mean` pandas UDAF is kept and tested, for G3's `foreachBatch` and the analytics jobs, where it can be the only aggregate.
- **G8 leaves out quarantined messages whose envelope JSON is unreadable.** They have no GDELT batch time, and using Kafka arrival time instead would mix two clocks and push the watermark ahead. They remain in `silver.events_quarantine`.

**Verified** (e2e 28/28):
- G1 events = Silver events in closed windows: **2,607** (windows 00:00 and 00:15). The later windows stay open, as they should with a 30-minute watermark and data up to 01:00.
- Per-QuadClass columns add up; G8's valid rows = 2,607.
- RocksDB state files are in the Gold checkpoint, and the progress log shows the watermark at 00:30 with 150 open groups in state.
- Restart and a full re-send (`--force`) leave G1 and G8 unchanged.

**Data finding:** FIPS `RB` (an alternate code for Serbia) appears in batch 00:45 but not in `FIPS.country.txt`; the e2e test's "no unknown codes" check caught it. It's added as a documented supplement in `lookups.py` and `SOURCES.md`. Because Silver is append-only, the fix was applied by **replaying** the data with the corrected reference tables (Kappa reprocessing).

## 5b. Serving and visualization: ClickHouse + Superset (done)

**Built:**
- **Gold sink ([streaming/serving.py](streaming/serving.py)), option A "two sinks in the Gold job":** every Gold query uses `foreachBatch(GoldSink)`, which writes the micro-batch to the Gold Iceberg table, then to ClickHouse. Gold is computed once; nothing streams from Gold (Kappa rule kept).
  - Iceberg, once per batch: each append carries snapshot properties `gnip.query-id` + `gnip.batch-id`; a retried batch whose pair is already committed is skipped. The query id comes from the checkpoint, so it survives restarts.
  - ClickHouse: `ReplacingMergeTree(_gold_processed_at)` keyed on the Gold grain, so a retried or replayed row replaces the old one; dashboards read through `FINAL` views. NULL keys are stored as `''`.
  - If ClickHouse is down, the batch fails and is retried on restart, so the serving copy never misses a committed batch. The result is effectively-once in both stores, not end-to-end exactly-once.
- **ClickHouse 26.8** (`clickhouse` service, HTTP :8123): `storage/clickhouse/init` (replaced 2026-12-08 by the `clickhouse-init` service and [storage/clickhouse/init.sh](storage/clickhouse/init.sh), see Compose simplification) created the `gnip` database, `events_15m`, `data_quality_15m`, `dim_country`, the views `v_events_15m` (country names, continent, additive helpers for weighted means) and `v_data_quality_15m`, and two least-privilege users: `gnip_writer` (Spark) and the read-only `superset`.
- **Country dimension:** new reference table `ref.iso_countries` (GeoNames, 252 rows), copied to ClickHouse by the Gold job at start-up. A test checks that every ISO3 that Silver can produce has a row.
- **Superset 6.1** (`superset` :8088, `superset-db` Postgres 17, one-shot `superset-init` (merged into the single `superset` service on 2026-12-08)): [superset/build_bundle.py](superset/build_bundle.py) generates the import bundle (connection, 2 datasets with ratio-of-sums metrics, 10 charts, dashboard *GDELT global news: live overview*, 60 s auto-refresh). Stable UUIDs, so re-importing updates instead of duplicating. The dashboard is defined in code, not only in the UI.
- **Recovery job** `spark-serving-reload` (profile `jobs`): copies Gold Iceberg → ClickHouse, e.g. after losing the ClickHouse volume. It copies, computes nothing.
- **Downloader** [ingestion/file_downloader.py](ingestion/file_downloader.py): batch timestamps → URLs, skips existing files, checks zip CRCs, writes `.part` then renames, logs GDELT gaps (404) without failing. Used to fetch the rest of 2026-01-01 (92 files): `data/raw` is now 97 batches, **64,258 events**.
- Tests: 4 sink tests on a local Iceberg Hadoop catalog, plus a regression test for the `toTable` bug below (48 Spark tests); e2e extended to **35 checks**.

**Bugs and findings on the way:**
- `writeStream.foreachBatch(f).toTable(t)` silently ignores `f` and uses Iceberg's own streaming sink. Gold reached Iceberg but not ClickHouse; the first e2e run caught it. Fixed with `.start()`, plus a regression test.
- Two codes GDELT uses are missing from its CAMEO lookup files: country `SSD` (South Sudan, 78 events) and event code `106` "Demand withdrawal" (1 event). Added as documented supplements (`lookups.py`, `SOURCES.md`); the e2e "no unknown codes" check caught them.
- Superset "Events by country" failed with ClickHouse `ILLEGAL_AGGREGATION` (code 184). The metric `events` = `SUM(events)` became the alias `events`, and ClickHouse aliases apply to the whole query, so `SUM(conflict_events)/SUM(events)` turned into a nested aggregate. Fix: metric names never equal column names (`total_events`, `conflict_ratio`, …), enforced by a check in `build_bundle.py`.
- `superset import-dashboards` never overwrites existing datasets or charts, so the renamed metrics didn't reach the running Superset. [superset/import_assets.py](superset/import_assets.py) now uses Superset's assets importer, which overwrites everything, so the code is the source of truth. Charts have stable keys, so renaming one doesn't orphan the old chart.
- All 10 charts were checked in a headless browser (Playwright): no errors.
- One e2e run aborted because the whole Docker/WSL VM stalled for about 5 minutes (all containers paused, the producer timed out). There were no OOM kills; the producer correctly refused to mark the file as done. The rerun passed. Memory headroom is small (~12 of 15.5 GB used with the kind cluster running).

**Verified** (e2e 35/35, full day):
- Kafka = Bronze = Silver = 64,258.
- Gold G1 = Silver in closed windows = 62,272 events (4,510 rows).
- ClickHouse (FINAL) = Gold Iceberg row for row; Superset's read-only connection reads the same 62,272.
- Restart and full re-send leave Silver, Gold and ClickHouse unchanged.

## State after the 2-day live run (history; current state at the end)

- `data/raw`: **192 batches, 2026-01-01 00:00 → 2026-01-02 23:45** (9.2 MB zipped). Day 2 was streamed live at `--speed 180` with the dashboard refreshing every 10 s.
- Live stack after that run:
  - Bronze 201,174 rows (includes the e2e `--force` duplicates of day 1).
  - Silver 136,916 events, 0 quarantined.
  - Gold G1 134,885 events in closed windows up to 2026-01-02 23:00; the last windows stay open until newer data arrives.
  - ClickHouse = Gold.
- New finding from day 2: FIPS `OC` (oceans; the file uses `OS`) in 6 events. Added as a supplement, but Silver is append-only, so the 6 rows already in Silver keep the `unknown_geo_country` flag until the next replay (e.g. the from-scratch demo in README).
- Reproducibility: README "Demo from scratch" (download → reset → infra → ref seed → jobs → preload day 1 → stream day 2 live) and the e2e test.

## 5c. Gold part 2a: G3 + G4, late data by event date (done)

**Built** ([streaming/gold_event_date.py](streaming/gold_event_date.py), started by the Gold job):
- **G3 `gold.daily_by_event_date`** (event date × action country × CAMEO root code), `foreachBatch`, no watermark, no streaming state. Per micro-batch:
  1. Partial totals are appended to `gold.daily_by_event_date_log`, once per batch (snapshot tagged with query id + batch id).
  2. The totals of the event dates touched by the batch are recomputed from the log and **`MERGE`d** (update or insert).
  3. **`gold.top_countries_daily`** is recomputed with window functions (`rank`, `row_number`, share of the day via `sum() over`) and `MERGE`d, with `WHEN NOT MATCHED BY SOURCE … DELETE` for countries that dropped out of the top 10.
  - Every step is retry-safe. Earlier days' totals keep rising as late reports arrive (late-data scenario 2).
- **G4 `gold.daily_by_event_date_wm`**: a streaming aggregation with a **watermark on the event date**, one query each for 1 day and 7 days (D6), append mode. A day is written once its watermark passes, and later reports are dropped (`numRowsDroppedByWatermark`). Future-dated events are excluded, because one of them would push the watermark ahead and drop everything (late-data scenario 1).
- **Custom aggregate in a pipeline:** the `weighted_mean` pandas UDAF computes each batch's article-weighted tone. Spark refuses it next to native aggregates (also in batch mode, probed), so it runs in its own aggregation and is joined back null-safely. The log keeps the weight, so totals recombine batches exactly.
- **ClickHouse:** `daily_by_event_date`, `top_countries_daily`, `daily_by_event_date_wm`, plus views `v_late_data_completeness` (G3 vs G4 per event date, completeness %) and `v_top_countries_daily`.
  - The schema moved to [storage/clickhouse/schema.sql](storage/clickhouse/schema.sql). It is applied on every `up` by the one-shot `clickhouse-schema` service (now `clickhouse-init`, since 2026-12-08), so schema changes reach an existing volume (init scripts only run on an empty one).
- **Superset:** two tables. *Late data: totals by event date, all reports vs watermark* and *Top 10 countries per event date* (12 charts in total).
- `ensure_table` now creates all top-level columns nullable. Spark marks `count()` NOT NULL, but the same column recomputed by `sum()` over the log is nullable, and Iceberg rejects that for a required column.
- Tests: 5 new Spark tests, including a real multi-batch stream showing the 1-day watermark dropping a late row that the 7-day watermark keeps (53 Spark tests). e2e: **40 checks** (G3 = all Silver events, one row per key, top-10 validity, G4 without duplicates, ClickHouse G3 = Iceberg).

**Verified** (e2e 40/40, two days, 136,916 events):
- G3 total = Silver = 136,916 (nothing dropped), one row per key; ClickHouse = Iceberg.
- Restart and full re-send change nothing.
- Late-data results: the two-day numbers are superseded by the **10-day results in section 5d**, the single place for G3 vs G4 numbers.
- How to read them: partial counts for very old dates (e.g. 2025-01-01: 86 of 398) come from the **first micro-batch**. Spark applies a watermark only from the batch after it was set, so the first batch accepts everything. Later reports for those dates are dropped.
- The view counts a day as closed once G4 has written that day or a later one; a closed day without rows lost all its reports (0%).

**Deviation from the plan:** the plan recomputed touched dates from `silver.events`. Silver is partitioned by `DATEADDED`, not event date, so at 30 GB that would scan all of Silver on every 10-second batch. The per-batch log is small and partitioned by month of event date.

**Data facts that shape the demo:**
- GDELT rounds old event dates (exactly one month back, one year back, …), so two days of data have only 11 distinct event dates.
- 98.5% of events are reported on the same day.
- With a 1-day watermark, a day closes only once data two days later arrives. The 7-day watermark needs 9 days of data before its first day closes, hence the 10 days of data used from section 5d on.

## 5d. Gold G2: sliding window (done)

- **G2 `gold.events_hourly_sliding`**: `window(dateadded_ts, "1 hour", "15 minutes")` × action country, 30-minute watermark, append. Each event lands in 4 overlapping windows, a smoothed version of G1 for trends and the alert baseline.
  - Columns: events, conflict and material-conflict counts, conflict share, articles, weighted tone, stability index.
- ClickHouse `events_hourly_sliding` + view `v_events_hourly_sliding`. Superset line chart *Events per hour, top countries* (8 countries, 13 charts in total). Windows overlap, so their values are never summed across windows.
- Tests: a unit test (each event in exactly 4 windows). e2e **43 checks**: the hour-aligned windows don't overlap and cover the timeline, so their sum must equal the Silver events in closed hours, with no duplicates and ClickHouse = Iceberg.
- `scripts/e2e_test.ps1 -Speed 0` streams unpaced, for large `data/raw` sets.
- **Data:** `data/raw` now holds **10 days (2026-01-01 → 01-10, 960 batches, no gaps)**, about 980k events, enough to close days under both G4 watermarks.

**Findings from the 10-day runs:**
- FIPS `YI` (Yugoslavia / Serbia and Montenegro, dissolved 2006) is still emitted by GDELT (10 events). Added as a supplement → `SCG`, as GeoNames maps it.
- **A false alarm from a check:** "G2 duplicate rows: 2" came from counting distinct 32-bit `hash()` values. About 100k rows give a few collisions by chance; the exact count of distinct keys was 101,600 of 101,600. The e2e checks now use the 64-bit `xxhash64`.
- **Late data, G3 vs G4 with 10 days** (event dates Dec 26-30): 1-day watermark kept **0%**, 7-day watermark kept **100%**. Dec 25: 91% vs 100%.
- **A watermark result depends on how data is chunked into micro-batches** (lesson-learned material). In an unpaced replay, Spark read several days in one micro-batch. A watermark only moves between micro-batches, so the 1-day watermark kept reports that were 2+ days late (Jan 1-3 showed 100% despite ~1,000 late reports per day). Paced replay (`--speed 3600` for the preload) gives batches of minutes to hours of GDELT time, and the watermark behaves as designed. The demo preload is therefore paced, not unpaced.
- **Verified, paced (`--speed 3600`), e2e 43/43 on 10 days:**
  - 979,990 events; G1 978,462 and G2 977,832 (hour-aligned) = Silver in closed windows; G3 979,990 = all Silver.
  - ClickHouse = Iceberg; no unknown codes; restart and re-send change nothing.
  - Late data (all reports / kept by 1-day / kept by 7-day watermark):

| Event date | All reports | 1-day watermark | 7-day watermark |
|---|---|---|---|
| Dec 26-30 | 239-559 each | 0% | 100% |
| Dec 31 | 1,002 | 11.8% | 100% |
| Jan 1 | 63,259 | 98.4% (lost exactly its 1,003 late reports) | 100% |
| Jan 2 | 73,978 | 98.5% | 100% |
| Jan 3 | 70,584 | 99.0% | still open |
| Jan 9-10 | 121,460 / 78,620 | still open | still open |

## Current state (2026-12-10)

- `data/raw`: **10 days, 2026-01-01 → 01-10, 960 batches × 2 feeds = 1,920 files** (English + translated, all as GDELT's original zips, 102.8 MB, 1,524,281 events), no GDELT gaps. The first batch, unzipped by hand for the original EDA, was replaced on 2026-12-08 by its original zip (content verified byte-identical).
- Last e2e run (2026-12-10, G1 in update mode): **47/47** on the first 2 hours of `data/raw` (16 files, both feeds, 10,659 events: 8,202 English, 2,457 translated). Gold G1 10,659 (open windows included; its final windows 7,215 = Silver in closed windows), G2 6,263 (hour-aligned); G3 10,659 by event date; G5 1,089 cross-border events in 286 country pairs; ClickHouse = Iceberg; no unknown codes.
- **Not yet run end to end:** the full 10 days of both feeds through the current code. The last full run (2026-12-05, English only, before the translated feed was added) was 43/43 with Kafka = Bronze = Silver = 979,990 events (see 5d).
- Dashboards: the main one, 14 charts plus a "how to read" note explaining the two time bases (publication time vs event date).
- e2e test speed (2026-12-10): per-step timings; `-Quick` (skips restart / ledger / re-send, unpaced) runs 39 checks in about 2:35 on the 2-hour folder, the full test 47 checks in about 5 min (was ~5:30). A check runs every dashboard chart's own query through Superset's chart-data API (added after a chart filter with a sub-query passed the chart-count check but failed in the browser). Waits read Bronze/Silver progress from the job logs and Gold from ClickHouse; `spark-sql` only confirms; the two fixed 25-s sleeps are gone.
- Reproducibility: README "Demo from scratch" (download → reset → infra → topics → ref seed → jobs → paced preload of days 1-9 → day 10 live) and the e2e test.
- The stack holds only the 2-hour e2e test data. For a clean start, use README "Demo from scratch", or run `scripts/e2e_test.ps1 -Yes -Speed 3600 -TimeoutSec 3600` (it resets everything with `docker compose down -v`).

## Code and docs cleanup (2026-12-05)

Redundancy review, then fixes:
- **One Gold → ClickHouse registry:** `SERVED_TABLES` in `streaming/serving.py` (ClickHouse table, NULL-as-'' keys, date column), used by `GoldSink`, G3's sink and the reload job. It replaces two lists that had drifted apart.
- **Shared streaming plumbing** in `streaming/common.py`: `add_streaming_args`, `with_trigger`, `start_iceberg_append`, `wait_for_tables`, `trigger_description`. These were repeated in Bronze, Silver and Gold.
- **`streaming/aggregations.py`:** `weighted_mean` (pandas UDAF) and `weighted_avg` (native), shared by G1, G2 and G3. This removes a circular-import workaround.
- **One local-Iceberg test fixture** (`iceberg` in `tests/streaming/conftest.py`) instead of two copies.
- **README:** status now lives only in PROGRESS.md; the overlapping stage-by-stage commands became a short "Operating individual services" table; one e2e section.
- **Verified:** 54 Spark tests and 35 host tests pass; the three jobs restart on the new code; `spark-serving-reload` ran on all six served tables with identical ClickHouse row counts before and after (audit item: reload verified).
- Second round:
  - **RocksDB settings** moved from two Compose commands to `spark-defaults.conf`. They apply to every Spark app; stateless ones are unaffected. Verified in the Spark UI environment of Silver and Gold.
  - **Single-feed code:** no feed→topic map, per-feed column lists or `--feeds` option any more. `Message.dlq` replaces `topic_feed`, and `validate_line(line)` takes no feed.
    - The message contract is unchanged (the envelope still carries `"feed": "events"`, and Bronze checks it), as is Bronze's query/checkpoint name (`bronze_events`).
    - Verified: the jobs resumed from their checkpoints, the parser still expects 979,990 events, and a `--force` re-send of one batch reached Kafka and Bronze (+1,562) while Silver stayed at 979,990.
  - **Docs:** transformation plan §8, §10 and §11 are marked historical. Late-data numbers now live only in 5d (5c keeps how to read them).
  - **EDA:** the Mentions analysis code was removed from `eda_gdelt.py` (its results remain in `eda_output.txt`); the script runs and prints the Events sections.

## Compose simplification (2026-12-08)

- **ClickHouse setup in one place:** the one-shot `clickhouse-init` ([storage/clickhouse/init.sh](storage/clickhouse/init.sh)) creates the database, users and grants, and applies `schema.sql` on every `up`. `ALTER USER` re-applies passwords from `.env`. It replaces `clickhouse-schema` plus the first-start-only `storage/clickhouse/init/01-users.sh`.
- **Superset in one service:** `superset` runs `bootstrap.sh` (migrate, admin, import of the bundle) and then the web server on every start (was `superset-init` + `superset`). Re-import after editing the bundle: `docker compose restart superset`.
- `spark-master` no longer waits for Kafka (only Bronze needs it); `KAFKA_MESSAGE_MAX_BYTES` removed (the 1 MB default fits Events messages and the producer's batches).
- Verified on fresh volumes: up in 38 s; 12 ClickHouse tables/views; writer `SELECT, INSERT`, superset `SELECT` only (insert rejected); `clickhouse-init` and a Superset restart both re-run cleanly (still 13 charts, 1 dashboard). Stale references to `storage/clickhouse/init/02-schema.sql` in `serving.py` and `build_bundle.py` fixed.

## Silver simplification (2026-12-10)

- **`silver.event_locations` removed.** It held the same data as `silver.events` (the three `*_geo_*` column groups, one row per location instead of one row per event) and nothing read it: not Gold, ClickHouse or Superset. Its query rebuilt the whole Silver pipeline from Bronze a second time: a second dedup state store and 12 broadcast joins (the plan showed Spark cannot drop them; only the 3 FIPS joins were needed). Silver is now 2 queries (`silver_events`, `silver_events_quarantine`).
  - Gold is unaffected: every Gold table groups by `action_geo_country_iso3` from `silver.events`.
  - The unpivot requirement and the A6 join study now use `stack(3, …)` on `silver.events` at query time (transformation plan §4.4, A6).
  - Removed with it: `event_locations()`, its test, and the e2e location checks (wait condition, consistency, restart and re-send checks, catalog and checkpoint lists).
- **`ingest_ts` removed from the message envelope** (envelope v2) and from Bronze/Silver. It was the simulator's file-read time, set once per file before pacing, so it said nothing beyond `_kafka_timestamp` (per-message send time, Kafka `CreateTime`). Silver's lineage carries `_kafka_timestamp` instead. Clocks: `Day` and `DATEADDED` are GDELT time; `_kafka_timestamp`, `_bronze_ingested_at`, `_silver_processed_at` are wall-clock times of the replay run.
- **Further cleanup (2026-12-10, later):**
  - `quad_root_mismatch` takes the expected QuadClass from the existing `event_root_code` join on `ref.cameo_event_codes` (its root rows carry `quad_class`), so the `eventroot_quadclass` join and table are gone: 11 broadcast joins instead of 12.
  - The quarantine table takes its columns from Bronze's schema instead of a hand-written `BRONZE_METADATA` list, so a Bronze schema change can no longer break it. The quarantine schema itself is unchanged.
  - `--dedup-watermark` removed (nothing passed it); deduplication uses the approved constant `DEDUP_WATERMARK` (D2).
  - 12 actor columns dropped from `silver.events` (`actor{1,2}_type2_code`, `_type3_code`, `_known_group_code`, `_ethnic_code`, `_religion1_code`, `_religion2_code`): each ≤ 2.2% populated, no labels, unused. They stay in Bronze. `silver.events` now has 83 columns. Their ref tables (`cameo_known_groups`, `cameo_ethnic`, `cameo_religions`) are no longer seeded: `lakehouse.ref` has 6 tables (was 10).
- Verified on the first 2 hours of `data/raw` (16 files, 10,659 events): host tests 35 passed, Spark tests 45 passed, e2e 41/41 checks passed (43 before; the 2 location checks were removed). Gold is identical to the run before the removal (G1 7,215, G2 6,263, G3 10,659 events). The §4.4 unpivot query on `silver.events` returns 25,379 rows, the same as the old table.

## 5e. Gold G1-live: update output mode (2026-12-10)

Why: every streaming query used `append`, while the guidelines ask for *various output modes*; and the dashboard only showed a 15-minute window once the 30-minute watermark had closed it.

**Built:**
- **G1-live `gold.events_15m_live`:** G1's aggregation (`events_15m()`, same columns, same 30-minute watermark) in **update** output mode. Each micro-batch re-emits the windows whose counts changed, so open windows appear with running counts. The final version of a window equals G1's row; the watermark still closes windows and drops their state.
- **`MergeSink`** ([streaming/serving.py](streaming/serving.py)): `foreachBatch` that **MERGEs** (upserts by `window_start` × `country_iso3`, NULL-safe) into Iceberg, then inserts into ClickHouse. An append would keep every version. Retry-safe: a retried batch sets the same values. `start_foreach` takes an `output_mode`.
- ClickHouse `events_15m_live` (ReplacingMergeTree, newest version wins) and view `v_events_15m_live` with `status` = `final` once the watermark rule (window end ≤ latest window − 30 min) has passed, else `provisional`.
- Superset: stacked bar chart *Live: events per 15 minutes, latest 6 hours* (final vs provisional); the "how to read" note explains it. 14 charts.
- Tests: `MergeSink` upsert + retry + NULL key; a real update-mode stream over two micro-batches (the re-emitted key ends as one row). Spark tests 47.
- e2e: 4 new checks (G1-live = all Silver events; its closed windows = G1; one row per key; ClickHouse = Iceberg), plus G1-live in the restart and re-send checks. **45 checks.**

**Verified** (first 2 hours, 10,659 events; e2e 45/45):
- G1-live holds all 10,659 events; G1 has 7,215 (closed windows only). G1-live's closed windows = 7,215 = G1, 376 rows in both.
- ClickHouse: 376 `final` rows (7,215 events) + 215 `provisional` rows (3,444 events, the windows 01:15–01:45 still open). The 215 equals the state rows in Spark's progress log; state fell from 513 to 215 when the watermark moved, so update mode still cleans up state.
- ClickHouse stored 633 versions for 591 keys: 42 windows were re-emitted with new counts and the newest version won.

## 5f. G1 trimmed, G7 dropped (2026-12-10)

- **5 G1 columns removed** (and from G1-live, which uses the same function): `conflict_share`, `material_conflict_share`, `avg_tone`, `avg_goldstein`, `mentions`. None was read by a view, chart or check. Per-window ratios and plain means also can't be combined across windows or countries; the dashboard computes shares from counts and uses the article-weighted tone and stability index. G1 now has 14 columns.
  - ClickHouse: the table definitions drop them, and idempotent `ALTER TABLE … DROP COLUMN IF EXISTS` statements fix volumes created earlier. The Gold **Iceberg** tables of an existing stack keep the old schema, so Gold's appends would fail there: reset and replay (the e2e test does), the Kappa way.
- **G7 `sources_daily` dropped** (out of scope). `registered_domain` (the custom UDF) stays in Silver; its planned consumer is now A2.

## 5g. Gold G5: country relations per day (2026-12-10)

**Built:**
- **G5 `gold.dyads_daily`** ([streaming/gold_pipeline.py](streaming/gold_pipeline.py) `dyads_daily()`): 1-day window on `dateadded_ts` × `actor1_iso3` → `actor2_iso3` (directed). Only **cross-border pairs of two known countries**: same-country events and region actors (no ISO3) are not relations between countries. Measures: events, conflict and material-conflict counts, articles, article-weighted tone and stability index, all re-aggregatable across days (shares are computed from counts downstream, as for G1).
- **Update mode + `MergeSink`** (same pattern as G1-live, via a shared `start_update_query`). **Deviation from the plan** (append, 1 h watermark): in append mode a day appears only after midnight + watermark, so the 2-hour development e2e could never see a G5 row; update mode shows today's pairs while they grow, final once the day closes. Same 30-min watermark as the other Gold queries.
- ClickHouse `dyads_daily` + view `v_dyads_daily` (country names for both sides, `pair` label, additive helpers for weighted means). Superset table *Top country pairs (who acts on whom)*. 15 charts.
- It was planned as the edge list for A4 (GraphFrames country graph), dropped on 2026-12-11; G5 stays for the dashboard's country-pairs table.
- Tests: unit test (aggregation, direction, weighted means, next day, and the three exclusions). e2e: G5 = Silver cross-border events, one row per key, ClickHouse = Iceberg, plus restart and re-send. **49 checks** (41 with `-Quick`).

**Verified** (first 2 hours, 10,659 events; e2e 49/49 in 4:47): 1,089 cross-border events in 286 directed pairs (of 1,725 events with both countries known; 636 are domestic). Top pairs: Russia → Ukraine 73 (conflict share 63%), Ukraine → Russia 50, United States → Israel 30, United States → Somalia 27, Palestinian Territory → Israel 21, Venezuela → United States 18 (tone −8.7).

## 5h. Gold column trim (2026-12-10)

Rule for every Gold table: store counts, sums and article-weighted means only; shares and plain means are computed downstream from the counts (they can't be combined across windows, days, countries or pairs). Applied after G1 (5f):
- **G2:** `conflict_share` removed. `material_conflict_events`, `articles`, weighted tone and stability stay (planned for A7, which was dropped on 2026-12-11; left in place, harmless).
- **G3:** `conflict_share`, `mentions`, `avg_goldstein` removed (a plain mean, unlike the weighted stability index of G1/G5), and the log's `mentions`, `goldstein_sum`, `goldstein_n`. `weighted_tone` stays: it's the custom UDAF's output.
- **G4:** keeps only `events` (it measures completeness against G3); `conflict_events`, `articles` removed, so less aggregate state is held for 1 and 7 days.
- Kept on purpose: G1 and G1-live side by side (final vs provisional), G2 (sliding-window demo, derivable from G1), the top-10 table (`rank`/`row_number` in Spark), G5's `material_conflict_events` (planned for A4's conflict-weighted edges; A4 was dropped on 2026-12-11, the column is left in place, harmless).
- ClickHouse: table definitions trimmed plus idempotent `DROP COLUMN IF EXISTS`; existing Gold Iceberg tables need a reset and replay.
- Verified: Spark tests 48, e2e 49/49 (G2 6,263, G3 10,659, G4 no duplicates, ClickHouse = Iceberg, 15 of 15 charts return data).

## 5i. One G1, in update mode (2026-12-10)

G1-live's closed windows equalled G1 row for row, so the append-mode G1 only stored the final part twice. Merged for a simpler dashboard:
- **`gold.events_15m` is now produced in update mode** (query `gold_events_15m`, `MergeSink` upsert by window × country); `events_15m_live` and its query are gone. Append mode remains in G2, G4 and G8.
- ClickHouse: `v_events_15m` gains `status` (provisional / final); `events_15m_live` and its view are dropped (`DROP … IF EXISTS`).
- Dashboard: one events dataset; the separate *Live* chart is removed (14 charts). All G1 charts include the windows still filling; the Events card and the "how to read" note say so.
- e2e: G1 = all Silver events; G1's final windows = Silver in closed windows; one row per key; ClickHouse = Iceberg. **47 checks** (39 with `-Quick`).
- Existing stacks: the old append-mode `gold_events_15m` checkpoint and table don't fit the new query; reset and replay.
- The `status` label is exact, not approximate: the newest window in the table carries the latest event time, and from the next micro-batch on Spark rejects rows older than that minus 30 min, so a `final` window can't change (Spark only frees its state one batch later, which isn't visible). The Gold job's `--watermark` option was removed so the 30 minutes live in one constant (`WATERMARK`), repeated only in the view.
- Verified (2-hour folder, e2e 47/47): G1 10,659 events in 591 rows; ClickHouse 376 final rows (7,215 events, = G8 valid and Silver in closed windows) + 215 provisional rows (3,444); 14 of 14 charts return data; `events_15m_live` no longer exists.

## 7a. Analytics A6: join, pivot and plan study (done, 2026-12-11)

**Built:**
- [analytics/a6_join_study.py](analytics/a6_join_study.py), run through [analytics/run.py](analytics/run.py) and the new Compose service `spark-analytics` (profile `jobs`, 4 cores max): `docker compose run --rm spark-analytics a6 [--repeat N]`. The `analytics/` folder is mounted read-only into the Spark containers.
- Outputs in `lakehouse.analytics`:
  - `country_root_pivot`: **`pivot`** of G3's totals, one row per country, one column per CAMEO root code (`root_01` … `root_20`) plus `events`.
  - `event_locations`: **unpivot** (`stack`) of Silver's 3 location groups, written with `silver.events`' layout (`days(dateadded_ts)` + `bucket(16, global_event_id)`).
  - `join_study`: one row per experiment and run (appended): strategy, join operators, shuffles, broadcasts, cached scans, files planned / total, rows, durations, executed plan.
- Experiments: broadcast vs sort-merge on an unbalanced join (locations × countries); sort-merge vs **storage-partitioned join** (Iceberg's bucketed join) on events × locations, joined on `(global_event_id, dateadded_ts)` so the keys cover both partition transforms; a multi-join (one partitioned join + two broadcasts; `merge` hint so the plan doesn't change with data size); **partition pruning** (all days vs one day, files from the `.files` metadata table); **caching** (the same aggregation without cache, cache build, cached).
- AQE is off during the study, so the recorded plan is the executed plan; each experiment runs with a `noop` write and counts rows with an `Observation` (no extra pass).
- Tests: 4 Spark tests (pivot, unpivot, plan parsing, and a storage-partitioned join on a local Iceberg catalog: **0 shuffles with the settings, 2 without**). Spark tests 52.

**Verified on the 2-hour sample** (10,659 events, 25,379 locations): broadcast join 0 shuffles / 1 broadcast; sort-merge 2 shuffles; storage-partitioned join **0 shuffles**, same 25,379 rows; multi-join `SortMergeJoin` without shuffle + 2 `BroadcastHashJoin`; cached aggregation reads `InMemoryTableScan` (0.10–0.16 s vs 0.19–0.40 s). Pruning shows 16 of 16 files because the sample is one day. Timings at this size are dominated by overhead: **run A6 on the 10-day data (and the backfill), with the streaming jobs stopped, for the report's numbers.**
- **Analytics dashboard (2026-12-11):** A6 also copies its pivot and study rows to ClickHouse (`gnip.analytics_country_root_pivot`, `gnip.analytics_join_study`; `spark-analytics` gets the ClickHouse writer settings). Every run is kept, keyed by `run_id` (ReplacingMergeTree, so a retried insert replaces the same rows and the writer never needs `DELETE`); views `v_analytics_join_latest`, `v_analytics_join_runs`, `v_analytics_pivot_latest` show the latest run or all runs. Superset: a **separate dashboard** *GNIP analytics: Spark study (A6)* (`gnip-analytics`, 2 tables + a note, no auto-refresh; an "every run" table was removed on 2026-12-11 as it repeated the latest-run table, and the run history stays queryable in `v_analytics_join_runs`); the main dashboard is unchanged. `build_bundle.py` now builds several dashboards; every chart is on exactly one.
  - Verified the three cases on the live stack: **before A6 has run** the 3 charts load with 0 rows (no error); **after a run** they show 10 experiments / 10 runs rows / 164 countries; **after a second run** the latest views switch to the new `run_id`, the history holds both runs (20 rows), the pivot shows only the newest.
  - e2e: new check *superset analytics dashboard loads (A6 not run)*, which is that first case on fresh volumes. **48 checks** (40 with `-Quick`, passed). The chart check now sends each table's ordering too, and found a real problem: a column used for ordering must be selected (fixed by showing it).
  - Gotchas: ClickHouse rejects a `LowCardinality(UInt8)` column (derived from a `LowCardinality` string; fixed with a cast); Windows PowerShell 5.1 wraps a parsed JSON array in an extra object, so the e2e builds `[column, ascending]` pairs explicitly.
- **Dashboard trimmed to what it needs (2026-12-11):** the latest-run table shows #, strategy, what it shows, join operators, shuffles, files read ("16 of 160", pruning rows only), rows out, seconds. Dropped from it: the experiment code name (repeats the strategy), broadcasts (visible as `BroadcastHashJoin`), cached scans (the description and timing show it), and the pivot's continent. The `cache_build` step is no longer recorded (a preparation, not a comparison): **9 experiments**. Everything stays in `join_study` (Iceberg) and the ClickHouse table, including the full plans.
- Finding: on small data Spark broadcast the 25k-row locations table in the multi-join (it was under the 10 MB threshold), so the plan depended on data size; hence the `merge` hint.

## 7b. Analytics A2: MLlib conflict classifier (done, 2026-12-11)

**Built:** [analytics/a2_conflict_classifier.py](analytics/a2_conflict_classifier.py), `docker compose run --rm spark-analytics a2`.
- Question: does an event's context (actor types and countries, action country, feed, news outlet, tone, coverage) predict whether it is a conflict (QuadClass 3-4)?
- MLlib `Pipeline`: `StringIndexer` (unseen test values kept) → `OneHotEncoder` → `VectorAssembler` → `LogisticRegression`.
- **No label leakage:** `is_conflict` comes from QuadClass, which comes from the event code, so event codes, QuadClass, `is_material`, labels and the **Goldstein score** (fixed per event code) are not features (a test checks the feature list).
- **Time split, not random:** train on the earliest 80% of publication time, test on the rest (one article yields ~3.5 events sharing tone and source; a random split would leak them across). The cut time belongs to the training side; a test caught `>=` putting two of four batches into the test set.
- Source: the top 200 `registered_domain` values of the training data (the Silver UDF's first consumer), the rest "other"; article counts as `log(1 + n)`.
- Compared with the **baseline** of always predicting "no conflict". The model is not saved (nothing uses it).
- Output: `lakehouse.analytics.model_metrics` (appended per run) + ClickHouse `analytics_model_metrics` and view `v_analytics_model_latest`; a third table on the analytics dashboard (renamed *Spark study (A6) and conflict classifier (A2)*). `write_table` moved to [analytics/common.py](analytics/common.py) for A2 and A6.
- Tests: 5 Spark tests (no leakage, missing values, time split, domain buckets, a real fit + evaluation). Spark tests 58. e2e: the analytics dashboard now has 3 tables, still loading empty on fresh volumes (40/40 with `-Quick`).

**Result on the 2-hour sample** (train 9,827 events, test 832 = the last batch; reproducible): accuracy **79.0% vs 78.4% baseline**, AUC **0.690**, conflict precision 52.6%, recall 28.3%, F1 0.368. Context without the event type carries some signal (AUC well above 0.5) but barely beats the baseline on accuracy. Retrain on the 10 days for the report's numbers.

## Next steps

1. Run the full 10 days of both feeds through the pipeline, then A6 and A2 on that data (report numbers).
2. ~~Analytics~~: done with A6 and A2. A4 (GraphFrames) was dropped on 2026-12-11: one advanced-analytics technique (MLlib) covers the requirement, and GraphFrames would need an extra package in the Spark image.
3. 30 GB backfill, Kubernetes, monitoring.
4. Optional: G6 `country_alerts` (`applyInPandasWithState`).
