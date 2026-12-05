# Progress Log: Global News Intelligence Platform

Last updated: 2026-12-05

## Overview

| # | Stage | Status |
|---|---|---|
| 0 | Exploratory data analysis (EDA) of sample data | ✅ Done |
| 1 | Ingestion → Kafka (local files) | ✅ Done |
| 2 | MinIO + Iceberg REST catalog + Spark in Compose | ✅ Done |
| 3 | Spark Bronze job (Kafka → Iceberg) | ✅ Done |
| 4 | Spark Silver job (clean, validate, deduplicate, lookups) | ⏳ Next |
| 5 | Gold aggregates → ClickHouse → Superset | ⬜ Todo |
| 6 | GDELT download / backfill mode (30 GB) | ⬜ Todo |
| 7 | Advanced Spark (windows, pivots, UDFs, joins, MLlib, GraphFrames) | ⬜ Todo |
| 8 | Kubernetes (Minikube) deployment | ⬜ Todo |
| 9 | Monitoring (Prometheus + Grafana), tests, performance | ⬜ Todo |
| 10 | Demo replay, live producer controls, reprocessing demo (Kappa rule 4) and report | ⬜ Todo |

Approach: build the whole pipeline end to end on Docker Compose with the sample batch first, then add data volume, features and the Kubernetes deployment.

---

## 0. EDA (done)

- **Files:** [eda/eda_gdelt.py](eda/eda_gdelt.py), [eda/eda_output.txt](eda/eda_output.txt), [eda/EDA_SUMMARY.md](eda/EDA_SUMMARY.md)
- **Sample:** one 15-minute batch (`20260101000000`): 1,562 events (61 columns) and 2,104 mentions (16 columns). The files are tab-separated with no header row, despite the `.CSV` extension.
- **Main findings:**
  - Events relate to mentions 1:N on `GlobalEventID`; every event in the batch has at least one mention.
  - `DATEADDED` is clean, with a single value per file, so it is the event-time field for streaming.
  - `Day` can be up to a year late. Don't set streaming watermarks on it.
  - 0.7% of mentions refer to older events that aren't in the same batch.
  - Actor country codes are CAMEO 3-letter codes; geographic country codes are FIPS 10-4 2-letter codes. FIPS is not ISO, so a mapping table is needed.
  - `EventCode` must stay a string: 68% of values have a leading zero.
- **Differences from the schema documents:**
  - `Geo_Type = 0` exists.
  - `Geo_FeatureID` is not always numeric.
  - `MentionSourceName` and `MentionIdentifier` are strings, not integers.
  - Character offsets use `-1` to mean "not found".
  - `NumArticles` is about 4× the number of mention rows per event.
- The summary also lists candidate Gold metrics and maps each Spark requirement to a concrete use.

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
- `gdelt.events.raw` holds 1,562 messages and `gdelt.mentions.raw` holds 2,104, each across 6 partitions, matching the source files exactly.
- `gdelt.dlq` is empty for the sample. A deliberately malformed test line went to the DLQ with its line number and error.
- A re-run skips files that were already published, using the ledger.
- A client inside Docker can consume through `kafka:29092`, the address Spark will use.

**Design decisions:**

| Topic | Decision |
|---|---|
| Message value | JSON envelope `{v, feed, source_set, source_file, batch_ts, ingest_ts, line_no, raw}`. `raw` is the original line, unchanged. Spark parses it with the explicit schema. |
| Message key | `GlobalEventID` in both raw topics, so all records for an event stay in order within one partition. |
| Validation in ingestion | Structural only: field count, `GlobalEventID`, 14-digit timestamps, UTF-8. Content checks belong to Silver. |
| DLQ | `gdelt.dlq`, 1 partition, 14-day retention. Rejected lines carry an `error` field. |
| Partitions | 6 for each raw topic, matching the planned Spark parallelism. The count can be raised later but never lowered. |
| Retention | Unlimited for the raw topics in development, so the full history can be replayed (Kappa). Revisit before the 30 GB backfill. |
| Delivery | At-least-once. Producer idempotence plus zstd compression. The ledger (`state/ingestion_ledger.jsonl`) lets a restart resume without re-sending. Spark deduplicates on `GlobalEventID` for events and (`GlobalEventID`, `MentionIdentifier`) for mentions. |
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
| Spark topology | Standalone master + 1 worker (2 cores / 2 GB) in Compose. The smoke test runs `spark-submit` in client mode from the master container. Each streaming job will get its own service, which maps to one driver pod per job on Kubernetes. |
| Credentials | Only in `.env`; S3FileIO and S3A read them from `AWS_*` environment variables. Nothing is stored in config files or images. |

**UIs:** Spark master http://localhost:8080, worker http://localhost:8081, driver http://localhost:4040 (while a job runs), MinIO console http://localhost:9001, catalog API http://localhost:8181/v1/config.

## 3. Bronze streaming job (done)

**Built:**
- [streaming/schemas/gdelt.py](streaming/schemas/gdelt.py): the column lists (61 event, 16 mention columns) and the Kafka envelope schema. The single source of column names for all Spark jobs.
- [streaming/bronze_pipeline.py](streaming/bronze_pipeline.py): one Spark application with two streaming queries, `bronze_events` and `bronze_mentions`, each with its own checkpoint at `s3a://gnip-lakehouse/checkpoints/bronze_<feed>`. The parsing is a pure function, `to_bronze()`. A listener logs one progress line per micro-batch.
- `spark-bronze` Compose service: one driver per job, `spark.cores.max=1`, Spark UI at http://localhost:4041, `restart: on-failure:3`.
- [tests/streaming/test_bronze.py](tests/streaming/test_bronze.py): 7 tests run inside the Spark image (`docker compose run --rm --no-deps spark-master python3 -m pytest -q /opt/app/tests/streaming`); skipped on the host. The image now includes pytest and puts `pyspark` on the Python path.

**Bronze tables** `lakehouse.bronze.events` / `lakehouse.bronze.mentions`:
- GDELT columns keep the source names and are all **STRING**, unchanged; empty stays `""`. The original line can be rebuilt exactly with `concat_ws('\t', …)` (tested).
- Metadata columns: `_parse_ok`, `_raw_unparsed`, `_envelope_version`, `_source_set`, `_source_file`, `_line_no`, `_batch_ts`, `_ingest_ts`, `_kafka_topic`, `_kafka_partition`, `_kafka_offset`, `_kafka_timestamp`, `_bronze_ingested_at`.
- A message that can't be parsed (bad JSON, wrong field count, feed mismatch) is **kept** with `_parse_ok = false` and the whole Kafka value in `_raw_unparsed`.
- Partitioned by `days(_batch_ts)`. Iceberg format v2, zstd Parquet, old metadata files cleaned up automatically (keeps 50).

**Controls** (command-line options): `--trigger "10 seconds"` (live), `--available-now` (process the backlog, then exit; for backfills), `--max-offsets N` (cap per micro-batch), `--starting-offsets` (first run only), `--feeds`. Start and stop it with `docker compose up -d spark-bronze` / `docker compose stop spark-bronze`. While it's stopped, Kafka holds the backlog.

**Verified:**
- First run: exactly **1,562 / 2,104** rows, all with `_parse_ok`. 1,573 distinct event IDs in mentions (matches the EDA). `EventCode` leading zeros kept.
- **Restart:** the queries resumed with the same IDs from their checkpoints; no new batches, row counts and snapshots unchanged. So delivery from Kafka into Bronze is exactly-once.
- **Live arrival:** downloaded the next real batch, `20260101001500`, into `data/raw` (kept zipped, which also tested the zip path) and published it with `--speed 300` while the job ran. 1,045 events and 2,042 mentions reached Bronze **about 4.6 s** after the producer read them. Kafka and Bronze agree: 2,607 events and 4,146 mentions.
- MinIO: one Parquet file per micro-batch per partition. Compression about **5×** (1.06 MB of raw event text → 206 KB Parquet).

**End-to-end test:** [scripts/e2e_test.ps1](scripts/e2e_test.ps1), with [scripts/e2e_helpers.py](scripts/e2e_helpers.py) for the counting.
- What it does: reset (deletes the volumes), start the stack, create topics, start Bronze, produce `data/raw`, then check:
  - Kafka counts equal the expected counts, computed from `data/raw` with the producer's own parser;
  - Bronze counts equal the expected counts, with every row parsed;
  - the catalog lists the tables, and MinIO holds Parquet files, metadata and checkpoint commits;
  - a Bronze restart adds no rows;
  - a second producer run is fully skipped by the ledger.
- First run: **14/14 checks passed** (2,607 events, 4,146 mentions, about 2 minutes).
- Extend it with Silver and Gold checks in later stages.

**Observations for later:**
- **Micro-batch duration is 8–10 s for 1–2k rows** on 1 core, close to the 10 s trigger. Fixed overhead dominates: the Iceberg commit plus catalog and S3 round trips, with two queries sharing one core. Before the 30 GB backfill, use `--available-now` with a large `--max-offsets`, give the job more cores, and measure throughput.
- **Small files:** each micro-batch writes a new file per partition. Plan Iceberg compaction (`rewrite_data_files`) and snapshot expiry as maintenance; this belongs in the Data Storage lesson.

---

## Kappa rules (apply to every stage)

1. **One processing path.** Every hop from Kafka → Bronze → Silver → Gold is a Spark Structured Streaming job. No scheduled batch job produces data the dashboards use; that would be a batch layer (Lambda).
2. **Same code for all data.** Backfill, demo replay and live data go through the same producer, topics and streaming jobs. Only the pacing differs.
3. **The log is the source of truth.** Raw Kafka topics keep the full history (unlimited retention in dev). If disk space forces shorter retention for the 30 GB backfill, replay from Bronze with a **streaming** read of the Iceberg table using the same job code, never a batch rewrite.
4. **Reprocessing means replay.** To change logic, deploy a new job version with a new consumer group and checkpoint, read from the earliest offset, and write to versioned tables (`silver_v2`, `gold_v2`). When it has caught up, switch ClickHouse and Superset to the new tables and retire the old version. This is planned as a demo item.
5. **Event time is never rewritten.** `DATEADDED` / `MentionTimeDate` drive windows and watermarks, so a replay gives the same results as live processing.
6. **Batch Spark is downstream only.** MLlib training, GraphFrames and ad-hoc analysis read Iceberg tables as consumers of the stream's output; they never compute the dashboard data. Scoring new events with a trained model runs inside the stream.
7. **Bad data stays visible.** Structural rejects go to `gdelt.dlq` (Kafka). Rows failing content checks go to a Silver quarantine table. Nothing is silently dropped.

## Layer contract

```text
Kafka ──▶ Bronze ──▶ Silver ──▶ Gold ──▶ ClickHouse ──▶ Superset
      stream     stream     stream     load
```

| Layer | Reads (as a stream) | Does | Writes | Write mode |
|---|---|---|---|---|
| **Bronze** | Kafka `gdelt.*.raw` | Parse `raw` with the explicit 61- or 16-column schema; keep the envelope fields (`source_file`, `line_no`, `batch_ts`, `ingest_ts`) and add Kafka metadata (topic, partition, offset) and processing time. No cleaning. | `bronze.events`, `bronze.mentions` | **Append only** |
| **Silver** | Bronze Iceberg tables | Types, empty → null, `-1` offsets → null, validation rules (failures → `silver.*_quarantine`), deduplication with `dropDuplicatesWithinWatermark` (`GlobalEventID`; `GlobalEventID` + `MentionIdentifier`), broadcast lookups (CAMEO, QuadClass, FIPS → ISO), derived columns | `silver.events`, `silver.mentions`, quarantine tables | **Append only**: deduplicate *before* writing, never `MERGE` (an Iceberg streaming read rejects changes other than appends) |
| **Gold** | Silver Iceberg tables (several Gold jobs may read the same Silver stream) | Windowed aggregates on `DATEADDED` (15 minutes or longer), daily totals by event date (`Day`), events ⋈ mentions, metrics (conflict share, stability index, weighted tone, …) | `gold.*` | Append for closed windows; **`MERGE` (upsert) allowed** for totals that late data can change. Nothing streams from Gold. |
| **ClickHouse** | Gold | Serving copy for dashboards | Tables keyed by (time, dimensions…) | `ReplacingMergeTree` / deterministic keys, so retries and upserts don't double-count |

**Rules:**
- Gold never reads Bronze. Cleaning and deduplication happen once, in Silver.
- Each streaming job has its own durable checkpoint (persistent volume / MinIO), which is never deleted between runs except for a deliberate reprocessing or demo reset.
- Timestamps kept as separate columns from Bronze onward: `DATEADDED` (event time), `Day` (event date), `ingest_ts` (producer), processing time (Spark).
- Partitioning: `days(DATEADDED)` on Silver and Gold; `bucket(N, GlobalEventID)` on Silver events and mentions for the join. Never partition by actor or event ID directly.
- Latency budget: each hop adds its trigger interval plus the Iceberg commit (about 10 s each). Measure end-to-end latency and report it.

## Late-data scenarios (for the Silver and Gold design and the demo)

`DATEADDED` advances in fixed 15-minute steps; it is when GDELT recorded the event, in effect its arrival time. Real lateness comes from the other time dimensions in the data, and controlled lateness from the replay producer.

| # | Scenario | Source of lateness | Technique shown | Needs |
|---|---|---|---|---|
| 1 | Daily totals by event date (`Day`) with a 1-day vs 7-day watermark | **Natural:** reports about past events keep arriving (EDA: 98.3% same day, ~1% 1–7 days late, 1% a year late) | Watermark trade-off: completeness vs freshness vs state size, with measured % of rows dropped per watermark length | Multi-day data |
| 2 | Gold upsert (`MERGE` in `foreachBatch`) of totals by event date | Natural, as #1 | Accepting arbitrarily late data without streaming state; earlier days' totals keep rising | Multi-day data |
| 3 | Events ⋈ mentions with a time limit (e.g. mentions within 24 h of `EventTimeDate`) | **Natural:** mentions arrive in later batches, sometimes months later (0.7% in the single-batch sample, far more across days) | Stream-stream join, watermarks on both sides, join state growing and shrinking; story-longevity metrics (mentions in first 1 h / 24 h / 7 d) | Several days of data |
| 4 | Inject a batch 2 h late (producer holds it back, then publishes it) | **Controlled** | Rows dropped by a 30-min watermark vs kept by a 3-h watermark, side by side | Live producer controls |
| 5 | Resend a batch | **Controlled** | Deduplication within the watermark (`dropDuplicatesWithinWatermark`) | Live producer controls |
| 6 | Publish mentions 1 h behind events | **Controlled** | Join robustness when one input stream lags the other | Producer option |

**Making it visible:**
- Spark reports the current `watermark` and `numRowsDroppedByWatermark` for each micro-batch. Show them in the Spark UI and Grafana.
- Compare output modes: `update` revises a window as late rows arrive; `append` writes a window once, after the watermark passes it.
- Silver flags rows whose `Day` is more than N days before `DATEADDED` (`is_late`) and keeps them in a dedicated table or path. Spark does not return the rows it drops, so this makes them inspectable.

**Design implications:** Silver keeps `Day`, `DATEADDED`, `EventTimeDate` and `MentionTimeDate` as proper timestamps. Gold has two kinds of table: closed windows on `DATEADDED` (append) and upserted totals by event date (`MERGE`).

## Decisions affecting later stages

- **30 GB data requirement** (from the course; not stated in `milestone_project_guidelines.md`). Measured uncompressed sizes per day (96 batches) are about 50–165 MB for English events and 45–130 MB for English mentions. All four Events/Mentions feeds together give about 170–360 MB/day. GKG would be 1.3–4 GB/day. **Plan:** Events + Mentions from both the English and translated feeds over about 4–6 months. Confirm whether "30 GB" means raw, zipped or stored Parquet size.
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
- [ ] **NoSQL requirement:** confirm with the instructor whether ClickHouse counts. The architecture document already flags this.
- [ ] **Data download:** GDELT has missing batches (seen while sampling). The backfill downloader must log the gaps and keep going.

## Next step: stage 4, the Silver streaming job

Bronze Iceberg tables (read as a stream) → `lakehouse.silver.events` / `lakehouse.silver.mentions`, append only:
- Proper types; `""` → null; `-1` character offsets → null.
- Timestamps `day_date`, `dateadded_ts`, `event_time_ts`, `mention_time_ts`.
- Validation rules from the EDA; failing rows go to a quarantine table.
- `dropDuplicatesWithinWatermark` on `GlobalEventID` (events) and `GlobalEventID` + `MentionIdentifier` (mentions).
- Broadcast lookups: CAMEO root and event codes, QuadClass labels, FIPS → ISO countries.
- Derived columns, including the `is_late` flag (late-data scenario 1).
- Partitioned by `days(dateadded_ts)` and `bucket(N, GlobalEventID)`.

**Done when** every Bronze row ends up in exactly one of Silver or quarantine, a re-sent batch produces no duplicates in Silver, and restarting the job adds no rows.
