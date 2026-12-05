# Progress Log: Global News Intelligence Platform

Last updated: 2026-12-05

## Overview

| # | Stage | Status |
|---|---|---|
| 0 | Exploratory data analysis (EDA) of sample data | ✅ Done |
| 1 | Ingestion → Kafka (local files) | ✅ Done |
| 2 | MinIO + Iceberg REST catalog + Spark in Compose | ⏳ Next |
| 3 | Spark Bronze job (Kafka → Iceberg) | ⬜ Todo |
| 4 | Spark Silver job (clean, validate, deduplicate, lookups) | ⬜ Todo |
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
  - Two listeners: `localhost:9092` for the host, `kafka:29092` for other containers.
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
- [ ] **Version set for Spark, Scala, Iceberg runtime and S3 bundle:** pin and verify a compatible combination. Local Java 1.8 is too old, so run Spark in containers.
- [ ] **Iceberg catalog:** use the lightweight Iceberg REST catalog in development instead of Apache Polaris. The architecture lists Polaris only as an example; record this choice in the report.
- [ ] **NoSQL requirement:** confirm with the instructor whether ClickHouse counts. The architecture document already flags this.
- [ ] **Data download:** GDELT has missing batches (seen while sampling). The backfill downloader must log the gaps and keep going.
- [ ] **Git:** stage 1 work is not committed yet.

## Next step: stage 2

Add MinIO, the Iceberg REST catalog and a Spark container to `compose.yaml`. **Done when** Spark can create and read an Iceberg table stored in MinIO. Then the Bronze streaming job reads `gdelt.events.raw` and `gdelt.mentions.raw` from `kafka:29092`, with a durable checkpoint.
