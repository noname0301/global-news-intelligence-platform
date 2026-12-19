# Global News Intelligence Platform: Project Report

A Kappa-architecture streaming platform for GDELT 2.0 news events, built with Kafka, Spark Structured Streaming, Apache Iceberg on MinIO, ClickHouse and Superset.

**Status of this report:** updated on 2026-12-16, after the streaming layers (ingestion, Bronze, Silver, Gold, serving, dashboards), the batch analytics, the Kubernetes deployment and monitoring were completed. The 30 GB backfill is the last step; [section 14](#14-status-and-next-steps) lists what remains. All numbers come from runs of the pipeline or from the exploratory data analysis ([eda/EDA_SUMMARY.md](../eda/EDA_SUMMARY.md)); the detailed engineering log is [PROGRESS.md](../PROGRESS.md) and the design is [transformation_plan.md](transformation_plan.md).

## Contents

1. [Introduction](#1-introduction)
2. [Why this is a big data problem](#2-why-this-is-a-big-data-problem)
3. [Architecture](#3-architecture)
4. [Data](#4-data)
5. [Ingestion](#5-ingestion)
6. [Bronze layer](#6-bronze-layer)
7. [Silver layer](#7-silver-layer)
8. [Gold layer](#8-gold-layer)
9. [Batch analytics](#9-batch-analytics)
10. [Serving and dashboards](#10-serving-and-dashboards)
11. [Deployment on Kubernetes](#11-deployment-on-kubernetes)
12. [Monitoring](#12-monitoring)
13. [Testing and verification](#13-testing-and-verification)
14. [Status and next steps](#14-status-and-next-steps)
15. [Lessons learned](#15-lessons-learned)

---

## 1. Introduction

### 1.1 Problem

GDELT (the Global Database of Events, Language and Tone) reads news from around the world and turns each reported event into a structured record: who did what to whom, where, when, how it was reported, and in what tone. A new batch is published every 15 minutes, around the clock, in English and machine-translated from other languages.

The project builds a platform that turns this stream into **news intelligence**: what is happening where right now, how conflict and cooperation develop over time, which countries act on which, and how reliable the picture is. Concretely, it answers questions such as:

- How many events, and what share of conflict, is each country seeing in the latest 15 minutes, hour or day?
- Which country pairs interact most, and is the tone between them hostile or cooperative?
- How complete is a daily total by event date, given that GDELT keeps reporting old events for days or years?
- How much of the incoming data is invalid or suspicious, and why?

### 1.2 Goals

- An **end-to-end pipeline**: ingestion → processing → storage → visualization.
- A **Kappa architecture**: historical backfill and live data go through the same Kafka topics and the same Spark streaming jobs.
- **Correctness under failure**: restarts, retries and re-sent data must not change the results.
- Coverage of the course's **Spark requirements** (complex aggregations, transformations, joins, optimization, streaming, advanced analytics).

### 1.3 Scope and limitations

- **GDELT 2.0 Events only**, English and translated feeds. The Mentions and GKG datasets were dropped on 2026-12-05 to keep the project focused; the architecture would take them as extra topics and jobs.
- **Data source:** GDELT files are downloaded first and then **replayed** into Kafka by a producer that can follow GDELT's own timeline at any speed. A real-time poller is not needed for the platform's logic: the replay keeps all event timestamps unchanged, so the pipeline behaves exactly as it would live.
- **Data:** 10 days so far (2026-01-01 → 01-10, 1,920 files, 1,524,281 events); the final demo uses 6 months from 2026-01-01, of which the last half month arrives live during the demo.
- **Single-node deployment:** Kubernetes on Minikube (one node), with Docker Compose for development (section 11).
- Every serving claim is **effectively-once, not end-to-end exactly-once** (section 3.5).

---

## 2. Why this is a big data problem

| Dimension | GDELT Events (measured) | Consequence for the design |
|---|---|---|
| **Volume** | ~152k events per day with both feeds (98k English + 54k translated); ~400 bytes per event as text; **22.2 GB per year** unzipped (3.8 GB zipped). The final demo's 6 months are about 28 million events (~11 GB as text). Kafka, Bronze and Silver each keep a copy, so storage needs are a multiple of that. | Distributed processing (Spark), columnar compressed storage (Parquet, ~5× smaller than the text), partitioned tables, an object store that scales out (MinIO). |
| **Velocity** | A new batch every 15 minutes, 24/7; peaks of 8.7k events per hour, a 2.1× daily cycle. | Stream processing with micro-batches every 10 s, event-time windows and watermarks, a durable buffer (Kafka) between ingestion and processing. |
| **Variety** | 61 fields per record: actors, CAMEO event codes, three location groups, tone and coverage counts, URLs. Two incompatible country code systems (CAMEO alpha-3 for actors, FIPS 10-4 for locations), CAMEO hierarchies, two language feeds. | A layered model (raw → cleaned → aggregated), lookup joins against reference tables, an ISO-3 country key for all outputs. |
| **Veracity** | Codes missing from GDELT's own lookup files (South Sudan, a CAMEO code, three FIPS codes); undocumented values (`Geo_Type = 0`); reports up to 10 years late; duplicates whenever data is re-sent. | Validation with quarantine, data-quality flags counted on the dashboard, deduplication, explicit handling of two time dimensions. |
| **Value over time** | Totals by event date keep changing as late reports arrive; the latest windows are always incomplete. | Upsert-based tables, update-mode streaming, provisional vs final results. |

A single machine with a script could process one day. It could not keep up continuously, recover from failure without duplicates, replay months of history through the same logic, and serve interactive queries over the result, which is what the platform does.

---

## 3. Architecture

### 3.1 Kappa architecture

There is **one processing path**. Historical data and live data both go Kafka → Bronze → Silver → Gold, through the same streaming jobs; only the replay pace differs. Reprocessing means replaying the log, not running a separate batch job. Batch Spark exists only downstream, for analysis that never feeds the dashboard's numbers.

```mermaid
flowchart LR
    A["GDELT 2.0 files<br/>(Events, English + translated)"] --> B["Python producer<br/>parse, validate, pace"]
    B --> C[("Kafka<br/>gdelt.events.raw<br/>gdelt.dlq")]
    C --> D["Spark: Bronze<br/>(1 query)"]
    D --> E[("Iceberg: bronze.events")]
    E --> F["Spark: Silver<br/>(2 queries)"]
    F --> G[("Iceberg: silver.events<br/>silver.events_quarantine")]
    G --> H["Spark: Gold<br/>(7 queries)"]
    H --> I[("Iceberg: gold.*")]
    H --> J[("ClickHouse<br/>serving copy")]
    J --> K["Superset<br/>dashboard"]
    R["ref.* lookup tables<br/>(batch seed)"] -.-> F
    I -.-> L["Batch analytics<br/>A1, A2 (on demand)"]
    G -.-> L
```

Iceberg tables live in **MinIO** as **Parquet** files, registered in an **Iceberg REST catalog**. Every arrow between Kafka and Gold is a Spark Structured Streaming query with its own checkpoint in MinIO.

### 3.2 Components

| Layer | Technology (pinned version) | Role |
|---|---|---|
| Source | GDELT 2.0 Events | 15-minute batches of news events |
| Ingestion | Python 3 (`confluent-kafka`) | Download, parse, structural validation, replay pacing, publishing |
| Message broker | Apache Kafka (Confluent 8.4.1, KRaft) | Durable buffer and replayable log |
| Stream processing | Apache Spark 3.5.9 Structured Streaming (PySpark) | Bronze, Silver and Gold jobs |
| Object storage | MinIO (S3 API) | Data files, metadata and checkpoints |
| Table format | Apache Iceberg 1.10.1 | ACID commits, snapshots, schema evolution, `MERGE` |
| File format | Apache Parquet (zstd) | Columnar storage |
| Catalog | Apache Polaris 1.9.1 (Iceberg REST catalog) with PostgreSQL; Docker Compose uses Apache Iceberg's reference server | Table metadata and atomic commits (lesson 12) |
| Serving | ClickHouse 26.8 | Fast analytical queries for the dashboard (accepted by the instructor as the database component) |
| Visualization | Apache Superset 6.1 | Dashboard defined in code |
| Packaging and deployment | Docker; Kubernetes 1.37 on Minikube, manifests with Kustomize (Docker Compose for development) | All services (section 11) |
| Monitoring | Prometheus and Grafana (kube-prometheus-stack 96.3.0) | Metrics collection and dashboards (section 12) |

### 3.3 Data flow and responsibilities

| Stage | Responsibility | Output |
|---|---|---|
| Producer | Read GDELT files, check structure, wrap each line in a JSON envelope, send it to Kafka at a chosen pace | `gdelt.events.raw`, `gdelt.dlq` |
| Bronze | Store every message unchanged, split into 61 string columns, plus lineage metadata | `bronze.events` |
| Silver | Validate, type, deduplicate, enrich with reference data, flag quality issues | `silver.events`, `silver.events_quarantine` |
| Gold | Aggregate into dashboard tables (time windows, event dates, country pairs, data quality) | `gold.*` |
| Gold sinks | Write each Gold micro-batch to Iceberg (system of record) and ClickHouse (serving copy) | ClickHouse `gnip.*` |
| Superset | Read ClickHouse views | Dashboard |

### 3.4 Two clocks

Every record carries two kinds of time, and the design never mixes them:

| Clock | Columns | Used for |
|---|---|---|
| **GDELT time** | `Day` (when the event happened), `DATEADDED` (the 15-minute batch that published it) | Windows, watermarks, deduplication, totals by event date |
| **Wall-clock time** | `_kafka_timestamp` (producer send), `_bronze_ingested_at`, `_silver_processed_at`, `_gold_processed_at` | Latency, operations, Iceberg snapshots |

Because windows and watermarks use GDELT time only, a replay at any speed produces the same results as live processing.

### 3.5 Delivery guarantees

| Hop | Guarantee | Mechanism |
|---|---|---|
| Producer → Kafka | At-least-once | Idempotent producer; a ledger records fully acknowledged files so a restart resumes without re-sending (a file in `state/` on Compose, a volume on Kubernetes) |
| Kafka → Bronze → Silver | Exactly-once per query | Offsets / Iceberg snapshot positions in checkpoints; Iceberg's streaming sink skips batch IDs it already committed |
| Duplicates from upstream | Removed in Silver | `dropDuplicatesWithinWatermark` on `GlobalEventID` |
| Gold → Iceberg | Effectively-once | Appends tagged with (query id, batch id), skipped if already committed; `MERGE` upserts are idempotent |
| Gold → ClickHouse | Effectively-once | `ReplacingMergeTree` keyed on the Gold grain: a retried row replaces the earlier one |

The system therefore does **not** claim end-to-end exactly-once delivery; it guarantees that retries, restarts and re-sent data leave the results unchanged, which the end-to-end test verifies.

### 3.6 Deployment

The platform has two environments, running the same code and images:

- **Kubernetes (Minikube): the deployment** (section 11). One file of manifests per component, organised with Kustomize; Spark runs natively on Kubernetes (each driver creates its own executor pods); monitoring with Prometheus and Grafana (section 12).
- **Docker Compose: the development loop.** Kafka, MinIO, the catalog, a Spark standalone master and worker, one container per streaming job, ClickHouse, Superset and its Postgres ([compose.yaml](../compose.yaml)). Faster to rebuild and test; no memory limits per container, which hid problems that Kubernetes exposed (lesson 10).

Secrets live only in `.env` (not committed), from which both environments read them. Checkpoints and data are on MinIO through S3A in both.

---

## 4. Data

### 4.1 GDELT 2.0 Events

- Files: one zipped, tab-separated file per 15-minute batch and feed (`YYYYMMDDHHMMSS.export.CSV.zip`, `…translation.export.CSV.zip`). No header, despite the `.CSV` extension.
- 61 fields: identifiers and dates, two actors (10 fields each), the CAMEO event (code, base code, root code, QuadClass, Goldstein scale), coverage counts (mentions, sources, articles) and average tone, three location groups (8 fields each), `DATEADDED` and the source URL.
- Data in this project: 10 days, 960 batches × 2 feeds, **1,524,281 events**, no missing batches.

### 4.2 Findings from the exploratory analysis

| Finding | Design consequence |
|---|---|
| 61 fields on every line; `GlobalEventID` unique across all files and both feeds; no duplicate content in the source | Duplicates only come from replay, so deduplication on the ID is safe for both feeds |
| `DATEADDED` equals the file's batch time for 100% of events and arrives in order | The streaming event-time column |
| `Day` is more than a day before `DATEADDED` for ~1.5% of events, up to 10 years; GDELT rounds vague dates ("last year") to exactly one month or year back | Late data is real and comes from the source, not the pipeline (section 8.4) |
| Actor countries are CAMEO alpha-3; location countries are FIPS 10-4 (`CH` = China, `UP` = Ukraine) | Both mapped to ISO-3 in Silver |
| 70% of event codes have a leading zero | Codes stay strings |
| Codes GDELT uses but its own lookup files lack: event code `106`, country `SSD`, FIPS `RB`, `OC`, `YI` | Documented supplements in the reference data |
| `Geo_Type = 0` ("no location") exists although the codebook lists only 1–5 | Treated as a missing location |
| The translated feed supplies 75–91% of events for countries such as Brazil, Indonesia and Sweden | Both feeds are ingested |
| Conflict share 30.1%; 57% of events have negative tone; Goldstein and tone correlate only weakly (0.33) | Both tone and Goldstein are kept as separate measures |

### 4.3 Reference data

Six lookup tables are built from GDELT's CAMEO files, a FIPS list and GeoNames by a one-off batch job ([ref_seed.py](../streaming/ref_seed.py), [lookups.py](../streaming/reference/lookups.py)) and stored as Iceberg tables in `lakehouse.ref`: CAMEO event codes (with Goldstein score and QuadClass), QuadClasses, CAMEO countries (with kind and ISO-3), actor types, FIPS countries (with ISO-3) and ISO countries (the dashboard's country dimension). All fixes to the source files (a corrupted label, a fused line, the missing codes) are applied in code and documented in [data/lookups/SOURCES.md](../data/lookups/SOURCES.md); the source files are never edited. The job fails before writing anything if a key is duplicated or a country code is unclassified.

---

## 5. Ingestion

Code: [ingestion/](../ingestion/).

- **Downloader:** builds file names from timestamps, skips existing files, verifies zip checksums, writes to a temporary file before renaming, and records GDELT's occasional missing batches without failing.
- **Producer:** reads files in batch order and sends **one Kafka message per GDELT line**, keyed by `GlobalEventID`:
  ```json
  {"v": 2, "feed": "events", "source_set": "english", "source_file": "20260101000000.export.CSV.zip",
   "batch_ts": "20260101000000", "line_no": 7, "raw": "<original tab-separated line>"}
  ```
- **Structural validation only:** 61 fields, a numeric ID, a 14-digit `DATEADDED`, valid UTF-8. Failing lines go to the dead-letter topic `gdelt.dlq` with an error. Content checks belong to Silver.
- **Replay pacing:** `--speed X` replays GDELT's timeline X times faster (180× = one 15-minute batch every 5 s), and no flag sends as fast as possible (backfill). Event timestamps are never modified.
- **Kafka:** `gdelt.events.raw` with 6 partitions and unlimited retention (the replayable log), zstd compression, idempotent producer.

---

## 6. Bronze layer

Code: [bronze_pipeline.py](../streaming/bronze_pipeline.py). One streaming query, Kafka → `lakehouse.bronze.events`, every 10 seconds.

**Purpose: a lossless, replayable copy of the stream.** Kafka is not long-term storage; Bronze is.

- The message envelope is parsed and the raw line is split into **61 string columns exactly as in the source** (empty stays empty). The original line can be rebuilt byte for byte, which a test checks.
- Messages that cannot be parsed are **kept**, marked `_parse_ok = false`, with the whole message in `_raw_unparsed`. Nothing is dropped.
- 11 metadata columns record lineage: source file and line, GDELT batch time, Kafka partition, offset and send time, processing time, envelope version.
- Partitioned by day of the GDELT batch. 72 columns.
- Exactly-once from Kafka (checkpointed offsets + Iceberg's idempotent commit). Measured latency from the producer's send to Bronze: about **5.5 s on average**, mostly the 10-second trigger interval.

---

## 7. Silver layer

Code: [silver_pipeline.py](../streaming/silver_pipeline.py). Two streaming queries read Bronze as a stream (Iceberg snapshots) with their own checkpoints:

```
Bronze ─► hard rules ─┬─ failed ─► silver.events_quarantine   (row kept as it arrived + reasons)
                      └─ passed ─► clean and type ─► deduplicate ─► enrich ─► flag and derive ─► silver.events
```

### 7.1 Hard rules → quarantine

A hard rule means the row cannot be used. Such rows are stored unchanged in the quarantine table with their reasons; they are never fixed or guessed.

| Rule | Fails when |
|---|---|
| E01 | The message could not be split into 61 fields |
| E02 | `GlobalEventID` is not numeric (deduplication key) |
| E03 / E04 | `Day` or `DATEADDED` is not a valid date (the two clocks) |
| E05 | QuadClass is not 1–4 |
| E06 | The CAMEO code hierarchy is broken (`0841` must start with `084`, which starts with `08`) |
| E07 | Goldstein or tone is missing or out of range (they are averaged in Gold) |

### 7.2 Cleaning, deduplication, enrichment

- **Typing:** strings become integers, doubles, dates and timestamps; empty becomes null; codes stay strings. A location with `Geo_Type = 0` is nulled as a whole; impossible coordinates are nulled and flagged.
- **Deduplication:** one row per `GlobalEventID`, with `dropDuplicatesWithinWatermark` and a 1-day watermark, so the state store (RocksDB) stays bounded. A file re-sent within a day of GDELT time is caught by the state; one re-sent later is dropped as late.
- **Enrichment:** 11 broadcast joins against the cached reference tables add labels (event, QuadClass, countries, actor types) and, most importantly, **ISO-3 country codes** for actors (from CAMEO) and locations (from FIPS), so every output uses one country key.

### 7.3 Soft flags and derived columns

Soft flags mark rows that are usable but unusual; the row stays in Silver and the flag is listed in `dq_flags`:

| Flags | Meaning |
|---|---|
| `unknown_event_code`, `unknown_actor_country`, `unknown_actor_type`, `unknown_geo_country` | A code is present but missing from the lookup (often the lookup's fault, so the event is kept) |
| `goldstein_mismatch`, `quad_root_mismatch` | The row disagrees with the CAMEO standard |
| `coverage_inconsistent` | Not sources ≤ articles ≤ mentions |
| `event_date_future`, `event_date_far_past` | Implausible report lag |
| `geo_out_of_range` | Coordinates were nulled |

Derived columns: `report_lag_days` and `is_late` (> 1 day), `is_conflict`, `is_material`, `is_dyadic`, `is_cross_border`, `tone_category`, `source_domain` and `registered_domain`. The last one is the project's **custom UDF**: a pandas UDF that uses the Public Suffix List (`news.bbc.co.uk` → `bbc.co.uk`), offline.

`silver.events` has 83 columns, partitioned by day of `DATEADDED` and bucketed into 16 buckets of the event ID. Rarely populated actor attributes (each ≤ 2.2% filled) and derivable date fields are left in Bronze.

---

## 8. Gold layer

Code: [gold_pipeline.py](../streaming/gold_pipeline.py), [gold_event_date.py](../streaming/gold_event_date.py), [serving.py](../streaming/serving.py). One Spark application with 7 streaming queries reading Silver (G4 runs one query per watermark).

### 8.1 Tables

| # | Table | Grain | Columns | Technique | Output mode |
|---|---|---|---|---|---|
| G1 | `events_15m` | 15-min window (`DATEADDED`) × action country | events, one count per QuadClass, conflict events, articles, article-weighted tone, stability index | tumbling window, 30-min watermark; per-QuadClass counts as conditional sums (the streaming stand-in for `pivot`) | **update**, upserted by `MERGE` |
| G2 | `events_hourly_sliding` | 1-h window sliding every 15 min × action country | events | sliding window | append |
| G3 | `daily_by_event_date` (+ log, `top_countries_daily`) | event date × action country × CAMEO root code | events, conflict events, late events, weighted tone | `foreachBatch`: batch totals appended to a log once, touched dates recomputed and `MERGE`d; top 10 per day with `row_number` and the share of the day; the custom **pandas UDAF** computes the weighted tone | append + `MERGE` in the sink |
| G4 | `daily_by_event_date_wm` | event date × action country, per watermark | events | watermark on the event date: 1 day and 7 days | append |
| G5 | `dyads_daily` | day × actor-1 country → actor-2 country | events, conflict events, articles, article-weighted tone, stability index | directed cross-border country pairs (who acts on whom) | **update**, upserted by `MERGE` |
| G6 | `data_quality_15m` | 15-min batch window × category × code | rows | union of the Silver and quarantine streams | append |

**Column rule:** Gold stores counts, sums and article-weighted means only, and only what a dashboard or check reads. Shares and plain averages cannot be combined across windows, days or countries, so the dashboard computes them from the counts.

### 8.2 Output modes

- **Update mode (G1, G5):** Spark re-emits a window every time its counts change, so the dashboard shows the current 15-minute window filling up instead of waiting 30 minutes for the watermark. The sink **upserts** by key, so each window is one row. A window is *provisional* until the watermark passes its end, then *final*; the ClickHouse view labels it accordingly.
- **Append mode (G2, G4, G6):** a window is written once, after the watermark closes it, and never changes.
- **G3:** the streaming query itself is stateless (append); the updating behaviour is a `MERGE` written in `foreachBatch`. This lets G3 accept reports of **any** lateness without unbounded streaming state, because its running totals live in an Iceberg table instead of Spark's state store.

### 8.3 Writing to two stores

Each Gold micro-batch is written to the Gold Iceberg table (the system of record) and then to ClickHouse (the serving copy), from the same computed rows. Retried batches are safe in both (section 3.5). If ClickHouse is down, the batch fails and is retried, so the serving copy never misses a committed batch. A recovery job can reload ClickHouse from Iceberg.

### 8.4 Late data: two approaches compared

GDELT keeps reporting events long after they happened, so a daily total by event date is never final. G3 accepts every report (`MERGE`); G4 uses a watermark on the event date and drops reports arriving later. On the full 10 days (both feeds, paced replay):

| Event date | All reports (G3) | Kept, 1-day watermark | Kept, 7-day watermark |
|---|---|---|---|
| Dec 25 | 256 | 59.8% (the first micro-batch is accepted whole: the watermark starts empty) | 100% |
| Dec 26–30 | 273–624 each | 0% | 100% |
| Dec 31 | 1,440 | 14.2% | 100% |
| Jan 1 | 97,830 | 98.6% (lost exactly its 1,361 late reports) | 100% |
| Jan 2 | 116,168 | 98.8% (lost exactly its 1,421 late reports) | 100% |
| Jan 3 | 120,894 | 99.3% (lost exactly its 856 late reports) | still open |

Overall, 1.54% of events are reported more than a day late, and 1.1% concern events before Dec 20 (the oldest from 2016). The 1-day watermark loses exactly the late reports of each day; the 7-day watermark keeps every closed day whole. Days after Jan 3 show no late reports yet because GDELT's lateness clusters at exactly 7, 30 and 365 days ("last week", "last month", "last year").

A short watermark gives results early but drops late reports; a longer one keeps more but needs more state and closes days later. The upsert approach keeps everything at the cost of rewriting earlier days.

---

## 9. Batch analytics

Two batch Spark jobs run on demand (`docker compose run --rm spark-analytics a1|a2`). They read the Silver, Gold and reference tables and write `lakehouse.analytics.*`; they never feed the main dashboard (Kappa rule 6). Each run also copies its results to ClickHouse for the analytics dashboard.

### 9.1 A1: join, pivot and plan study

[a1_join_study.py](../analytics/a1_join_study.py) produces the evidence for the Spark requirements that streaming does not cover:

- **pivot**: events per country × CAMEO root code (one column per root code), from G3;
- **unpivot**: the three location groups of every event stacked into rows (`stack`), written with the same partition layout as `silver.events` (`days(dateadded_ts)` + `bucket(16, global_event_id)`);
- **joins**, each run with Spark's adaptive execution off so the recorded plan is the plan that ran:

| Experiment | Plan | Shuffles |
|---|---|---|
| locations × countries, broadcast | `BroadcastHashJoin` | 0 |
| the same join, broadcast disabled | `SortMergeJoin` | 2 |
| events × locations, sort-merge | `SortMergeJoin` | 2 |
| events × locations, **storage-partitioned** (bucketed) | `SortMergeJoin` | **0** |
| events × locations × countries × event codes | one partitioned `SortMergeJoin` + 2 `BroadcastHashJoin` | 0 |

- **partition pruning**: the same aggregation over all days and over one day, with the number of files Iceberg plans to read;
- **caching**: the same aggregation without and with a cached input (`InMemoryTableScan`).

Measured on the full 10 days (1,524,281 events, 3,838,530 locations), with the streaming jobs stopped; best of two runs on one machine:

| Experiment | Rows | Shuffles | Seconds |
|---|---|---|---|
| Broadcast hash join (locations × countries) | 3,838,530 | 0 | 0.94 |
| Same join, broadcast disabled (sort-merge) | 3,838,530 | 2 | 1.75 |
| Events × locations, sort-merge | 3,838,530 | 2 | 3.11 |
| Events × locations, **storage-partitioned** | 3,838,530 | **0** | **2.74** |
| Events × locations × countries × event codes | 3,838,530 | 0 | 2.48 |
| Aggregation, all days | 242 | 1 | 1.17 (528 of 528 files) |
| Same aggregation, one day (**partition pruning**) | 224 | 1 | 0.26 (**48 of 528 files**) |
| Aggregation, no cache | 20 | 1 | 1.16 |
| Same aggregation, **cached** | 20 | 1 | 0.40 |

Every join strategy returns the same rows. Broadcasting is fastest when one side is small. For two large tables, the storage-partitioned join removes both shuffles and saves about 12% here; the gain grows with data size, since a shuffle moves the whole of both tables. Partition pruning reads 9% of the files and is 4.5× faster. Timings on one machine are indicative; the plans are the evidence.

### 9.2 A2: conflict classifier (MLlib)

[a2_conflict_classifier.py](../analytics/a2_conflict_classifier.py) asks whether an event's **context** (actor types and countries, the action country, the feed, the news outlet, tone and coverage) predicts whether it is a conflict.

- **MLlib pipeline:** `StringIndexer` (unseen values kept) → `OneHotEncoder` → `VectorAssembler` → `LogisticRegression` (L2-regularised).
- **No label leakage:** conflict is defined by QuadClass, which the event code defines; event codes, QuadClass, `is_material` and the Goldstein score (fixed per event code) are not features.
- **Split by time:** trained on the earliest 80% of publication time, tested on the rest. A random split would put events from the same article (about 3.5 per article, sharing tone and source) on both sides.
- **Baseline:** always predicting "no conflict".

| Sample | Training / test events | Baseline accuracy | Accuracy | AUC | Precision | Recall | F1 |
|---|---|---|---|---|---|---|---|
| 10 days (test from Jan 9, 01:15; 29.7% conflict) | 1,219,754 / 304,527 | 70.3% | 72.7% | 0.725 | 59.8% | 24.7% | 0.349 |

Context carries real signal (AUC 0.725, well above 0.5) but beats the baseline by only 2.4 points of accuracy and finds a quarter of the conflicts at the default threshold; when it does predict conflict it is right 60% of the time. The event type matters, and context only partly substitutes for it.

---

## 10. Serving and dashboards

- **ClickHouse** holds one table per Gold table (`ReplacingMergeTree`, newest version wins), a country dimension, the analytics results, and views that deduplicate (`FINAL`), add country names, and provide additive helper columns so weighted means can be recombined over any range. Two users: a writer for Spark and a read-only user for Superset. The schema ([schema.sql](../storage/clickhouse/schema.sql)) is reapplied idempotently on every start.
- **Superset**, defined in code ([build_bundle.py](../superset/build_bundle.py)) with stable IDs so a re-import updates instead of duplicating:
  - *GDELT global news: live overview*, 13 charts, refreshed every 10 seconds, all by publication time, with one Period filter (the latest hour, 24 hours, week, month or year of data, or all time; counted back from the newest GDELT window, so it follows a replay): cards (events, conflict share, article-weighted tone, countries); a world map of conflict share and a table of top countries; events per 15 minutes by QuadClass, conflict share by continent, events per hour for the top countries (sliding window); sentiment (article-weighted tone and stability over time, the most negatively reported countries); relationships (a directed graph of the 40 strongest country pairs, and a table of top pairs). Pipeline measurements are not on this dashboard: the late-data comparison (G3 vs G4) is read from the ClickHouse view `v_late_data_completeness` for this report, and the data-quality counts (G6, `v_data_quality_15m`) are shown in Grafana (section 12).
  - *GNIP analytics: Spark study (A1) and conflict classifier (A2)*, 3 tables: A1's experiments and its pivot, and A2's test metrics against the baseline, each for the latest run. Every run is kept in ClickHouse (keyed by run ID), so runs on different data volumes can be compared with one query. Before the jobs have run, the tables are empty rather than broken.

---

## 11. Deployment on Kubernetes

The whole platform runs on a single-node Kubernetes cluster (Minikube 1.37, Docker driver, 14 CPUs, 18 GB). One script deploys it from the repository ([k8s_up.ps1](../scripts/k8s_up.ps1)); the manifests are in [deployment/k8s/](../deployment/k8s/).

### 11.1 Workloads

| Component | Kubernetes object | State |
|---|---|---|
| Kafka, MinIO, ClickHouse, Superset's Postgres | StatefulSet, one replica each | PersistentVolumeClaim |
| Apache Polaris (Iceberg REST catalog) and its PostgreSQL | Deployment; StatefulSet | PostgreSQL volume |
| Polaris bootstrap (realm, root principal) and setup (catalog on MinIO) | Jobs, idempotent | — |
| Bronze, Silver, Gold streaming jobs | Deployment per job (`Recreate`: two drivers must never write one checkpoint) | Checkpoints on MinIO |
| Superset | Deployment | Metadata in Postgres |
| Bucket and service account, ClickHouse schema, Kafka topics, reference tables | Jobs, re-run on every deploy (all idempotent) | — |
| Producer, A1, A2, serving reload | Jobs created on demand ([k8s_publish.ps1](../scripts/k8s_publish.ps1), [k8s_job.ps1](../scripts/k8s_job.ps1)) | Producer ledger on a volume |
| Demo control panel | Deployment with its own service account; starts the producer and the snapshot / restore Jobs through the Kubernetes API ([demo](../deployment/k8s/demo)) | Snapshot in MinIO and a second Kafka volume |

- **Catalog credentials:** Spark authenticates to Polaris with OAuth client credentials. One init container per Spark pod ([spark-init.sh](../deployment/k8s/spark/spark-init.sh)) writes its `spark-defaults.conf` from the ConfigMap template plus the credential from the Secret, so the credential is in no ConfigMap and on no command line, then waits for the tables the job reads.
- **Configuration without copies:** Kustomize generates the ConfigMaps from the repository's files (Spark defaults for Kubernetes, ClickHouse schema, Superset bundle) and the Secret from `.env`. A ConfigMap's name carries a hash of its content, so a changed configuration file rolls the pods that use it.
- **Spark on Kubernetes:** each streaming job's pod is its Spark driver (client mode); the driver asks the Kubernetes API for its executor pods (a service account with a Role limited to pods, services and config maps). Executor pods are owned by the driver pod and disappear with it. The code is baked into an application image, because executors run the pandas UDFs too.
- **Start order by init containers:** Bronze waits for the Kafka topic and the catalog; Silver for the reference tables and `bronze.events`; Gold for the Silver tables and the ClickHouse schema; Superset for its database and the ClickHouse views. A fresh deploy therefore starts in the right order without restarts.
- **Ingestion inside the cluster:** the producer runs as a Job next to Kafka, reading the GDELT files copied onto the node. An earlier version published from the host through `kubectl port-forward`, which failed twice under load.

### 11.2 Sizing

Memory is the scarce resource on one node. Sizes come from measurements under the 10-day load (`kubectl top`), not from defaults:

| Pod | Measured | Limit |
|---|---|---|
| Gold executor (2 cores) | 2.1 GB peak (was 2.4 GB, 97% of its limit, before the native-memory settings below) | 1 GB heap + 1.5 GB overhead |
| Gold driver (7 queries; ClickHouse writes in its Python process) | 1.7 GB peak (was 2.2 GB) | 3 GB |
| Silver executor (2 cores) | 2.0 GB peak (was 2.4 GB, 95%) | 1 GB heap + 1.5 GB overhead |
| Kafka | at its limit at 1.5 GB | 3 GB (1 GB heap, the rest page cache) |

Each executor's memory outside the Java heap is set explicitly (pandas workers and RocksDB live there), and RocksDB is capped at 256 MB. Two settings cut that native memory by about 350 MB per executor (peaks measured on the 9-day preload): checkpoints go through Hadoop's cached `FileSystem` instead of `FileContext`, which built a new S3A client, with its own thread pool, on nearly every call (up to 1,800 threads in one Gold executor, now about 300); and `MALLOC_ARENA_MAX=2` stops glibc from keeping about 100 malloc arenas per JVM. Bronze and Silver read at most 100,000 and 50,000 rows per micro-batch, so their memory does not depend on the backlog; Gold reads whole Silver snapshots (lesson 11). The cluster needed Docker Desktop's VM raised from 16 to 24 GB: at 16 GB the node was stalled on memory 44% of the time (lesson 10).

### 11.3 Results

The full 10 days (1,524,281 events, both feeds) produce **exactly the Compose results in every layer**:

| Check | Kubernetes = Compose |
|---|---|
| Kafka = Bronze = Silver | 1,524,281 (all distinct, 0 quarantined, 0 unknown codes) |
| G1 = G3 | 1,524,281 |
| G1 final windows = G6 valid | 1,521,990 |
| G2 hour-aligned windows / G5 cross-border | 1,521,078 / 280,929 |
| A1 / A2 as Jobs | Same plans and results; A2 accuracy 72.7% vs 70.3% baseline, AUC 0.725 |

Publishing took 4 min 24 s (paced at 3,600× real time) and Gold caught up 2 minutes after the last file. An automated end-to-end test ([k8s_e2e_test.ps1](../scripts/k8s_e2e_test.ps1)) adds **failure tests**: it deletes the Kafka pod, the three driver pods and an executor while idle, and kills executors and the Gold driver while a full re-send is being processed. Kubernetes recreates every pod, the jobs resume from their checkpoints, and every count stays exact (51 checks, section 13).

### 11.4 Audit under load

The whole pipeline was measured under its heaviest load (9 days preloaded at 3600×, three runs from a reset; Prometheus, logs, ClickHouse's query log and Iceberg's metadata):
- **Memory and connections:** executors peak at 81–85% of their limits, the node at 63% with no memory pressure; no error in any log or in ClickHouse.
- **Bottleneck:** Gold, whose 7 queries share one 2-core executor. Its micro-batches take 6–10 s on average against the 10-second trigger, so it catches up within about a minute after the producer stops. Durations do not grow with the history, so a longer preload takes proportionally longer at the same pace.
- **Fixed:** G3 and G6 read every Silver micro-batch twice (G3 joins two aggregations of the batch, G6 unioned two selects of the same stream). G6 now builds its rows from one scan, and G3 caches the 7 columns it needs, which made its batches about 12% faster; caching the whole batch had made them 27% slower. Iceberg's REST authentication is now configured explicitly instead of guessed.
- **Kept on purpose:** one query per output table, although Silver reads Bronze twice and Gold reads Silver 7 times: each table stays exactly-once with its own checkpoint (lesson 4).

### 11.5 Capacity

**Question:** what event rate can the pipeline sustain, and what happens above it? The producer can send far faster than the pipeline processes, so it stands in for a flood of incoming events.

**Method:** from a reset, all 10 days (1,524,281 events) were published unpaced, about 44,000 events/s, so Kafka held the whole backlog after 34 s. For each layer, the time until it had processed every event gives its effective throughput. Each run also checked the totals and the rows dropped by watermarks. The node's sleep was disabled: a first attempt measured 14 minutes in which Windows had put the machine, and with it the whole cluster, to sleep.

| | A: the deployed settings | B: larger batches, 3-core Gold | C: larger Bronze batches, Silver uncapped, 3-core Gold |
|---|---|---|---|
| Settings | Bronze ≤ 100,000 and Silver ≤ 50,000 rows per micro-batch; Gold 2 cores | Bronze 200,000, Silver 100,000; Gold 3 cores, 1.5 GB heaps | Bronze 200,000, Silver no cap; Gold 3 cores, 1.5 GB heaps |
| Bronze / Silver done | 175 s / 185 s | 110 s / 150 s | 100 s / 140 s |
| Gold done (end to end) | 190 s: **~8,000 events/s** | 160 s: ~9,500 events/s | 150 s: ~10,200 events/s |
| Events lost in Gold's windows | **0** | 15,423 (1%) | 47 |
| Gold executor peak memory | 82% | 90% | 88% |

**Findings:**
- **The deployed settings sustain about 8,000 events/s on one node, with no loss** under the flood (only G4 drops late reports, by design). Bronze's batch cap sets the pace: at most 100,000 messages per 10-second micro-batch; Silver and Gold finish within 15 s of Bronze.
- **Above that rate the backlog waits in Kafka.** Nothing is lost, but the dashboards fall behind for as long as the input stays above capacity. Live GDELT averages about 1.8 events/s, so this only matters for replays and backfills.
- **Larger batches were faster but lost data.** Bigger micro-batches break the time order Gold's 30-minute watermark relies on. In B, Silver's cap split Bronze's larger micro-batches. In C, with a large backlog, Bronze's capped reads let Kafka's 6 partitions drift apart in time. Either way some events arrived "late" and were dropped from the windows, silently, as in lesson 11. Scaling safely would need a longer Gold watermark (windows final later) or more nodes, not bigger batches; the deployed settings were kept.
- **Revised after the 6-month preload (section 11.7):** "no loss" held for these 10 days only. Silver's cap reordered one day boundary in 6 months, so Silver's cap was removed. The flood has not been re-measured with that change.

### 11.6 Problems found on the way

Kubernetes exposed problems that Docker Compose hid. All are fixed:

- **Service links:** a Service named `kafka` or `superset` makes Kubernetes inject `KAFKA_PORT` / `SUPERSET_PORT` (`tcp://…`) into pods, which those images read as their own settings and fail; turned off per pod.
- **Memory limits:** executors and drivers killed for running out of memory, and Kafka thrashing at its limit (lesson 10).
- **A row cap that dropped data** silently (lesson 11).
- **Silent stalls and failed commits:** Gold's queries sharing one ClickHouse session stalled for two hours, and the SQLite catalog failed concurrent commits, once leaving a checkpoint pointing at a snapshot that never became part of its table (lesson 12).
- **The catalog:** the Iceberg reference server (one SQLite file) failed concurrent commits; replaced by Apache Polaris on PostgreSQL (lesson 12).
- **A reset that did not reset:** Minikube's storage provisioner reuses a folder per volume-claim name and did not delete it, so re-created volumes got the old Kafka log back. The reset now deletes the old volumes and their folders.

### 11.7 The 6-month run

The final demo state holds 2026-01-01 to 06-16 as history (31,869 GDELT files, **27,445,210 events**, 18× the 10-day data) and leaves 06-16 to 06-30 (2,331,286 events) for the control panel to stream.

**The first attempt failed, on problems 10 days never showed.** Each kind grows with something the 10-day runs kept small:
- **With the number of days: A1 ran out of heap.** `event_locations` is partitioned by day × 16 buckets: about 160 partitions at 10 days, about 2,650 at 6 months. Iceberg's default (fanout) writer keeps one Parquet writer open for every partition a task touches. *Fix:* the analytics writes turn fanout off, so each task sorts its rows by partition and keeps one file open.
- **With the number of rare coincidences: 12,153 events missing from G1** (0.044%, all of Feb 5 22:00–24:00). Silver's row cap split a Bronze snapshot that spanned midnight and committed Feb 6 before Feb 5's last two hours (lesson 11). A Gold-only replay could not repair it, because the order is in Silver's history. *Fix:* Silver reads whole Bronze snapshots.
- **With running time: Gold's driver ran out of heap once** (Spark's default 1 GB for 7 queries, in a run 18× longer). It restarted from its checkpoint without loss. *Fix:* a 1.5 GB driver heap.

**The second run, from a reset, with all three fixes:** 1 h 37 min in total.

| Step | Time |
|---|---|
| Pre-flight (count the events in 34,749 files) | 12:49 |
| Reset and deploy | 2:30 |
| Publish at 3600× (copy onto the node 2:28, then ~6,900 events/s) | 1:09:00 |
| Bronze, Silver and Gold settle after the last file | 1:02 |
| A1 / A2 | 7:20 / 3:04 |
| Snapshot for the demo restore | 1:32 |

- **No data lost:** Bronze 27,445,210; Silver 27,445,114 plus 96 quarantined; G1 = G3 = 27,445,114, in Iceberg and in ClickHouse.
- **Resources:** Silver and Gold executors peaked at 89% of their memory limits, the node at 71%; no pod restarted. Storage: MinIO 8.0 GB (Silver 4.1 GB in 9,040 small files), Kafka 3.6 GB plus its 3.6 GB snapshot copy, ClickHouse 263 MB.
- **A1 at scale:** 68.5 million location rows; the storage-partitioned join took 29 s against 47 s with a shuffle; partition pruning 0.16 s against 10.8 s; the cache 0.8 s against 11 s. **A2:** trained on 22.0 million events, accuracy 0.751 against a 0.730 baseline.

**The demo rehearsal on this state** (through the control panel): the first new batch reached Kafka 15 s after *Start*; a live switch from 900× to 3600× worked without a restart; the half month (2,331,286 events) was published in 7 min 47 s and Gold settled 51 s later (G1 = G3 = 29,776,383). The **restore took 160 s** (Iceberg rollback 92 s, Kafka's log 46 s) and returned every count to the snapshot's. Before it, a fourth problem of scale showed: after the preload's ~4,000 catalog commits, **Polaris** sat at its 1 GiB memory limit, spending 8 cores on garbage collection; its health check failed and Silver and Gold could not reach the catalog. Only 53 MB was live: the image lets the JVM use 80% of the limit as heap, too little remains for the rest. *Fix:* 2 GiB with the heap capped at half; a second stream-and-restore then peaked at 1.2 GiB, and the restore (181 s) again returned every count to the snapshot's.

The lesson for testing: a test at 10 days shows that 10 days work. Problems that grow with partitions, coincidences or running time need the real volume, so run it well before the deadline.

---

## 12. Monitoring

**Prometheus collects metrics and Grafana visualises them** ([deployment/k8s/monitoring/](../deployment/k8s/monitoring/), installed with [k8s_monitoring.ps1](../scripts/k8s_monitoring.ps1)). Monitoring runs in its own namespace, so resetting GNIP leaves it intact.

**Decision: no alerting.** There is no Alertmanager and there are no alert rules; problems show as red and orange thresholds on the dashboard. The architecture document asks for alerts on failures, lag and processing errors; this simplification is a deliberate deviation, chosen because nobody would receive notifications for a local single-machine deployment.

### 12.1 What is collected

| Source | Metrics |
|---|---|
| **The Spark drivers** (our code: the progress listener that writes the log lines also serves Prometheus metrics, [common.py](../streaming/common.py)) | Per streaming query: rows read and written, micro-batches, batch duration, rows/s, **wall-clock time of the last progress event** (Spark reports one per trigger, also when idle, so a stuck batch is visible), watermark, state rows, rows dropped by the watermark, Kafka offsets not yet read by Bronze |
| kube-state-metrics, cAdvisor | Memory and CPU per pod against its limit, restarts, out-of-memory kills |
| node-exporter | Node memory, memory pressure (share of time stalled), disk usage |
| MinIO, ClickHouse, Polaris (built-in endpoints) | Lakehouse size and object count; inserted rows, failed queries; catalog requests and errors |
| ClickHouse (Grafana data source, read-only user) | Data quality: valid vs quarantined rows, soft flags (G6) |

Spark's Kafka source keeps its own offsets in its checkpoint, so Kafka's usual consumer-group lag does not apply; the backlog comes from Spark's progress events instead.

### 12.2 Dashboard

One Grafana dashboard, *GNIP pipeline (Kubernetes)*, generated from code ([build_dashboard.py](../deployment/k8s/monitoring/build_dashboard.py)) like the Superset dashboards. A first version had 17 time-series charts, mostly one line per streaming query; it was hard to read. The final design has **15 panels in four rows, one per question an operator asks**, read top to bottom. Most panels are single numbers coloured **green / orange / red**, so the state is visible at a glance:

| Row | Question | Panels |
|---|---|---|
| 1 | Is the pipeline healthy right now? | Seconds since the last progress, per job (red above 10 minutes: a stuck micro-batch); Kafka backlog; restarts in the last hour; out-of-memory kills; late rows dropped (excluding G4, which drops by design); components Prometheus cannot reach |
| 2 | Is data flowing? | One chart, rows per second with one line per layer (Bronze, Silver, Gold) |
| 3 | Are we running out of resources? | Memory per pod as a share of its limit, as sorted bars (the 10 fullest; red above 95%); node memory, disk and memory pressure as gauges |
| 4 | What has been processed? | Events validated and quarantine share (G6, from ClickHouse), lakehouse size, ClickHouse failed queries |

Detail metrics (batch duration and state rows per query, watermarks, CPU) stay in Prometheus for debugging but are not on the dashboard. Every problem in section 11.4 was diagnosed by hand, from logs and `kubectl top`; each now shows as a coloured number in row 1 or 3: an out-of-memory kill, a stalled query, late rows dropped, a pod near its memory limit, memory pressure on the node.

---

## 13. Testing and verification

| Level | What it covers | Result |
|---|---|---|
| Unit tests (host) | Parser, pacing, lookup builders | 31 passed |
| Unit tests (Spark image) | Every Bronze rule, every Silver hard rule and soft flag, deduplication, enrichment, every Gold table, the sinks (including retries and a real update-mode stream over two micro-batches), A1 (including a storage-partitioned join with 0 shuffles), A2 (no leakage, time split, a real fit) and the streaming metrics | 61 passed |
| End-to-end test ([e2e_test.ps1](../scripts/e2e_test.ps1)) | From empty volumes: files → producer → Kafka → Bronze → Silver → Gold → ClickHouse → Superset; then restart from checkpoints, a producer re-run (ledger) and a full re-send (deduplication). Every chart's own query is executed on both dashboards. | **48 checks**: all passed on the full 10 days (1,524,281 events, both feeds) in 13 minutes, and in about 5 minutes on a 2-hour sample; a `-Quick` mode runs 40 checks in about 2.5 minutes |
| End-to-end test on Kubernetes ([k8s_e2e_test.ps1](../scripts/k8s_e2e_test.ps1)) | The same checks (shared code, [e2e_lib.ps1](../scripts/e2e_lib.ps1)), run inside the cluster, from a reset; the restart step is replaced by failure tests: deleting the Kafka pod, the three drivers and an executor while idle, and killing executors and the Gold driver during a full re-send | **51 checks**: all passed, in about 7 minutes on a 2-hour sample; the 10 days were verified by hand with the same queries (section 11.3) |

Examples of what the end-to-end test asserts: Kafka = Bronze = expected count computed from the files; Silver + quarantine = distinct event IDs; Silver IDs unique; no unknown codes; G1 = all Silver events and its final windows = Silver events in closed windows; G3 = all Silver events with one row per key; G5 = Silver cross-border events; ClickHouse = Iceberg for every served table; nothing changes after a restart or a full re-send; the analytics dashboard loads before any job has run.

### 13.1 Coverage of the course's Spark requirements

| Requirement | Where |
|---|---|
| Window functions, advanced aggregations | G1, G2, G5 time windows; `row_number` and the windowed share of the day in G3 |
| Pivot / unpivot | Conditional sums in G1 (streaming); `pivot` and `stack` unpivot in A1 |
| Custom aggregation functions | Weighted-tone pandas UDAF in G3 |
| Multi-stage transformations, chaining, custom UDFs | Silver; `registered_domain` pandas UDF |
| Broadcast joins, multi-join | 11 broadcast joins in Silver; A1 |
| Sort-merge joins | A1: sort-merge vs broadcast vs storage-partitioned (bucketed) join, with plans |
| Partition pruning, bucketing | Day/month partitions; `bucket(16, global_event_id)` in Silver; A1 measures files pruned and a join without shuffle on the shared layout |
| Caching, execution plans | Cached reference tables; `persist` in the sinks; A1 records executed plans and a cached vs uncached run |
| Structured Streaming, output modes | Append (Bronze, Silver, G2, G4, G6), update (G1, G5) |
| Watermarking, late data | Silver deduplication; Gold windows; G3 vs G4 |
| State management, exactly-once | RocksDB state stores; checkpoints; idempotent sinks |
| Machine learning (MLlib) | A2 |

---

## 14. Status and next steps

**Done:** ingestion, Bronze, Silver, Gold (G1–G6), the ClickHouse serving copy, both dashboards, the batch analytics (A1, A2), the Kubernetes deployment, monitoring, and the test suites. The full 10 days (1,524,281 events, both feeds) give identical results on Docker Compose and on Kubernetes.

**Demo:** a control panel in the cluster streams the events after a cutoff (9 days of history + 1 day live for testing) at a chosen speed, with pause and resume, and restores the start state for the next run: Kafka's volume is copied, the Iceberg tables are rolled back to a tag, and checkpoints, ClickHouse and the producer ledger are restored from copies. After a restore every count equals the snapshot's, and streaming the day again gives exactly the full 10-day results ([demo.md](demo.md)).

**Next:**
1. Rehearse the demo with the panel.
2. Last: the final data, 6 months from 2026-01-01 (5.5 months of history, half a month streamed live); update this report's numbers.

**Known limitations:**
- **Catalog:** one Polaris replica and one PostgreSQL. Spark authenticates as the root principal; a least-privilege principal (only `CATALOG_MANAGE_CONTENT` on the `gnip` catalog) is not set up. Docker Compose, the development loop, still uses the SQLite reference server.
- **No alerting:** monitoring shows problems but notifies nobody (section 12).
- **One node:** a single Kafka broker with replication factor 1, one replica of every service; a node failure stops everything (the data survives on its volumes). A production cluster would use three brokers and several nodes.
- **Access through port-forwards** to the UIs, which stop after a connection error.
- DLQ messages stay in Kafka (14-day retention) and do not reach the lakehouse.
- The quarantine table is not deduplicated.
- No Iceberg maintenance job, by choice (simplicity): snapshots and the files replaced by `MERGE` accumulate, and Silver writes small files (~400 KB; about 9,000 for 6 months), which adds a few seconds to batch reads. A production system would compact (`rewrite_data_files`) and expire snapshots on a schedule.
- The pipeline sustains about 8,000 events/s on one node (section 11.5, measured before Silver's cap was removed); above that, the backlog waits in Kafka and the dashboards fall behind. Larger batches would be faster but drop late rows from Gold's windows.
- No alerting on a growing Kafka backlog: the metric is on the Grafana dashboard, but nobody is notified.

---


## 15. Lessons learned

These are the lessons that shaped the project most: two technology choices and the problems that changed the design. Each notes the guideline category it belongs to. Lessons 10–12 come from the Kubernetes and monitoring stages. Every mistake found and fixed during development, the raw material for these lessons, is listed in [fixes_log.md](fixes_log.md).

### Lesson 1: Iceberg instead of plain Parquet folders

*Category: Data Storage*

#### Problem Description
- **Context:** Three lake layers (Bronze, Silver, Gold) are written by streaming jobs, and two of them are read by streaming jobs.
- **Challenges:** A plain folder of Parquet files has no atomic commit: a reader can see a half-written micro-batch. Spark's file sink tracks its commits in its own `_spark_metadata` log, which only Spark readers honour. There is no upsert and no history to read incrementally from.
- **System impact:** Without a table format, the layers could not safely stream into each other, and update-style Gold tables would need full rewrites.

#### Approaches Tried
- **Plain Parquet with Spark's file sink:** fewest moving parts, but none of the guarantees above.
- **Apache Iceberg with a REST catalog** (the architecture's choice): one more service and a strict version set (Spark 3.5.9, Iceberg 1.10.1), in exchange for table semantics.

#### Final Solution
Iceberg provides, and the project uses:
- **Atomic commits** per micro-batch: Kafka → Bronze → Silver are exactly-once with the built-in sink.
- **Incremental streaming reads by snapshot:** Silver reads Bronze and Gold reads Silver as streams.
- **`MERGE`:** G1 and G5 (update mode) and G3 (unlimited lateness).
- **Hidden partitioning:** `days(...)` plus `bucket(16, global_event_id)` on Silver. In A1 this lets Spark join two tables with **0 shuffles instead of 2** (storage-partitioned join).
- Parquet with zstd underneath.

The costs, met in practice:
- An Iceberg streaming read accepts **appends only**, so Silver must never update or delete; corrections are made by replay (Lesson 6).
- Every micro-batch is a snapshot, and `MERGE` leaves replaced files on disk until snapshots expire. There is no maintenance job yet. Expiring too early would break downstream readers, which read by snapshot.

#### Key Takeaways
- For streaming between layers, the table format is what makes "exactly-once" and "read only what is new" possible; files alone are not enough.
- A table format brings operational duties (snapshot expiry, small files) that grow with how often you commit, not with how much data you have.

### Lesson 2: ClickHouse rather than Cassandra or MongoDB for serving

*Category: System Integration (serving / NoSQL)*

#### Problem Description
- **Context:** The dashboard groups and filters by time, country and event category, and refreshes every 10 seconds. Writes come from Spark micro-batches that may be retried. The course asks for a NoSQL database.
- **Challenges:** Pick a store that answers ad-hoc aggregations fast, accepts repeated writes without double-counting, and connects to Superset.
- **System impact:** The serving store decides how fast and how correct the dashboard is.

#### Approaches Tried
These were compared on paper; only ClickHouse was built.
- **Cassandra:** wide-column and built for writes and key lookups. It is query-first: each dashboard question needs its own table, and there are no ad-hoc `GROUP BY`s or joins, so aggregation would move into application code.
- **MongoDB:** a document store with an aggregation pipeline, but row-oriented storage for scan-heavy aggregations, and no SQL for Superset without an extra layer.
- **ClickHouse:** a column-oriented SQL database built for aggregation queries, with a native Superset driver.

#### Final Solution
- ClickHouse is the serving copy; Iceberg stays the system of record.
- Every Gold table is a `ReplacingMergeTree` keyed on its grain with the processing time as its version. A retried micro-batch or an update-mode upsert replaces rows instead of adding them, and views read with `FINAL`.
- Superset uses a read-only user; Spark's writer has only `SELECT` and `INSERT` (the analytics tables are keyed by run, so even they need no deletes).
- If ClickHouse is lost, `spark-serving-reload` rebuilds it from Iceberg.
- The instructor accepted ClickHouse for the NoSQL requirement.

The costs:
- Deduplication happens during background merges, so every read must use `FINAL` (done in the views).
- Iceberg and ClickHouse writes are not one transaction. Correctness comes from idempotence, which the end-to-end test checks (ClickHouse = Iceberg, before and after a restart and a full re-send).

#### Key Takeaways
- Choose the serving store by its query pattern. Dashboards are aggregations, which favours a columnar engine over a key-value or document store.
- An engine that turns repeated writes into replacements is the simplest route to retry-safe serving.

### Lesson 3: Late data comes from the source, and watermarks depend on batch size

*Category: Stream Processing (windowing) / Data Ingestion (late-arriving data)*

#### Problem Description
- **Context:** Each record has `Day` (when the event happened) and `DATEADDED` (when GDELT published it). The replay producer sends everything in order, yet reports about old events keep arriving. GDELT reports events years after they happened.
- **Challenges:**
  - Choose a time column for windows, and a policy for late reports.
  - The first 10-day comparison then showed a 1-day watermark keeping 100% of Jan 1–3, despite about 1,000 late reports per day.
- **System impact:** Either real data is dropped, or state grows without bound, and the late-data numbers in the report would have been wrong.

#### Approaches Tried
- **A watermark on `Day` everywhere:** daily totals would lose every report older than the watermark.
- **Windows on `DATEADDED`, and a separate mechanism for event-date totals.**
- To explain the 100%: checked the aggregation (correct), then the micro-batch sizes. The unpaced replay had read several days in one micro-batch.

#### Final Solution
- Windows and deduplication use `DATEADDED` (30-minute watermark; 1 day for deduplication).
- Event-date totals exist twice, on purpose:
  - G3 accepts any lateness through `MERGE`, with its running totals kept in an Iceberg table instead of Spark state;
  - G4 uses 1-day and 7-day watermarks.
- A watermark only moves between micro-batches, so late-data measurements use a paced replay (`--speed 3600`).
- Measured on the full 10 days (both feeds, paced): the 1-day watermark kept 0% of the reports for Dec 26–30 and 98.6% for Jan 1 (it lost exactly that day's 1,361 late reports); the 7-day watermark kept 100% of the closed days.

#### Key Takeaways
- Lateness here is the source's meaning (articles about the past), not transport delay.
- Keep event time and processing time as separate columns from the first layer.
- Streaming results depend on how the data is chunked; control the pace when you measure.

### Lesson 4: Exactly-once is a property of each hop, not of the pipeline

*Category: Stream Processing (exactly-once) / Fault Tolerance*

#### Problem Description
- **Context:** Data is re-sent after producer crashes and deliberately in tests (`--force`), and Spark retries micro-batches after failures.
- **Challenges:** The producer is at-least-once, and ClickHouse shares no transaction with Spark.
- **System impact:** Duplicated counts on the dashboard.

#### Approaches Tried
- **Relying on Spark checkpoints alone:** they guarantee nothing for writes made inside `foreachBatch`.
- **One query writing several tables from `foreachBatch`:** loses the Iceberg sink's built-in exactly-once.

#### Final Solution
- **Producer:** idempotent Kafka client plus a ledger of acknowledged files.
- **Kafka → Bronze → Silver:** Iceberg's streaming sink, one query per output table; Silver deduplicates on the event ID within a 1-day watermark.
- **Gold:**
  - Iceberg appends tagged with (query, batch id) and skipped if already present;
  - `MERGE` for upserts;
  - ClickHouse `ReplacingMergeTree` (Lesson 2).
- **Verified:** a full re-send doubles Bronze (21,318 rows) and leaves Silver, Gold and ClickHouse unchanged; a restart of every job resumes from its checkpoint without duplicates.
- **A bug found on the way:** `writeStream.foreachBatch(f).toTable(t)` silently ignores `f`. Gold reached Iceberg but not ClickHouse until the end-to-end test compared the two. It was fixed with `.start()`, and a regression test covers it.

#### Key Takeaways
- State the guarantee per hop and make every external write idempotent. "Effectively once" results are achievable and testable; claiming end-to-end exactly-once would be wrong.
- Silent failures show up only when the outputs are compared end to end.

### Lesson 5: Output modes are an engine feature, not a sink pattern

*Category: Stream Processing (state management)*

#### Problem Description
- **Context:** The course asks for various output modes. G3 updates its tables, so it seemed to cover update mode.
- **Challenges:**
  - G3's query has no streaming aggregation; its updates are a `MERGE` in our own code, so every query was in fact append mode.
  - Append mode also kept the dashboard 30 minutes of GDELT time behind the data.
- **System impact:** A requirement gap and a stale dashboard.

#### Approaches Tried
- **A second, update-mode copy of G1 (G1-live) next to the append-mode G1.** It worked, but its final windows equalled G1 row for row: the same data stored twice, with twice the tests.

#### Final Solution
- G1 itself runs in update mode, upserted by a generic `MergeSink`. A `status` column in ClickHouse labels each window provisional or final. G5 uses the same pattern, and append mode remains in G2, G4 and G6.
- Verified on the full 10 days: G1 holds all 1,524,281 events, and its final windows hold 1,521,990, equal to Silver in closed windows. On the 2-hour sample, 42 windows were emitted again with new counts and resolved to one row each.

#### Key Takeaways
- Output modes describe how Spark emits a stateful aggregation. A custom upsert in `foreachBatch` is a different technique, useful when lateness is unbounded (G3).
- In update mode the sink must upsert; appending would keep every version.

### Lesson 6: Reference data is part of data quality, and fixes are replays

*Category: Data Quality / Data Ingestion*

#### Problem Description
- **Context:** Silver joins every event to CAMEO, FIPS and GeoNames lookups.
- **Challenges:**
  - GDELT emits codes its own lookup files lack: South Sudan, a CAMEO code, three FIPS codes.
  - One file has a corrupted label, and another has a line fused with the next.
- **System impact:** Events without labels or countries, silently missing from country totals.

#### Approaches Tried
- **Making unknown codes a hard rule (quarantine):** would discard real events because of an outdated lookup.

#### Final Solution
- Unknown codes are **soft flags** (`dq_flags`), never hard rules; hard rules are kept for what breaks processing (IDs, dates, out-of-range scores).
- The end-to-end test fails on any `unknown_*` flag, which is how each missing code was found. Fixes are explicit supplements in code, with their source.
- Silver is append-only, so corrected lookups were applied by **replaying** the data (Kappa reprocessing), not by updating rows.

#### Key Takeaways
- Treat lookup files as data with their own defects, and validate them like the main data.
- Separate "unusable" (quarantine) from "suspicious" (flag), so a quality problem never silently removes data.
- In a Kappa system, a fix to past results is a replay.

### Lesson 7: Spark keeps joins it does not need, so extra tables cost more than they seem

*Category: Data Processing with Spark (job optimization)*

#### Problem Description
- **Context:** Silver had a third query producing `silver.event_locations` (one row per event location) by rebuilding the whole Silver pipeline.
- **Challenges:** The plan showed 12 broadcast joins in that query, although it needed 3. Spark removed the unused pandas UDF but kept every join.
- **System impact:** Silver did its work twice, including a second deduplication state store, for a table nothing read.

#### Approaches Tried
- **Reading the locations from `silver.events` as a stream:** correct, but it adds a stage and latency.
- **Trimming the query's joins:** it would still duplicate the deduplication.

#### Final Solution
- The table was removed. The same unpivot is one `stack(...)` query on `silver.events` (verified: 25,379 rows, identical to the old table), now shown in the analytics job A1.
- The same check, "does anything read this?", was then applied to the whole project:
  - Silver went from 95 to 83 columns, and the reference tables from 10 to 6;
  - an unused Gold copy (G1-live, Lesson 5) and unused Gold columns were removed;
  - the analytics plan went from 8 jobs to 2.

#### Key Takeaways
- A left join can change the row count when keys repeat. Spark does not know the lookup keys are unique, so it must run every join; check `explain()` instead of assuming dead code is pruned.
- A table that only reshapes another table usually belongs in a query, not in the pipeline. Every extra table costs state, tests and checkpoints.

### Lesson 8: Store additive values, compute ratios downstream

*Category: Data Storage / Performance (query design)*

#### Problem Description
- **Context:** Early Gold tables stored per-window ratios (conflict share) and plain averages (tone, Goldstein) next to the counts.
- **Challenges:** A dashboard that combines windows, countries or days cannot average ratios or averages without getting wrong numbers, and none of those columns was read anyway.
- **System impact:** Wider tables and a risk of wrong totals.

#### Approaches Tried
- **Keeping them "just in case":** rejected after checking every view, chart and test.

#### Final Solution
- Gold stores counts, sums and article-weighted means. ClickHouse views add helper columns (`tone × articles`), and Superset metrics are ratios of sums.
- A related bug: a Superset metric named `events` (`SUM(events)`) clashed with the column of the same name. ClickHouse applies aliases across the whole query, which produced a nested-aggregate error. Metric names now never equal column names, enforced by a check in the bundle builder.

#### Key Takeaways
- Decide which measures are additive at design time; it decides what can be pre-aggregated.
- Removing unread columns is cheap during development and expensive later.

### Lesson 9: Make the end-to-end test fast, and make it test what users see

*Category: Data Quality & Testing*

#### Problem Description
- **Context:** The end-to-end test rebuilds the whole stack from empty volumes and checks every layer.
- **Challenges:**
  - It took about 5.5 minutes, too slow for development.
  - A dashboard chart failed in the browser ("Custom SQL fields cannot contain sub-queries") while every check passed.
- **System impact:** Slow feedback, and a broken chart the test could not see.

#### Approaches Tried
- **Polling counts with `spark-sql`:** each call starts a JVM (about 15 s).
- **Fixed sleeps** to let the jobs catch up.

#### Final Solution
- Per-step timings showed most of the time was waiting, not work.
- A `-Quick` mode (40 checks, about 2.5 minutes) for development; the full test (48 checks, about 4.5 minutes) before a commit.
- Cheap progress signals: the jobs' own progress logs for Bronze and Silver, and ClickHouse for Gold, with `spark-sql` only for the final confirmation.
- A check that runs every chart's own query through Superset's API, on both dashboards. Verified against deliberately broken queries: it catches a sub-query filter and a removed column.
- An earlier false alarm (2 "duplicate" rows) came from 32-bit hash collisions in a distinct count over about 100k keys; the checks now use 64-bit `xxhash64`.

#### Key Takeaways
- Measure a slow test before optimising it.
- Test through the interface users use: counting charts is not the same as running them.
- Verification code needs the same care as pipeline code.

### Lesson 10: On Kubernetes, memory limits cover everything outside the Java heap

*Category: Scaling / Performance (resource allocation)*

#### Problem Description
- **Context:** Docker Compose containers had no memory limits. On Kubernetes every pod has one, and the kernel kills a container that exceeds it.
- **Challenges:** Under the 10-day load:
  - Silver's and Gold's executors were killed again and again (exit 137, `OOMKilled`), and Gold's driver lost its Python process;
  - Kafka sat at its 1.5 GB limit using 9 CPU cores, missed its controller heartbeats, fenced itself and rejected writes.
  The whole node (16 GB) was stalled on memory 44% of the time (Linux pressure stall information).
- **System impact:** Jobs restarted in a loop and never caught up; the producer failed.

#### Approaches Tried
- **A larger Java heap:** wrong place. The heap was not full; the killed memory was outside it.
- **Smaller micro-batches:** helped Silver, but a row cap on Gold dropped data (lesson 11).
- **Measuring instead of guessing:** `kubectl top` per pod and the node's pressure counters.

#### Final Solution
- Each Spark executor's limit is heap plus an explicit `memoryOverhead` (768 MB; Silver and Gold 1.5 GB). That overhead holds one Python worker per running task (pandas UDFs) and RocksDB's native memory, which is capped at 256 MB. The default (40% of the heap) was too small.
- Gold's driver gets 3 GB (its ClickHouse writes go through pandas). Kafka gets 3 GB: 1 GB of heap, the rest for the file cache it relies on.
- Docker Desktop's VM went from 16 to 24 GB, and the cluster from 12 to 18 GB.
- Measured afterwards: Gold executor 2.0–2.5 GB, Gold driver 1.7–1.8 GB. The 10 days ran with no out-of-memory kill and identical results.
- Later, the executors still peaked at 95–97% of their limits, and Silver's was killed while preloading 9 days. Inside the Java process, the native memory came from about 100 glibc malloc arenas and from S3A client thread pools created on almost every checkpoint access. Two settings (checkpoints through the cached `FileSystem`, `MALLOC_ARENA_MAX=2`) brought the peaks to 79–83% (section 11.2).

#### Key Takeaways
- A container's limit counts the JVM heap and everything else: Python workers, native libraries, the file cache. Size the part outside the heap explicitly.
- Before raising a limit, look inside the process: thread counts and memory maps showed waste (allocator arenas, thread pools) that more memory would only have hidden; usage grew into every increase.
- A development environment without limits hides memory problems. Test under the production limits with realistic volume.
- A single-machine cluster is bounded by memory first. Monitor memory pressure on the node (section 12), not just per pod.

### Lesson 11: Capping a streaming source can silently drop data

*Category: Stream Processing (windowing)*

#### Problem Description
- **Context:** To bound memory during a backlog, every streaming job got a row cap per micro-batch. Gold's was Iceberg's `streaming-max-rows-per-micro-batch` on its reads of Silver.
- **Challenges:** After the 10-day run, G1 was missing events **only from the days processed under the cap**, up to 91,546 events a day. No error, no restart.
- **System impact:** Wrong dashboard numbers that looked plausible.

#### Approaches Tried
- **Comparing G1 with Silver per publication day:** this located the loss (Jan 5–10) and tied it to the capped period.
- **Reading how Iceberg applies the cap:** file by file, also in the middle of a snapshot.

#### Final Solution
- **Root cause:** every file of a Silver snapshot spans several hours of publication time. A micro-batch that ends halfway through a snapshot moves the watermark to the latest time it has seen. The rest of the snapshot then arrives more than 30 minutes "late" and the windows drop it.
- **A cap only at the head of the pipeline:** Bronze caps Kafka offsets, which follow publication order. Gold reads whole Silver snapshots. The reason is written in the code.
- **Verified:** on the 10 days, G1 = Silver for every day.
- **The same mistake one stage up (6-month preload, section 11.7):** Silver still capped its reads of Bronze, judged safe because Silver's own 1-day watermark tolerates a split. But the split also changed the order of Silver's commits, and the reordering reached Gold: 12,153 events (Feb 5, 22:00–24:00) were dropped. Ten days had never triggered it. Silver now reads whole Bronze snapshots too, and only Bronze is capped.

#### Key Takeaways
- Rate limits interact with event time: splitting input that isn't ordered by event time makes on-time data look late, also for every stage downstream of the split.
- Watermark drops are silent by design. Count them: the progress events report them, and they are now a dashboard panel.
- Compare aggregates against their source per day, not only in total. A daily comparison found this at once.

### Lesson 12: "Running" is not "progressing": silent stalls at the boundaries

*Category: Monitoring & Debugging / Fault Tolerance*

#### Problem Description
- **Context:** Gold runs 7 streaming queries in parallel threads in one driver. All layers commit to one catalog, at first Apache Iceberg's reference server with its metadata in one SQLite file.
- **Challenges:**
  - **Gold's micro-batches stalled for two hours.** The pod was running, with no restart and no error in its status.
  - **The catalog failed concurrent commits**, first with `SQLITE_BUSY`, then, after a redeploy restarted every driver at once, with `SQLITE_BUSY_SNAPSHOT`. One failed commit left Silver's checkpoint pointing at a Bronze snapshot that never became part of the table, and the query could not resume.
- **System impact:** A pipeline that looks healthy but makes no progress, and a deployment that had to be reset.

#### Approaches Tried
- **Pod status and restart counts:** showed nothing; the stalled pod looked healthy.
- **Logs and Spark's own job list:** the stall appeared as micro-batches lasting `7,221,861 ms`, with "concurrent queries within the same session" warnings from ClickHouse; the catalog's log showed the SQLite errors.

#### Final Solution
- **ClickHouse:** the 7 queries shared one client and therefore one ClickHouse session, and ClickHouse runs one query per session at a time. Each driver thread now has its own client without a session, with a request timeout, so a stuck request fails and is retried. It was a hidden bug in Docker Compose too.
- **Catalog, first attempt:** SQLite in WAL mode with a 30-second busy timeout and `transaction_mode=IMMEDIATE`, so a transaction takes the write lock when it starts and waits. Steady streaming then ran without errors, but a reprocessing run, which creates 8 tables and commits from 7 queries at once, still failed twice.
- **Catalog, final:** Apache Polaris on PostgreSQL. The load that broke SQLite (8 threads creating tables and committing in parallel, 120 commits) ran with 0 errors, and the reprocessing run finished in 36 seconds next to the live pipeline.
- **Detection:** a heartbeat metric, the wall-clock time of each query's last progress event, which Spark reports on every trigger, also when idle. A stuck micro-batch is a rising line on the dashboard (section 12).
- **Verified:** the Kubernetes end-to-end test kills Kafka, every driver and executors, including while a re-send is processed: 51/51 checks, 0 catalog errors.

#### Key Takeaways
- Concurrency bugs hide in shared clients, sessions and embedded databases at the edges of a pipeline, not in the Spark code.
- A single-file embedded database is not a catalog for concurrent writers: tuning it made the failures rarer, not gone. Use a catalog built on a transactional database.
- Monitor *progress*, not only *liveness*. A pod can be running and doing nothing.
- A failure test is only valid from a truly empty state: the "reset" itself had kept old data (section 11.6) until the test caught it.
