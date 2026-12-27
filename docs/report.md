# Global News Intelligence Platform: Project Report

A Kappa-architecture streaming platform for GDELT 2.0 news events, built with Kafka, Spark Structured Streaming, Apache Iceberg on MinIO, ClickHouse and Superset, deployed on Kubernetes.

All numbers in this report come from runs of the pipeline or from the exploratory data analysis ([eda/EDA_SUMMARY.md](../eda/EDA_SUMMARY.md)). The engineering log with every measured run is [PROGRESS.md](../PROGRESS.md); every mistake found and fixed is in [fixes_log.md](fixes_log.md); the live demo runbook is [demo.md](demo.md).

## Contents

1. [Problem Definition](#1-problem-definition)
   1. [Selected problem](#11-selected-problem)
   2. [Analysis of suitability for big data](#12-analysis-of-suitability-for-big-data)
   3. [Scope and limitations](#13-scope-and-limitations)
2. [Architecture and Design](#2-architecture-and-design)
   1. [Overall architecture: Kappa](#21-overall-architecture-kappa)
   2. [Components and their roles](#22-components-and-their-roles)
   3. [Data flow and component interaction diagrams](#23-data-flow-and-component-interaction-diagrams)
3. [Implementation Details](#3-implementation-details)
   1. [Source code with documentation](#31-source-code-with-documentation)
   2. [Environment-specific configuration](#32-environment-specific-configuration)
   3. [Deployment strategy and monitoring setup](#33-deployment-strategy-and-monitoring-setup)
4. [Lessons Learned](#4-lessons-learned)

---

## 1. Problem Definition

### 1.1 Selected problem

GDELT (the Global Database of Events, Language and Tone) reads news from around the world and turns each reported event into a structured record: who did what to whom, where, when, how widely it was reported, and in what tone. A new batch is published every 15 minutes, around the clock, in English and machine-translated from about 65 other languages.

The project builds a platform that turns this stream into **news intelligence**: what is happening where right now, how conflict and cooperation develop over time, which countries act on which, and how reliable the picture is. It answers questions such as:

- How many events, and what share of conflict, is each country seeing in the latest 15 minutes, hour or day?
- Which country pairs interact most, and is the tone between them hostile or cooperative?
- How complete is a daily total by event date, given that GDELT keeps reporting old events for days or years?
- How much of the incoming data is invalid or suspicious, and why?

**Goals:**
- An **end-to-end pipeline**: ingestion → processing → storage → visualization, deployed on Kubernetes.
- A **Kappa architecture**: historical backfill and live data go through the same Kafka topic and the same Spark streaming jobs.
- **Correctness under failure**: restarts, retries, killed pods and re-sent data must not change the results.
- Coverage of the course's **Spark requirements** (section 3.1.9).

### 1.2 Analysis of suitability for big data

| Dimension | GDELT Events (measured) | Consequence for the design |
|---|---|---|
| **Volume** | ~152k events per day with both feeds (98k English + 54k translated); ~400 bytes per event as text; **22.2 GB per year** unzipped (3.8 GB zipped). The final demo data, 6 months, is **29.8 million events** (34,749 files). Kafka, Bronze and Silver each keep a copy: the 5.5 months preloaded occupy 8.0 GB in MinIO and 3.6 GB in Kafka. | Distributed processing (Spark), columnar compressed storage (Parquet with zstd, ~5× smaller than the text), partitioned tables, a scale-out object store (MinIO). |
| **Velocity** | A new batch every 15 minutes, 24/7; peaks of 8.7k events per hour, a 2.1× daily cycle. Replaying history is much faster: the preload publishes ~6,900 events/s, and a flood of 44,000 events/s was tested. | Stream processing with 10-second micro-batches, event-time windows and watermarks, a durable buffer (Kafka) between ingestion and processing. |
| **Variety** | 61 fields per record: two actors, CAMEO event codes, three location groups, tone and coverage counts, URLs. Two incompatible country code systems (CAMEO alpha-3 for actors, FIPS 10-4 for locations), CAMEO code hierarchies, two language feeds, five lookup sources. | A layered model (raw → cleaned → aggregated), lookup joins against reference tables, one ISO-3 country key for all outputs. |
| **Veracity** | Codes missing from GDELT's own lookup files (South Sudan, a CAMEO code, three FIPS codes); undocumented values (`Geo_Type = 0`); reports up to 10 years late; duplicates whenever data is re-sent. | Validation with a quarantine table, data-quality flags, deduplication, explicit handling of two time dimensions. |
| **Value over time** | Totals by event date keep changing as late reports arrive; the newest windows are always incomplete. | Upserts, update-mode streaming, provisional vs final results. |

A script on one machine could process one day. It could not keep up continuously, recover from failure without duplicates, replay months of history through the same logic, and serve interactive queries over the result. That combination is what the platform provides.

### 1.3 Scope and limitations

**In scope:**
- **GDELT 2.0 Events**, English and translated feeds. The Mentions and GKG datasets were dropped (2026-12-05) to keep the project focused; the architecture would take them as extra topics and jobs.
- **Replay instead of a live poller.** GDELT files are downloaded first and replayed into Kafka by a producer that follows GDELT's own timeline at any speed. Event timestamps are never modified, so a paced replay behaves like the live feed; the speed changes how fast GDELT time passes (section 2.3.3 gives the limit of this).
- **Data:** 10 days (2026-01-01 → 01-10, 1,920 files, 1,524,281 events) for development and tests; **6 months** (2026-01-01 → 06-30) for the final demo, of which 5.5 months are preloaded and the last half month arrives live during the demo.
- **Deployment:** Kubernetes on a single-node Minikube cluster, with Docker Compose for development.

**Limitations (deliberate or known):**
- **Delivery:** results are **effectively-once**, not end-to-end exactly-once (section 2.3.4).
- **One node:** one Kafka broker with replication factor 1 and one replica of every service. A node failure stops everything; the data survives on its volumes.
- **Capacity:** about 8,000 events/s end to end on one node (measured on 10 days, before the last batch-size change; section 3.3.5). Above that the backlog waits in Kafka and the dashboards fall behind. Live GDELT averages ~1.8 events/s.
- **No alerting:** Prometheus and Grafana show problems with colour thresholds, but nobody is notified (section 3.3.3).
- **No Iceberg maintenance job**, to keep the project simple: snapshots and files replaced by `MERGE` accumulate, and Silver writes small files (9,040 files of ~455 KB after 5.5 months).
- **Catalog security:** Spark authenticates to Polaris as its root principal; a least-privilege principal is not set up.
- **Access** to the web interfaces through `kubectl port-forward`, which stops after a pod restart.
- The DLQ topic is not loaded into the lakehouse, and the quarantine table is not deduplicated.

---

## 2. Architecture and Design

### 2.1 Overall architecture: Kappa

There is **one processing path**. Historical data and live data both go Kafka → Bronze → Silver → Gold, through the same streaming jobs; only the replay pace differs. Reprocessing means replaying the log (or a layer) through the same code, not running a separate batch pipeline.

**Why Kappa rather than Lambda:**
- GDELT is naturally a stream of small, ordered batches; the same logic must work for the backlog and for new data.
- Lambda would need a batch layer and a speed layer computing the same aggregations twice, in two code bases, and a merge of their results. Here every number on the dashboard comes from one code path, so there is nothing to reconcile.
- Kafka keeps the raw log with unlimited retention, and Bronze keeps it durably in Iceberg, so any layer can be rebuilt by replay. A replay demo ([k8s_replay.ps1](../scripts/k8s_replay.ps1)) rebuilds Gold from the start of Silver into a second namespace next to the live pipeline.

**Kappa rules applied everywhere:**
1. Only the producer writes to Kafka; only Spark streaming jobs write the Bronze, Silver and Gold tables.
2. Each table is written by exactly one streaming query, with its own checkpoint.
3. Windows, watermarks and deduplication use **GDELT time** only, never wall-clock time (section 2.3.3).
4. Raw data is never modified; corrections are replays.
5. Batch Spark exists only downstream, for analysis (A1, A2) that never feeds the dashboard's numbers.

### 2.2 Components and their roles

| Layer | Technology (pinned version) | Role |
|---|---|---|
| Source | GDELT 2.0 Events | 15-minute batches of news events, two feeds |
| Ingestion | Python 3.12 (`confluent-kafka`) | Download, structural validation, replay pacing, publishing |
| Message broker | Apache Kafka (Confluent 8.4.1, KRaft) | Durable, replayable log between ingestion and processing |
| Stream processing | Apache Spark 3.5.9 Structured Streaming (PySpark) | Bronze, Silver and Gold jobs; batch analytics A1, A2 |
| Object storage | MinIO (S3 API) | Data files, table metadata, streaming checkpoints (distributed-storage equivalent of HDFS) |
| Table format | Apache Iceberg 1.10.1 | ACID commits, snapshots, incremental reads, `MERGE`, hidden partitioning |
| File format | Apache Parquet (zstd) | Columnar storage |
| Catalog | Apache Polaris 1.9.1 (Iceberg REST catalog) on PostgreSQL; Docker Compose uses Iceberg's reference server | Table metadata and atomic commits |
| Serving database | ClickHouse 26.8 (column-oriented; accepted by the instructor for the database requirement) | Fast aggregation queries for the dashboards |
| Visualization | Apache Superset 6.1 | Two dashboards, defined in code |
| Deployment | Docker images; Kubernetes 1.37 on Minikube, manifests organised with Kustomize | All services, the streaming jobs and the batch jobs |
| Monitoring | Prometheus and Grafana (kube-prometheus-stack 96.3.0) | Metrics collection and one operations dashboard |
| Demo control | A small Python web service in the cluster | Streams the later data on demand, changes speed, restores a snapshot |

**Roles by stage:**

| Stage | Responsibility | Output |
|---|---|---|
| Producer | Read GDELT files, check structure, wrap each line in a JSON envelope, send it to Kafka at a chosen pace, record acknowledged files in a ledger | `gdelt.events.raw`, `gdelt.dlq` |
| Bronze | Store every message unchanged (61 string columns) plus lineage metadata | `bronze.events` |
| Silver | Validate, type, deduplicate, enrich with reference data, flag quality issues | `silver.events`, `silver.events_quarantine` |
| Gold | Aggregate into dashboard tables (time windows, event dates, country pairs, data quality) | `gold.*` |
| Gold sinks | Write each Gold micro-batch to Iceberg (system of record) and to ClickHouse (serving copy) | ClickHouse `gnip.*` |
| Superset | Query ClickHouse views | Live overview and analytics dashboards |
| Batch analytics | Join, pivot and plan study (A1); MLlib conflict classifier (A2) | `analytics.*` and ClickHouse |

### 2.3 Data flow and component interaction diagrams

#### 2.3.1 Data flow

```mermaid
flowchart LR
    A["GDELT 2.0 files<br/>(Events, English + translated)"] --> B["Python producer<br/>validate, pace, ledger"]
    B --> C[("Kafka<br/>gdelt.events.raw (6 partitions)<br/>gdelt.dlq")]
    C --> D["Spark: Bronze<br/>(1 query)"]
    D --> E[("Iceberg: bronze.events")]
    E --> F["Spark: Silver<br/>(2 queries)"]
    F --> G[("Iceberg: silver.events<br/>silver.events_quarantine")]
    G --> H["Spark: Gold<br/>(7 queries)"]
    H --> I[("Iceberg: gold.*")]
    H --> J[("ClickHouse<br/>serving copy")]
    J --> K["Superset<br/>dashboards"]
    R[("Iceberg: ref.*<br/>lookup tables")] -.->|broadcast joins| F
    G -.-> L["Batch analytics<br/>A1, A2"]
    I -.-> L
    L -.-> J
```

Every arrow between Kafka and Gold is a Spark Structured Streaming query with its own checkpoint in MinIO. Iceberg tables are Parquet files in MinIO, registered in the Polaris catalog. Silver reads Bronze and Gold reads Silver **as streams of Iceberg snapshots**: each micro-batch reads only the files committed since the previous one.

#### 2.3.2 Component interaction on Kubernetes

```mermaid
flowchart TB
    subgraph host["Windows host"]
        U["Browser"]
        S["Scripts: k8s_up, k8s_demo_prepare,<br/>k8s_job, k8s_ports"]
    end
    subgraph gnip["Kubernetes namespace gnip (Minikube node)"]
        P["demo-panel<br/>(Deployment)"] -->|creates Jobs via the API| PJ["producer Job"]
        PJ --> K[("kafka-0")]
        K --> BD["spark-bronze driver"] --> BE["bronze executor pod"]
        BD & SD & GD -->|REST + OAuth| PO["Polaris"] --> PG[("polaris-db")]
        BE & SE & GE --> M[("minio-0<br/>tables + checkpoints")]
        SD["spark-silver driver"] --> SE["silver executor pod"]
        GD["spark-gold driver"] --> GE["gold executor pod"]
        GD -->|HTTP inserts| CH[("clickhouse-0")]
        SU["superset"] -->|read-only SQL| CH
    end
    subgraph mon["namespace monitoring"]
        PR["Prometheus"] --> GR["Grafana"]
    end
    PR -.->|scrape| BD & SD & GD & K & M & CH
    U -->|port-forward| SU & GR & P
    S -->|kubectl| gnip
```

Each streaming job is a Deployment whose pod is the Spark **driver**; the driver asks the Kubernetes API for its **executor** pods. Batch jobs (A1, A2, the producer, snapshot and restore steps) are Kubernetes Jobs.

#### 2.3.3 Two clocks

Every record carries two kinds of time, and the design never mixes them:

| Clock | Columns | Used for |
|---|---|---|
| **GDELT time** | `Day` (when the event happened), `DATEADDED` (the 15-minute batch that published it) | Windows, watermarks, deduplication, totals by event date |
| **Wall-clock time** | `_kafka_timestamp` (producer send), `_bronze_ingested_at`, `_silver_processed_at`, `_gold_processed_at` | Latency, operations, Iceberg snapshots |

Because windows and watermarks use GDELT time only, a paced replay behaves like live processing. An unpaced one may not: a watermark only moves between micro-batches, so packing several days into one batch changes which late reports it drops (Lesson 1).

#### 2.3.4 One Gold micro-batch, and the delivery guarantees

```mermaid
sequenceDiagram
    participant G as Gold query (driver)
    participant I as Iceberg (Polaris + MinIO)
    participant C as ClickHouse
    participant K as Checkpoint (MinIO)
    G->>I: read Silver snapshots committed since the last offset
    G->>G: aggregate (windows, state in RocksDB)
    G->>I: append, skipped if (query id, batch id) is already in the table's lineage / MERGE upsert
    G->>C: INSERT rows (ReplacingMergeTree on the Gold key)
    G->>K: commit the batch id
    Note over G,K: a failure before the commit replays the same batch:<br/>Iceberg skips or re-merges it, ClickHouse replaces the rows
```

| Hop | Guarantee | Mechanism |
|---|---|---|
| Producer → Kafka | At-least-once | Idempotent producer; a ledger records fully acknowledged files, so a restart resumes without re-sending |
| Kafka → Bronze → Silver | Exactly-once per query | Offsets / snapshot positions in checkpoints; Iceberg's streaming sink skips batch ids it already committed |
| Duplicates from upstream | Removed in Silver | `dropDuplicatesWithinWatermark` on `GlobalEventID` (1-day watermark) |
| Gold → Iceberg | Effectively-once | Appends tagged with (query id, batch id), skipped if already in the table's current lineage; `MERGE` upserts are idempotent |
| Gold → ClickHouse | Effectively-once | `ReplacingMergeTree` keyed on the Gold grain: a retried row replaces the earlier one; views read with `FINAL` |

The system therefore does **not** claim end-to-end exactly-once delivery. It guarantees that retries, restarts, killed pods and re-sent data leave the results unchanged, and the end-to-end tests verify this (section 3.1.10).

#### 2.3.5 Demo control: snapshot and restore

```mermaid
sequenceDiagram
    participant O as Operator (browser)
    participant P as demo-panel
    participant J as Kubernetes Jobs
    O->>P: Start (speed 900x)
    P->>J: producer Job, --until end, control file
    O->>P: Speed 3600x
    P->>J: control file re-read before every batch (no restart)
    O->>P: Restore
    P->>J: stop producer and streaming jobs
    P->>J: Kafka volume copied back, Iceberg tables rolled back to tag demo_cutoff,<br/>checkpoints copied back, ClickHouse RESTORE, ledger copied back
    P->>J: start streaming jobs
```

---

## 3. Implementation Details

### 3.1 Source code with documentation

#### 3.1.1 Repository

About 10,000 lines of Python, PowerShell, SQL, shell and YAML. Each module starts with a docstring explaining its role; design reasons are written next to the code they explain.

| Folder | Contents |
|---|---|
| [ingestion/](../ingestion/) | Downloader, producer and scheduler (paced replay, ledger, control and status files for the demo), Kafka topic management |
| [streaming/](../streaming/) | Bronze, Silver and Gold jobs ([bronze_pipeline.py](../streaming/bronze_pipeline.py), [silver_pipeline.py](../streaming/silver_pipeline.py), [gold_pipeline.py](../streaming/gold_pipeline.py), [gold_event_date.py](../streaming/gold_event_date.py)), sinks ([serving.py](../streaming/serving.py)), shared code and metrics ([common.py](../streaming/common.py)), reference data ([ref_seed.py](../streaming/ref_seed.py), [reference/lookups.py](../streaming/reference/lookups.py)), demo state job |
| [analytics/](../analytics/) | Batch jobs A1 ([a1_join_study.py](../analytics/a1_join_study.py)) and A2 ([a2_conflict_classifier.py](../analytics/a2_conflict_classifier.py)) |
| [storage/clickhouse/](../storage/clickhouse/) | Idempotent schema, users and init script |
| [superset/](../superset/) | Dashboards as code ([build_bundle.py](../superset/build_bundle.py)) |
| [deployment/](../deployment/) | Dockerfiles; Kubernetes manifests ([k8s/](../deployment/k8s/)), monitoring ([k8s/monitoring/](../deployment/k8s/monitoring/)), demo panel ([k8s/demo/](../deployment/k8s/demo/)) |
| [scripts/](../scripts/) | Deploy, publish, batch jobs, port-forwards, demo preparation, end-to-end tests |
| [tests/](../tests/) | Host unit tests; Spark tests in `tests/streaming` |
| [docs/](.) | This report, the transformation design, the demo runbook, a study guide, the fixes log |

#### 3.1.2 Data

- **Files:** one zipped, tab-separated file per 15-minute batch and feed (`YYYYMMDDHHMMSS.export.CSV.zip`, `…translation.export.CSV.zip`); no header despite the `.CSV` extension. 61 fields: identifiers and dates, two actors (10 fields each), the CAMEO event (code, base and root code, QuadClass, Goldstein scale), coverage counts and average tone, three location groups (8 fields each), `DATEADDED` and the source URL.
- **Findings from the exploratory analysis**, and what they changed:

| Finding | Design consequence |
|---|---|
| `GlobalEventID` unique across all files and both feeds; no duplicate content in the source | Duplicates only come from re-sending, so deduplication on the ID is safe |
| `DATEADDED` equals the file's batch time for 100% of events and arrives in order | The streaming event-time column |
| `Day` is more than a day before `DATEADDED` for ~1.5% of events, up to 10 years; vague dates are rounded to exactly one week, month or year back | Late data comes from the source (Lesson 1) |
| Actor countries are CAMEO alpha-3; location countries are FIPS 10-4 (`CH` = China, `UP` = Ukraine) | Both mapped to ISO-3 in Silver |
| 70% of event codes have a leading zero | Codes stay strings |
| Codes GDELT uses but its lookup files lack: event `106`, country `SSD`, FIPS `RB`, `OC`, `YI` | Documented supplements in the reference data (Lesson 9) |
| `Geo_Type = 0` exists although the codebook lists only 1–5 | Treated as "no location" |
| The translated feed supplies 75–91% of events for countries such as Brazil, Indonesia and Sweden | Both feeds are ingested |

- **Reference data:** six lookup tables built from GDELT's CAMEO files, a FIPS list and GeoNames by a one-off batch job and stored in `lakehouse.ref`: CAMEO event codes (with Goldstein score and QuadClass), QuadClasses, CAMEO countries (with ISO-3), actor types, FIPS countries (with ISO-3) and ISO countries (the dashboards' country dimension). Fixes to the source files are applied in code and documented in [data/lookups/SOURCES.md](../data/lookups/SOURCES.md); the job fails before writing anything if a key is duplicated or a country is unclassified.

#### 3.1.3 Ingestion

- **Downloader:** builds file names from timestamps, skips existing files, verifies each zip, writes to a temporary file before renaming, and records GDELT's occasional missing batches without failing (3 of 34,752 files for the 6 months).
- **Producer:** reads files in batch order and sends **one Kafka message per GDELT line**, keyed by `GlobalEventID` (all copies of an event land in the same partition):
  ```json
  {"v": 2, "feed": "events", "source_set": "english", "source_file": "20260101000000.export.CSV.zip",
   "batch_ts": "20260101000000", "line_no": 7, "raw": "<original tab-separated line>"}
  ```
- **Structural validation only:** 61 fields, a numeric ID, a 14-digit `DATEADDED`, valid UTF-8. Failing lines go to `gdelt.dlq` with an error. Content checks belong to Silver.
- **Replay pacing:** `--speed X` replays GDELT's timeline X times faster (180× = one 15-minute batch every 5 s); without it, files are sent as fast as possible. `--until` stops at a cutoff (the demo's history); a control file, re-read before every batch, changes the speed or pauses without a restart.
- **Kafka:** `gdelt.events.raw` with 6 partitions and unlimited retention (the replayable log); `gdelt.dlq` with 14 days.

#### 3.1.4 Bronze

One streaming query, Kafka → `lakehouse.bronze.events`, every 10 seconds. **Purpose: a lossless, replayable copy of the stream** (Kafka is the buffer, Bronze the durable record).

- The envelope is parsed and the line split into **61 string columns exactly as in the source**; the original line can be rebuilt byte for byte (a test checks it).
- Messages that cannot be parsed are **kept**, marked `_parse_ok = false`, with the whole message in `_raw_unparsed`.
- 11 lineage columns: source file and line, batch time, Kafka partition, offset and send time, processing time, envelope version. Partitioned by day of the GDELT batch.
- **The only capped read in the pipeline:** at most 100,000 Kafka offsets per micro-batch, so memory does not depend on the backlog (Lesson 3).
- Latency from the producer's send to Bronze: about 5.5 s on average, mostly the 10-second trigger.

#### 3.1.5 Silver

Two streaming queries read Bronze as a stream of Iceberg snapshots, each with its own checkpoint, always whole snapshots (Lesson 3):

```text
Bronze ─► hard rules ─┬─ failed ─► silver.events_quarantine   (row kept as it arrived + reasons)
                      └─ passed ─► clean and type ─► deduplicate ─► enrich ─► flag and derive ─► silver.events
```

**Hard rules → quarantine** (the row cannot be used; it is stored unchanged with its reasons, never fixed or guessed):

| Rule | Fails when |
|---|---|
| E01 | The message could not be split into 61 fields |
| E02 | `GlobalEventID` is not numeric (the deduplication key) |
| E03 / E04 | `Day` or `DATEADDED` is not a valid date (the two clocks) |
| E05 | QuadClass is not 1–4 |
| E06 | The CAMEO hierarchy is broken (`0841` must start with `084`, which starts with `08`) |
| E07 | Goldstein or tone is missing or out of range (they are averaged in Gold) |

**Cleaning, deduplication, enrichment:**
- **Typing:** strings to integers, doubles, dates and timestamps; empty to null; codes stay strings. A location with `Geo_Type = 0` is nulled as a whole; impossible coordinates are nulled and flagged.
- **Deduplication:** one row per `GlobalEventID` with `dropDuplicatesWithinWatermark` and a 1-day watermark, so the RocksDB state stays bounded (it plateaus at ~470,000 IDs).
- **Enrichment:** 11 broadcast joins against the cached reference tables add labels and **ISO-3 country codes** for actors (from CAMEO) and locations (from FIPS).

**Soft flags** (usable but unusual; listed in `dq_flags`, the row stays): `unknown_event_code`, `unknown_actor_country`, `unknown_actor_type`, `unknown_geo_country`, `goldstein_mismatch`, `quad_root_mismatch`, `coverage_inconsistent`, `event_date_future`, `event_date_far_past`, `geo_out_of_range`.

**Derived columns:** `report_lag_days` and `is_late` (> 1 day), `is_conflict`, `is_material`, `is_dyadic`, `is_cross_border`, `tone_category`, `source_domain` and `registered_domain`. The last is the project's **custom UDF**: a pandas UDF using the Public Suffix List offline (`news.bbc.co.uk` → `bbc.co.uk`).

`silver.events` has 83 columns, partitioned by day of `DATEADDED` and bucketed into 16 buckets of the event ID.

#### 3.1.6 Gold

One Spark application with 7 streaming queries reading Silver ([gold_pipeline.py](../streaming/gold_pipeline.py)). Each query writes one table to Iceberg and ClickHouse (section 2.3.4).

| # | Table | Grain | Technique | Output mode |
|---|---|---|---|---|
| G1 | `events_15m` | 15-min window (`DATEADDED`) × action country | tumbling window, 30-min watermark; one count per QuadClass as conditional sums (the streaming stand-in for `pivot`); article-weighted tone, stability index | **update**, upserted by `MERGE` |
| G2 | `events_hourly_sliding` | 1-h window sliding every 15 min × action country | sliding window | append |
| G3 | `daily_by_event_date` (+ log, `top_countries_daily`) | event date × action country × CAMEO root code | `foreachBatch`: batch totals appended to a log once, touched dates recomputed and `MERGE`d; top 10 per day with `row_number` and the share of the day; a **pandas UDAF** computes the weighted tone | append + `MERGE` in the sink |
| G4 | `daily_by_event_date_wm` | event date × action country, per watermark | watermark on the event date: 1 day and 7 days | append |
| G5 | `dyads_daily` | day × actor-1 country → actor-2 country | directed cross-border pairs (who acts on whom) | **update**, upserted by `MERGE` |
| G6 | `data_quality_15m` | 15-min window × category × code | valid rows, quarantine reasons and soft flags from one scan (`explode`) | append |

- **Column rule:** Gold stores counts, sums and article-weighted means only (Lesson 6); the dashboard computes shares from them.
- **Output modes:** in update mode (G1, G5) Spark re-emits a window every time its counts change, so the dashboard shows the current window filling up; the sink upserts by key, and a window is *provisional* until the watermark passes it, then *final*. In append mode (G2, G4, G6) a window is written once, after the watermark closes it. G3's query is stateless; its updates are a `MERGE` in the sink, so it accepts reports of **any** lateness without unbounded streaming state.
- **Late data, two approaches compared** (10 days, paced replay): G3 keeps every report; G4's 1-day watermark kept 0% of the reports for Dec 26–30 and 98.6% of Jan 1 (it lost exactly that day's 1,361 late reports), the 7-day watermark kept 100% of the closed days. Overall, 1.54% of events are reported more than a day late.
- **Optimisations from the load audit:** G6 builds all its rows from one scan, and G3 caches only the 7 columns it uses (10.3 s per batch instead of 11.7 s; caching the whole batch was slower, 14.9 s).

#### 3.1.7 Batch analytics

Two batch jobs run on demand, with the streaming jobs paused, and write `lakehouse.analytics.*` and ClickHouse (every run kept, keyed by run id).

**A1, join, pivot and plan study.** Evidence for the Spark requirements that streaming does not cover: `pivot` (events per country × CAMEO root code), unpivot (`stack` of the three location groups into `event_locations`, partitioned exactly like `silver.events`), five join strategies (recorded with adaptive execution off, so the stored plan is the plan that ran), partition pruning and caching. Measured on the two data sizes:

| Experiment | Plan, shuffles | 10 days (3.8 M location rows) | 5.5 months (68.5 M location rows) |
|---|---|---|---|
| Locations × countries, broadcast | `BroadcastHashJoin`, 0 | 0.94 s | 5.35 s |
| Same join, broadcast disabled | `SortMergeJoin`, 2 | 1.75 s | 27.0 s |
| Events × locations, sort-merge | `SortMergeJoin`, 2 | 3.11 s | 46.9 s |
| Events × locations, **storage-partitioned** (shared layout) | `SortMergeJoin`, **0** | 2.74 s | **29.3 s** |
| Events × locations × countries × event codes | partitioned SMJ + 2 broadcasts, 0 | 2.48 s | 30.4 s |
| Aggregation, all days vs one day (**partition pruning**) | 1 | 1.17 s vs 0.26 s (48 of 528 files) | 10.8 s vs 0.16 s |
| Aggregation, no cache vs **cached** | 1 | 1.16 s vs 0.40 s | 11.1 s vs 0.82 s |

Every strategy returns the same rows. Broadcasting is fastest when one side is small; for two large tables the storage-partitioned join removes both shuffles, and its gain grows with size (12% at 10 days, 38% at 5.5 months).

**A2, conflict classifier (MLlib).** Does an event's **context** (actor types and countries, action country, feed, news outlet, tone, coverage) predict whether it is a conflict?
- Pipeline: `StringIndexer` (unseen values kept) → `OneHotEncoder` → `VectorAssembler` → `LogisticRegression` (L2).
- **No label leakage:** conflict is defined by QuadClass, which the event code determines, so event codes, QuadClass, `is_material` and the Goldstein score are not features.
- **Split by time** (earliest 80% of publication time for training): a random split would put events from the same article on both sides.

| Data | Train / test events | Baseline ("never conflict") | Accuracy | AUC | Precision | Recall | F1 |
|---|---|---|---|---|---|---|---|
| 10 days | 1,219,754 / 304,527 | 70.3% | 72.7% | 0.725 | 59.8% | 24.7% | 0.349 |
| 5.5 months | 21,957,522 / 5,487,592 | 73.0% | 75.1% | 0.737 | 59.8% | 23.3% | 0.335 |

Context carries real signal (AUC well above 0.5), but beats the baseline by only about 2 points; the event type matters, and context only partly substitutes for it. The result is stable from 10 days to 5.5 months.

#### 3.1.8 Serving and dashboards

- **ClickHouse:** one `ReplacingMergeTree` table per Gold table (newest version wins), a country dimension, the analytics results, and views that deduplicate (`FINAL`), add names and provide additive helper columns. Two users: a writer for Spark (`SELECT`, `INSERT`) and a read-only user for Superset. The schema ([schema.sql](../storage/clickhouse/schema.sql)) is reapplied idempotently on every start.
- **Superset**, defined in code with stable ids, so a re-import updates instead of duplicating:
  - *GDELT global news: live overview*, 13 charts refreshed every 10 seconds, with one Period filter counted back from the newest GDELT window: totals, a world map of conflict share, top countries, events per 15 minutes by QuadClass, conflict share by continent (daily), events per hour for the top countries (sliding window), tone and stability over time, the most negatively reported countries, a directed graph and a table of the strongest country pairs.
  - *GNIP analytics*: A1's experiments and pivot, and A2's metrics against the baseline, for the latest run.

#### 3.1.9 Coverage of the course's Spark requirements

| Requirement | Where |
|---|---|
| Window functions, advanced aggregations | G1, G2, G5 time windows; `row_number` and the windowed share of the day in G3 |
| Pivot / unpivot | Conditional sums in G1 (streaming); `pivot` and `stack` in A1 |
| Custom aggregation functions | Weighted-tone pandas UDAF in G3 |
| Multi-stage transformations, chaining, custom UDFs | Bronze → Silver → Gold; the Silver chain; `registered_domain` pandas UDF |
| Broadcast joins, multiple-join optimization | 11 broadcast joins in Silver; A1's four-table join (one partitioned join, two broadcasts, 0 shuffles) |
| Sort-merge joins | A1: sort-merge vs broadcast vs storage-partitioned, with plans |
| Partition pruning, bucketing | Day partitions; `bucket(16, global_event_id)` on Silver; A1 measures files pruned and a join without shuffle |
| Caching, execution plans | Cached reference tables; `persist` in the G3 sink; A1 records executed plans and cached vs uncached runs |
| Structured Streaming, output modes | Append (Bronze, Silver, G2, G4, G6), update (G1, G5) |
| Watermarking, late data | Silver deduplication; Gold windows; G3 vs G4 |
| State management, exactly-once | RocksDB state stores; checkpoints; idempotent sinks (section 2.3.4) |
| Machine learning (MLlib) | A2 |

#### 3.1.10 Tests

| Level | What it covers | Result |
|---|---|---|
| Unit tests (host) | Parser, envelope, pacing, scheduler (cutoff, control file), lookup builders | 37 passed |
| Unit tests (Spark image) | Every Bronze rule; every Silver hard rule and soft flag; deduplication; enrichment; every Gold table; the sinks (retries, a real update-mode stream over two micro-batches, append-once after a rollback); A1 (a storage-partitioned join with 0 shuffles); A2 (no leakage, time split); demo state; streaming metrics | 65 passed |
| End-to-end, Docker Compose ([e2e_test.ps1](../scripts/e2e_test.ps1)) | From empty volumes: files → producer → Kafka → Bronze → Silver → Gold → ClickHouse → Superset; restart from checkpoints, producer re-run (ledger), full re-send (deduplication); every chart's own query on both dashboards | **48 checks** passed: 10 days in 13:22, a 2-hour sample in ~4.5 min |
| End-to-end, Kubernetes ([k8s_e2e_test.ps1](../scripts/k8s_e2e_test.ps1)) | The same checks inside the cluster from a reset, with **failure tests**: deleting the Kafka pod, the three drivers and an executor while idle, and killing executors and the Gold driver during a full re-send | **51 checks** passed, ~7 min on a 2-hour sample |

The end-to-end tests assert, among others: Kafka = Bronze = the count computed from the files; Silver + quarantine = distinct event ids; no unknown codes; G1 = all Silver events and its final windows = Silver in closed windows; G3 = Silver with one row per key; ClickHouse = Iceberg for every served table; nothing changes after a restart, a killed pod or a full re-send.

### 3.2 Environment-specific configuration

The same code and images run in two environments:

| Aspect | Docker Compose (development) | Kubernetes on Minikube (deployment) |
|---|---|---|
| Spark | Standalone master and worker; one container per streaming job | Native: each job's driver pod creates its executor pods through the API (client mode) |
| Spark configuration | [deployment/docker/spark/conf/spark-defaults.conf](../deployment/docker/spark/conf/spark-defaults.conf) | [deployment/k8s/spark/spark-defaults.conf](../deployment/k8s/spark/spark-defaults.conf), plus per-job memory settings in [spark.yaml](../deployment/k8s/spark.yaml) |
| Catalog | Iceberg's reference REST server (SQLite) | Apache Polaris on PostgreSQL (Lesson 5) |
| Producer | On the host, through `127.0.0.1:9092` | A Job in the cluster next to Kafka; files copied onto the node; ledger on a volume |
| Secrets | `.env` read by Compose | The same `.env` turned into the Secret `gnip-secrets` by Kustomize |
| Memory | No limits | A limit per pod (below) |
| Access | `localhost` ports | `kubectl port-forward` to the same ports |

**Configuration as code.** Kustomize generates the ConfigMaps from the repository's own files (Spark defaults, the ClickHouse schema, the Superset bundle, the demo panel and its job templates) and the Secret from `.env`, so no configuration is copied into YAML. A generated ConfigMap's name carries a hash of its content, so a changed file rolls the pods that use it. The Polaris credential is in no ConfigMap and on no command line: an init container writes it into each Spark pod's configuration at start (Lesson 10).

**Resource sizing** (single node: 14 CPUs and 18 GB for Minikube, inside a 24 GB Docker Desktop VM). Every limit comes from a measurement under load, not a default (Lesson 8):

| Pod | Setting | Peak measured (6-month preload) |
|---|---|---|
| Silver executor (2 cores) | 1 GB heap + 1.5 GB overhead | 2.23 GB (89%) |
| Gold executor (2 cores, 7 queries) | 1 GB heap + 1.5 GB overhead | 2.24 GB (89%) |
| Gold driver | 1.5 GB heap, 3 GiB limit (ClickHouse writes through pandas) | 2.35 GB |
| Bronze executor | default 1 GB heap + 768 MB overhead | 1.25 GB (71%) |
| Kafka | 1 GB heap, 3 GB limit (the rest is file cache) | 1.17 GB (39%) |
| Polaris | heap ≤ 50% of a 2 GiB limit | 1.19 GiB |
| Grafana (monitoring namespace) | 1 GiB limit, 384 MiB request (512 MiB was too small, fixes log 7.9) | ~290 MiB of its own + ~560 MiB of mapped program and plugin files (measured 2026-12-27) |
| A1 / A2 executors | 2 GB heap + 768 MB overhead | 2.65 GB |
| Node | — | 71% |

Native-memory settings for every Spark JVM: checkpoints through Hadoop's cached `FileSystem` (instead of `FileContext`, which built a new S3A client on nearly every call) and `MALLOC_ARENA_MAX=2`; RocksDB capped at 256 MB.

### 3.3 Deployment strategy and monitoring setup

#### 3.3.1 Deployment on Kubernetes

One script deploys everything from the repository ([k8s_up.ps1](../scripts/k8s_up.ps1)): it starts the Minikube profile, builds the application images inside it, renders and applies the Kustomize manifests ([deployment/k8s/](../deployment/k8s/)), runs the init Jobs and waits for every component (about 3 minutes from scratch). `-Reset` deletes all data first.

| Component | Kubernetes object | State |
|---|---|---|
| Kafka, MinIO, ClickHouse, Superset's PostgreSQL | StatefulSet, one replica each | PersistentVolumeClaim |
| Apache Polaris and its PostgreSQL | Deployment; StatefulSet | PostgreSQL volume |
| Bronze, Silver, Gold streaming jobs | Deployment per job, `Recreate` strategy (two drivers must never share a checkpoint) | Checkpoints on MinIO |
| Superset, demo panel | Deployments | Superset metadata in PostgreSQL |
| Bucket, ClickHouse schema, Kafka topics, catalog bootstrap and setup, reference tables | Jobs, re-run on every deploy (all idempotent) | — |
| Producer, A1, A2, serving reload, snapshot and restore steps | Jobs created on demand by scripts or the panel | Producer ledger on a volume |

- **Start order by init containers:** Bronze waits for the Kafka topic and the catalog; Silver for the reference tables and `bronze.events`; Gold for the Silver tables and the ClickHouse schema; Superset for its database and the ClickHouse views. A fresh deploy starts in the right order without crash loops.
- **Recovery:** every streaming job is restarted by its Deployment and resumes from its checkpoint; stopping Minikube keeps every volume.
- **Problems Kubernetes exposed and Compose had hidden:** memory limits (Lesson 8); Kubernetes injecting `KAFKA_PORT=tcp://…` into pods for a Service named `kafka`, which the images read as their own setting (service links turned off); a producer publishing through a port-forward that failed under load (it now runs in the cluster); the SQLite catalog under concurrent commits (Lesson 5); a reset that kept old volume folders (Lesson 11).

**The demo** ([demo.md](demo.md)). [k8s_demo_prepare.ps1](../scripts/k8s_demo_prepare.ps1) resets the cluster, publishes the history up to a cutoff at 3600×, waits until every layer has processed it, runs A1 and A2, and takes a **snapshot** through the control panel. The panel then streams the later data at a chosen speed (changeable live, with pause and resume) and **restores** the snapshot for the next run, each store with its own mechanism:

| Store | Snapshot | Restore |
|---|---|---|
| Kafka | its volume copied to a second volume (Kafka cannot cut off the end of its log) | copied back |
| Iceberg tables | every table tagged `demo_cutoff` | rolled back to the tag; later snapshots expired |
| Spark checkpoints | copied in MinIO | copied back |
| ClickHouse | `BACKUP DATABASE` to MinIO | `RESTORE` |
| Producer ledger | copied on its volume | copied back |

#### 3.3.2 Monitoring setup

**Prometheus collects metrics and Grafana visualises them** (kube-prometheus-stack, installed by [k8s_monitoring.ps1](../scripts/k8s_monitoring.ps1) in its own namespace, so a reset of the platform leaves it intact).

| Source | Metrics |
|---|---|
| **The Spark drivers** (the progress listener that writes the log lines also serves Prometheus metrics, [common.py](../streaming/common.py)) | Per streaming query: rows read and written, micro-batch duration, rows/s, **wall-clock time of the last progress event** (Spark reports one per trigger, also when idle, so a stuck batch is visible), watermark, state rows, rows dropped by the watermark, Kafka offsets not yet read |
| kube-state-metrics, cAdvisor | Memory and CPU per pod against its limit, restarts, out-of-memory kills |
| node-exporter | Node memory, memory pressure, disk |
| MinIO, ClickHouse, Polaris (built-in endpoints) | Lakehouse size, inserted rows, failed queries, catalog requests |
| ClickHouse (Grafana data source, read-only user) | Data quality: valid vs quarantined rows, soft flags (G6) |

**One dashboard, generated from code** ([build_dashboard.py](../deployment/k8s/monitoring/build_dashboard.py)): 15 panels in four rows, one per question an operator asks, most of them single numbers coloured green / orange / red (Lesson 7):

| Row | Question | Panels |
|---|---|---|
| 1 | Is the pipeline healthy right now? | Seconds since the last progress per job; Kafka backlog; restarts; out-of-memory kills; late rows dropped; unreachable components |
| 2 | Is data flowing? | Rows per second, one line per layer |
| 3 | Are we running out of resources? | Memory per pod as a share of its limit (the 10 fullest); node memory, disk and memory pressure |
| 4 | What has been processed? | Events validated and quarantine share, lakehouse size, ClickHouse failed queries |

**Decision: no alerting.** There is no Alertmanager and there are no alert rules: for a local single-machine deployment nobody would receive the notifications. This is a deliberate deviation from the architecture document, which asks for alerts.

#### 3.3.3 Results: 10 days on both environments

The full 10 days (1,524,281 events, both feeds) give **identical results on Docker Compose and Kubernetes**:

| Check | Result |
|---|---|
| Kafka = Bronze = Silver | 1,524,281 (all distinct, 0 quarantined, 0 unknown codes) |
| G1 = G3 | 1,524,281 |
| G1 final windows = G6 valid | 1,521,990 |
| G2 hour-aligned windows / G5 cross-border | 1,521,078 / 280,929 |
| A1 / A2 | Same plans; A2 72.7% vs 70.3% baseline |

A full re-send doubles Bronze and leaves Silver, Gold and ClickHouse unchanged; a restart of every job changes nothing.

#### 3.3.4 Audit and capacity

**Audit under load** (9 days preloaded at 3600×; Prometheus, logs, ClickHouse's query log, Iceberg metadata): executors at 81–85% of their limits, the node at 63%, no errors. **Bottleneck: Gold**, whose 7 queries share one 2-core executor (micro-batches of 6–10 s against the 10-second trigger); it catches up within about a minute after the producer stops, and batch durations do not grow with the history.

**Capacity** (all 10 days published unpaced, ~44,000 events/s, from a reset):

| | A: deployed at the time | B: larger batches, 3-core Gold | C: larger Bronze batches, Silver uncapped, 3-core Gold |
|---|---|---|---|
| Bronze / Silver / Gold done | 175 / 185 / 190 s | 110 / 150 / 160 s | 100 / 140 / 150 s |
| End-to-end throughput | **~8,000 events/s** | ~9,500 events/s | ~10,200 events/s |
| Events lost in Gold's windows | **0** | 15,423 (1%) | 47 |

Above ~8,000 events/s the backlog waits in Kafka: nothing is lost, the dashboards fall behind. Larger batches were faster but broke the time order Gold's watermark relies on, so A was kept (Lesson 3). After the 6-month run, Silver's own cap was also removed (section 3.3.5); the flood was not re-measured with that change.

#### 3.3.5 The 6-month run and the demo rehearsal

The final state: 2026-01-01 to 06-15 as history (31,869 files, **27,445,210 events**, 18× the 10-day data), 06-16 to 06-30 (2,331,286 events) left for the panel. The first attempt failed on four problems that 10 days never showed (Lesson 8); after the fixes, from a reset:

| Step | Time |
|---|---|
| Pre-flight (count the events in 34,749 files) | 12:49 |
| Reset and deploy | 2:30 |
| Publish at 3600× (copy onto the node 2:28, then ~6,900 events/s) | 1:09:00 |
| Bronze, Silver and Gold settle after the last file | 1:02 |
| A1 / A2 | 7:20 / 3:04 |
| Snapshot | 1:32 |
| **Total** | **1:37:31** |

- **Nothing lost:** Bronze 27,445,210; Silver 27,445,114 + 96 quarantined; G1 = G3 = 27,445,114, in Iceberg and ClickHouse. No pod restarted.
- **Storage:** MinIO 8.0 GB (Silver 4.1 GB in 9,040 files, Bronze 1.9 GB), Kafka 3.6 GB plus its 3.6 GB snapshot copy, ClickHouse 263 MB.

**Demo rehearsal** through the control panel, on this state:

| Step | Measured |
|---|---|
| *Start* → first batch in Kafka | 15 s |
| Live switch 900× → 3600× | from the next batch, no restart |
| Half month published (2,331,286 events) | 6:19 – 7:47 |
| Gold settled after the last batch | 51 – 62 s |
| Result | G1 = G3 = 29,776,383 |
| *Restore* | **160 – 181 s** (Iceberg rollback 77–92 s, Kafka's log 46 s, checkpoints 14–15 s); every count back to the snapshot's |

---

## 4. Lessons Learned

One lesson per category of the guideline, in its order. Each was chosen from the mistakes found and fixed during the project, all of which are listed with their evidence in [fixes_log.md](fixes_log.md).

### Lesson 1: Late data comes from the source, and the replay pace changes the results

*Category: Data Ingestion (late-arriving data, duplicates)*

#### Problem Description
- **Context:** Each record has `Day` (when the event happened) and `DATEADDED` (when GDELT published it). The producer replays files in publication order, yet reports about old events keep arriving: GDELT reports events days, months or years after they happened. Re-sent files create duplicates.
- **Challenges:**
  - Choose a time column for windows and a policy for late reports.
  - The first 10-day comparison showed a 1-day watermark keeping 100% of Jan 1–3, despite about 1,000 late reports per day.
- **System impact:** Either real data is dropped or state grows without bound; and the late-data results would have been reported wrongly.

#### Approaches Tried
- **A watermark on `Day` everywhere:** simple, but daily totals would silently lose every report older than the watermark.
- **Windows on `DATEADDED`, and a separate mechanism for totals by event date:** chosen.
- **To explain the 100%:** the aggregation was correct; the micro-batches were not. The unpaced replay had put several days into one micro-batch, and a watermark only moves between micro-batches.
- **Duplicates:** an idempotent producer alone does not stop re-sent files; a ledger of acknowledged files plus deduplication in Silver does.

#### Final Solution
- Windows and deduplication use `DATEADDED` (30-minute watermark for windows, 1 day for deduplication).
- Event-date totals exist twice, on purpose: G3 accepts any lateness through `MERGE` (its totals live in an Iceberg table, not in Spark state); G4 uses 1-day and 7-day watermarks.
- Late-data measurements use a paced replay (`--speed 3600`). Measured on 10 days: the 1-day watermark kept 0% of the reports for Dec 26–30 and lost exactly Jan 1's 1,361 late reports; the 7-day watermark kept 100% of the closed days. 1.54% of all events are more than a day late; GDELT's lateness clusters at exactly 7, 30 and 365 days ("last week", "last month", "last year").
- Duplicates: the producer's ledger avoids most re-sends; a full re-send doubles Bronze and leaves Silver and Gold unchanged.

#### Key Takeaways
- Lateness here is the source's meaning (articles about the past), not transport delay. Learn it from the data before choosing a watermark.
- Keep event time and processing time as separate columns from the first layer.
- Streaming results depend on how the input is chunked: control the pace when you measure.

### Lesson 2: Read the physical plan before optimising a Spark job

*Category: Data Processing with Spark (job optimization, memory)*

#### Problem Description
- **Context:** Silver once had a third query that built `silver.event_locations` by repeating the whole Silver pipeline. Later, the load audit compared each Gold query's input rows with Silver's.
- **Challenges:**
  - The plan of that third query held 12 broadcast joins although it needed 3: Spark removed an unused pandas UDF but kept every join.
  - In the audit, G3 and G6 read 2.89 million input rows while Silver held 1.44 million: each read its micro-batch twice.
- **System impact:** Silver did its work twice (with a second deduplication state store) for a table nothing read; Gold's slowest queries did double work.

#### Approaches Tried
- **Trimming the extra Silver query:** it would still duplicate the deduplication.
- **Caching the whole micro-batch in G3:** made it **27% slower** (11.7 s → 14.9 s per batch): serialising ~90 columns cost more than reading twice.

#### Final Solution
- The extra Silver table was removed; the same unpivot is one `stack(...)` query (A1). The question "does anything read this?" was then applied everywhere: Silver went from 95 to 83 columns, reference tables from 10 to 6, the analytics plan from 8 jobs to 2.
- G6 builds all its rows from one scan (`explode` of a combined array); G3 caches only the 7 columns it uses: both read 1× their input, G3 at 10.3 s per batch.

#### Key Takeaways
- Spark does not know that lookup keys are unique, so it keeps every left join, used or not. Check `explain()` rather than assume dead code is pruned.
- A plan that uses one input twice reads it twice. Caching is a cure with its own cost: cache only the columns you need, and measure.
- A table that only reshapes another table belongs in a query, not in the pipeline.

### Lesson 3: Capping a streaming source can silently drop data

*Category: Stream Processing (windowing, state)*

#### Problem Description
- **Context:** To bound memory during a backlog, the streaming jobs got a row cap per micro-batch, Gold's being Iceberg's `streaming-max-rows-per-micro-batch` on its reads of Silver.
- **Challenges:** After the 10-day run, G1 was missing events only from the days processed under the cap, up to 91,546 a day. No error, no restart.
- **System impact:** Wrong dashboard numbers that looked plausible.

#### Approaches Tried
- **Comparing G1 with Silver per publication day:** located the loss and tied it to the capped period.
- **Reading how Iceberg applies the cap:** file by file, also in the middle of a snapshot.
- **Bigger batches for throughput** (capacity test): 18–28% faster, but 15,423 events lost.

#### Final Solution
- **Root cause:** the files of one snapshot each span hours of publication time. A micro-batch ending halfway through a snapshot moves the watermark to the latest time seen; the rest of the snapshot then arrives "late" and the 30-minute windows drop it.
- Gold reads whole Silver snapshots. **The same mistake reappeared one stage up** in the 6-month run: Silver's cap split a Bronze snapshot spanning midnight, Silver committed Feb 6 before Feb 5 22:00–24:00, and Gold dropped those 12,153 events. Silver now reads whole Bronze snapshots too; **only Bronze is capped**, on Kafka offsets, which follow publication order.
- **Verified:** G1 = Silver for every day, on 10 days and on 5.5 months (27,445,114).

#### Key Takeaways
- Rate limits interact with event time: splitting input that is not ordered by event time makes on-time data look late, for every stage downstream of the split.
- Cap at the head of the pipeline, where order is guaranteed, and nowhere else.
- Watermark drops are silent by design: count them (a dashboard panel), and compare aggregates with their source per day.

### Lesson 4: The table format, not the file format, makes streaming between layers work

*Category: Data Storage (formats, partitioning, compression)*

#### Problem Description
- **Context:** Three lake layers are written by streaming jobs, and two of them are read by streaming jobs.
- **Challenges:** A folder of Parquet files has no atomic commit (a reader can see a half-written micro-batch); Spark's file sink tracks commits in a log only Spark honours; there is no upsert and no history to read incrementally.
- **System impact:** Without a table format, the layers could not stream into each other safely, and update-style Gold tables would need full rewrites.

#### Approaches Tried
- **Plain Parquet with Spark's file sink:** fewest moving parts, none of the guarantees.
- **Apache Iceberg with a REST catalog:** one more service and a strict version set (Spark 3.5.9, Iceberg 1.10.1), in exchange for table semantics.

#### Final Solution
- **Atomic commits** per micro-batch: Kafka → Bronze → Silver are exactly-once with the built-in sink.
- **Incremental reads by snapshot:** Silver reads Bronze and Gold reads Silver as streams.
- **`MERGE`** for G1, G5 (update mode) and G3 (unlimited lateness).
- **Hidden partitioning:** `days(...)` plus `bucket(16, global_event_id)`; with the same layout on two tables, A1 joins 68.5 million rows with 0 shuffles in 29 s instead of 47 s. Day partitions let one-day queries read 9% of the files.
- **Parquet with zstd** underneath: about 5× smaller than the text.
- **Snapshots made the demo restore possible:** every table is tagged at the cutoff and rolled back in 77–92 s.
- **The costs:** a streaming read accepts appends only, so Silver never updates (fixes are replays); every micro-batch is a snapshot, and without a maintenance job Silver holds 9,040 small files after 5.5 months.

#### Key Takeaways
- For streaming between layers, the table format provides "exactly-once" and "read only what is new"; files alone do not.
- Choose partitioning for the queries and joins you run: a shared layout is what removes the shuffle.
- A table format brings duties (snapshot expiry, small files) that grow with commit frequency, not data size.

### Lesson 5: Concurrency fails at the boundaries: shared sessions and embedded catalogs

*Category: System Integration (error handling, service dependencies)*

#### Problem Description
- **Context:** Gold runs 7 streaming queries in parallel threads of one driver, all writing to ClickHouse. All layers commit to one catalog, at first Iceberg's reference server with its metadata in one SQLite file.
- **Challenges:**
  - **Gold's micro-batches stalled for two hours**, with the pod running and no error.
  - **The catalog failed concurrent commits** (`SQLITE_BUSY`, then `SQLITE_BUSY_SNAPSHOT` after a redeploy restarted every driver at once). One failed commit left Silver's checkpoint pointing at a Bronze snapshot that never became part of the table; the query could not resume.
- **System impact:** A pipeline that looked healthy but made no progress, and a deployment that had to be reset.

#### Approaches Tried
- **Pod status and restart counts:** showed nothing.
- **Logs and Spark's job list:** micro-batches lasting 7,221,861 ms, with ClickHouse warnings about "concurrent queries within the same session".
- **Tuning SQLite** (WAL mode, a 30-second busy timeout, `transaction_mode=IMMEDIATE`): steady streaming then worked, but a reprocessing run (8 tables created, 7 queries committing at once) still failed twice.

#### Final Solution
- **ClickHouse:** the 7 queries had shared one client and therefore one session, and ClickHouse runs one query per session at a time. Each thread now has its own client without a session and with a request timeout, so a stuck request fails and is retried. It was a hidden bug in Docker Compose too.
- **Catalog:** Apache Polaris on PostgreSQL. The load that broke SQLite (8 threads creating tables and committing, 120 commits) ran with 0 errors; the reprocessing run finished in 36 s next to the live pipeline.
- **Dependencies made explicit:** every job waits in an init container for what it needs (topic, catalog, tables, schema), so start order no longer depends on luck.

#### Key Takeaways
- Concurrency bugs hide in shared clients, sessions and embedded databases at the edges of a pipeline, not in the Spark code.
- Give every remote call a timeout, so a stuck call becomes a retried failure instead of a silent stall.
- A single-file embedded database is not a catalog for concurrent writers: tuning made failures rarer, not gone.

### Lesson 6: Serve aggregations from a columnar store, and store only additive values

*Category: Performance Optimization (query optimization, caching)*

#### Problem Description
- **Context:** The dashboards group and filter by time, country and event category and refresh every 10 seconds; Spark's writes may be retried. The course asks for a NoSQL database.
- **Challenges:**
  - Pick a store that answers ad-hoc aggregations fast and accepts repeated writes without double-counting.
  - Early Gold tables stored ratios (conflict share) and plain averages next to the counts; a dashboard combining windows or countries cannot average those correctly.
- **System impact:** Dashboard speed and correctness.

#### Approaches Tried
- **Cassandra** (compared on paper): built for writes and key lookups, query-first; every dashboard question would need its own table and aggregation would move into code.
- **MongoDB** (on paper): an aggregation pipeline, but row-oriented storage for scan-heavy queries and no SQL for Superset.
- **ClickHouse** (built): a column-oriented SQL engine for aggregations, with a native Superset driver.
- **Keeping ratio columns "just in case":** rejected after checking every view, chart and test.

#### Final Solution
- ClickHouse is the serving copy; Iceberg stays the system of record. Each Gold table is a `ReplacingMergeTree` keyed on its grain, so a retried batch or an upsert replaces rows; views read with `FINAL`.
- Gold stores counts, sums and article-weighted means; ClickHouse views add helper columns (`tone × articles`), and Superset metrics are ratios of sums, correct at any grain. The continent chart moved from hourly to daily for 6 months, with the same metric.
- A related bug: a metric named `events` clashed with the column of the same name, and ClickHouse's query-wide aliases produced a nested-aggregate error. Metric names now never equal column names (a check in the bundle builder).
- **Result:** 13 charts refresh every 10 seconds over 29.8 million events; ClickHouse holds the serving copy in 263 MB.

#### Key Takeaways
- Choose the serving store by its query pattern: dashboards are aggregations, which favours a columnar engine.
- An engine that turns repeated writes into replacements is the simplest route to retry-safe serving.
- Decide which measures are additive at design time; it decides what can be pre-aggregated and recombined.

### Lesson 7: Monitor progress, not liveness, and look inside before guessing

*Category: Monitoring & Debugging (metrics, root cause analysis)*

#### Problem Description
- **Context:** The stalls of Lesson 5 and the memory problems of Lesson 8 were all diagnosed by hand, from logs and `kubectl top`. A first Grafana dashboard had 17 charts, one line per streaming query.
- **Challenges:**
  - Kubernetes reported "running" while Gold made no progress for two hours.
  - A failed batch job (A1 at 6 months) logged only "Lost task … OutOfMemoryError" in the driver; the cause was in executor pods that were deleted with the job.
  - The first dashboard was unreadable ("visual clutter"); a memory panel listed deleted pods.
- **System impact:** Slow root-cause analysis, and problems that a dashboard did not show.

#### Approaches Tried
- **Pod status and restart counts:** blind to a stalled query.
- **More charts:** more lines, less meaning.
- **Raising limits first:** each increase was used up (Lesson 8).

#### Final Solution
- **A heartbeat metric:** the wall-clock time of each query's last progress event, which Spark reports on every trigger, also when idle. A stuck micro-batch is a number turning red.
- **One dashboard, four questions** (healthy? flowing? resources? processed?), 15 panels, most of them single coloured numbers; memory as an instant query over current pods only.
- **Root cause from inside the process:** following executor logs during a rerun showed Iceberg's `FanoutDataWriter` opening one Parquet writer per partition; thread counts and memory maps showed 1,800 threads and ~100 malloc arenas in one executor; a class histogram after a full GC showed Polaris held only 53 MB of live data.

#### Key Takeaways
- A pod can be running and doing nothing: monitor progress per query.
- Design a dashboard around the questions an operator asks, with thresholds, not around the metrics available.
- Before raising a limit, look inside the process (logs of the failing component, threads, heap after GC): the cause is usually waste or a pattern, not a too-small number.

### Lesson 8: A test at 10 days proves 10 days

*Category: Scaling (resource planning, vertical scaling)*

#### Problem Description
- **Context:** Everything was developed and tested on 10 days (1.5 million events) on a single node; the final demo needs 6 months (29.8 million).
- **Challenges:**
  - **On Kubernetes, memory limits** counted everything outside the Java heap: Silver's and Gold's executors were killed repeatedly (exit 137) and Kafka thrashed at its limit; the 16 GB node was stalled on memory 44% of the time.
  - **The first 6-month preload failed in four ways** that never appeared at 10 days: A1 ran out of heap; 12,153 events were lost (Lesson 3); Gold's driver ran out of heap; Polaris stopped answering after ~4,000 commits.
- **System impact:** Crash loops, a lost preload (1 h 37 min each), and data loss.

#### Approaches Tried
- **Bigger Java heaps:** the wrong place; the killed memory was outside the heap.
- **Sizing by measurement:** `kubectl top`, node pressure counters, and the process internals (Lesson 7).
- **Running the real volume well before the deadline**, and fixing what broke.

#### Final Solution
- **Executors:** limit = heap + explicit `memoryOverhead` (pandas workers and RocksDB live outside the heap); native waste removed (cached `FileSystem` for checkpoints, `MALLOC_ARENA_MAX=2`): peaks from 95–97% to 79–89%. Docker Desktop's VM from 16 to 24 GB.
- **The four 6-month problems**, each growing with something 10 days kept small:
  - *with the number of partitions:* A1's `event_locations` has ~2,650 day × bucket partitions at 6 months (160 at 10 days); Iceberg's fanout writer held one open writer per partition. Fix: `fanout-enabled=false` (sorted writes, one file open).
  - *with rare coincidences:* one midnight in 165 reordered by a row cap (Lesson 3).
  - *with running time:* Gold's driver ran out of its default 1 GB heap. Fix: 1.5 GB.
  - *with commit count:* Polaris's JVM took 80% of its 1 GiB limit as heap and starved the rest. Fix: 2 GiB with the heap at 50%; peak 1.19 GiB.
- **Result:** the second preload ran 1 h 37 min with no restart and no loss; two stream-and-restore rehearsals passed.

#### Key Takeaways
- A test at small scale shows that small scale works. Problems that grow with partitions, rare coincidences, running time or commit count need the real volume.
- On one node, memory is the first limit: size every pod by measurement, including what lives outside the heap.
- A container limit is not a heap size; check what each image's JVM does with it.
- Scaling out (more nodes, more Kafka partitions) was not needed for 6 months; the measured ceiling (~8,000 events/s) is far above GDELT's live rate.

### Lesson 9: Test the data and what users see, not only the code

*Category: Data Quality & Testing (validation, integration testing)*

#### Problem Description
- **Context:** Silver joins every event to CAMEO, FIPS and GeoNames lookups; an end-to-end test rebuilds the stack from empty volumes and checks every layer.
- **Challenges:**
  - GDELT emits codes its own lookup files lack (South Sudan, a CAMEO code, three FIPS codes); one file had a corrupted label, another a fused line.
  - A dashboard chart failed in the browser ("Custom SQL fields cannot contain sub-queries") while every check passed.
  - The test took 5.5 minutes, too slow for development; a check once reported 2 "duplicates" that were 32-bit hash collisions in the test's own query.
- **System impact:** Events silently missing from country totals, a broken chart the test could not see, and slow feedback.

#### Approaches Tried
- **Unknown codes as a hard rule (quarantine):** would discard real events because of an outdated lookup.
- **Polling counts with `spark-sql`** (a new JVM, ~15 s per call) and **fixed sleeps**.

#### Final Solution
- **Data quality:** unknown codes are soft flags (`dq_flags`), never hard rules; hard rules are kept for what breaks processing. The end-to-end test fails on any `unknown_*` flag, which is how each missing code was found; fixes are documented supplements in code. Silver is append-only, so corrected lookups are applied by **replay**.
- **What users see:** a check runs every chart's own query through Superset's API, on both dashboards; verified against deliberately broken queries.
- **Speed:** per-step timings showed most of the time was waiting; progress is read from the jobs' logs and ClickHouse, `spark-sql` only confirms. A `-Quick` mode (40 checks, ~2.5 min) for development; the full test (48 checks) before a commit; the Kubernetes test adds failure tests (51 checks).
- Hash-based checks use 64-bit `xxhash64`.

#### Key Takeaways
- Lookup files are data with their own defects: validate them like the main data.
- Separate "unusable" (quarantine) from "suspicious" (flag), so a quality problem never silently removes data.
- Test through the interface users use: counting charts is not running them. Verification code needs the same care as pipeline code.

### Lesson 10: Keep credentials out of configuration, command lines and terminals

*Category: Security & Governance (access control, secrets)*

#### Problem Description
- **Context:** `.env` holds 20 credentials and keys: MinIO's root and lakehouse users, three ClickHouse users, Polaris's OAuth client and database, Superset, Grafana and their databases. Spark executors need the S3 keys; Spark needs the Polaris credential in its configuration file.
- **Challenges:**
  - Configuration is generated from the repository (Lesson 4's ConfigMaps), and anything in a ConfigMap or on a command line is readable by anyone who can list pods.
  - Debugging needs access to the same objects that hold the secrets.
- **System impact:** A leaked credential gives full access to the lakehouse or the serving database.

#### Approaches Tried
- **Credentials in `spark-defaults.conf`:** simplest, but the file is a ConfigMap and is committed to git.
- **Credentials as `spark-submit --conf` arguments:** visible in the pod spec and in the process list.
- **One root user for everything:** simplest, but any component could delete any data.

#### Final Solution
- **One source:** every secret lives only in `.env` (not committed; `.env.example` holds placeholders), from which Compose reads them and Kustomize builds the Secret `gnip-secrets`.
- **The Polaris credential** is appended to each Spark pod's `spark-defaults.conf` at start by an init container, from the Secret: it is in no ConfigMap, no image and no command line. Executors get the S3 keys from the Secret as environment variables (`spark.kubernetes.executor.secretKeyRef`).
- **Least privilege:** ClickHouse has a writer for Spark (`SELECT`, `INSERT` only), a read-only user for Superset and an admin; MinIO a dedicated service account for the lakehouse; the demo panel a Kubernetes Role limited to the Jobs, pods and scale operations it needs. Every UI is bound to 127.0.0.1.
- **An incident:** while checking that a deploy had not changed the Secret, a failing `kubectl get secret -o jsonpath` printed the whole object, all values base64-encoded, into the session's terminal output. The follow-up check compared the values inside the command and printed only `mismatch []`. The remedy, if that output were shared, is to rotate the `.env` values and redeploy.
- **Not done (limitations):** Spark uses Polaris's root principal; no TLS between services and no encryption at rest, acceptable for a local single-node deployment.

#### Key Takeaways
- Inject secrets at run time from one secret store; never put them in generated configuration or on command lines.
- Give each component its own user with only the rights it uses; read-only for anything that only displays data.
- Debugging is a leak path: compare secrets where they live and print only the result.

### Lesson 11: Exactly-once is a property of each hop, and recovery must be tested from a true reset

*Category: Fault Tolerance (failure recovery, backup)*

#### Problem Description
- **Context:** Data is re-sent after producer crashes and on purpose in tests; Spark retries micro-batches after failures; pods are killed; the demo must return to the same state for every run.
- **Challenges:**
  - The producer is at-least-once, and ClickHouse shares no transaction with Spark.
  - `writeStream.foreachBatch(f).toTable(t)` silently ignored `f`: Gold reached Iceberg but not ClickHouse.
  - Gold's "already committed?" check looked at all snapshots, so after a demo restore (a rollback) re-run batches would have been skipped.
  - A "reset" kept old data: Minikube reused a volume folder, and Kafka came back with its old log.
- **System impact:** Duplicated or missing counts, and failure tests that would have proven nothing.

#### Approaches Tried
- **Relying on Spark checkpoints alone:** they guarantee nothing for writes made inside `foreachBatch`.
- **One query writing several tables:** loses the Iceberg sink's built-in exactly-once.

#### Final Solution
- **Per hop:** idempotent producer + ledger; one query per table with its own checkpoint; deduplication in Silver; Gold appends skipped when (query id, batch id) is already in the table's **current lineage**; `MERGE` upserts; ClickHouse `ReplacingMergeTree` (section 2.3.4). The `foreachBatch` bug is fixed with `.start()` and covered by a regression test.
- **Failure tests on Kubernetes:** deleting the Kafka pod, every driver and executors, also while a full re-send is processed: 51/51 checks, every count exact. The reset now deletes the volume folders too.
- **Backup and restore for the demo:** each store with its own mechanism (Kafka volume copy, Iceberg tags and rollback, checkpoint copies, ClickHouse `BACKUP`/`RESTORE`, ledger copy); a restore takes 160–181 s on 5.5 months and returns every count to the snapshot's, and streaming the half month again gives identical results.

#### Key Takeaways
- State the guarantee per hop and make every external write idempotent. "Effectively once" is achievable and testable; claiming end-to-end exactly-once would be wrong.
- "Already committed?" is a question about the table's current state, not its history.
- Silent failures show up only when outputs are compared end to end, and a failure test is only valid from a truly empty state.
