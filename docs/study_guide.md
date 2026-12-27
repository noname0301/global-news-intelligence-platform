# Study guide: understanding the Global News Intelligence Platform

A path for learning this project end to end: the concepts you need first, then every component in the order data flows through it, how they interact, what each guarantees, and the caveats that are easy to miss. Read it with the code open; file links point to where each idea lives.

**Suggested order:** Part 1 (prerequisites) → Part 2 (the big picture) → Part 3 (component by component) → Part 4 (guarantees) → Part 5 (caveats) → Part 6 (hands-on exercises). Parts 3 and 6 work best together: read a component, then look at it running.

---

## Part 1: Prerequisites

You do not need to master each topic. For each, the **focus** line says what this project actually relies on.

### 1.1 The data: GDELT 2.0 Events
- GDELT publishes a new file every 15 minutes with news events extracted from articles worldwide; one line = one event (who did what to whom, where, with what tone). There are two feeds: English and translated (other languages).
- **Focus:** the file format (tab-separated, 61 fields, no header, see [data/schema](../data/schema)); the two time fields, `Day` (when the event happened, as reported) and `DATEADDED` (when GDELT published it); CAMEO codes (event types, actor countries and types); QuadClass (1–2 cooperation, 3–4 conflict); Goldstein scale (−10 to +10) and AvgTone.
- **Read:** [eda/EDA_SUMMARY.md](../eda/EDA_SUMMARY.md): volumes (~152,000 events per day with both feeds), lateness, data defects.

### 1.2 Kappa architecture
- One processing path for everything: historical data and new data go through the same log (Kafka) and the same streaming jobs; there is no separate batch layer (that would be Lambda). Reprocessing means replaying the log through a new version of the job.
- **Focus:** why history is "replayed" through the producer instead of bulk-loaded; why the batch analytics jobs are only allowed downstream of the stream; [gdelt_architecture_tech_stack.md](../gdelt_architecture_tech_stack.md) and the Kappa rules in [PROGRESS.md](../PROGRESS.md).

### 1.3 Apache Kafka
- A durable, ordered log split into partitions; producers append, consumers read at their own position (offset).
- **Focus:** topics and partitions; message keys (same key → same partition → ordered); offsets; retention; producer acknowledgements and idempotence; KRaft mode (no ZooKeeper); advertised listeners (the address a client is told to connect to). Note that Spark does **not** use Kafka consumer groups: it keeps its offsets in its own checkpoint.

### 1.4 Apache Spark and Structured Streaming
- Spark: a distributed engine; a **driver** plans the work, **executors** run tasks. DataFrames are lazy descriptions of computations; an action runs them.
- Structured Streaming treats a stream as a table that keeps growing and runs the same query on each new **micro-batch** (here every 10 seconds).
- **Focus, in this order:**
  1. Micro-batches, triggers, and checkpoints (the query's progress and state, stored in MinIO; a restarted query resumes from it).
  2. Sources and sinks; `foreachBatch` (your own function receives each micro-batch as a normal DataFrame).
  3. Output modes: **append** (a result row is written once, when final), **update** (changed rows are written every micro-batch), complete (not used).
  4. Event time vs processing time; **windows** (tumbling: G1; sliding: G2); **watermarks** (how long to wait for late data before a window is final and its state is dropped).
  5. Stateful operators and the state store (RocksDB here); `dropDuplicatesWithinWatermark`.
  6. Joins (broadcast vs sort-merge), partitioning, caching, `explain()` plans, UDFs and pandas UDFs.
- **Read:** the Spark Structured Streaming programming guide (sections on output modes, windows, watermarks, state store, fault tolerance).

### 1.5 Object storage, Parquet and Apache Iceberg
- **MinIO:** an S3-compatible object store (files are "objects" in "buckets").
- **Parquet:** a compressed columnar file format.
- **Iceberg:** a *table format* on top of Parquet files: a table is a tree of metadata (snapshots → manifests → data files). Every write is an atomic commit that creates a new **snapshot**.
- **Focus:** snapshots and atomic commits (why a reader never sees half a micro-batch); hidden partitioning (`days(ts)`, `bucket(16, id)`); streaming reads by snapshot (read only what was added since last time; **appends only**); `MERGE INTO` (upsert, rewrites files: copy-on-write); tags and rollback; the **catalog** (the service that knows where each table's current metadata is: the REST catalog, here Iceberg's reference server in Compose and Apache Polaris on Kubernetes).

### 1.6 ClickHouse
- A column-oriented SQL database built for fast aggregations: the serving store the dashboards query.
- **Focus:** MergeTree tables, `ORDER BY` as the key, partitions; **ReplacingMergeTree** (rows with the same key replace each other, keeping the newest version, but only during background merges, so reads use **`FINAL`**); views.

### 1.7 Apache Superset
- A web BI tool: datasets (a table or SQL query) → charts (metrics, groupings, filters) → dashboards.
- **Focus:** that a chart sends its own SQL query; metrics vs columns; native filters; Jinja templating in dataset SQL.

### 1.8 Kubernetes (Minikube)
- **Focus:** Pod, Deployment, StatefulSet, Job, Service, ConfigMap, Secret, PersistentVolumeClaim, init containers, labels and selectors, resource requests and limits (a container over its memory limit is killed: `OOMKilled`), service accounts and RBAC, port-forwarding; Kustomize (`kubectl kustomize`) for generating manifests. Spark runs **natively** on Kubernetes: the driver pod asks the API for executor pods.

### 1.9 Prometheus and Grafana
- Prometheus **scrapes** metrics endpoints every 15–30 s and stores time series; Grafana **queries** Prometheus (PromQL) and draws dashboards.
- **Focus:** counters vs gauges, `rate()`, `increase()`, range vs instant queries; ServiceMonitor/PodMonitor (how the Prometheus operator discovers targets).

### 1.10 Python and PowerShell basics
- The jobs are PySpark; the scripts are Windows PowerShell 5.1 (it has quirks: see Part 5.8).

---

## Part 2: The big picture

```
 GDELT files (15-min batches, English + translated)
        │  ingestion/ (Python producer, paced replay, ledger)
        ▼
 Kafka  gdelt.events.raw (6 partitions, key = event ID)      gdelt.dlq (structurally broken lines)
        │
        ▼  Spark Structured Streaming, one Iceberg table per query, checkpoints on MinIO
 Bronze  lakehouse.bronze.events           every message, all 61 fields as text, never dropped
        │
        ▼
 Silver  lakehouse.silver.events           valid, typed, deduplicated, enriched (11 lookup joins)
         lakehouse.silver.events_quarantine rows breaking a hard rule, with reasons
        │                                 ▲ lakehouse.ref.* lookup tables (batch seed)
        ▼
 Gold    G1 events_15m  G2 events_hourly_sliding  G3 daily_by_event_date (+log, top_countries)
         G4 daily_by_event_date_wm  G5 dyads_daily  G6 data_quality_15m
        │  each micro-batch → Iceberg (system of record) → ClickHouse (serving copy)
        ▼
 ClickHouse gnip.* tables + v_* views (FINAL, labelled)  ──►  Superset dashboards
        │
 Batch analytics (downstream only): A1 join/pivot/plan study, A2 MLlib classifier → lakehouse.analytics.* + ClickHouse
 Monitoring: Spark drivers + MinIO + ClickHouse + Polaris + Kubernetes → Prometheus → Grafana
```

Two deployments of the same code:
- **Docker Compose** ([compose.yaml](../compose.yaml)): the development loop; code mounted from the repo; Spark standalone cluster; SQLite REST catalog.
- **Kubernetes on Minikube** ([deployment/k8s](../deployment/k8s)): the deployment; code baked into images; Spark native on Kubernetes; Polaris catalog; monitoring; the demo control panel.

Where to keep notes of "why": [PROGRESS.md](../PROGRESS.md) (decisions, current state), [docs/transformation_plan.md](transformation_plan.md) (the data design), [docs/report.md](report.md) (the write-up and lessons), [docs/fixes_log.md](fixes_log.md) (every mistake found and fixed).

---

## Part 3: Component by component

For each: **role**, **files to read** (in order), **how it interacts**, **what to notice**.

### 3.1 Data and reference data
- **Role:** the raw GDELT files ([data/raw](../data/raw), never modified) and the lookup files ([data/lookups](../data/lookups): CAMEO codes, countries, actor types, QuadClass, FIPS, GeoNames).
- **Read:** [data/schema](../data/schema) → [eda/EDA_SUMMARY.md](../eda/EDA_SUMMARY.md) → [streaming/reference/lookups.py](../streaming/reference/lookups.py) and [data/lookups/SOURCES.md](../data/lookups/SOURCES.md) (where each file comes from, every correction).
- **Notice:** the lookup files have defects (duplicate keys, a fused line, missing codes such as South Sudan); every correction is made in `lookups.py`, never in the files. `ref_seed.py` writes them as 6 `lakehouse.ref.*` Iceberg tables (a batch job: reference data is not stream data).

### 3.2 Ingestion (the producer)
- **Role:** turns files into Kafka messages, as a paced stream.
- **Read:** [ingestion/file_parser.py](../ingestion/file_parser.py) (structural checks, the message envelope) → [ingestion/kafka_producer.py](../ingestion/kafka_producer.py) → [ingestion/pacing.py](../ingestion/pacing.py) → [ingestion/ingestion_scheduler.py](../ingestion/ingestion_scheduler.py) → [ingestion/topics.py](../ingestion/topics.py) → [ingestion/file_downloader.py](../ingestion/file_downloader.py).
- **How it works:**
  - Each line becomes one JSON message `{v, feed, source_set, source_file, batch_ts, line_no, raw}` keyed by `GlobalEventID`; the line itself is shipped unchanged in `raw`. Lines failing structural checks (field count, numeric ID, 14-digit `DATEADDED`, UTF-8) go to `gdelt.dlq`.
  - **Pacing:** `--speed X` replays GDELT time X times faster (180× = one 15-minute batch every 5 s); no flag = as fast as possible. Event times are never changed; only when messages are sent.
  - **Ledger:** after Kafka acknowledges a whole file, its name and SHA-256 are appended to a ledger; a rerun skips those files (`--force` re-sends: creates duplicates on purpose).
  - **Demo controls:** `--until` (only batches before a time), `--control` (a JSON file re-read before every batch: speed, pause), `--status` (progress for the panel).
- **Interacts with:** Kafka (`127.0.0.1:9092` from the Windows host in Compose; `kafka:29092` inside Kubernetes, where it runs as a Job).

### 3.3 Kafka
- **Role:** the durable log and the Kappa source of truth.
- **Read:** the `kafka` service in [compose.yaml](../compose.yaml), [deployment/k8s/kafka.yaml](../deployment/k8s/kafka.yaml).
- **Notice:** one broker in KRaft mode, replication factor 1; topic auto-creation is off (topics created by `ingestion.topics`); the raw topic keeps data forever; the producer is idempotent within a session (no duplicates from its own retries) but re-sending a file duplicates it.

### 3.4 Shared Spark code
- **Read first:** [streaming/common.py](../streaming/common.py): table creation (`ensure_table`), triggers (`--trigger 10 seconds`, `--available-now`), the Iceberg streaming append (`start_iceberg_append`), waiting for upstream tables, the progress logger (one log line per micro-batch) and `StreamingMetrics` (the same numbers as Prometheus metrics), `await_queries` (if one query fails, stop all, exit 1, let Docker/Kubernetes restart the job).
- Then [streaming/schemas/gdelt.py](../streaming/schemas/gdelt.py) (the 61 column names, the envelope schema) and [streaming/aggregations.py](../streaming/aggregations.py) (weighted mean as a pandas UDAF and as a native expression).

### 3.5 Bronze
- **Role:** land every Kafka message in Iceberg, losslessly.
- **Read:** [streaming/bronze_pipeline.py](../streaming/bronze_pipeline.py).
- **How:** one streaming query: Kafka source (`startingOffsets=earliest`, at most 100,000 messages per micro-batch on Kubernetes) → split `raw` into 61 **string** columns (empty stays `""`) → metadata columns starting with `_` (envelope, Kafka partition/offset/timestamp, processing time) → Iceberg streaming sink into `bronze.events`, partitioned by day of `_batch_ts`.
- **Notice:** nothing is dropped: an unparsable message is kept with `_parse_ok = false`. Typing is Silver's job. Duplicates from a re-send are kept here.

### 3.6 Silver
- **Role:** typed, validated, deduplicated, enriched events.
- **Read:** [streaming/silver_pipeline.py](../streaming/silver_pipeline.py) top to bottom; its docstring has a diagram of the flow. Then [docs/transformation_plan.md](transformation_plan.md) section 4.
- **How:** two independent streaming queries, both reading `bronze.events`:
  1. `silver_events`: hard rules (`hard_reasons`: E01 unparsed … E07 out of range) → keep valid rows → `typed()` (strings to int/double/date/timestamp, `""` → null) → **deduplicate** on `global_event_id` with a 1-day watermark on `dateadded_ts` (state in RocksDB) → `enrich()` (11 broadcast left joins to the cached ref tables: labels, ISO3 country codes) → `finalize()` (soft flags in `dq_flags`, derived columns such as `is_conflict`, `report_lag_days`, `registered_domain` via a pandas UDF) → `silver.events`, partitioned by day and `bucket(16, global_event_id)`.
  2. `silver_events_quarantine`: rows breaking a hard rule, unchanged, with their reasons.
- **Notice:** hard rule = unusable (quarantined); soft flag = suspicious but kept. Silver is append-only (Iceberg streaming reads only accept appends), so corrections are made by replay. Ref tables are read when Silver starts: restart Silver after re-seeding. On Kubernetes Silver reads at most 50,000 rows per micro-batch.

### 3.7 Gold
- **Role:** the dashboard tables, aggregated in streaming.
- **Read:** [streaming/gold_pipeline.py](../streaming/gold_pipeline.py) (docstring first), [streaming/gold_event_date.py](../streaming/gold_event_date.py), [streaming/serving.py](../streaming/serving.py); then [docs/transformation_plan.md](transformation_plan.md) section 5.
- **The tables** (one streaming query each; G4 has two):

| | Table | Grain | Time | Mode | Technique |
|---|---|---|---|---|---|
| G1 | `events_15m` | 15-min window × action country | publication (`DATEADDED`) | update | tumbling window, conditional sums (a streaming pivot), MERGE |
| G2 | `events_hourly_sliding` | 1-h window every 15 min × country | publication | append | sliding window (each event in 4 windows: never sum across windows) |
| G3 | `daily_by_event_date` (+ `_log`, `top_countries_daily`) | event date × country × CAMEO root | event (`Day`) | foreachBatch | per-batch log + MERGE (accepts any lateness); pandas UDAF; `row_number` window function |
| G4 | `daily_by_event_date_wm` | event date × country, per watermark | event | append | watermark of 1 and 7 days on the event date (compared with G3) |
| G5 | `dyads_daily` | day × actor-1 country → actor-2 country | publication | update | cross-border pairs only, MERGE |
| G6 | `data_quality_15m` | 15-min window × outcome | GDELT batch time | append | union of Silver and quarantine |

- **How rows are written:** every Gold query uses `foreachBatch` with a sink from `serving.py`: `GoldSink` (append once: each Iceberg snapshot is tagged with query id + batch id and a retried batch is skipped, checking only the table's current lineage), `MergeSink` (MERGE on the key: update mode re-sends open windows), or G3's own sink. After Iceberg, the same rows go to ClickHouse.
- **Notice:** watermark 30 minutes on publication time for G1/G2/G5/G6; G1's newest windows are *provisional* until the watermark passes them; Gold has **no row cap** on purpose (a cap split Silver snapshots and the watermark then dropped real rows: report Lesson 3).

### 3.8 ClickHouse (serving)
- **Role:** a fast, deduplicated copy of Gold for dashboards. Iceberg stays the system of record.
- **Read:** [storage/clickhouse/schema.sql](../storage/clickhouse/schema.sql) (each table followed by its view), [storage/clickhouse/init.sh](../storage/clickhouse/init.sh) (users and grants), `SERVED_TABLES` in [serving.py](../streaming/serving.py), [streaming/jobs/serving_reload.py](../streaming/jobs/serving_reload.py) (rebuild ClickHouse from Iceberg).
- **Notice:** ReplacingMergeTree + `FINAL` in every `v_*` view; NULL keys stored as `''`; three users (admin, `gnip_writer` for Spark, read-only `superset`); the schema is applied on every start (idempotent).

### 3.9 Superset (dashboards)
- **Role:** the "GDELT global news: live overview" and "analytics" dashboards.
- **Read:** [superset/build_bundle.py](../superset/build_bundle.py) (code is the source of truth: datasets, metrics, charts, layout, the Period filter) → [superset/bootstrap.sh](../superset/bootstrap.sh) → [superset/import_assets.py](../superset/import_assets.py) → [superset/superset_config.py](../superset/superset_config.py).
- **Notice:** metrics are ratios of sums (never averages of averages); metric names never equal column names; the Period filter is applied inside each dataset's SQL with Jinja; results are cached 10 s and the dashboard refreshes every 10 s.

### 3.10 Batch analytics
- **Role:** the Spark requirements that are batch by nature; downstream only.
- **Read:** [analytics/run.py](../analytics/run.py) → [analytics/a1_join_study.py](../analytics/a1_join_study.py) (pivot and `stack` unpivot; broadcast, sort-merge and storage-partitioned joins with their plans; partition pruning; caching; AQE switched off so the recorded plan is the executed one) → [analytics/a2_conflict_classifier.py](../analytics/a2_conflict_classifier.py) (MLlib pipeline, no label leakage, split by time, baseline).
- **Notice:** they pause the streaming jobs while they run (clean timings, free memory); results go to `lakehouse.analytics.*` and to ClickHouse for the analytics dashboard.

### 3.11 Catalog
- **Compose:** Iceberg's REST reference server with one SQLite file: fine for one developer.
- **Kubernetes:** Apache Polaris on PostgreSQL ([deployment/k8s/polaris.yaml](../deployment/k8s/polaris.yaml), [polaris_setup.py](../deployment/k8s/polaris/polaris_setup.py)): bootstrap Job (realm, root principal), setup Job (catalog `gnip` on MinIO). Spark authenticates with OAuth; the credential is written into each pod's `spark-defaults.conf` by the `spark-init` init container ([spark-init.sh](../deployment/k8s/spark/spark-init.sh)), which also waits for the tables the job reads.
- **Notice:** the SQLite catalog failed under concurrent commits on Kubernetes (report Lesson 5); exactly-once between layers depends on the catalog.

### 3.12 Kubernetes deployment
- **Read:** [deployment/k8s/kustomization.yaml](../deployment/k8s/kustomization.yaml) (everything that is deployed) → [spark.yaml](../deployment/k8s/spark.yaml) and [spark/spark-defaults.conf](../deployment/k8s/spark/spark-defaults.conf) → the Job templates in [deployment/k8s/jobs](../deployment/k8s/jobs) → the scripts: [k8s_up.ps1](../scripts/k8s_up.ps1) (deploy), [k8s_publish.ps1](../scripts/k8s_publish.ps1) (producer Job), [k8s_job.ps1](../scripts/k8s_job.ps1) (A1, A2, serving reload, Gold replay), [k8s_replay.ps1](../scripts/k8s_replay.ps1) (reprocessing demo), [k8s_ports.ps1](../scripts/k8s_ports.ps1) (port-forwards), [k8s_lib.ps1](../scripts/k8s_lib.ps1) (shared helpers).
- **How Spark runs:** each streaming job is a Deployment whose pod is the Spark driver (client mode); the driver creates its executor pods (`bronze-exec-1`, …) through the Kubernetes API; executors die with their driver. `Recreate` strategy: two drivers must never write one checkpoint.
- **Notice:** sizes come from measurements (memory limit = heap + explicit overhead; RocksDB capped); `enableServiceLinks: false` everywhere; data lives on PersistentVolumeClaims; `k8s_up.ps1 -Reset` deletes everything, including the volumes' folders on the node.

### 3.13 Monitoring
- **Read:** [deployment/k8s/monitoring/values.yaml](../deployment/k8s/monitoring/values.yaml) → [monitoring.yaml](../deployment/k8s/monitoring/monitoring.yaml) (scrape targets) → [build_dashboard.py](../deployment/k8s/monitoring/build_dashboard.py) (the Grafana dashboard as code) → `StreamingMetrics` in [common.py](../streaming/common.py).
- **Notice:** no alerting (a decision): problems show as colours. The key metric is "seconds since last progress" (a running pod can be stuck). Grafana shows wall-clock time; Superset shows GDELT time.

### 3.14 The demo control panel
- **Read:** [docs/demo.md](demo.md) → [scripts/k8s_demo_prepare.ps1](../scripts/k8s_demo_prepare.ps1) → [deployment/k8s/demo/panel.py](../deployment/k8s/demo/panel.py) (docstring) → [streaming/jobs/demo_state.py](../streaming/jobs/demo_state.py).
- **How:** the history up to a cutoff is preloaded and snapshotted; the panel streams the later events (speed, pause), and Restore puts every store back: Kafka's volume copied back, Iceberg tables rolled back to a tag, checkpoints and ClickHouse restored from copies, the ledger copied back.

### 3.15 Tests
- **Read:** [tests](../tests) (host: parser, pacing, scheduler, lookups; Spark: each layer's transformations on small inputs), then [scripts/e2e_lib.ps1](../scripts/e2e_lib.ps1) (the end-to-end checks), [scripts/e2e_test.ps1](../scripts/e2e_test.ps1), [scripts/k8s_e2e_test.ps1](../scripts/k8s_e2e_test.ps1).
- **Notice:** the e2e tests compare every layer with counts computed from the files, test restarts / pod kills and re-sends, and run every dashboard chart's own query.

---

## Part 4: Guarantees, hop by hop

Claim exactly what each hop guarantees; "end-to-end exactly-once" would be wrong.

| Hop | Guarantee | Mechanism |
|---|---|---|
| Files → Kafka | at-least-once | idempotent producer within a session; ledger after acknowledgement; re-sending creates duplicates |
| Kafka → Bronze | exactly-once | offsets in the checkpoint + Iceberg's streaming sink commits each batch once |
| Bronze → Silver | exactly-once, and duplicates removed | Iceberg sink; deduplication by event ID within a 1-day watermark |
| Silver → Gold (Iceberg) | effectively once | appends tagged and skipped if already in the current lineage; MERGE sets values (never adds) |
| Gold → ClickHouse | effectively once | ReplacingMergeTree on the grain + `FINAL`; written after Iceberg, so ClickHouse never misses a committed batch |

Verified by the end-to-end tests: a full re-send doubles Bronze and leaves Silver, Gold and ClickHouse unchanged; restarts and pod kills change no count.

---

## Part 5: Caveats

### 5.1 Time and late data
- Two clocks: `Day` (event happened) and `DATEADDED` (published). Windows and deduplication use `DATEADDED`; G3/G4 use `Day`. Grafana's axis is wall-clock time; a third clock.
- GDELT reports events days to years late, and rounds vague past dates to exactly one month or one year earlier: odd spikes on old dates are real data.
- A watermark only moves **between** micro-batches, and the first micro-batch has none: results that depend on lateness (G4) change with batch size. Preload paced (3600×); fast replays keep late reports a paced run drops.
- G1's newest windows are provisional for 30 minutes of GDELT time; G3 totals are never final (late reports keep adding); G2 windows overlap (never sum them).

### 5.2 Streaming mechanics
- Each streaming query has its own checkpoint; its **name** is the checkpoint folder: renaming a query restarts it from the beginning of its input.
- Silver's two queries both read Bronze; Gold's 7 queries each read Silver: one query per table, on purpose (exactly-once per table).
- Cap only Bronze (Kafka offsets follow publication order). Never cap an Iceberg read (Silver or Gold): Iceberg cuts file by file, which can reorder time, and Gold's watermark then drops the earlier rows (report Lesson 3; at 6 months a Silver cap lost 12,153 events).
- Iceberg streaming reads accept appends only: never update or delete Silver; fix data by replay.
- `foreachBatch(...).toTable(...)` silently drops the `foreachBatch` function: use `.start()`.

### 5.3 Data quality
- Unknown codes are soft flags, not quarantine; the e2e test fails on any `unknown_*` flag so new gaps are noticed.
- `is_cross_border` compares CAMEO actor codes, so a region actor ("Europe") counts as foreign; G5 uses ISO3 pairs only and is not affected.
- The quarantine table is not deduplicated; DLQ messages stay in Kafka (14 days) and never reach the lakehouse.

### 5.4 Serving and dashboards
- Always read ClickHouse through the `v_*` views (or with `FINAL`), or you see duplicates.
- A Superset metric must not have the same name as a column (ClickHouse alias clash).
- Superset filters apply only after clicking *Apply*. A chart sends its own SQL with its own sort and limit: check the query log if a chart looks wrong.
- Grafana: a zoomed or bookmarked URL has a fixed time range and never updates.

### 5.5 Resources and performance
- On Kubernetes a container's memory limit covers everything: Java heap, Python workers, RocksDB, threads, allocator overhead. Two settings keep native memory down (checkpoints through the cached S3A client, `MALLOC_ARENA_MAX=2`).
- Gold (7 queries on one 2-core executor) is the bottleneck: it keeps up at ≤ 3600×; at max speed it catches up about a minute after the producer stops.
- No Iceberg maintenance (a decision): snapshots and Silver's small files accumulate (fine for a demo, not for production).

### 5.6 Operations
- Compose and Minikube do not fit in memory together: stop one before using the other.
- Port-forwards die after a connection error or a pod restart: rerun `k8s_ports.ps1`.
- In Compose, the ledger lives on the host: after `docker compose down -v` delete it, or the producer skips everything.
- Changing a Gold or analytics column needs a reset and replay (no schema migrations).
- After re-seeding reference data, restart Silver.
- The Kubernetes e2e test and the demo prepare reset the cluster: they wipe the demo state.

### 5.7 Single-node limits
- One Kafka broker (replication 1), one replica of every service, one Polaris and one PostgreSQL; Spark uses Polaris's root principal. Data survives pod restarts, not the loss of the node.

### 5.8 Windows PowerShell 5.1
- A native program's stderr can become a terminating error under `ErrorActionPreference = Stop`; embedded double quotes are stripped from arguments; piping strings to native programs re-encodes them (the scripts write temporary UTF-8 files instead); `localhost` resolves to IPv6 first (use `127.0.0.1`).

---

## Part 6: Hands-on exercises

Each exercise confirms one idea. Commands run from the repository root in PowerShell, on Docker Compose unless stated (see [README.md](../README.md) to start it; a 2-hour subset of `data/raw` is enough).

1. **Messages:** `python -m ingestion.topics describe` → partitions and message counts. Read one message's JSON with any Kafka tool, or with Spark: `SELECT CAST(value AS STRING) FROM ...` via the Kafka source.
2. **Layers:** in `docker exec -it gnip-spark-master /opt/spark/bin/spark-sql`: `SELECT count(*) FROM lakehouse.bronze.events;` then Silver and Gold. Compare `count(*)` and `count(DISTINCT global_event_id)` in Silver.
3. **Snapshots:** `SELECT snapshot_id, operation, summary FROM lakehouse.gold.events_15m.snapshots;` find the `gnip.query-id` / `gnip.batch-id` tags.
4. **Streaming UI:** open http://127.0.0.1:4043 (Gold's Spark UI) → *Structured Streaming*: input rate, batch duration, state rows per query.
5. **Late data:** in ClickHouse (http://127.0.0.1:8123/play): `SELECT * FROM gnip.v_late_data_completeness ORDER BY event_date DESC LIMIT 15` and explain the 1-day vs 7-day columns.
6. **Deduplication:** rerun the producer with `--force` and check that Bronze doubles while Silver does not change.
7. **Plans:** run A1 and open the analytics dashboard; compare the shuffles of the sort-merge and storage-partitioned joins.
8. **Restart safety:** `docker compose restart spark-gold` and check that G1's totals do not change.
9. **Kubernetes:** `kubectl --context gnip -n gnip get pods` → find a driver and its executors; delete the Gold driver pod and watch it come back; check Grafana's "seconds since last progress".
10. **Demo:** prepare, stream at 900× from the panel, change the speed to 3600×, pause, restore, and confirm the counts return to the cutoff.

When you can explain, without notes, why Kafka → Bronze is exactly-once but files → Kafka is not, why G1 has provisional windows, why G4 depends on the replay speed, and why ClickHouse views use `FINAL`, you understand the core of the project.

---

## Glossary

| Term | Meaning here |
|---|---|
| Micro-batch | One run of a streaming query over the data that arrived since the last one (every 10 s) |
| Checkpoint | A streaming query's saved progress and state (MinIO, `checkpoints/<query name>`) |
| Watermark | "Latest event time seen minus a delay": older rows are late; windows ending before it are final |
| State store | Per-query memory of open windows or seen IDs (RocksDB), bounded by the watermark |
| Snapshot | One committed version of an Iceberg table |
| Tag | A named pointer to a snapshot (`demo_cutoff`), never expired |
| Hard rule / soft flag | Unusable row → quarantine / suspicious row → kept with a `dq_flags` entry |
| Provisional window | A G1 window the watermark has not passed yet; its counts can still grow |
| Effectively once | Results as if each record were processed once, achieved by idempotent writes |
| Ledger | The producer's record of files Kafka fully acknowledged |
| Cutoff | The demo's boundary: earlier data is preloaded, later data is streamed live |
