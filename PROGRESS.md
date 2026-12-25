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
| 6 | Data download | 🟡 Downloader done; 10 days downloaded (1,920 files, 1,524,281 events). The 30 GB target was dropped (2026-12-17): the final demo uses 6 months from 2026-01-01 (5.5 months history + 0.5 month streamed), downloaded last |
| 7 | Batch analytics (A1 join / pivot / plan study, A2 MLlib classifier) | ✅ Done (run on the full 10 days) |
| 8 | Kubernetes (Minikube) deployment | ✅ Done: full 10 days verified (= Compose in every layer), A1/A2 as Jobs, automated e2e with pod-failure tests (51/51) |
| 9 | Monitoring (Prometheus + Grafana) | ✅ Prometheus collects, Grafana visualises (no alerting, decision 2026-12-16); GNIP dashboard 15 panels (4 rows, one question each), 16 targets up |
| 10 | Demo and report | 🟡 Demo control panel built and verified on 9 + 1 days ([docs/demo.md](docs/demo.md)); report drafted ([docs/report.md](docs/report.md)) |

---

## What is built

### Ingestion ([ingestion/](ingestion/))

- **Downloader** (`file_downloader.py`): batch timestamps → GDELT URLs; skips existing files, checks zip CRCs, writes `.part` then renames, logs GDELT's missing batches without failing.
- **Producer** (`ingestion_scheduler.py`, `file_parser.py`, `kafka_producer.py`, `pacing.py`): one Kafka message per GDELT line, keyed by `GlobalEventID`; envelope v2 `{v, feed, source_set, source_file, batch_ts, line_no, raw}`; structural checks only (field count, numeric ID, 14-digit `DATEADDED`, UTF-8), failures to `gdelt.dlq`; replay pacing (`--speed X` = GDELT time X× faster, or unpaced); idempotent producer, zstd; a ledger (`state/ingestion_ledger.jsonl`) so a restart doesn't re-send finished files.
- **Topics** (`topics.py`): `gdelt.events.raw` (6 partitions, unlimited retention: the replayable log) and `gdelt.dlq` (1 partition, 14 days).

### Kubernetes ([deployment/k8s/](deployment/k8s/), [scripts/k8s_up.ps1](scripts/k8s_up.ps1))

- **Minikube profile `gnip`**: Docker driver and runtime, **14 CPUs, 18 GB** (Docker Desktop's WSL2 VM raised to 24 GB in `.wslconfig`; at 16 GB the node stalled on memory 44% of the time under the 10-day load). A separate profile, so an older `minikube` profile is left untouched. metrics-server enabled (`kubectl top`).
- **Kustomize** (`kubectl kustomize --load-restrictor LoadRestrictionsNone deployment/k8s | kubectl apply -f -`, done by `scripts/k8s_up.ps1`): one file per component; ConfigMaps generated from the repository's files (hash suffix → a config change rolls its pods); Secret `gnip-secrets` from `.env` (fixed name, because Spark's executor pods reference it from `spark-defaults.conf`).
- **Workloads:** Kafka, MinIO, ClickHouse, Superset's Postgres as StatefulSets with PVCs; Apache Polaris (Deployment) with its own PostgreSQL (StatefulSet), Superset and the three streaming jobs as Deployments (`Recreate`, one replica: never two drivers on one checkpoint); minio-init, clickhouse-init, kafka-topics, polaris-bootstrap, polaris-setup and spark-ref-seed as Jobs, re-run on every deploy (idempotent).
- **Spark native on Kubernetes:** each driver runs in its Deployment's pod (client mode, `spark.driver.host` = pod IP) and creates its executors as pods through the API (service account `spark`, Role limited to pods/services/configmaps). Executor pods are owned by the driver pod. Code baked into `gnip/spark-app:dev`. Bronze 1 executor; Silver and Gold 1 executor with 2 cores each (same parallelism as `spark.cores.max=2` in Compose, one JVM).
- **Memory, measured on the 10 days** (`kubectl top`): Gold executor 2.0–2.5 GB, Gold driver 1.7–1.8 GB, Silver executor ~1.9 GB. Every executor's memory outside the heap (`memoryOverhead`) is set explicitly (768 MB; Silver 1 GB, Gold 1.5 GB) because pandas UDF workers and RocksDB live there; RocksDB is capped at 256 MB. Gold's driver limit is 3 GB (ClickHouse writes go through pandas in its Python process). Kafka 3 GB (1 GB heap, the rest page cache).
- **Micro-batch size:** only Bronze is capped (`--max-offsets 100000` Kafka offsets, which follow publication order). **Silver and Gold read whole snapshots on purpose:** Iceberg's row cap splits a snapshot file by file, which can put later rows before earlier ones; Gold's 30-minute watermark then drops the earlier rows as late (Gold capped, 10 days: up to 91k events a day missing from G1; Silver capped at 50,000, 6 months: 12,153 events of Feb 5 22:00–24:00). Bronze's cap keeps every later snapshot small.
- **Start order** by init containers: Bronze waits for the Kafka topic and the catalog; Silver for the ref tables and `bronze.events`; Gold for the Silver tables and the ClickHouse schema; Superset for its database and the ClickHouse views.
- **Ingestion in the cluster:** `gnip/ingestion:dev` ([deployment/docker/ingestion/Dockerfile](deployment/docker/ingestion/Dockerfile)); topics by the `kafka-topics` Job; data published by `scripts/k8s_publish.ps1` (files copied onto the node with a tar stream, the producer runs as a Job next to Kafka, ledger on the `ingestion-state` volume). The host producer through a port-forward failed twice under load.
- **Batch jobs:** `scripts/k8s_job.ps1 a1|a2|serving-reload` (template [deployment/k8s/jobs/spark-batch-job.yaml](deployment/k8s/jobs/spark-batch-job.yaml)); A1/A2 pause the streaming jobs (scale to 0 and back), as with Compose.
- **Host access** through `scripts/k8s_ports.ps1` (port-forwards on the Compose ports). A forward stops after one failed connection or a pod restart: re-run the script. Checks run inside the cluster (`kubectl exec`, a temporary pod for `spark-sql`), never through forwards, and never inside a driver's container (a `spark-sql` there pushed the Silver driver over its limit).
- **Verified (2026-12-16, full 10 days, both feeds, paced `--speed 3600`):** published 1,524,281 in 4:24; Gold caught up 2:01 after the last file; Kafka = Bronze = Silver = **1,524,281** (distinct, 0 unparsed, 0 quarantined, 0 unknown codes); G1 = G3 = 1,524,281; G1 final windows = G6 valid = 1,521,990; G2 hour-aligned 1,521,078; G5 = Silver cross-border = 280,929; ClickHouse = Iceberg; **identical to the Compose run in every layer**. A1 (3,838,530 rows per join; storage-partitioned 0 shuffles vs 2) and A2 (accuracy 72.7% vs 70.3% baseline, AUC 0.725) as Jobs, same results as Compose; both dashboards load. 0 OOM events, 0 catalog lock errors. Earlier, on the 2-hour sample: a full re-send left Silver/Gold/ClickHouse unchanged.
- **Problems found on the way** (all fixed): Kubernetes service links inject `KAFKA_PORT` / `SUPERSET_PORT` (`tcp://…`), read by the Confluent and Superset images as their own settings (`enableServiceLinks: false`); executor memory requests exceeded the node; the SQLite catalog failed concurrent commits (`SQLITE_BUSY` → HTTP 500 → streaming queries stopped; WAL + 30 s busy timeout); executors and drivers OOMKilled (overheads above); **Gold's 7 queries shared one ClickHouse client and therefore one session**, and ClickHouse runs one query per session ("concurrent queries within the same session"): inserts failed or waited, micro-batches stalled for 2 hours (one session-less client per driver thread, with a request timeout; a latent bug in Compose too); the Gold row cap dropping data (above); `ingestion.topics create` failed when the topics already existed (now idempotent); Windows PowerShell 5.1 quirks in the scripts (native stderr, quoting, piping).
- **Automated e2e on Kubernetes** ([scripts/k8s_e2e_test.ps1](scripts/k8s_e2e_test.ps1), checks shared with the Compose test in [scripts/e2e_lib.ps1](scripts/e2e_lib.ps1)): **51/51 in 6:48** on the 2-hour sample (2026-12-16). Failure tests: deleting the Kafka pod (log intact on its volume), all three driver pods and an executor while idle, and the Silver and Bronze executors plus the Gold driver while a full re-send is processed: every count exact, ClickHouse unchanged, every pod healthy at the end. A full Minikube stop/start also resumed every job from its checkpoint. The Compose test still passes after the refactor (40/40 quick).
- **Catalog: Apache Polaris 1.9.1** ([deployment/k8s/polaris.yaml](deployment/k8s/polaris.yaml)), metadata in its own PostgreSQL (`relational-jdbc`, schema `public`: Polaris expects an existing schema and does not create its default one). `polaris-bootstrap` creates the realm `POLARIS` and its root principal (credentials in `.env`); `polaris-setup` ([polaris/polaris_setup.py](deployment/k8s/polaris/polaris_setup.py)) creates the catalog `gnip` on MinIO (path-style, `stsUnavailable`: Spark uses its own S3 credentials; `DROP … PURGE` allowed). Spark: `uri=http://polaris:8181/api/catalog`, `warehouse=gnip`, OAuth client credentials; the credential is written into each pod's `spark-defaults.conf` by an init container from the Secret ([catalog-tools/spark-conf.sh](deployment/k8s/catalog-tools/spark-conf.sh)), so it is in no ConfigMap and no command line; init containers wait for tables through Polaris's API with a token ([catalog-tools/wait-catalog.sh](deployment/k8s/catalog-tools/wait-catalog.sh)). Client metric reports to the catalog are off (`rest-metrics-reporting-enabled=false`: the principal may not post them, every commit logged a warning). Polaris's own metrics are scraped by Prometheus. **Verified:** 120 concurrent commits from 8 threads, 0 errors (9 s; the load that broke SQLite); the reprocessing replay of Gold (`scripts/k8s_replay.ps1`) in 36 s next to the live pipeline, identical results except G4 (expected: see report Lesson 1); **Kubernetes e2e on Polaris 51/51** (7:01, including every pod-kill test and the full re-send).
- **Lesson (catalog reliability):** before the SQLite fix, commits that failed with `CommitStateUnknownException` left a Gold checkpoint pointing at a Silver snapshot that never became part of the table ("snapshot was expired or removed"); Gold could not resume and the deployment had to be reset. Exactly-once across layers is only as reliable as the catalog's commits. The SQLite fixes (WAL, busy timeout, `transaction_mode=IMMEDIATE`) were not enough: a reprocessing run's burst of parallel table creations still failed twice. The catalog was therefore switched to Apache Polaris on PostgreSQL (see Catalog below).

### Monitoring ([deployment/k8s/monitoring/](deployment/k8s/monitoring/), [scripts/k8s_monitoring.ps1](scripts/k8s_monitoring.ps1))

- **kube-prometheus-stack 96.3.0** (installed with the Helm on PATH; verified with Helm v4.3.3 on 2026-12-18: upgrade from the Helm 3 release renders identical manifests, all targets up) in namespace `monitoring`: Prometheus (15 s scrapes, 7 days on a 5 GB volume) and Grafana, fed by kube-state-metrics, node-exporter and cAdvisor.
- **Decision (2026-12-16): Prometheus only collects, Grafana only visualises.** No Alertmanager, no alert rules (GNIP's and the chart's ~150 built-in rules are off, with the chart's default dashboards that need them). The architecture document asks for alerts; the dashboard's thresholds (red/orange) show problems instead. A deviation to state in the report.
- **GNIP metrics from the Spark drivers:** `StreamingMetrics` in [streaming/common.py](streaming/common.py), fed by the existing `ProgressLogger`, served on port 9108 when `GNIP_METRICS_PORT` is set (Kubernetes only): rows in/out, batches, batch duration, rows/s, wall-clock time of the last progress or idle event (stall detection), watermark, state rows, rows dropped by the watermark, Kafka offsets behind latest (Spark keeps its own offsets, so Kafka's consumer-group lag does not apply). 3 unit tests. `prometheus-client` added to the Spark image.
- **Scrape targets** (in `monitoring`, selecting `gnip`, so they survive resets): a PodMonitor for the streaming driver pods (label `role: spark-driver`), one ServiceMonitor for the built-in endpoints of MinIO (`/minio/v2/metrics/cluster`), ClickHouse (port 9363, [deployment/k8s/clickhouse/prometheus.xml](deployment/k8s/clickhouse/prometheus.xml)) and Polaris (`/q/metrics`). 16 targets up.
- **Dashboard "GNIP pipeline (Kubernetes)"**, generated by [build_dashboard.py](deployment/k8s/monitoring/build_dashboard.py): 15 panels in 4 rows, one question each (redesigned 2026-12-16; the first version, 17 time-series charts with a line per query, was unreadable). 1 Is the pipeline healthy? (coloured numbers: seconds since last progress per job, Kafka backlog, restarts in the last hour, OOM kills, late rows dropped excluding G4, components not scraped); 2 Is data flowing? (rows/s, one line per layer); 3 Resources (memory per pod as sorted bars against its limit, node memory/disk/memory-pressure gauges); 4 Processed (events validated and quarantine share from ClickHouse G6, lakehouse size, ClickHouse failed queries). Detail metrics stay in Prometheus. cAdvisor under Minikube's Docker runtime reports per pod only (no `container` label), so resource panels aggregate by pod; restarts count whole numbers for current pods only.
- **Found while building it** (fixed): the catalog failed with **`SQLITE_BUSY_SNAPSHOT`** after all drivers were redeployed at once (a WAL transaction that starts as a reader fails at once if another connection writes first; the busy timeout does not cover it): now `transaction_mode=IMMEDIATE` (writers take the lock at the start and wait). **`k8s_up.ps1 -Reset` did not really reset:** Minikube's storage provisioner reuses a folder per claim name and did not delete it, so re-created volumes got the old Kafka log and lakehouse back; the reset now deletes the released volumes and `/tmp/hostpath-provisioner/gnip`. `k8s_up.ps1` reloads rebuilt base images (compared by build time: the two Docker stores report different image IDs).
- **Verified after these fixes (2026-12-16):** Kubernetes e2e **51/51** (6:47; reset really empty, every pod-kill test passed, 0 catalog SQLite errors), Compose e2e **40/40** quick (2:35), Spark unit tests 61/61.
- **Final clean-up (2026-12-17):** one `spark-init` init container per Spark pod, shared script helpers (`k8s_lib.ps1`, `e2e_lib.ps1`), unused parts removed (producer `--rate`, the stage-2 smoke test, the ClickHouse copy of `top_countries_daily`, the Kafka host listener on Kubernetes). Verified: Kubernetes e2e **51/51** (6:57), Compose e2e **48/48** full (4:33), Spark unit tests 61/61, host tests 31/31.

### Infrastructure ([compose.yaml](compose.yaml), [deployment/docker/](deployment/docker/))

Kafka (KRaft, single broker), MinIO, Iceberg REST catalog, Spark standalone master + 1 worker (6 cores / 6 GB), one container per streaming job (Bronze, Silver, Gold), ClickHouse, Superset (+ Postgres). Checkpoints on MinIO through S3A. Secrets only in `.env`; host ports bound to `127.0.0.1`.

**Pinned versions** (change only as a set):

| Component | Version |
|---|---|
| Spark | `apache/spark:3.5.9-scala2.12-java17-python3-ubuntu` |
| Iceberg Spark runtime + AWS bundle | 1.10.1 (`iceberg-spark-runtime-3.5_2.12`) |
| Iceberg REST catalog | Kubernetes: `apache/polaris:1.9.1` (+ `apache/polaris-admin-tool:1.9.1`, PostgreSQL 17.12); Docker Compose: `apache/iceberg-rest-fixture:1.10.1` |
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

- **Host:** 31 tests (parser, pacing, lookup builders). `python -m pytest -q tests`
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

**Full run** (2026-12-11, all of `data/raw`: 10 days, both feeds, 1,920 files, paced `--speed 3600`): **48/48 checks in 13:22**.
- Kafka = Bronze = Silver = **1,524,281** events; 0 quarantined; 0 DLQ; no unknown codes.
- Gold: G1 1,524,281 (1,521,990 in final windows = Silver in closed windows); G2 hour windows 1,521,078; G3 1,524,281; G5 280,929 cross-border events; ClickHouse = Iceberg for every table; all 13 charts return data.
- Restart: every count unchanged. Full re-send: Bronze 3,048,562, Silver/Gold/ClickHouse unchanged.
- Time per step: produce 4:00 (paced), catch-up after the last file 1:33, restart 1:07, re-send 4:54.

**Late data, G3 vs G4** (same run; read from the ClickHouse view `gnip.v_late_data_completeness`, not on the dashboard):

| Event date | All reports (G3) | Kept, 1-day watermark | Kept, 7-day watermark |
|---|---|---|---|
| Dec 25 | 256 | 59.8% (the first micro-batch is accepted whole: the watermark starts empty) | 100% |
| Dec 26–30 | 273–624 each | 0% | 100% |
| Dec 31 | 1,440 | 14.2% | 100% |
| Jan 1 | 97,830 | 98.6% (lost exactly its 1,361 late reports) | 100% |
| Jan 2 | 116,168 | 98.8% (lost exactly its 1,421 late reports) | 100% |
| Jan 3 | 120,894 | 99.3% (lost exactly its 856 late reports) | still open |

1.54% of all events are reported more than a day late; 16,461 events (1.1%) are dated before Dec 20 (oldest 2016-01-04). Jan 4–8 have no late reports yet: GDELT's lateness clusters at exactly 7, 30 and 365 days, so their late reports would arrive after the data ends. A watermark only moves between micro-batches, so these results depend on the replay pace; measure late data with a paced replay. See report Lesson 1.

**Analytics** (same data, streaming jobs stopped):
- A1 (3,838,530 joined rows for every join strategy): broadcast 0.94 s (0 shuffles); sort-merge of the same unbalanced join 1.75 s (2); events × locations sort-merge 3.11 s (2) vs **storage-partitioned 2.74 s (0 shuffles)**; multi-join 2.48 s (0); partition pruning **48 of 528 files**, 1.17 s → 0.26 s; cache 1.16 s → 0.40 s.
- A2: trained on 1,219,754 events, tested on 304,527 (from 2026-01-09 01:15; 29.7% conflict): accuracy **72.7% vs 70.3% baseline**, AUC 0.725, conflict precision 59.8%, recall 24.7%, F1 0.349.

## Spark 3.5 engine facts used in the design

- `pivot` and ranking window functions are rejected on streams (hence G1's conditional sums and G3's `foreachBatch`); unpivot, time windows (append and update), chained stateful operators and stream-static joins work.
- A pandas aggregate UDF works in a streaming aggregation, but not in the same `agg()` as native aggregates.
- `dropDuplicatesWithinWatermark` is rejected on batch DataFrames (tests fall back to `dropDuplicates`).
- `writeStream.foreachBatch(f).toTable(t)` silently ignores `f`; Gold uses `.start()` (a regression test covers it).
- Spark cannot drop a left join it doesn't need (it doesn't know the lookup keys are unique); check `explain()`.
- Iceberg's storage-partitioned join removes the shuffle when both tables share their partition layout and the join keys cover it.

---

## Open items and known limitations

- **Catalog (decision 2026-12-16, revised the same day): Apache Polaris 1.9.1 on PostgreSQL on Kubernetes.** The Iceberg reference server (one SQLite file) was kept at first, with Polaris as the remedy if commit problems returned; they did (a reprocessing run's parallel table creations failed twice with `SQLITE_BUSY_SNAPSHOT` despite WAL, busy timeout and `transaction_mode=IMMEDIATE`). Remaining limitations: one Polaris replica and one PostgreSQL; Spark authenticates as the bootstrapped root principal (a least-privilege principal with `CATALOG_MANAGE_CONTENT` only is not set up); Docker Compose keeps the reference server for development.
- **No Iceberg maintenance job:** snapshots and files replaced by `MERGE` accumulate; for long runs, expire them by hand (transformation plan §9).
- **DLQ messages stay in Kafka** (14 days) and don't reach the lakehouse.
- **The quarantine table is not deduplicated.**
- **Single broker, replication factor 1** in Compose; on Kubernetes, plan 3 brokers, replication 3, `min.insync.replicas=2`.
- **Changing a Gold or analytics column** needs a reset and replay (`docker compose down -v`); the ClickHouse schema has no migrations.

## Demo control panel (2026-12-17)

- **Design:** the demo starts with the history up to a cutoff already processed; a panel in the cluster ([deployment/k8s/demo](deployment/k8s/demo)) streams the later events and restores the start state for the next run. Testing: 9 days history + 1 day streamed; final: 5.5 + 0.5 months from 2026-01-01.
- **Producer:** `--until` (history only), a control file re-read before every batch (speed, pause: no restart, nothing re-sent) and a status file for the panel.
- **Snapshot / restore** (option B: each store with its own mechanism, so the cost does not grow with the history): Kafka volume copied to a second volume (Kafka cannot cut off the end of its log); Iceberg tables tagged `demo_cutoff` and rolled back, later snapshots expired ([demo_state.py](streaming/jobs/demo_state.py)); checkpoints copied in MinIO; ClickHouse `BACKUP`/`RESTORE` to MinIO; ledger copied.
- **Fix needed for it:** Gold's once-only append counted every snapshot ever committed, so after a rollback it would have skipped the re-run batches; it now counts only the table's current lineage.
- **Found while preparing:** the Silver executor was OOMKilled 3 times under the 9-day preload (idle at ~1.9 of 2 GB): its `memoryOverhead` is now 1.5 GB, like Gold's. `k8s_ports.ps1` could kill an unrelated process whose ID Windows had reused; it now stops only `kubectl` processes.
- **Native memory (later the same day):** the Gold and Silver executors still peaked at 95–97% of their limits. Inside the JVM: ~100 glibc malloc arenas, and 96 S3A client thread pools (up to 1,800 threads in Gold's executor) because Spark's default checkpoint manager (`FileContext`) builds a new S3A client on nearly every call. Fixed with `spark.sql.streaming.checkpointFileManagerClass = FileSystemBasedCheckpointFileManager` and `MALLOC_ARENA_MAX=2` (executors and drivers, Compose and Kubernetes). 9-day preload peaks: Gold executor 97% → 83% (1,783 → 321 threads), Silver executor 95% → 79%, Gold driver 74% → 56%; one day at max speed: Gold executor 79% → 70%. Kubernetes e2e 51/51 with the new settings.
- **Verified (9 + 1 days):** prepare 7:45 after the deploy; restore 96 s, after which every count (Kafka, Bronze, Silver, G1, G3, G5, ClickHouse, ledger, analytics) equals the snapshot; streaming the day again (180× → 900× → pause → resume → max) gives exactly the full 10-day results (1,524,281 events, G5 280,929), no pod restarts.

## Pipeline audit under load (2026-12-17)

**Method:** the heaviest load available, run three times from a reset: 9 days preloaded at 3600× (1,396,185 events) through Kafka → Bronze → Silver → Gold → ClickHouse, then A1/A2 and the demo snapshot; plus one day at max speed. Measured from Prometheus over the load window (peak RSS, CPU, threads per pod; batch duration, rows, state and dropped rows per query; trend first vs last third), all logs, ClickHouse's query log and parts, and Iceberg's metadata tables. Results identical in every run (G1 1,396,185 events in 76,698 windows, G6 1,391,734 valid rows); no restart, no OOM kill.

| Area | Finding | Decision |
|---|---|---|
| Memory | Executors peak at 81–85% (Silver, Gold), drivers 37–64%, node 63%, memory pressure 0–0.3% | Fine after the native-memory settings; no change |
| Connections | No error in any log or in ClickHouse under load; inserts average 16–21 ms | No change |
| Config | Iceberg warned on every start that it guessed the REST auth type and token URI | **Fixed:** `rest.auth.type=oauth2` and `oauth2-server-uri` set explicitly; warnings gone |
| Redundant reads | G3 and G6 read every Silver micro-batch twice (2.89 M input rows for 1.44 M): G3 joins two aggregations of the batch (the pandas UDAF needs its own), G6 unioned two selects of the same stream | **Fixed:** G6 builds all outcome rows from one scan (`explode`); G3 caches the batch's 7 columns it needs. Caching the whole batch (~90 columns) was measured first and made G3 slower (14.9 s vs 11.7 s): rejected |
| Bottleneck | Gold: 7 queries share one 2-core executor (CPU peak ~3 cores); batches 6–10 s on average against the 10 s trigger, peaks 11–23 s; G3 is the slowest (10.3 s after the fix, was 11.7 s). Bronze 3.3 s, Silver 5.6 s | Keep 2 cores: at the demo's speeds (≤ 3600×) Gold catches up within about a minute after the producer stops, and batch durations do not grow with the history (trend ×0.7–1.2 over the 9 days), so the final 5.5 months preload in about 18× the time at the same pace. A faster preload would need a third Gold core |
| State | Silver's deduplication state plateaus at ~470,000 IDs (one day, its watermark); Gold's window states 60–8,100 rows; only G4 drops rows (by design) | Bounded; no change |
| Duplicated work kept on purpose | Silver's 2 queries each read Bronze; Gold's 7 queries each read Silver | Kept: one query per output table keeps each table exactly-once with its own checkpoint (report Lesson 11) |
| Duplicated state, option | G2 (1-hour sliding window) equals the sum of four consecutive G1 windows, so ClickHouse could derive it | **Decided (2026-12-17): kept**, as the project's Spark sliding-window example for the report (`window(…, "1 hour", "15 minutes")`); deriving it from G1 would save one of Gold's 7 queries, which Gold does not need |
| Storage | Silver writes small files: 496 files of ~408 KB after 9 days (16 buckets × day × micro-batch), ~9,000 for 6 months. Gold is mostly metadata: 874 objects for 15 MB; snapshots are never expired | **Decided (2026-12-17): no maintenance step**, to keep the project simple. At 6 months, ~9,000 files of ~400 KB only add a few seconds to batch reads (A1, A2; streaming reads only new files), and the metadata growth is harmless for a demo run; the demo restore does not depend on either. Documented as a known limitation |

## Capacity test (2026-12-18)

All 10 days (1,524,281 events) published unpaced (~44,000 events/s, the whole backlog in Kafka after 34 s), from a reset, three settings; throughput = events / time until each layer had processed everything (report section 3.3.4):

| | A: deployed | B: Bronze 200k + Silver 100k per batch, 3-core Gold | C: Bronze 200k, Silver uncapped, 3-core Gold |
|---|---|---|---|
| Bronze / Silver / Gold done | 175 / 185 / 190 s | 110 / 150 / 160 s | 100 / 140 / 150 s |
| End to end | **~8,000 events/s** | ~9,500 events/s | ~10,200 events/s |
| Events lost in Gold's windows | **0** | 15,423 | 47 |

- **Decision: keep A** (revised 2026-12-19: Silver's cap was removed after the 6-month preload, see below; the flood has not been re-measured with Silver uncapped). About 8,000 events/s on one node, lossless; Bronze's cap (100,000 per 10-second micro-batch) sets the pace. Larger batches break the time order Gold's 30-minute watermark relies on (B: Silver's cap split Bronze's batches; C: Kafka's partitions drifted apart under a large backlog), and late rows are dropped silently (report Lesson 3 again).
- Above ~8,000 events/s the backlog waits in Kafka (no loss, dashboards fall behind). Live GDELT averages ~1.8 events/s.
- A first attempt was invalid: Windows put the PC to sleep for 14 minutes mid-run (Silver micro-batch of 868 s, a gap in Prometheus). Sleep is now disabled for long runs (demo checklist).

## 6-month preload (2026-12-18/19)

The final demo state: 2026-01-01 → 06-16 as history, 06-16 → 06-30 left for the panel to stream (`k8s_demo_prepare.ps1 -SourceDir data\raw_6m -Until 2026-06-16T00:00 -TimeoutSec 10800`).

- **Data:** 34,752 GDELT files listed for 2026-01-01 → 06-30, both feeds; 3 missing at GDELT (2026-05-09 23:15 translation, 23:30 both), 34,749 downloaded, 2.1 GB zipped (download ~1 h, `ingestion.file_downloader --workers 4`). History: 31,869 files, **27,445,210 events**; left for the demo: 2,880 files, 2,331,286 events.
- **First attempt (2026-12-18) failed, two problems that 10 days never showed:**
  - **A1 out of heap** writing `event_locations` (day × 16 buckets: ~160 partitions at 10 days, ~2,650 at 6 months). Iceberg's fanout writer keeps one Parquet writer open per partition a task touches (stack traces: `FanoutDataWriter`, `HeapBytesCompressor`). **Fix:** analytics writes with `fanout-enabled=false` (sorted by partition, one file open at a time).
  - **12,153 events missing from G1** (0.044%), all of 2026-02-05 22:00–24:00. Silver's row cap split a Bronze snapshot spanning midnight; Silver committed Feb 6 00:00–04:00 (sequence 90) before Feb 5 22:00–23:45 (sequence 91), and Gold's watermark dropped the latter. Silver itself lost nothing (1-day dedup watermark). A Gold-only replay could not repair it: the order is in Silver's history. **Fix:** Silver reads whole Bronze snapshots (the `--max-rows` option was removed).
- **Second run (2026-12-19), from a reset, with both fixes. Total 1:37:31.**

| Step | Time |
|---|---|
| Pre-flight (counts the events in 34,749 zips, twice) | 12:49 |
| Reset, image rebuild, deploy | 2:30 |
| Copy the files onto the node | 2:28 |
| Publish at 3600× (~6,900 events/s) | 1:06:32 (step 1:09:00 with the copy) |
| Bronze/Silver/Gold settle after the last file | 1:02 |
| A1 / A2 (streaming paused) | 7:20 / 3:04 |
| Snapshot (stop, checkpoints 9 s, Iceberg tags 21 s, ClickHouse backup, Kafka log 54 s, start) | 1:32 |

- **Counts, Iceberg = ClickHouse:** Bronze 27,445,210; Silver 27,445,114 + 96 quarantined; **G1 = G3 = 27,445,114** (G1 = Silver, nothing dropped); G1 1,491,973 rows; G5 4,821,436 cross-border events. A1: `event_locations` 68,539,907 rows; storage-partitioned join 29.3 s vs 46.9 s shuffled, pruning 0.16 s vs 10.8 s, cache 0.82 s vs 11.1 s. A2: train 21,957,522 / test 5,487,592, accuracy 0.751 vs 0.730 baseline, AUC 0.737.
- **Gold's driver ran out of heap once** (default 1 GB, 7 queries; "Task serialization failed: OutOfMemoryError"; 79% of the old generation still live after a full GC 11 minutes after its restart). It restarted from its checkpoint with no loss. **Fix:** `--driver-memory 1536m` (applied mid-run; no further error; driver peak 2.35 GB of its 3 GiB limit). The cause of the growth was not isolated (the class histogram shows generic maps and buffers).
- **Peak memory:** Silver and Gold executors 89% of their limits, Bronze 71%, Kafka 39%, A1/A2 executors 2.65 GB (~96% of 2.75 GiB: tight but no error); node 71%. No pod restarted except Gold's planned one.
- **Storage:** MinIO 8.0 GB (Silver 4.11 GB in 9,040 files of ~455 KB; Bronze 1.9 GB), Kafka 3.6 GB + its snapshot copy 3.6 GB, ClickHouse 263 MB. C: lost ~9 GB in the run (61 → 52 GB free).
- **Also fixed:** the scripts printed durations as mm:ss (1:09:13 showed as "09:13"); now hh:mm:ss. The continent chart is daily (hourly over 6 months was ~4,000 points per line).

## Final demo rehearsal (2026-12-19)

Driven through the panel's API on the 6-month state and timed:

| Step | Measured |
|---|---|
| Start at 900× → first batch published | 15 s |
| 2 min at 900× | 222 files, 208,106 events (June 16 00:00 → June 17 03:30) |
| Live switch to 3600× → producer done (2,880 files, 2,331,286 events) | 7:47 from Start |
| Gold settled in ClickHouse after the last batch | 51 s |
| Restore | **160 s**: stop producer 2 s, stop streaming 2 s, Kafka's log 46 s, Iceberg rollback 92 s, checkpoints 14 s, ClickHouse 0 s, ledger 0 s, start 3 s (10 days: 96 s) |

- **After streaming:** G1 = G3 = 29,776,383 (= 27,445,114 + 2,331,269); G1 1,625,322 rows; G5 5,224,154; last window June 30 23:45. **After the restore:** ClickHouse and Iceberg back to the snapshot exactly (Bronze 27,445,210; Silver/G1/G3 27,445,114; last window June 15 23:45).
- **Found before the rehearsal: Polaris down.** After the preload Polaris sat at its 1 GiB limit using ~8 cores for garbage collection; its readiness probe timed out for 10+ minutes, so its Service had no endpoint and Silver and Gold crash-looped ("Connection refused" to the catalog). Not a leak: 53 MB live after a full GC. The image's JVM takes up to 80% of the limit as heap (`MaxRAMPercentage=80`), leaving ~200 MB for everything else. **Fix:** limit 2 GiB, `JAVA_MAX_MEM_RATIO=50` (heap ≤ 1 GB). During the rehearsal Polaris grew 500 → 1,106 MiB (2 GiB limit then still at 80%); with the cap it was rolled out after the rehearsal. **Verified** by a second stream-and-restore at 3600× (11:08–11:20): Polaris peaked at 1,194 MiB of 2,048 (heap ≤ 1 GB), half month published in 6:19, Gold settled 62 s later (G1 = G3 = 29,776,383 again), restore 181 s (stopping the streaming jobs took 32 s this time, Iceberg rollback 77 s), every count back to the snapshot. Silver and Gold restart once whenever Polaris restarts (a streaming query fails when its catalog is unreachable; Kubernetes restarts the driver, which resumes from its checkpoint).

## Next steps

1. Rehearse the presentation itself once (talking points in docs/demo.md) on the 6-month state.
2. Optional: re-run the capacity flood with Silver uncapped (its 10-day loss numbers predate the change).
