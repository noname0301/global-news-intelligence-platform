# Global News Intelligence Platform

A streaming analytics platform for world news events. It replays **GDELT 2.0 Events** (English and translated feeds; Mentions and GKG are out of scope) through one **Kappa** pipeline and serves live dashboards. History and new data take the same path:

```text
GDELT files ─▶ Python producer ─▶ Kafka ─▶ Spark Structured Streaming ─▶ ClickHouse ─▶ Superset
                                            Bronze ─▶ Silver ─▶ Gold
                                            (Iceberg tables on MinIO, Apache Polaris catalog)
```

- **Bronze** keeps every Kafka message as it arrived. **Silver** parses, validates, deduplicates (on `GlobalEventID`) and enriches with the reference tables; rows failing a hard rule go to a quarantine table. **Gold** aggregates with event-time windows (15-minute tumbling, 1-hour sliding, daily, country pairs, data quality) and writes each micro-batch to Iceberg **and** ClickHouse, retry-safe on both sides.
- **Batch analytics** on the same tables: A1 (pivot, unpivot, join strategies, partition pruning, caching) and A2 (an MLlib conflict classifier).
- **Deployment:** Kubernetes (Minikube) with Kustomize, monitored by Prometheus and Grafana; Docker Compose is the development loop.
- **Final demo data:** 2026-01-01 → 06-30. Everything before 06-16 (27.4 million events) is preloaded; a control panel streams the last half month (2.3 million events) live and restores the start state afterwards.

## Documents

| Document | What it is for |
|---|---|
| [docs/report.md](docs/report.md) | The capstone report: architecture, decisions, measured results, lessons learned |
| [docs/demo.md](docs/demo.md) | Runbook for the live demo on Kubernetes (control panel, talking points, recovery) |
| [docs/study_guide.md](docs/study_guide.md) | How to learn the project: reading order, concepts, caveats, exercises |
| [PROGRESS.md](PROGRESS.md) | Status, decisions and every measured run (timings, counts, memory) |
| [docs/fixes_log.md](docs/fixes_log.md) | Every mistake found and fixed, as material for the lessons learned |
| [docs/transformation_plan.md](docs/transformation_plan.md) | Bronze/Silver/Gold transformation design |
| [gdelt_architecture_tech_stack.md](gdelt_architecture_tech_stack.md) | The chosen architecture and technology stack |
| [eda/EDA_SUMMARY.md](eda/EDA_SUMMARY.md) | Findings from the data exploration |
| [milestone_project_guidelines.md](milestone_project_guidelines.md) | Course requirements |

## Repository layout

| Folder | Contents |
|---|---|
| [ingestion/](ingestion/) | Downloader, producer (paced replay, ledger, demo control file), Kafka topics |
| [streaming/](streaming/) | Bronze, Silver and Gold streaming jobs, serving copy to ClickHouse, demo-state job |
| [analytics/](analytics/) | Batch jobs A1 and A2 |
| [storage/clickhouse/](storage/clickhouse/) | ClickHouse schema, users and init script |
| [superset/](superset/) | Dashboards as code (`build_bundle.py`) and bootstrap |
| [deployment/](deployment/) | Dockerfiles, Kubernetes manifests (`k8s/`), monitoring (`k8s/monitoring/`), demo panel (`k8s/demo/`) |
| [scripts/](scripts/) | Kubernetes operations, end-to-end tests, demo preparation |
| [tests/](tests/) | Host unit tests; Spark tests in `tests/streaming` |
| `data/` | `raw` (10 days) and `raw_6m` (6 months) are downloaded, not in git; `lookups` and `schema` are |

## Setup

```powershell
python -m venv .venv; .venv\Scripts\activate
pip install -r requirements-dev.txt
Copy-Item .env.example .env                 # then replace every secret in .env
python -m pytest -q                         # host unit tests
```

`.env` holds every password and key (MinIO, ClickHouse, Superset, Grafana, Polaris). It is not in git; Docker Compose reads it, and on Kubernetes it becomes the Secret `gnip-secrets`.

**Data** (both feeds; existing files are skipped, each zip is checked):

```powershell
# 10 days for development and tests: 1,920 files, about 103 MB
python -m ingestion.file_downloader --start 2026-01-01T00:00 --end 2026-01-10T23:45 --translation
# 6 months for the final demo: 34,749 files, 2.1 GB, about 1 hour (3 files are missing at GDELT)
python -m ingestion.file_downloader --start 2026-01-01T00:00 --end 2026-06-30T23:45 --translation --out data/raw_6m --workers 4
```

## Run on Kubernetes (Minikube)

Manifests in [deployment/k8s/](deployment/k8s/), organised with Kustomize (built into `kubectl`).

**Machine:** Docker Desktop needs about 24 GB for the cluster (the default WSL2 limit, half the RAM, starved Kafka and Spark). Set it in `C:\Users\<you>\.wslconfig`, then `wsl --shutdown` and restart Docker Desktop:
```ini
[wsl2]
memory=24GB
processors=16
```
Disable sleep for long runs: a sleeping PC pauses the whole cluster (`powercfg /change standby-timeout-ac 0`).

```powershell
# Needs Docker Desktop, minikube and kubectl. Build the base images once:
docker compose build
# Create/start the "gnip" Minikube profile (14 CPUs, 18 GB), build the app images, apply deployment/k8s,
# run the init jobs (bucket, ClickHouse schema, Kafka topics, catalog, reference tables), wait for every
# component and open the port-forwards (about 3 minutes from scratch):
powershell -ExecutionPolicy Bypass -File scripts\k8s_up.ps1             # -Reset deletes all GNIP data first
# Publish: copies the files onto the node and runs the producer as a Job in the cluster (its ledger is on a
# volume, so a re-run resumes):
powershell -ExecutionPolicy Bypass -File scripts\k8s_publish.ps1 -SourceDir data\raw -Speed 3600
# Batch jobs (A1/A2 pause the streaming jobs while they run):
powershell -ExecutionPolicy Bypass -File scripts\k8s_job.ps1 a1         # also: a2, serving-reload
# Reprocessing demo: Gold again from the start of Silver into lakehouse.gold_v2, compared with the live Gold
powershell -ExecutionPolicy Bypass -File scripts\k8s_replay.ps1          # -Clean removes it
```

- **Spark runs natively on Kubernetes:** each streaming job is a Deployment whose pod is the Spark driver; the driver creates its executor pods (`bronze-exec-1`, …) through the Kubernetes API. The code is baked into `gnip/spark-app:dev`, rebuilt by `k8s_up.ps1`.
- **Catalog:** Apache Polaris on PostgreSQL (Docker Compose keeps the Iceberg reference server). Spark authenticates with `POLARIS_ROOT_CLIENT_ID` / `_SECRET` from `.env`, written into each Spark pod by an init container.
- **Config is generated, not copied:** Kustomize builds the ConfigMaps from the repository's files (`spark-defaults.conf`, ClickHouse schema, Superset bundle, demo panel) and the Secret from `.env`.
- **State:** Kafka, MinIO, ClickHouse, Polaris's and Superset's databases use PersistentVolumeClaims; Spark checkpoints are on MinIO. Stopping Minikube (`minikube -p gnip stop`) keeps all data.
- **Inspect:** `kubectl --context gnip -n gnip get pods`; logs: `kubectl --context gnip -n gnip logs deploy/spark-gold -c driver`.

### The demo

Runbook: [docs/demo.md](docs/demo.md). [scripts/k8s_demo_prepare.ps1](scripts/k8s_demo_prepare.ps1) resets the cluster, publishes the history up to a cutoff, waits until Bronze, Silver and Gold have processed it, runs A1 and A2, and snapshots that state. The control panel then streams the rest at a chosen speed (change it live, pause, resume) and **restores** the snapshot for the next run.

```powershell
# Testing: 9 days of history, day 10 streamed in the demo (about 10 minutes)
powershell -ExecutionPolicy Bypass -File scripts\k8s_demo_prepare.ps1
# Final: 2026-01-01 .. 06-15 as history, 06-16 .. 06-30 streamed (about 1 h 40 min)
powershell -ExecutionPolicy Bypass -File scripts\k8s_demo_prepare.ps1 -SourceDir data\raw_6m -Until 2026-06-16T00:00 -TimeoutSec 10800
```

Measured on the final data: preload 1 h 37 min; the half month streams in 6–8 minutes at 3600× and Gold settles about a minute later; a restore takes 160–181 s and returns every count to the snapshot's (PROGRESS, "6-month preload" and "Final demo rehearsal").

### Addresses

`scripts\k8s_ports.ps1` opens port-forwards on 127.0.0.1 (re-run it when a page stops loading: a forward stops after a pod restart; `-Stop` closes them):

| UI | Address | Login |
|---|---|---|
| Demo control panel | http://127.0.0.1:8090 | none |
| Superset | http://127.0.0.1:8088 | `SUPERSET_ADMIN_USER` / `_PASSWORD` |
| Grafana | http://127.0.0.1:3000 (dashboard *GNIP pipeline*) | `GRAFANA_ADMIN_USER` / `_PASSWORD` |
| Prometheus | http://127.0.0.1:9090 | none |
| ClickHouse SQL console | http://127.0.0.1:8123/play | `gnip_admin`, or the read-only `superset` user |
| MinIO console | http://127.0.0.1:9001 | `MINIO_ROOT_USER` / `_PASSWORD` |
| Spark UIs (Bronze, Silver, Gold) | http://127.0.0.1:4041 · 4042 · 4043 | none |

### Monitoring

Prometheus **collects** metrics and Grafana **visualises** them (no alerting: no Alertmanager, no alert rules). Installed once after `k8s_up.ps1`, in its own namespace (`monitoring`), so it survives `k8s_up.ps1 -Reset`:

```powershell
powershell -ExecutionPolicy Bypass -File scripts\k8s_monitoring.ps1   # kube-prometheus-stack 96.3.0 + GNIP's scrape targets and dashboard
```

**What is measured:** each streaming query's rows/s, micro-batch duration, seconds since its last progress (a stuck query shows up), Kafka backlog, state rows, rows dropped by the watermark and the watermark itself (from the Spark drivers, `StreamingMetrics` in [streaming/common.py](streaming/common.py)); memory per pod as a share of its limit, CPU, restarts and OOM kills, node memory pressure; node disk, MinIO size, ClickHouse inserts and failed queries; G6 data quality. The dashboard is generated by [deployment/k8s/monitoring/build_dashboard.py](deployment/k8s/monitoring/build_dashboard.py).

## Run with Docker Compose (development)

**First start, or after `docker compose down -v`**, the order matters: the Kafka topics and the reference tables must exist before the streaming jobs start (otherwise Silver fails and restarts until the reference seed has run). Prerequisites: Docker Desktop with about 10 GB for its VM, the setup above, `data/raw` downloaded.

```powershell
# 1. Clean slate (DELETES Kafka, MinIO, Iceberg catalog, ClickHouse and Superset volumes; data/raw is kept)
docker compose down -v
Remove-Item state\ingestion_ledger.jsonl -ErrorAction SilentlyContinue

# 2. Infrastructure, serving, dashboards
docker compose up -d --build --wait kafka minio minio-init iceberg-rest spark-master spark-worker clickhouse superset
python -m ingestion.topics create
docker compose run --rm spark-ref-seed            # lookups -> lakehouse.ref.* (needed before Silver starts)

# 3. Streaming jobs (Bronze -> Silver -> Gold -> ClickHouse)
docker compose up -d spark-bronze spark-silver spark-gold

# 4. Preload days 1-9 (batches 0..863), fast but PACED (about 4 min). Unpaced would put several days into
#    one micro-batch, and the event-date watermarks (G4) would keep reports they should drop: a watermark
#    only moves between micro-batches. --limit-batches counts 15-minute batches (English + translated file).
python -m ingestion.ingestion_scheduler --limit-batches 864 --speed 3600

# 5. Live part: open http://localhost:8088/superset/dashboard/gnip-overview/ (refreshes every 10 s) and
#    stream day 10 at a visible pace (the ledger skips days 1-9; about 8 minutes)
python -m ingestion.ingestion_scheduler --speed 180
```

**Later starts** (volumes kept): `docker compose up -d --wait`; the jobs resume from their checkpoints. Repeating the live part needs a reset (steps 1–5); a re-send with `--force` is deduplicated by Silver, so the dashboard does not change.

Compose and Minikube do not fit in memory together: stop one before using the other (`minikube -p gnip stop` / `docker compose stop`).

**UIs on Compose:** Superset http://localhost:8088 · Spark jobs http://localhost:4041 (Bronze), 4042 (Silver), 4043 (Gold) · Spark master http://localhost:8080 · ClickHouse http://localhost:8123/play · MinIO http://localhost:9001 · Iceberg catalog http://localhost:8181/v1/config.

| Task | Command |
|---|---|
| Stream `data/raw` to Kafka: unpaced / GDELT time × 180 | `python -m ingestion.ingestion_scheduler` · `--speed 180` |
| Message counts per topic | `python -m ingestion.topics describe` |
| Start / stop / follow a streaming job | `docker compose up -d spark-gold` · `docker compose stop spark-gold` · `docker logs -f gnip-spark-gold` |
| Re-seed the reference tables after changing `data/lookups` (then restart Silver) | `docker compose run --rm spark-ref-seed` |
| Query the lakehouse with Spark SQL | `docker exec gnip-spark-master /opt/spark/bin/spark-sql --conf spark.cores.max=1 -e "SELECT count(*) FROM lakehouse.silver.events"` |
| Query ClickHouse | `docker exec gnip-clickhouse clickhouse client --user gnip_admin --password <CLICKHOUSE_ADMIN_PASSWORD> -q "SELECT ..."` |
| Re-import the dashboards after editing `superset/build_bundle.py` (overwrites UI-only changes) | `docker compose restart superset` |
| Copy Gold Iceberg → ClickHouse again (e.g. after losing its volume; safe to re-run) | `docker compose run --rm spark-serving-reload` |
| Analytics A1 / A2 (stop the streaming jobs first for clean timings) | `docker compose run --rm spark-analytics a1` · `a2` |

`--speed` follows GDELT's own timeline (busy batches stream faster, missing batches become gaps). Records are sent one at a time, and the event timestamps are never modified.

## Tests

| Test | What it covers | Time |
|---|---|---|
| `python -m pytest -q` | Host unit tests (ingestion, pacing, scheduler) | seconds |
| `docker compose run --rm --no-deps spark-master python3 -m pytest -q /opt/app/tests/streaming` | Spark transformation tests (65), in the Spark image | ~2 min |
| `scripts\e2e_test.ps1` | Docker Compose, from empty volumes: files → Kafka → Bronze → Silver → Gold → ClickHouse → Superset, then restart, ledger re-run and full re-send; every dashboard chart's query (48 checks) | 4.5 min on 2 hours of data; 13:22 on 10 days |
| `scripts\k8s_e2e_test.ps1` | The same checks on Minikube from a reset, with **failure tests** instead of the restart: deletes the Kafka pod, the drivers and executors, also while a full re-send is processed (51 checks) | ~7 min on 2 hours |

```powershell
powershell -ExecutionPolicy Bypass -File scripts\e2e_test.ps1 -Yes -RawDir <2-hour folder>       # -Quick: skips restart/re-send, ~2.5 min
powershell -ExecutionPolicy Bypass -File scripts\k8s_e2e_test.ps1 -Yes -RawDir <2-hour folder>   # -SkipBuild if the code did not change
```

**Both e2e tests delete the stack's data first** (`data/raw` is never touched; without `-Yes` they ask). For the 2-hour folder, copy the first 8 batches × 2 feeds of `data/raw` (~10.7k events); two hours is the minimum, because the hourly sliding-window check needs one closed hour. Expected counts are computed from the files; each step prints its duration. All Kubernetes checks run inside the cluster (`kubectl exec`, a temporary `spark-sql` pod), not through port-forwards.

## Ingestion contract

- **Kafka listeners (Compose):** `127.0.0.1:9092` from the host (IPv4 literal; on Windows `localhost` tries IPv6 first), `kafka:29092` from other containers. On Kubernetes the producer runs in the cluster.
- **Topics:**
  - `gdelt.events.raw` (6 partitions) is keyed by `GlobalEventID`, so all copies of an event land in the same partition, in order. Retention is unlimited, so the whole history can be replayed.
  - `gdelt.dlq` receives lines that fail structural checks (field count, `GlobalEventID`, 14-digit `DATEADDED`, UTF-8), with an `error` field.
- **Message value:** JSON envelope `{v, feed, source_set, source_file, batch_ts, line_no, raw}` (envelope v2), where `raw` is the original tab-delimited line, unchanged. Spark parses it with the explicit schema.
- **Delivery:** at-least-once into Kafka. Producer idempotence prevents duplicates from its own retries. The ledger (`state/ingestion_ledger.jsonl`; on Kubernetes on a volume) records files Kafka has fully acknowledged, so a restart resumes without re-sending them. Re-sends (`--force`, or a crash before the ledger write) create duplicates, which Silver removes (deduplication on `GlobalEventID`). Each table downstream is exactly-once per micro-batch through its checkpoint; Gold's ClickHouse writes are idempotent (ReplacingMergeTree).
- **Micro-batch size:** only Bronze is capped (100,000 Kafka offsets per micro-batch). Silver and Gold read whole Iceberg snapshots: a row cap on an Iceberg read can reorder time and make Gold's watermark drop rows (report lesson 11).
