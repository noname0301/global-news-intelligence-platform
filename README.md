# Global News Intelligence Platform

Kappa-architecture streaming analytics on GDELT 2.0 **Events** (Mentions and GKG are out of scope). See
[gdelt_architecture_tech_stack.md](gdelt_architecture_tech_stack.md) for the design and
[eda/EDA_SUMMARY.md](eda/EDA_SUMMARY.md) for the data findings.

**Status, decisions and results:** [PROGRESS.md](PROGRESS.md) (stage overview at the top, current state at
the end). Transformation design: [docs/transformation_plan.md](docs/transformation_plan.md).

## Quick start (local dev, Docker Compose)

One-time setup on the host:

```powershell
python -m venv .venv; .venv\Scripts\activate
pip install -r requirements-dev.txt
Copy-Item .env.example .env                 # then change the secrets in .env
python -m pytest -q                         # host unit tests
```

**First start, or after `docker compose down -v`:** follow [Demo from scratch](#demo-from-scratch). The order matters: the Kafka topics and the reference tables must exist before the streaming jobs start. A plain `docker compose up` also starts the jobs, and Silver would fail and restart until the reference seed has run.

**Later starts** (volumes kept): `docker compose up -d --wait` brings everything back, and the jobs resume from their checkpoints.

## Demo from scratch

The presentation demo on Kubernetes (live replay, re-send, pod failures, late data, reprocessing, analytics) has its own runbook: [docs/demo.md](docs/demo.md). The steps below are the Docker Compose version.

Prerequisites: Docker Desktop with about 10 GB of memory for its VM, Python 3.11+ with `.venv` (see Quick start), `.env` created from `.env.example`. `data/raw` is not in git, so download it first; the lookups in `data/lookups` are.

```powershell
# 0. Data: ten days of GDELT Events, English + translated feeds (1,920 zip files, about 103 MB;
#    skips files already present)
python -m ingestion.file_downloader --start 2026-01-01T00:00 --end 2026-01-10T23:45 --translation

# 1. Clean slate (DELETES Kafka, MinIO, Iceberg catalog, ClickHouse and Superset volumes; data/raw is kept)
docker compose down -v
Remove-Item state\ingestion_ledger.jsonl -ErrorAction SilentlyContinue

# 2. Infrastructure, serving, dashboards
docker compose up -d --build --wait kafka minio minio-init iceberg-rest spark-master spark-worker clickhouse superset
python -m ingestion.topics create
docker compose run --rm spark-ref-seed            # lookups -> lakehouse.ref.* (needed before Silver starts)

# 3. Streaming jobs (Bronze -> Silver -> Gold -> ClickHouse)
docker compose up -d spark-bronze spark-silver spark-gold

# 4. Preload history: days 1-9 (batches 0..863), fast but PACED (about 4 min). Unpaced would put
#    several days into one Spark micro-batch, and the event-date watermarks (G4) would then keep
#    reports they should drop, because a watermark only moves between micro-batches.
#    --limit-batches counts 15-minute batches, so each batch sends its English and translated file.
python -m ingestion.ingestion_scheduler --limit-batches 864 --speed 3600

# 5. Live part of the demo: open http://localhost:8088/superset/dashboard/gnip-overview/ (refreshes every 10 s)
#    and stream day 10 at a visible pace (the ledger skips days 1-9; about 8 minutes)
python -m ingestion.ingestion_scheduler --speed 180
```

Repeating the live part requires either a reset (steps 1–5) or new days downloaded. Re-sending with `--force` is deduplicated by Silver, so the dashboard does not change.

## Run on Kubernetes (Minikube)

The same system on Kubernetes: manifests in [deployment/k8s/](deployment/k8s/), organised with Kustomize (built into `kubectl`). Docker Compose stays the fast development loop; Kubernetes is the deployment.

**Machine:** Docker Desktop needs about 24 GB for the cluster (the default WSL2 limit of half the RAM, 16 GB here, starved Kafka and Spark under the 10-day load). Set it in `C:\Users\<you>\.wslconfig`:
```ini
[wsl2]
memory=24GB
processors=16
```
then `wsl --shutdown` and restart Docker Desktop.

```powershell
# Needs Docker Desktop, minikube and kubectl. Build the base images once with Docker Compose:
docker compose build
# Create/start the "gnip" Minikube profile (14 CPUs, 18 GB), load and build the images, apply
# deployment/k8s, run the init jobs (bucket, ClickHouse schema, Kafka topics, reference tables),
# wait for every component and open port-forwards (about 3 minutes from scratch):
powershell -ExecutionPolicy Bypass -File scripts\k8s_up.ps1            # -Reset deletes all GNIP data first
# Publish: copies the files onto the Minikube node and runs the producer as a Job IN the cluster
# (no port-forward in the data path; its ledger is on a volume, so a re-run resumes):
powershell -ExecutionPolicy Bypass -File scripts\k8s_publish.ps1 -SourceDir data\raw -Speed 3600
# Batch jobs (A1/A2 pause the streaming jobs while they run, as with Compose):
powershell -ExecutionPolicy Bypass -File scripts\k8s_job.ps1 a1        # also: a2, serving-reload
```

- **Demo control panel** ([docs/demo.md](docs/demo.md)): `scripts\k8s_demo_prepare.ps1` loads the history up to a cutoff (default: the first 9 days) and snapshots that state; the panel at http://127.0.0.1:8090 then streams the later events at a chosen speed (change it, pause, resume) and restores the snapshot for the next run.
- **Same addresses as Compose** through `scripts/k8s_ports.ps1` (port-forwards; they stop after a connection error or a pod restart, so re-run it when a page stops loading): demo panel http://127.0.0.1:8090, Superset http://127.0.0.1:8088, ClickHouse http://127.0.0.1:8123/play, MinIO console http://127.0.0.1:9001, Spark UIs :4041–4043.
- **Catalog: Apache Polaris** on PostgreSQL (Docker Compose keeps the Iceberg reference server for development). Its root credentials are generated into `.env` (`POLARIS_ROOT_CLIENT_ID` / `_SECRET`); every Spark pod gets them through an init container. Reprocessing demo: `powershell -ExecutionPolicy Bypass -File scripts\k8s_replay.ps1` (Gold again from the start of Silver into `lakehouse.gold_v2`, compared with the live Gold; `-Clean` removes it).
- **Spark runs natively on Kubernetes:** each streaming job is a Deployment whose pod is the Spark driver; the driver creates its executor pods (`bronze-exec-1`, …) through the Kubernetes API. The code is baked into `gnip/spark-app:dev` ([deployment/docker/spark-app/Dockerfile](deployment/docker/spark-app/Dockerfile)), rebuilt by `k8s_up.ps1`.
- **Config files are not copied:** Kustomize generates the ConfigMaps from the repository's files (`spark-defaults.conf` for Kubernetes, ClickHouse schema, Superset bundle) and the Secret from `.env`.
- **State:** Kafka, MinIO, ClickHouse, the catalog and Superset's database use PersistentVolumeClaims; checkpoints are on MinIO.
- Inspect: `kubectl --context gnip -n gnip get pods`, logs: `kubectl --context gnip -n gnip logs deploy/spark-gold`.

## Monitoring (Kubernetes)

Prometheus **collects** metrics and Grafana **visualises** them (no alerting: no Alertmanager, no alert rules). Installed on the cluster after `k8s_up.ps1`:

```powershell
powershell -ExecutionPolicy Bypass -File scripts\k8s_monitoring.ps1   # kube-prometheus-stack 96.3.0 + GNIP's scrape targets and dashboard
```

- **Grafana http://127.0.0.1:3000** (login `GRAFANA_ADMIN_USER` / `GRAFANA_ADMIN_PASSWORD` in `.env`; generated on first install), dashboard **GNIP pipeline (Kubernetes)**, generated from [deployment/k8s/monitoring/build_dashboard.py](deployment/k8s/monitoring/build_dashboard.py). Prometheus http://127.0.0.1:9090.
- **What is measured:** each streaming query's rows/s, micro-batch duration, seconds since its last progress (a stuck batch shows up here), Kafka backlog, state rows, rows dropped by the watermark and the watermark itself (from the Spark drivers, [streaming/common.py](streaming/common.py) `StreamingMetrics`); memory per pod as a share of its limit, CPU, restarts and OOM kills, node memory pressure (kube-state-metrics, node-exporter, cAdvisor); node disk, MinIO size and objects, ClickHouse inserts and failed queries (their built-in endpoints); G6 data quality from ClickHouse.
- Monitoring lives in its own namespace (`monitoring`) and survives `k8s_up.ps1 -Reset`.

## End-to-end test

`scripts/e2e_test.ps1` checks the whole chain from an empty state: files → producer → Kafka → Bronze → ref seed → Silver → Gold in MinIO → ClickHouse → Superset, then a restart, a ledger re-run and a full re-send (deduplication), and runs every dashboard chart's query (both dashboards). 48 checks; expected counts are computed from `data/raw`. **It deletes the Kafka, MinIO, catalog, ClickHouse and Superset volumes first; `data/raw` is never touched.** It ends with PASS/FAIL (exit code 0/1) and leaves the stack running with all data loaded.

```powershell
powershell -ExecutionPolicy Bypass -File scripts\e2e_test.ps1                                      # asks before deleting
powershell -ExecutionPolicy Bypass -File scripts\e2e_test.ps1 -Yes -Speed 3600 -TimeoutSec 3600   # ten days, both feeds: ~45-60 min
powershell -ExecutionPolicy Bypass -File scripts\e2e_test.ps1 -Yes -Quick -RawDir <2-hour folder>  # development loop: ~2.5 min
```

`-Speed` is the producer's `--speed` (`0` = unpaced); `-TimeoutSec` is the longest wait for each layer to catch up. For a quick check, copy the first 2 hours of `data/raw` (8 batches × 2 feeds) into a folder and pass `-RawDir <folder>`: ~10.7k events, about **4.5 minutes** for the full test (48 checks). Two hours is the minimum, because the hourly sliding-window check needs one closed hour (it closes when data reaches 01:30).

**`-Quick`** skips steps 11–13 (restart from checkpoints, ledger re-run, full re-send) and sends unpaced unless `-Speed` is given: 40 checks in about **2.5 minutes** on the 2-hour folder. Use it while developing and run the full test before committing. Each step prints its duration and the summary lists them, so a slow step is easy to spot. While waiting, the script reads Bronze/Silver progress from the jobs' progress log lines and Gold progress from ClickHouse; `spark-sql` (a new JVM, ~15 s per call) only confirms the final counts.

**On Kubernetes:** `scripts/k8s_e2e_test.ps1` runs the same checks (shared in `scripts/e2e_lib.ps1`) against the Minikube cluster, from a reset (`k8s_up.ps1 -Reset`), with the in-cluster producer, and replaces the restart step with **failure tests**: it deletes the Kafka pod, the three driver pods and an executor (step 11), and kills the Silver and Bronze executors and the Gold driver *while a full re-send is being processed* (step 13). Every count must stay exact. 51 checks in about **7 minutes** on the 2-hour sample:

```powershell
powershell -ExecutionPolicy Bypass -File scripts\k8s_e2e_test.ps1 -Yes -RawDir <2-hour folder>      # add -SkipBuild if the code did not change
powershell -ExecutionPolicy Bypass -File scripts\k8s_e2e_test.ps1 -Yes -Quick -RawDir <2-hour folder>
```

All checks run inside the cluster (`kubectl exec`, a temporary `spark-sql` client pod), not through port-forwards, except Superset's. Compose and Minikube do not fit in memory together: stop one before testing the other (`minikube -p gnip stop` / `docker compose stop`).

For transformation changes, the Spark unit tests are faster still: one file takes seconds, e.g. `docker compose run --rm --no-deps spark-master python3 -m pytest -q /opt/app/tests/streaming/test_gold.py`.

## Operating individual services

| Task | Command |
|---|---|
| Download GDELT batches (skips existing files, checks each zip; `--translation` adds translated events) | `python -m ingestion.file_downloader --start 2026-01-11 --end 2026-01-31T23:45` |
| Stream `data/raw` to Kafka: unpaced / GDELT time × 180 | `python -m ingestion.ingestion_scheduler` · `--speed 180` |
| Message counts per topic | `python -m ingestion.topics describe` |
| Start / stop / follow a streaming job (`spark-bronze`, `spark-silver`, `spark-gold`) | `docker compose up -d spark-gold` · `docker compose stop spark-gold` · `docker logs -f gnip-spark-gold` |
| Re-seed the reference tables after changing `data/lookups` (then restart Silver) | `docker compose run --rm spark-ref-seed` |
| Query the lakehouse with Spark SQL | `docker exec gnip-spark-master /opt/spark/bin/spark-sql --conf spark.cores.max=1 -e "SELECT count(*) FROM lakehouse.silver.events"` |
| Query ClickHouse | `docker exec gnip-clickhouse clickhouse client --user gnip_admin --password <CLICKHOUSE_ADMIN_PASSWORD> -q "SELECT ..."` |
| Re-import the dashboard after editing `superset/build_bundle.py` (overwrites UI-only changes) | `docker compose restart superset` |
| Recovery: copy Gold Iceberg → ClickHouse (e.g. after losing its volume; safe to re-run) | `docker compose run --rm spark-serving-reload` |
| Analytics A1: pivot, unpivot, join strategies (broadcast / sort-merge / storage-partitioned), partition pruning, caching, executed plans → `lakehouse.analytics.*` and the analytics dashboard. Stop the streaming jobs first for clean timings: `docker compose stop spark-bronze spark-silver spark-gold` | `docker compose run --rm spark-analytics a1` |
| Analytics A2: MLlib conflict classifier (logistic regression; trained on the earliest 80% of publication time, tested on the rest; compared with the always-"no conflict" baseline) → `lakehouse.analytics.model_metrics` and the analytics dashboard | `docker compose run --rm spark-analytics a2` |
| Spark transformation tests (inside the Spark image) | `docker compose run --rm --no-deps spark-master python3 -m pytest -q /opt/app/tests/streaming` |

`--speed` follows GDELT's own timeline (busy batches stream faster, missing batches become gaps). Records are sent one at a time, and the event timestamps are never modified.

How the pieces connect: the Gold job writes every micro-batch to its Gold Iceberg table **and** to ClickHouse, retry-safe on both sides ([streaming/serving.py](streaming/serving.py)). Superset reads ClickHouse with a read-only user; its connection, datasets, charts and dashboard are imported at start-up from [superset/build_bundle.py](superset/build_bundle.py). The ClickHouse schema ([storage/clickhouse/schema.sql](storage/clickhouse/schema.sql)) and the ClickHouse users are applied on every `up` by the one-shot `clickhouse-init` service ([storage/clickhouse/init.sh](storage/clickhouse/init.sh)).

## UIs (localhost only)

- **Superset dashboards: http://localhost:8088** (login `SUPERSET_ADMIN_USER` / `SUPERSET_ADMIN_PASSWORD` from `.env`), dashboards *GDELT global news: live overview* and *GNIP analytics: Spark study (A1) and conflict classifier (A2)* (empty until the analytics jobs have run)
- Spark jobs (Structured Streaming tab): Bronze http://localhost:4041 · Silver http://localhost:4042 · Gold http://localhost:4043
- Spark master http://localhost:8080 · worker http://localhost:8081 · ad-hoc driver http://localhost:4040
- ClickHouse SQL console: http://localhost:8123/play (user `gnip_admin`, or the read-only `superset` user)
- MinIO console: http://localhost:9001 (root login from `.env`)
- Iceberg catalog API: http://localhost:8181/v1/config

## Ingestion contract

- **Kafka listeners:** `127.0.0.1:9092` from the host (IPv4 literal; on Windows `localhost` tries IPv6 first), `kafka:29092` from other containers (Spark).
- **Topics:**
  - `gdelt.events.raw` is keyed by `GlobalEventID`, so all copies of an event land in the same partition, in order. Retention is unlimited in dev, so the whole history can be replayed.
  - `gdelt.dlq` receives lines that fail structural checks (field count, `GlobalEventID`, 14-digit `DATEADDED`, UTF-8), with an `error` field.
- **Message value:** JSON envelope `{v, feed, source_set, source_file, batch_ts, line_no, raw}` (envelope v2), where `raw` is the original tab-delimited line, unchanged. Spark parses it with the explicit schema.
- **Delivery:** at-least-once. Producer idempotence prevents duplicates from the producer's own retries. `state/ingestion_ledger.jsonl` records files Kafka has fully acknowledged, so a restart resumes without re-sending them. Re-sends (`--force`, or a crash before the ledger write) create duplicates. Spark deduplicates on `GlobalEventID` (Silver).
