# Global News Intelligence Platform

Kappa-architecture streaming analytics on GDELT 2.0 **Events** (Mentions and GKG are out of scope). See
[gdelt_architecture_tech_stack.md](gdelt_architecture_tech_stack.md) for the design and
[eda/EDA_SUMMARY.md](eda/EDA_SUMMARY.md) for the data findings.

## Status

| Stage | State |
|---|---|
| 1. Ingestion → Kafka | done (local files + GDELT downloader) |
| 2. MinIO + Iceberg REST + Spark | done |
| 3. Spark Bronze job | done |
| 4. Reference data + Silver job | done |
| 5. Gold | G1, G2, G3, G4, G8 done; G5, G6, G7 todo |
| 5. Gold → ClickHouse → Superset | done (overview dashboard, 13 charts) |

## Quick start (local dev, Docker Compose)

One-time setup on the host:

```powershell
python -m venv .venv; .venv\Scripts\activate
pip install -r requirements-dev.txt
Copy-Item .env.example .env                 # then change the secrets in .env
python -m pytest -q                         # host unit tests
```

**First start, or after `docker compose down -v`:** follow [Demo from scratch](#demo-from-scratch). The order matters: the Kafka topics and the reference tables must exist before the streaming jobs start. A plain `docker compose up` also starts the jobs, and Silver would fail and restart until the reference seed has run.

**Later starts** (volumes kept): `docker compose up -d --wait` brings everything back, and the jobs resume from their checkpoints. `python -m ingestion.topics describe` shows message counts per topic.

Download more GDELT batches into `data/raw` (skips files already there; checks each zip):

```powershell
python -m ingestion.file_downloader --start 2026-01-01T01:15 --end 2026-01-02T00:00
python -m ingestion.file_downloader --start 2026-01-02 --end 2026-01-31T23:45 --translation   # + translated events
```

Replay as a continuous stream at a chosen rate. Records are sent one at a time; the event timestamps (`DATEADDED` and the rest) are never modified.

```powershell
python -m ingestion.ingestion_scheduler                  # unlimited speed (backfill)
python -m ingestion.ingestion_scheduler --speed 180      # GDELT time at 180x: each 15-min batch spread over 5 s
python -m ingestion.ingestion_scheduler --rate 2000      # steady 2,000 messages/s
```

`--speed` follows GDELT's own timeline: busy batches stream faster, and missing batches become gaps. `--rate` gives a flat throughput, which suits stress tests and burst scenarios.

Check that Spark, Iceberg, MinIO and Kafka work together. Add `--cleanup` to drop the test table afterwards:

```powershell
docker exec gnip-spark-master /opt/spark/bin/spark-submit /opt/app/streaming/jobs/smoke_test.py --cleanup
```

Bronze streaming job (Kafka → `lakehouse.bronze.events`). It runs continuously and picks up new Kafka messages every 10 s:

```powershell
docker compose up -d spark-bronze      # start (resumes from its checkpoint)
docker compose stop spark-bronze       # stop; Kafka keeps the backlog
docker logs -f gnip-spark-bronze       # one progress line per micro-batch
docker exec gnip-spark-master /opt/spark/bin/spark-sql -e "SELECT count(*) FROM lakehouse.bronze.events"

# Spark transformation tests (run inside the Spark image)
docker compose run --rm --no-deps spark-master python3 -m pytest -q /opt/app/tests/streaming
```

Reference data and Silver (design: [docs/transformation_plan.md](docs/transformation_plan.md)):

```powershell
docker compose run --rm spark-ref-seed   # data/lookups -> lakehouse.ref.* (re-run after changing lookups, then restart Silver)
docker compose up -d spark-silver        # bronze.events -> silver.events, silver.events_quarantine, silver.event_locations
docker logs -f gnip-spark-silver         # per micro-batch: rows, watermark, deduplication state
docker compose up -d spark-gold          # silver.* -> gold.events_15m (G1), gold.data_quality_15m (G8)
docker logs -f gnip-spark-gold           # watermark and open-window state; rows appear when windows close
```

Serving and dashboards. The Gold job writes every micro-batch to the Gold Iceberg table **and** to ClickHouse (retry-safe on both sides; see [streaming/serving.py](streaming/serving.py)). Superset reads ClickHouse with a read-only user; its connection, datasets, charts and dashboard are imported at start-up from [superset/build_bundle.py](superset/build_bundle.py).

```powershell
docker compose up -d superset                 # starts superset-db, runs superset-init (migrate + import), then the UI
docker compose run --rm spark-serving-reload  # recovery only: copy Gold Iceberg -> ClickHouse (e.g. after losing its volume)
docker exec gnip-clickhouse clickhouse client --user gnip_admin --password <CLICKHOUSE_ADMIN_PASSWORD> `
  -q "SELECT country_name, sum(events) FROM gnip.v_events_15m GROUP BY 1 ORDER BY 2 DESC LIMIT 10"
```

To change the dashboard, edit `superset/build_bundle.py` and run `docker compose run --rm superset-init` (re-import updates the same objects). Changes made only in the UI are lost on a reset.

End-to-end test from an empty state (files → producer → Kafka → Bronze → ref seed → Silver → Gold in MinIO → ClickHouse → Superset, plus restart, re-send and deduplication checks; 43 checks). **It deletes the Kafka, MinIO, catalog, ClickHouse and Superset volumes first; `data/raw` is never touched.** Expected counts are computed from `data/raw`. It ends with PASS/FAIL, exit code 0/1, and leaves the stack running:

```powershell
powershell -ExecutionPolicy Bypass -File scripts\e2e_test.ps1          # asks before deleting
powershell -ExecutionPolicy Bypass -File scripts\e2e_test.ps1 -Yes     # no prompt; options: -Speed 300 -TimeoutSec 300
```

UIs (localhost only):
- Spark master: http://localhost:8080
- Spark worker: http://localhost:8081
- Spark driver (while a job runs): http://localhost:4040
- Bronze job (Structured Streaming tab): http://localhost:4041
- Silver job: http://localhost:4042
- Gold job: http://localhost:4043
- MinIO console: http://localhost:9001 (root login from `.env`)
- **Superset dashboards: http://localhost:8088** (login `SUPERSET_ADMIN_USER` / `SUPERSET_ADMIN_PASSWORD` from `.env`), dashboard *GDELT global news: live overview*
- ClickHouse SQL console: http://localhost:8123/play (user `gnip_admin`, or the read-only `superset` user)
- Iceberg catalog API: http://localhost:8181/v1/config

## Demo from scratch

Prerequisites: Docker Desktop with about 10 GB of memory for its VM, Python 3.11+ with `.venv` (see Quick start), `.env` created from `.env.example`. `data/raw` is not in git, so download it first; the lookups in `data/lookups` are.

```powershell
# 0. Data: ten days of GDELT Events (960 files, about 45 MB; skips files already present)
python -m ingestion.file_downloader --start 2026-01-01T00:00 --end 2026-01-10T23:45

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
python -m ingestion.ingestion_scheduler --limit-batches 864 --speed 3600

# 5. Live part of the demo: open http://localhost:8088/superset/dashboard/gnip-overview/ (refreshes every 10 s)
#    and stream day 10 at a visible pace (the ledger skips days 1-9; about 8 minutes)
python -m ingestion.ingestion_scheduler --speed 180
```

To verify the whole chain instead, run the e2e test. It does steps 1–3, streams everything in `data/raw` and runs 43 checks (allow about 30-40 minutes for ten days of data):

```powershell
powershell -ExecutionPolicy Bypass -File scripts\e2e_test.ps1 -Yes -Speed 3600 -TimeoutSec 2400   # -Speed 0 = unpaced
```

Repeating the live part requires either a reset (steps 1–5) or new days downloaded. Re-sending with `--force` is deduplicated by Silver, so the dashboard does not change.

## Ingestion contract

- **Kafka listeners:** `127.0.0.1:9092` from the host (IPv4 literal; on Windows `localhost` tries IPv6 first), `kafka:29092` from other containers (Spark).
- **Topics:**
  - `gdelt.events.raw` is keyed by `GlobalEventID`, so all copies of an event land in the same partition, in order. Retention is unlimited in dev, so the whole history can be replayed.
  - `gdelt.dlq` receives lines that fail structural checks (field count, `GlobalEventID`, 14-digit timestamps, UTF-8), with an `error` field.
- **Message value:** JSON envelope `{v, feed, source_set, source_file, batch_ts, ingest_ts, line_no, raw}`, where `raw` is the original tab-delimited line, unchanged. Spark parses it with the explicit schema.
- **Delivery:** at-least-once. Producer idempotence prevents duplicates from the producer's own retries. `state/ingestion_ledger.jsonl` records files Kafka has fully acknowledged, so a restart resumes without re-sending them. Re-sends (`--force`, or a crash before the ledger write) create duplicates. Spark deduplicates on `GlobalEventID` (Silver).
