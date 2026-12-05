# Global News Intelligence Platform

Kappa-architecture streaming analytics on GDELT 2.0. See
[gdelt_architecture_tech_stack.md](gdelt_architecture_tech_stack.md) for the design and
[eda/EDA_SUMMARY.md](eda/EDA_SUMMARY.md) for the data findings.

## Status

| Stage | State |
|---|---|
| 1. Ingestion → Kafka | done (local files; GDELT download mode to follow) |
| 2. MinIO + Iceberg REST + Spark | todo |
| 3. Spark Bronze job | todo |
| 4. Silver job | todo |
| 5. Gold → ClickHouse → Superset | todo |

## Quick start (local dev, Docker Compose)

```powershell
python -m venv .venv; .venv\Scripts\activate
pip install -r requirements-dev.txt

docker compose up -d --wait                 # Kafka (KRaft, single node)
python -m ingestion.topics create           # gdelt.events.raw, gdelt.mentions.raw (6 partitions), gdelt.dlq
python -m ingestion.ingestion_scheduler     # publish data/raw/* in batch order
python -m ingestion.topics describe         # message counts per topic
python -m pytest -q                         # unit tests
```

Replay as a continuous stream at a chosen rate. Records are sent one at a time; the event timestamps (`DATEADDED` and the rest) are never modified.

```powershell
python -m ingestion.ingestion_scheduler                  # unlimited speed (backfill)
python -m ingestion.ingestion_scheduler --speed 180      # GDELT time at 180x: each 15-min batch spread over 5 s
python -m ingestion.ingestion_scheduler --rate 2000      # steady 2,000 messages/s
```

`--speed` follows GDELT's own timeline: busy batches stream faster, and missing batches become gaps. `--rate` gives a flat throughput, which suits stress tests and burst scenarios.

## Ingestion contract

- **Kafka listeners:** `localhost:9092` from the host, `kafka:29092` from other containers (Spark).
- **Topics:**
  - `gdelt.events.raw` and `gdelt.mentions.raw` are keyed by `GlobalEventID`. Equal partition counts keep each event and its mentions in the same partition number. Retention is unlimited in dev, so the whole history can be replayed.
  - `gdelt.dlq` receives lines that fail structural checks (field count, `GlobalEventID`, 14-digit timestamps, UTF-8), with an `error` field.
- **Message value:** JSON envelope `{v, feed, source_set, source_file, batch_ts, ingest_ts, line_no, raw}`, where `raw` is the original tab-delimited line, unchanged. Spark parses it with the explicit schema.
- **Delivery:** at-least-once. Producer idempotence prevents duplicates from the producer's own retries. `state/ingestion_ledger.jsonl` records files Kafka has fully acknowledged, so a restart resumes without re-sending them. Re-sends (`--force`, or a crash before the ledger write) create duplicates. Spark deduplicates on `GlobalEventID` for events and (`GlobalEventID`, `MentionIdentifier`) for mentions.
