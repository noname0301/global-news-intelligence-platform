"""Helpers for the end-to-end tests (scripts/e2e_test.ps1, k8s_e2e_test.ps1). Each command prints one
JSON object.

    python scripts/e2e_helpers.py expected [--source-dir data/raw]   # rows each topic should receive
    python scripts/e2e_helpers.py kafka-counts [--bootstrap 127.0.0.1:9092]   # Docker Compose only
"""
from __future__ import annotations

import argparse
import json
import sys
from pathlib import Path

sys.path.insert(0, str(Path(__file__).resolve().parents[1]))  # project root, for `ingestion`

from ingestion import config  # noqa: E402
from ingestion.file_parser import discover, read_messages  # noqa: E402
from ingestion.ingestion_scheduler import parse_until  # noqa: E402


def expected(source_dir: Path, until: str | None = None) -> dict:
    """Count what the producer will publish, using the producer's own parser (batches before `until`)."""
    counts = {"events": 0, "dlq": 0, "files": 0}
    ids = set()
    files, _ = discover(source_dir)
    for sf in files:
        if until and sf.batch_ts >= until:
            continue
        counts["files"] += 1
        for msg in read_messages(sf):
            counts["dlq" if msg.dlq else "events"] += 1
            if not msg.dlq:
                ids.add(msg.key)
    counts["distinct_ids"] = len(ids)   # what Silver should hold after deduplication
    return counts


def kafka_counts(bootstrap: str) -> dict:
    from ingestion.topics import message_counts

    counts = message_counts(bootstrap)
    total = lambda topic: None if counts[topic] is None else sum(counts[topic])
    return {"events": total(config.TOPIC_EVENTS), "dlq": total(config.TOPIC_DLQ)}


def main() -> int:
    ap = argparse.ArgumentParser()
    ap.add_argument("command", choices=["expected", "kafka-counts"])
    ap.add_argument("--source-dir", type=Path, default=Path("data/raw"))
    ap.add_argument("--bootstrap", default=config.KAFKA_BOOTSTRAP)
    ap.add_argument("--until", type=parse_until, default=None, help="count only batches before this time")
    a = ap.parse_args()
    result = expected(a.source_dir, a.until) if a.command == "expected" else kafka_counts(a.bootstrap)
    print(json.dumps(result))
    return 0


if __name__ == "__main__":
    sys.exit(main())
