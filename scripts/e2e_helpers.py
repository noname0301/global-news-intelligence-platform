"""Helpers for scripts/e2e_test.ps1. Each command prints one JSON object.

    python scripts/e2e_helpers.py expected [--source-dir data/raw]   # rows each topic should receive
    python scripts/e2e_helpers.py kafka-counts [--bootstrap 127.0.0.1:9092]
"""
from __future__ import annotations

import argparse
import json
import sys
from pathlib import Path

sys.path.insert(0, str(Path(__file__).resolve().parents[1]))  # project root, for `ingestion`

from ingestion import config  # noqa: E402
from ingestion.file_parser import discover, read_messages  # noqa: E402


def expected(source_dir: Path) -> dict:
    """Count what the producer will publish, using the producer's own parser."""
    counts = {"events": 0, "dlq": 0, "files": 0}
    ids = set()
    files, _ = discover(source_dir)
    for sf in files:
        counts["files"] += 1
        for msg in read_messages(sf):
            counts["dlq" if msg.topic_feed == "dlq" else msg.topic_feed] += 1
            if msg.topic_feed != "dlq":
                ids.add(msg.key)
    counts["distinct_ids"] = len(ids)   # what Silver should hold after deduplication
    return counts


def kafka_counts(bootstrap: str) -> dict:
    from confluent_kafka import Consumer, TopicPartition
    from confluent_kafka.admin import AdminClient

    md = AdminClient({"bootstrap.servers": bootstrap}).list_topics(timeout=15)
    consumer = Consumer({"bootstrap.servers": bootstrap, "group.id": "gnip-e2e", "enable.auto.commit": False})
    out = {}
    try:
        for name, topic in (("events", config.TOPIC_EVENTS), ("dlq", config.TOPIC_DLQ)):
            if topic not in md.topics:
                out[name] = None
                continue
            total = 0
            for p in md.topics[topic].partitions:
                low, high = consumer.get_watermark_offsets(TopicPartition(topic, p), timeout=10)
                total += high - low
            out[name] = total
    finally:
        consumer.close()
    return out


def main() -> int:
    ap = argparse.ArgumentParser()
    ap.add_argument("command", choices=["expected", "kafka-counts"])
    ap.add_argument("--source-dir", type=Path, default=Path("data/raw"))
    ap.add_argument("--bootstrap", default=config.KAFKA_BOOTSTRAP)
    a = ap.parse_args()
    result = expected(a.source_dir) if a.command == "expected" else kafka_counts(a.bootstrap)
    print(json.dumps(result))
    return 0


if __name__ == "__main__":
    sys.exit(main())
