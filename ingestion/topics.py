"""Create and inspect the ingestion Kafka topics.

    python -m ingestion.topics create [--partitions 6]
    python -m ingestion.topics describe
"""
from __future__ import annotations

import argparse
import sys

from confluent_kafka import Consumer, KafkaException, TopicPartition
from confluent_kafka.admin import AdminClient, NewTopic

from ingestion import config

# Raw topics keep data indefinitely in dev so the whole history can be replayed (Kappa).
# Revisit retention against disk size before the 30 GB backfill.
RAW_TOPIC_CONFIG = {"retention.ms": "-1", "compression.type": "producer", "cleanup.policy": "delete"}
DLQ_TOPIC_CONFIG = {"retention.ms": str(14 * 24 * 3600 * 1000), "compression.type": "producer"}


def create(bootstrap: str, partitions: int, replication: int) -> int:
    admin = AdminClient({"bootstrap.servers": bootstrap})
    wanted = [
        # Same partition count for events and mentions keeps them co-partitioned by GlobalEventID.
        NewTopic(config.TOPIC_EVENTS, partitions, replication, config=RAW_TOPIC_CONFIG),
        NewTopic(config.TOPIC_MENTIONS, partitions, replication, config=RAW_TOPIC_CONFIG),
        NewTopic(config.TOPIC_DLQ, 1, replication, config=DLQ_TOPIC_CONFIG),
    ]
    existing = set(admin.list_topics(timeout=15).topics)
    rc = 0
    for topic, fut in admin.create_topics([t for t in wanted if t.topic not in existing]).items():
        try:
            fut.result()
            print(f"created  {topic}")
        except KafkaException as exc:
            print(f"FAILED   {topic}: {exc}", file=sys.stderr)
            rc = 1
    for t in wanted:
        if t.topic in existing:
            print(f"exists   {t.topic}")
    return rc


def describe(bootstrap: str) -> int:
    admin = AdminClient({"bootstrap.servers": bootstrap})
    md = admin.list_topics(timeout=15)
    consumer = Consumer({"bootstrap.servers": bootstrap, "group.id": "gnip-describe", "enable.auto.commit": False})
    try:
        for topic in (config.TOPIC_EVENTS, config.TOPIC_MENTIONS, config.TOPIC_DLQ):
            if topic not in md.topics:
                print(f"{topic:22s} MISSING")
                continue
            parts = sorted(md.topics[topic].partitions)
            counts = []
            for p in parts:
                low, high = consumer.get_watermark_offsets(TopicPartition(topic, p), timeout=10)
                counts.append(high - low)
            print(f"{topic:22s} partitions={len(parts)} messages={sum(counts):,} per_partition={counts}")
    finally:
        consumer.close()
    return 0


def main(argv: list[str] | None = None) -> int:
    ap = argparse.ArgumentParser(description=__doc__, formatter_class=argparse.RawDescriptionHelpFormatter)
    ap.add_argument("command", choices=["create", "describe"])
    ap.add_argument("--bootstrap", default=config.KAFKA_BOOTSTRAP)
    ap.add_argument("--partitions", type=int, default=6)
    ap.add_argument("--replication", type=int, default=1)
    a = ap.parse_args(argv)
    if a.command == "create":
        return create(a.bootstrap, a.partitions, a.replication)
    return describe(a.bootstrap)


if __name__ == "__main__":
    sys.exit(main())
