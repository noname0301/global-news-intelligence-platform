"""Shared ingestion settings. Values can be overridden with environment variables."""
from __future__ import annotations

import os

# IPv4 literal on purpose: on Windows "localhost" resolves to ::1 first, but Kafka's host
# port is bound to 127.0.0.1 only.
KAFKA_BOOTSTRAP = os.environ.get("KAFKA_BOOTSTRAP", "127.0.0.1:9092")

TOPIC_EVENTS = os.environ.get("TOPIC_EVENTS", "gdelt.events.raw")
TOPIC_MENTIONS = os.environ.get("TOPIC_MENTIONS", "gdelt.mentions.raw")
TOPIC_DLQ = os.environ.get("TOPIC_DLQ", "gdelt.dlq")

# Feed name -> raw topic. GKG is added later (architecture: Events first).
FEED_TOPICS = {
    "events": TOPIC_EVENTS,
    "mentions": TOPIC_MENTIONS,
}

# Envelope version: bump when the message layout changes.
ENVELOPE_VERSION = 1
