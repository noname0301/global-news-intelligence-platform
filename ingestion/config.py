"""Shared ingestion settings. Values can be overridden with environment variables."""
from __future__ import annotations

import os

KAFKA_BOOTSTRAP = os.environ.get("KAFKA_BOOTSTRAP", "localhost:9092")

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
