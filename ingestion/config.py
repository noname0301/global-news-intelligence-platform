"""Shared ingestion settings. Values can be overridden with environment variables."""
from __future__ import annotations

import os

# IPv4 literal on purpose: on Windows "localhost" resolves to ::1 first, but Kafka's host
# port is bound to 127.0.0.1 only.
KAFKA_BOOTSTRAP = os.environ.get("KAFKA_BOOTSTRAP", "127.0.0.1:9092")

TOPIC_EVENTS = os.environ.get("TOPIC_EVENTS", "gdelt.events.raw")
TOPIC_DLQ = os.environ.get("TOPIC_DLQ", "gdelt.dlq")

# Scope: GDELT Events only (Mentions and GKG are out of scope). Each message's envelope still says
# "feed": "events" (message contract), and Bronze checks it.
FEED = "events"

# Envelope version: bump when the message layout changes. v2: ingest_ts removed.
ENVELOPE_VERSION = 2
