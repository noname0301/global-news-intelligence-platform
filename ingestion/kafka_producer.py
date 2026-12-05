"""Thin wrapper around confluent-kafka's Producer with delivery tracking.

Delivery semantics: at-least-once. Idempotence removes duplicates caused by the producer's
own retries within a session, but re-sending a file (crash before the ledger is written, or
--force) produces duplicates. Downstream Spark deduplicates on the natural keys.
"""
from __future__ import annotations

import json
import logging

from confluent_kafka import KafkaError, Message as KafkaMessage, Producer

log = logging.getLogger(__name__)


class GdeltProducer:
    def __init__(self, bootstrap: str, client_id: str = "gdelt-ingestion"):
        self._producer = Producer({
            "bootstrap.servers": bootstrap,
            "client.id": client_id,
            "enable.idempotence": True,  # implies acks=all, ordered retries
            "compression.type": "zstd",
            "linger.ms": 50,
            "batch.size": 1_000_000,
            "delivery.timeout.ms": 120_000,
        })
        self.delivered = 0
        self.failed = 0

    def _on_delivery(self, err: KafkaError | None, msg: KafkaMessage) -> None:
        if err is not None:
            self.failed += 1
            if self.failed <= 10:
                log.error("delivery failed topic=%s key=%s: %s", msg.topic(), msg.key(), err)
        else:
            self.delivered += 1

    def send(self, topic: str, key: str | None, value: dict) -> None:
        payload = json.dumps(value, ensure_ascii=False, separators=(",", ":")).encode("utf-8")
        k = key.encode("utf-8") if key is not None else None
        while True:
            try:
                self._producer.produce(topic, value=payload, key=k, on_delivery=self._on_delivery)
                break
            except BufferError:
                # Local queue full: serve delivery callbacks to make room, then retry.
                self._producer.poll(0.5)
        self._producer.poll(0)

    def wait(self, seconds: float) -> None:
        """Idle for up to `seconds` while serving delivery callbacks (used by the pacer)."""
        self._producer.poll(seconds)

    def flush(self, timeout: float = 120.0) -> int:
        """Wait for outstanding messages. Returns the number still undelivered."""
        return self._producer.flush(timeout)

    def reset_counters(self) -> None:
        self.delivered = 0
        self.failed = 0
