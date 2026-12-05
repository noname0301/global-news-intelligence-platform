"""Publish GDELT files to Kafka in batch order, at a controllable replay rate.

    python -m ingestion.ingestion_scheduler --source-dir data/raw
    python -m ingestion.ingestion_scheduler --source-dir data/raw --batch-delay 5   # 1 batch / 5 s

Historical backfill and demo replay use this same path (Kappa). Files are published grouped
by their 15-minute batch timestamp; --batch-delay sets the wall-clock pause between batches,
which simulates an arbitrary stream rate independent of GDELT's real 15-minute cadence.

A ledger (JSON lines) records files that were fully acknowledged by Kafka, so a restarted
backfill resumes instead of re-publishing. Use --force to publish again (creates duplicates
that Spark deduplicates).
"""
from __future__ import annotations

import argparse
import hashlib
import itertools
import json
import logging
import sys
import time
from datetime import datetime, timezone
from pathlib import Path

from ingestion import config
from ingestion.file_parser import SourceFile, discover, read_messages
from ingestion.kafka_producer import GdeltProducer

log = logging.getLogger("ingestion")


def sha256(path: Path) -> str:
    h = hashlib.sha256()
    with path.open("rb") as fh:
        for chunk in iter(lambda: fh.read(1 << 20), b""):
            h.update(chunk)
    return h.hexdigest()


class Ledger:
    def __init__(self, path: Path):
        self.path = path
        self.done: dict[str, str] = {}
        if path.exists():
            for line in path.read_text(encoding="utf-8").splitlines():
                if line.strip():
                    rec = json.loads(line)
                    self.done[rec["file"]] = rec["sha256"]

    def is_done(self, sf: SourceFile, digest: str) -> bool:
        return self.done.get(sf.path.name) == digest

    def mark(self, sf: SourceFile, digest: str, published: int, dlq: int, seconds: float) -> None:
        self.path.parent.mkdir(parents=True, exist_ok=True)
        rec = {"file": sf.path.name, "sha256": digest, "feed": sf.feed, "source_set": sf.source_set,
               "batch_ts": sf.batch_ts, "published": published, "dlq": dlq, "seconds": round(seconds, 3),
               "completed_at": datetime.now(timezone.utc).isoformat(timespec="seconds")}
        with self.path.open("a", encoding="utf-8") as fh:
            fh.write(json.dumps(rec) + "\n")
        self.done[sf.path.name] = digest


def publish_file(producer: GdeltProducer, sf: SourceFile) -> tuple[int, int]:
    """Publish one file and wait for acknowledgement. Returns (raw_published, dlq_published)."""
    producer.reset_counters()
    raw = dlq = 0
    for msg in read_messages(sf):
        if msg.topic_feed == "dlq":
            producer.send(config.TOPIC_DLQ, msg.key, msg.value)
            dlq += 1
        else:
            producer.send(config.FEED_TOPICS[msg.topic_feed], msg.key, msg.value)
            raw += 1
    remaining = producer.flush()
    if remaining or producer.failed:
        raise RuntimeError(f"{sf.path.name}: {producer.failed} failed, {remaining} unacknowledged")
    return raw, dlq


def run(source_dir: Path, bootstrap: str, ledger_path: Path, batch_delay: float, force: bool,
        limit_batches: int | None) -> int:
    files, skipped = discover(source_dir)
    for p in skipped:
        log.warning("skipping unsupported file: %s", p.name)
    if not files:
        log.error("no supported GDELT files in %s", source_dir)
        return 1

    ledger = Ledger(ledger_path)
    producer = GdeltProducer(bootstrap)
    batches = itertools.groupby(files, key=lambda s: s.batch_ts)
    totals = {"files": 0, "skipped": 0, "published": 0, "dlq": 0}

    for i, (batch_ts, group) in enumerate(batches):
        if limit_batches is not None and i >= limit_batches:
            break
        if i > 0 and batch_delay > 0:
            time.sleep(batch_delay)
        for sf in group:
            digest = sha256(sf.path)
            if not force and ledger.is_done(sf, digest):
                log.info("already published, skipping %s", sf.path.name)
                totals["skipped"] += 1
                continue
            t0 = time.perf_counter()
            raw, dlq = publish_file(producer, sf)
            elapsed = time.perf_counter() - t0
            ledger.mark(sf, digest, raw, dlq, elapsed)
            totals["files"] += 1
            totals["published"] += raw
            totals["dlq"] += dlq
            log.info("batch=%s %-9s %-12s published=%d dlq=%d (%.2fs, %.0f msg/s)", batch_ts, sf.feed,
                     sf.source_set, raw, dlq, elapsed, (raw + dlq) / elapsed if elapsed else 0)

    log.info("done: %s", totals)
    return 0


def main(argv: list[str] | None = None) -> int:
    ap = argparse.ArgumentParser(description=__doc__, formatter_class=argparse.RawDescriptionHelpFormatter)
    ap.add_argument("--source-dir", type=Path, default=Path("data/raw"))
    ap.add_argument("--bootstrap", default=config.KAFKA_BOOTSTRAP)
    ap.add_argument("--ledger", type=Path, default=Path("state/ingestion_ledger.jsonl"))
    ap.add_argument("--batch-delay", type=float, default=0.0,
                    help="seconds to wait between 15-minute batches (replay rate); 0 = as fast as possible")
    ap.add_argument("--limit-batches", type=int, default=None, help="publish at most N batches")
    ap.add_argument("--force", action="store_true", help="re-publish files already in the ledger")
    ap.add_argument("-v", "--verbose", action="store_true")
    a = ap.parse_args(argv)
    logging.basicConfig(level=logging.DEBUG if a.verbose else logging.INFO,
                        format="%(asctime)s %(levelname)s %(name)s: %(message)s")
    return run(a.source_dir, a.bootstrap, a.ledger, a.batch_delay, a.force, a.limit_batches)


if __name__ == "__main__":
    sys.exit(main())
