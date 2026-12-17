"""Publish GDELT files to Kafka as a continuous, paced stream.

    python -m ingestion.ingestion_scheduler                    # unlimited speed (backfill)
    python -m ingestion.ingestion_scheduler --speed 180        # GDELT time at 180x (1 batch per 5 s)

Historical backfill and demo replay use this same path (Kappa). Records are sent one at a
time in batch order (batch_ts, then English before translingual, then line order). The pacing
changes only wall-clock timing; DATEADDED and the other event-time fields are not modified.
See ingestion/pacing.py.

A ledger (JSON lines) records files that were fully acknowledged by Kafka, so a restarted
backfill resumes instead of re-publishing. Use --force to publish again (creates duplicates
that Spark deduplicates).

Demo (deployment/k8s/demo, the control panel):
    --until 2026-01-10T00:00   publish only batches before this time (the preloaded history)
    --control FILE             JSON {"speed": 180 | null, "paused": false}, re-read before every batch:
                               the panel changes the speed or pauses without restarting the producer
    --status FILE              JSON progress written after every batch, shown by the panel
"""
from __future__ import annotations

import argparse
import hashlib
import itertools
import json
import logging
import os
import sys
import time
from datetime import datetime, timezone
from pathlib import Path

from ingestion import config
from ingestion.file_parser import Message, SourceFile, discover, read_messages
from ingestion.kafka_producer import GdeltProducer
from ingestion.pacing import Pacer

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
        rec = {"file": sf.path.name, "sha256": digest, "feed": config.FEED, "source_set": sf.source_set,
               "batch_ts": sf.batch_ts, "published": published, "dlq": dlq, "seconds": round(seconds, 3),
               "completed_at": datetime.now(timezone.utc).isoformat(timespec="seconds")}
        with self.path.open("a", encoding="utf-8") as fh:
            fh.write(json.dumps(rec) + "\n")
        self.done[sf.path.name] = digest


def parse_until(value: str) -> str:
    """'2026-01-10T00:00' (ISO, UTC) or '20260110000000' -> the 14-digit GDELT batch format."""
    if value.isdigit() and len(value) == 14:
        return value
    return datetime.fromisoformat(value).strftime("%Y%m%d%H%M%S")


def read_control(path: Path | None) -> dict | None:
    """The demo control file, or None if there is none or it can't be read (keep the current values)."""
    if path is None:
        return None
    try:
        return json.loads(path.read_text(encoding="utf-8"))
    except (OSError, ValueError):
        return None


def write_status(path: Path | None, status: dict) -> None:
    """Write the progress file atomically (the panel may read it at any moment)."""
    if path is None:
        return
    status = {**status, "updated_at": datetime.now(timezone.utc).isoformat(timespec="seconds")}
    tmp = path.with_name(path.name + ".tmp")
    tmp.write_text(json.dumps(status), encoding="utf-8")
    os.replace(tmp, path)


def publish_file(producer: GdeltProducer, sf: SourceFile, messages: list[Message],
                 pacer: Pacer) -> tuple[int, int]:
    """Publish one file's messages and wait for acknowledgement. Returns (raw, dlq) counts."""
    producer.reset_counters()
    raw = dlq = 0
    for msg in messages:
        pacer.before_send()
        if msg.dlq:
            producer.send(config.TOPIC_DLQ, msg.key, msg.value)
            dlq += 1
        else:
            producer.send(config.TOPIC_EVENTS, msg.key, msg.value)
            raw += 1
    remaining = producer.flush()
    if remaining or producer.failed:
        raise RuntimeError(f"{sf.path.name}: {producer.failed} failed, {remaining} unacknowledged")
    return raw, dlq


def run(source_dir: Path, bootstrap: str, ledger_path: Path, speed: float | None,
        force: bool, limit_batches: int | None, until: str | None = None,
        control: Path | None = None, status: Path | None = None) -> int:
    files, skipped = discover(source_dir)
    for p in skipped:
        log.warning("skipping unsupported file: %s", p.name)
    if until:
        files = [sf for sf in files if sf.batch_ts < until]
    if not files:
        log.error("no supported GDELT files in %s", source_dir)
        return 1

    ledger = Ledger(ledger_path)
    producer = GdeltProducer(bootstrap)
    pacer = Pacer(speed=speed, wait=producer.wait)
    log.info("pacing: %s", pacer.describe())
    totals = {"files": 0, "skipped": 0, "published": 0, "dlq": 0}

    batches = [(ts, list(group)) for ts, group in itertools.groupby(files, key=lambda s: s.batch_ts)]
    if limit_batches is not None:
        batches = batches[:limit_batches]
    digests = {sf.path: sha256(sf.path) for _, group in batches for sf in group}
    todo = [sf for _, group in batches for sf in group if force or not ledger.is_done(sf, digests[sf.path])]
    progress = {"state": "streaming", "files_total": len(todo), "files_done": 0, "published": 0,
                "first_batch": todo[0].batch_ts if todo else None, "last_batch": todo[-1].batch_ts if todo else None,
                "batch_ts": None, "speed": pacer.speed}
    write_status(status, progress)

    for batch_ts, group in batches:
        # Files already in the ledger are skipped without pacing, so a resumed run doesn't wait on them.
        pending = []
        for sf in group:
            digest = digests[sf.path]
            if not force and ledger.is_done(sf, digest):
                log.debug("already published, skipping %s", sf.path.name)
                totals["skipped"] += 1
            else:
                pending.append((sf, digest, list(read_messages(sf))))
        if not pending:
            continue

        # Demo control: pause between batches; a new speed applies from this batch on.
        ctl = read_control(control)
        while ctl and ctl.get("paused"):
            if progress["state"] != "paused":
                log.info("paused before batch=%s", batch_ts)
                write_status(status, {**progress, "state": "paused"})
                progress["state"] = "paused"
            producer.wait(0.5)
            ctl = read_control(control)
        if progress["state"] == "paused":
            log.info("resumed")
            pacer.restart_clock()
        wanted = ctl.get("speed", pacer.speed) if ctl else pacer.speed
        if wanted is not None and not (isinstance(wanted, (int, float)) and wanted > 0):
            wanted = pacer.speed   # ignore an invalid value instead of stopping the stream
        if wanted != pacer.speed:
            pacer.set_speed(wanted)
            log.info("pacing changed: %s", pacer.describe())
        progress.update(state="streaming", batch_ts=batch_ts, speed=pacer.speed)

        # Pace the batch as a whole so speed mode spreads all of its messages over one interval.
        pacer.start_batch(batch_ts, sum(len(msgs) for _, _, msgs in pending))
        for sf, digest, msgs in pending:
            t0 = time.perf_counter()
            raw, dlq = publish_file(producer, sf, msgs, pacer)
            elapsed = time.perf_counter() - t0
            ledger.mark(sf, digest, raw, dlq, elapsed)
            totals["files"] += 1
            totals["published"] += raw
            totals["dlq"] += dlq
            progress["files_done"] += 1
            progress["published"] += raw
            log.info("batch=%s %-12s published=%d dlq=%d (%.2fs, %.0f msg/s)", batch_ts,
                     sf.source_set, raw, dlq, elapsed, (raw + dlq) / elapsed if elapsed else 0)
        if pacer.speed and pacer.max_lag > 1.0:
            log.warning("batch=%s ran up to %.1fs behind schedule; lower --speed to keep up",
                        batch_ts, pacer.max_lag)
        write_status(status, progress)

    write_status(status, {**progress, "state": "done"})
    log.info("done: %s", totals)
    return 0


def main(argv: list[str] | None = None) -> int:
    ap = argparse.ArgumentParser(description=__doc__, formatter_class=argparse.RawDescriptionHelpFormatter)
    ap.add_argument("--source-dir", type=Path, default=Path("data/raw"))
    ap.add_argument("--bootstrap", default=config.KAFKA_BOOTSTRAP)
    ap.add_argument("--ledger", type=Path, default=Path("state/ingestion_ledger.jsonl"))
    ap.add_argument("--speed", type=float, default=None,
                    help="GDELT time multiplier: each 15-min batch is spread evenly over 900/SPEED seconds")
    ap.add_argument("--limit-batches", type=int, default=None, help="publish at most N batches")
    ap.add_argument("--until", type=parse_until, default=None,
                    help="publish only batches before this time, e.g. 2026-01-10T00:00 (UTC)")
    ap.add_argument("--control", type=Path, default=None, help="demo control file (speed, pause), re-read per batch")
    ap.add_argument("--status", type=Path, default=None, help="write progress to this JSON file after every batch")
    ap.add_argument("--force", action="store_true", help="re-publish files already in the ledger")
    ap.add_argument("-v", "--verbose", action="store_true")
    a = ap.parse_args(argv)
    logging.basicConfig(level=logging.DEBUG if a.verbose else logging.INFO,
                        format="%(asctime)s %(levelname)s %(name)s: %(message)s")
    if a.speed is not None and a.speed <= 0:
        ap.error("--speed must be positive")
    return run(a.source_dir, a.bootstrap, a.ledger, a.speed, a.force, a.limit_batches,
               a.until, a.control, a.status)


if __name__ == "__main__":
    sys.exit(main())
