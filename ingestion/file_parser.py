"""Read GDELT 2.0 Events/Mentions files and turn each line into a Kafka-ready message.

The ingestion layer only does *structural* validation (field count, key, timestamp shape,
UTF-8). It ships the original tab-delimited line unchanged in the envelope; Spark parses it
with an explicit schema. Semantic validation (ranges, lookups) belongs to the Silver layer.

Format facts (verified against data/raw and data/schema):
- Tab-delimited, no header row, despite the `.CSV` extension.
- Events (`*.export.CSV`): 61 fields. Mentions (`*.mentions.CSV`): 16 fields.
- Trailing fields can be empty, so lines are never stripped of tabs.
- Files may be zipped (`*.CSV.zip`) when downloaded from GDELT.
"""
from __future__ import annotations

import io
import re
import zipfile
from dataclasses import dataclass
from datetime import datetime, timezone
from pathlib import Path
from typing import Iterator

from ingestion.config import ENVELOPE_VERSION

EXPECTED_FIELDS = {"events": 61, "mentions": 16}

# Positions (0-based) of fields checked structurally.
_KEY_INDEX = 0  # GlobalEventID in both feeds
_TIMESTAMP_INDEXES = {
    "events": {"DATEADDED": 59},
    "mentions": {"EventTimeDate": 1, "MentionTimeDate": 2},
}

_FILENAME_RE = re.compile(
    r"^(?P<stamp>\d{14})\.(?P<translation>translation\.)?(?P<kind>export|mentions)\.csv(?P<zip>\.zip)?$",
    re.IGNORECASE,
)
_DIGITS = re.compile(r"^\d+$")
_TS14 = re.compile(r"^\d{14}$")


@dataclass(frozen=True)
class SourceFile:
    path: Path
    batch_ts: str  # YYYYMMDDHHMMSS from the filename (GDELT 15-minute batch)
    feed: str  # "events" | "mentions"
    source_set: str  # "english" | "translingual"
    zipped: bool

    @property
    def sort_key(self) -> tuple:
        # Chronological by batch; English before translingual; events before mentions
        # (so mentions' parent events are published first within a batch).
        return (self.batch_ts, self.source_set != "english", self.feed != "events", self.path.name)


@dataclass(frozen=True)
class Message:
    topic_feed: str  # feed name, or "dlq"
    key: str | None
    value: dict


def identify(path: Path) -> SourceFile | None:
    """Return file metadata, or None if the filename is not a supported GDELT feed."""
    m = _FILENAME_RE.match(path.name)
    if not m:
        return None
    return SourceFile(
        path=path,
        batch_ts=m["stamp"],
        feed="events" if m["kind"].lower() == "export" else "mentions",
        source_set="translingual" if m["translation"] else "english",
        zipped=bool(m["zip"]),
    )


def discover(root: Path) -> tuple[list[SourceFile], list[Path]]:
    """Find supported files under root (non-recursive). Returns (supported sorted, skipped)."""
    supported, skipped = [], []
    for p in sorted(root.iterdir()):
        if not p.is_file():
            continue
        sf = identify(p)
        (supported.append(sf) if sf else skipped.append(p))
    return sorted(supported, key=lambda s: s.sort_key), skipped


def _raw_lines(sf: SourceFile) -> Iterator[bytes]:
    if sf.zipped:
        with zipfile.ZipFile(sf.path) as zf:
            members = [i for i in zf.infolist() if not i.is_dir()]
            if len(members) != 1:
                raise ValueError(f"{sf.path.name}: expected 1 member in zip, found {len(members)}")
            with zf.open(members[0]) as fh:
                yield from io.BufferedReader(fh)
    else:
        with sf.path.open("rb") as fh:
            yield from fh


def validate_line(feed: str, line: str) -> tuple[list[str] | None, str | None]:
    """Structural checks. Returns (fields, None) if valid, else (None, error)."""
    fields = line.split("\t")
    expected = EXPECTED_FIELDS[feed]
    if len(fields) != expected:
        return None, f"field_count:{len(fields)}!={expected}"
    if not _DIGITS.match(fields[_KEY_INDEX]):
        return None, "bad_global_event_id"
    for name, idx in _TIMESTAMP_INDEXES[feed].items():
        if not _TS14.match(fields[idx]):
            return None, f"bad_timestamp:{name}"
    return fields, None


def read_messages(sf: SourceFile, ingest_ts: datetime | None = None) -> Iterator[Message]:
    """Yield one Message per non-empty line: a raw-topic message, or a DLQ message."""
    ingest_iso = (ingest_ts or datetime.now(timezone.utc)).isoformat(timespec="milliseconds")
    base = {
        "v": ENVELOPE_VERSION,
        "feed": sf.feed,
        "source_set": sf.source_set,
        "source_file": sf.path.name,
        "batch_ts": sf.batch_ts,
        "ingest_ts": ingest_iso,
    }
    for line_no, raw in enumerate(_raw_lines(sf), start=1):
        raw = raw.rstrip(b"\r\n")  # only the line terminator; tabs are significant
        if not raw:
            continue
        try:
            line = raw.decode("utf-8")
        except UnicodeDecodeError as exc:
            yield Message("dlq", None, {**base, "line_no": line_no, "error": f"utf8:{exc.reason}",
                                        "raw": raw.decode("utf-8", errors="replace")})
            continue
        fields, error = validate_line(sf.feed, line)
        if error:
            yield Message("dlq", None, {**base, "line_no": line_no, "error": error, "raw": line})
        else:
            # Key by GlobalEventID for both feeds: with equal partition counts, an event and
            # its mentions land in the same partition number (co-partitioned topics).
            yield Message(sf.feed, fields[_KEY_INDEX], {**base, "line_no": line_no, "raw": line})
