"""Download GDELT 2.0 Events export files into data/raw (one file per 15-minute batch).

    python -m ingestion.file_downloader --start 2026-01-01T01:15 --end 2026-01-02T00:00
    python -m ingestion.file_downloader --start 2026-01-01 --end 2026-01-31T23:45 --translation

File names are built from the batch timestamp (YYYYMMDDHHMMSS.export.CSV.zip), so no master file
list is needed. Existing files are skipped, so a stopped download can be rerun. Each file is
written to a .part file, its zip CRCs are checked, and only then is it renamed into place.
GDELT sometimes has no file for a batch (404): that is logged and skipped, not an error.
"""
from __future__ import annotations

import argparse
import logging
import sys
import time
import urllib.error
import urllib.request
import zipfile
from concurrent.futures import ThreadPoolExecutor
from datetime import datetime, timedelta
from pathlib import Path

log = logging.getLogger("download")

BASE_URL = "http://data.gdeltproject.org/gdeltv2/"
STEP = timedelta(minutes=15)


def parse_ts(value: str) -> datetime:
    ts = datetime.fromisoformat(value)
    if ts.minute % 15 or ts.second:
        raise argparse.ArgumentTypeError(f"{value}: must be on a 15-minute boundary")
    return ts


def file_names(start: datetime, end: datetime, translation: bool) -> list[str]:
    names, ts = [], start
    while ts <= end:
        stamp = ts.strftime("%Y%m%d%H%M%S")
        names.append(f"{stamp}.export.CSV.zip")
        if translation:
            names.append(f"{stamp}.translation.export.CSV.zip")
        ts += STEP
    return names


def fetch(name: str, out_dir: Path, retries: int = 4) -> str:
    dest = out_dir / name
    if dest.exists() or dest.with_suffix("").exists():   # zip, or an already-unzipped .CSV
        return "skipped"
    part = dest.with_name(dest.name + ".part")
    for attempt in range(1, retries + 1):
        try:
            with urllib.request.urlopen(BASE_URL + name, timeout=60) as resp:
                part.write_bytes(resp.read())
            with zipfile.ZipFile(part) as zf:
                bad = zf.testzip()
                if bad is not None:
                    raise zipfile.BadZipFile(f"CRC error in {bad}")
            part.replace(dest)
            return "downloaded"
        except urllib.error.HTTPError as e:
            if e.code == 404:
                return "missing"
            err = e
        except (urllib.error.URLError, TimeoutError, zipfile.BadZipFile, OSError) as e:
            err = e
        part.unlink(missing_ok=True)
        log.warning("%s: attempt %d failed: %s", name, attempt, err)
        time.sleep(2 * attempt)
    return "failed"


def main(argv: list[str] | None = None) -> int:
    ap = argparse.ArgumentParser(description=__doc__, formatter_class=argparse.RawDescriptionHelpFormatter)
    ap.add_argument("--start", type=parse_ts, required=True, help="first batch, e.g. 2026-01-01T00:00 (UTC)")
    ap.add_argument("--end", type=parse_ts, required=True, help="last batch, inclusive")
    ap.add_argument("--out", type=Path, default=Path("data/raw"))
    ap.add_argument("--translation", action="store_true", help="also download translated events")
    ap.add_argument("--workers", type=int, default=4)
    args = ap.parse_args(argv)
    logging.basicConfig(level=logging.INFO, format="%(asctime)s %(levelname)s %(name)s: %(message)s")

    if args.end < args.start:
        ap.error("--end is before --start")
    args.out.mkdir(parents=True, exist_ok=True)
    names = file_names(args.start, args.end, args.translation)
    log.info("%d files to check (%s .. %s)", len(names), names[0], names[-1])

    counts: dict[str, int] = {}
    with ThreadPoolExecutor(max_workers=args.workers) as pool:
        for name, result in zip(names, pool.map(lambda n: fetch(n, args.out), names)):
            counts[result] = counts.get(result, 0) + 1
            if result in ("missing", "failed"):
                log.warning("%s: %s", name, result)
    log.info("done: %s", ", ".join(f"{k}={v}" for k, v in sorted(counts.items())))
    return 1 if counts.get("failed") else 0


if __name__ == "__main__":
    sys.exit(main())
