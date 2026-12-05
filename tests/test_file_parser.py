import json
import zipfile
from pathlib import Path

import pytest

from ingestion.file_parser import EXPECTED_FIELDS, discover, identify, read_messages, validate_line

RAW_DIR = Path(__file__).resolve().parents[1] / "data" / "raw"


def _event_line(event_id="1281735146", dateadded="20260101000000", n=61):
    fields = [""] * n
    fields[0] = event_id
    if n > 59:
        fields[59] = dateadded
    return "\t".join(fields)


@pytest.mark.parametrize("name,source_set,zipped", [
    ("20260101000000.export.CSV", "english", False),
    ("20260101001500.export.CSV.zip", "english", True),
    ("20251110120000.translation.export.CSV.zip", "translingual", True),
])
def test_identify_supported(name, source_set, zipped):
    sf = identify(Path(name))
    assert (sf.feed, sf.source_set, sf.zipped) == ("events", source_set, zipped)
    assert sf.batch_ts == name[:14]


@pytest.mark.parametrize("name", [
    "20260101000000.mentions.CSV",            # Mentions: out of scope
    "20260101000000.translation.mentions.CSV.zip",
    "20260101000000.gkg.csv.zip",             # GKG: out of scope
    "notes.txt",
    "2026.export.CSV",
])
def test_identify_unsupported(name):
    assert identify(Path(name)) is None


def test_validate_line_ok_keeps_empty_trailing_fields():
    fields, err = validate_line("events", _event_line() + "\t")  # 62 fields -> too many
    assert fields is None and err == "field_count:62!=61"
    line = "\t".join(["1", *[""] * 58, "20260101000000", ""])   # empty SOURCEURL at the end
    fields, err = validate_line("events", line)
    assert err is None and len(fields) == 61 and fields[-1] == ""


@pytest.mark.parametrize("line,error", [
    (_event_line(n=60), "field_count:60!=61"),
    (_event_line(event_id="12a"), "bad_global_event_id"),
    (_event_line(dateadded="2026010100"), "bad_timestamp:DATEADDED"),
])
def test_validate_line_errors(line, error):
    assert validate_line("events", line) == (None, error)


def test_bad_lines_go_to_dlq_and_good_lines_are_keyed(tmp_path):
    p = tmp_path / "20260101000000.export.CSV"
    p.write_bytes(("\n".join([_event_line(), _event_line(n=10), ""]) + "\n").encode() + b"\xff\xfe\n")
    msgs = list(read_messages(identify(p)))
    assert [m.topic_feed for m in msgs] == ["events", "dlq", "dlq"]
    assert msgs[0].key == "1281735146"
    assert msgs[1].value["error"].startswith("field_count") and msgs[1].value["line_no"] == 2
    assert msgs[2].value["error"].startswith("utf8") and msgs[2].value["line_no"] == 4
    assert all(m.value["batch_ts"] == "20260101000000" for m in msgs)


def test_raw_line_is_preserved_exactly(tmp_path):
    line = _event_line()
    p = tmp_path / "20260101000000.export.CSV"
    p.write_text(line + "\r\n", encoding="utf-8")
    (msg,) = read_messages(identify(p))
    assert msg.value["raw"] == line  # CRLF removed, empty trailing fields kept
    json.dumps(msg.value)  # envelope is JSON-serialisable


def test_zipped_file(tmp_path):
    p = tmp_path / "20260101000000.export.CSV.zip"
    with zipfile.ZipFile(p, "w") as zf:
        zf.writestr("20260101000000.export.CSV", _event_line() + "\n" + _event_line("2") + "\n")
    assert [m.key for m in read_messages(identify(p))] == ["1281735146", "2"]


def test_discover_orders_by_batch_then_english_first(tmp_path):
    for name in ["20260101001500.export.CSV", "20260101000000.translation.export.CSV",
                 "20260101000000.export.CSV", "20260101000000.mentions.CSV", "readme.md"]:
        (tmp_path / name).write_text("")
    files, skipped = discover(tmp_path)
    assert [f.path.name for f in files] == ["20260101000000.export.CSV",
                                            "20260101000000.translation.export.CSV",
                                            "20260101001500.export.CSV"]
    assert [p.name for p in skipped] == ["20260101000000.mentions.CSV", "readme.md"]


@pytest.mark.skipif(not RAW_DIR.exists(), reason="sample data not present")
def test_sample_files_are_fully_valid():
    files, _ = discover(RAW_DIR)
    counts = {}
    for sf in files:
        msgs = list(read_messages(sf))
        assert all(m.topic_feed == "events" for m in msgs), "sample file produced DLQ records"
        counts[sf.path.name] = len(msgs)
    assert counts.get("20260101000000.export.CSV") == 1562
    assert EXPECTED_FIELDS == {"events": 61}
