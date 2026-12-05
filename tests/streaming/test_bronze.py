"""Bronze transformation tests. They need pyspark, so they run inside the Spark image:

    docker compose run --rm --no-deps spark-master python3 -m pytest -q /opt/app/tests/streaming

On the host (no pyspark) they are skipped.
"""
import json
from datetime import datetime

import pytest

pytest.importorskip("pyspark")

from pyspark.sql import SparkSession, functions as F  # noqa: E402

from streaming.bronze_pipeline import to_bronze  # noqa: E402
from streaming.schemas.gdelt import EVENT_COLUMNS, MENTION_COLUMNS  # noqa: E402

KAFKA_SCHEMA = "key BINARY, value BINARY, topic STRING, partition INT, offset BIGINT, timestamp TIMESTAMP"


@pytest.fixture(scope="module")
def spark():
    s = (SparkSession.builder.master("local[1]").appName("bronze-tests")
         .config("spark.sql.session.timeZone", "UTC").config("spark.ui.enabled", "false")
         .config("spark.sql.shuffle.partitions", "1").getOrCreate())
    yield s
    s.stop()


def event_line(**overrides) -> str:
    fields = [""] * 61
    values = {"GlobalEventID": "1281735147", "Day": "20250101", "EventCode": "0841",
              "EventRootCode": "08", "DATEADDED": "20260101000000",
              "SOURCEURL": "https://example.com/a", **overrides}
    for name, v in values.items():
        fields[EVENT_COLUMNS.index(name)] = v
    return "\t".join(fields)


def mention_line() -> str:
    fields = [""] * 16
    fields[0], fields[1], fields[2], fields[4] = "1281735146", "20260101000000", "20260101000000", "a.com"
    return "\t".join(fields)  # last two fields (TranslationInfo, Extras) empty


def envelope(raw, feed="events", **extra) -> bytes:
    env = {"v": 1, "feed": feed, "source_set": "english", "source_file": "20260101000000.export.CSV",
           "batch_ts": "20260101000000", "ingest_ts": "2026-12-05T03:10:54.792+00:00", "line_no": 7,
           "raw": raw, **extra}
    return json.dumps(env).encode()


def kafka_rows(spark, values, topic="gdelt.events.raw"):
    rows = [(b"k", bytearray(v), topic, 3, i, datetime(2026, 12, 5, 3, 10, 55)) for i, v in enumerate(values)]
    return spark.createDataFrame(rows, KAFKA_SCHEMA)


def test_valid_event_is_parsed_losslessly(spark):
    line = event_line()
    (row,) = to_bronze(kafka_rows(spark, [envelope(line)]), "events").collect()
    assert row._parse_ok is True and row._raw_unparsed is None
    assert row.GlobalEventID == "1281735147"
    assert row.EventCode == "0841"            # leading zero preserved (string)
    assert row.Actor1Code == ""               # empty stays "", not null (Silver decides)
    assert row.DATEADDED == "20260101000000" and row.SOURCEURL == "https://example.com/a"
    assert row._batch_ts == datetime(2026, 1, 1, 0, 0, 0)
    assert row._ingest_ts == datetime(2026, 12, 5, 3, 10, 54, 792000)
    assert (row._source_file, row._line_no, row._kafka_partition, row._kafka_offset) == \
        ("20260101000000.export.CSV", 7, 3, 0)
    assert row._bronze_ingested_at is not None


def test_original_line_is_reproducible(spark):
    line = event_line(Actor1Name="UNITED STATES", AvgTone="-2.27032734952481")
    df = to_bronze(kafka_rows(spark, [envelope(line)]), "events")
    rebuilt = df.select(F.concat_ws("\t", *EVENT_COLUMNS).alias("r")).first().r
    assert rebuilt == line


def test_mention_keeps_trailing_empty_fields(spark):
    df = to_bronze(kafka_rows(spark, [envelope(mention_line(), feed="mentions")], "gdelt.mentions.raw"), "mentions")
    row = df.first()
    assert row._parse_ok is True
    assert row.MentionSourceName == "a.com" and row.Extras == "" and row.MentionDocTranslationInfo == ""
    assert df.select(*MENTION_COLUMNS).columns == MENTION_COLUMNS


@pytest.mark.parametrize("value", [
    envelope("1\tonly\tthree"),            # wrong field count
    envelope(event_line(), feed="mentions"),  # feed does not match the topic's feed
    b"{not json",                          # malformed envelope
    envelope(None),                        # missing raw line
])
def test_unparseable_messages_are_kept_not_dropped(spark, value):
    rows = to_bronze(kafka_rows(spark, [value]), "events").collect()
    assert len(rows) == 1
    row = rows[0]
    assert row._parse_ok is False
    assert row._raw_unparsed == value.decode()
    assert row.GlobalEventID is None and row.SOURCEURL is None
