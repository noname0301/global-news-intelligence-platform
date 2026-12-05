"""Builders for realistic GDELT event lines and Bronze rows, shared by the Silver and Gold tests."""
import json
from datetime import datetime

from streaming.bronze_pipeline import to_bronze
from streaming.schemas.gdelt import EVENT_COLUMNS

KAFKA_SCHEMA = "key BINARY, value BINARY, topic STRING, partition INT, offset BIGINT, timestamp TIMESTAMP"

# A real-looking, fully valid event (USA -> China, "Return, release person(s)", Material Cooperation).
VALID = {
    "GlobalEventID": "1281735147", "Day": "20251231", "MonthYear": "202512", "Year": "2025",
    "FractionDate": "2025.9973",
    "Actor1Code": "USAGOV", "Actor1Name": "UNITED STATES", "Actor1CountryCode": "USA", "Actor1Type1Code": "GOV",
    "Actor2Code": "CHN", "Actor2Name": "CHINA", "Actor2CountryCode": "CHN",
    "IsRootEvent": "1", "EventCode": "0841", "EventBaseCode": "084", "EventRootCode": "08",
    "QuadClass": "2", "GoldsteinScale": "7.0", "NumMentions": "12", "NumSources": "2", "NumArticles": "12",
    "AvgTone": "-0.86207961268171",
    "Actor1Geo_Type": "3", "Actor1Geo_Fullname": "Washington, District of Columbia, United States",
    "Actor1Geo_CountryCode": "US", "Actor1Geo_ADM1Code": "USDC", "Actor1Geo_ADM2Code": "DC001",
    "Actor1Geo_Lat": "38.8951", "Actor1Geo_Long": "-77.0364", "Actor1Geo_FeatureID": "531871",
    "Actor2Geo_Type": "0",
    "ActionGeo_Type": "4", "ActionGeo_Fullname": "Beijing, Beijing, China", "ActionGeo_CountryCode": "CH",
    "ActionGeo_ADM1Code": "CH22", "ActionGeo_Lat": "39.9289", "ActionGeo_Long": "116.388",
    "ActionGeo_FeatureID": "-1898541",
    "DATEADDED": "20260101000000",
    "SOURCEURL": "https://www.brandonsun.com/world/2025/12/31/story",
}

# Field values for a "Fight" event (Material Conflict, Goldstein -10), to mix QuadClasses in tests.
FIGHT = {"EventCode": "190", "EventBaseCode": "190", "EventRootCode": "19", "QuadClass": "4",
         "GoldsteinScale": "-10.0"}


def line(**overrides) -> str:
    fields = [""] * 61
    for name, v in {**VALID, **overrides}.items():
        fields[EVENT_COLUMNS.index(name)] = v
    return "\t".join(fields)


def bronze(spark, *lines, raw_values=(), batch_ts="20260101000000"):
    values = [json.dumps({"v": 1, "feed": "events", "source_set": "english",
                          "source_file": f"{batch_ts}.export.CSV", "batch_ts": batch_ts,
                          "ingest_ts": "2026-12-05T03:10:54.792+00:00", "line_no": i + 1, "raw": ln}).encode()
              for i, ln in enumerate(lines)] + list(raw_values)
    rows = [(b"k", bytearray(v), "gdelt.events.raw", 0, i, datetime(2026, 12, 5, 3, 10, 55))
            for i, v in enumerate(values)]
    return to_bronze(spark.createDataFrame(rows, KAFKA_SCHEMA), "events")
