"""GDELT 2.0 source schemas: column names in file order, and the Kafka envelope schema.

Single source of truth for every Spark job. Column order follows the codebooks in
data/schema and was verified against data/raw (61 event fields, 16 mention fields).
"""
from __future__ import annotations

from pyspark.sql.types import IntegerType, StringType, StructField, StructType

_ACTOR = ["Code", "Name", "CountryCode", "KnownGroupCode", "EthnicCode",
          "Religion1Code", "Religion2Code", "Type1Code", "Type2Code", "Type3Code"]
_GEO = ["Type", "Fullname", "CountryCode", "ADM1Code", "ADM2Code", "Lat", "Long", "FeatureID"]

EVENT_COLUMNS: list[str] = (
    ["GlobalEventID", "Day", "MonthYear", "Year", "FractionDate"]
    + [f"Actor1{s}" for s in _ACTOR]
    + [f"Actor2{s}" for s in _ACTOR]
    + ["IsRootEvent", "EventCode", "EventBaseCode", "EventRootCode", "QuadClass",
       "GoldsteinScale", "NumMentions", "NumSources", "NumArticles", "AvgTone"]
    + [f"Actor1Geo_{s}" for s in _GEO]
    + [f"Actor2Geo_{s}" for s in _GEO]
    + [f"ActionGeo_{s}" for s in _GEO]
    + ["DATEADDED", "SOURCEURL"]
)

MENTION_COLUMNS: list[str] = [
    "GlobalEventID", "EventTimeDate", "MentionTimeDate", "MentionType", "MentionSourceName",
    "MentionIdentifier", "SentenceID", "Actor1CharOffset", "Actor2CharOffset", "ActionCharOffset",
    "InRawText", "Confidence", "MentionDocLen", "MentionDocTone", "MentionDocTranslationInfo", "Extras",
]

FEED_COLUMNS: dict[str, list[str]] = {"events": EVENT_COLUMNS, "mentions": MENTION_COLUMNS}

assert len(EVENT_COLUMNS) == 61 and len(set(EVENT_COLUMNS)) == 61
assert len(MENTION_COLUMNS) == 16 and len(set(MENTION_COLUMNS)) == 16

# JSON value of every Kafka message (see ingestion/file_parser.py and README "Ingestion contract").
ENVELOPE_SCHEMA = StructType([
    StructField("v", IntegerType()),
    StructField("feed", StringType()),
    StructField("source_set", StringType()),
    StructField("source_file", StringType()),
    StructField("batch_ts", StringType()),
    StructField("ingest_ts", StringType()),
    StructField("line_no", IntegerType()),
    StructField("raw", StringType()),
])
