"""Silver transformation tests. Run inside the Spark image:

    docker compose run --rm --no-deps spark-master python3 -m pytest -q /opt/app/tests/streaming

Uses the real reference tables built from data/lookups, and Bronze rows produced by to_bronze().
"""
import json
from datetime import date, datetime
from pathlib import Path

import pytest

pytest.importorskip("pyspark")

from pyspark.sql import SparkSession  # noqa: E402

from streaming.bronze_pipeline import to_bronze  # noqa: E402
from streaming.ref_seed import SCHEMAS  # noqa: E402
from streaming.reference.lookups import build_all  # noqa: E402
from streaming.schemas.gdelt import EVENT_COLUMNS  # noqa: E402
from streaming.silver_pipeline import event_locations, quarantine, silver_events  # noqa: E402

LOOKUPS = Path(__file__).resolve().parents[2] / "data" / "lookups"
KAFKA_SCHEMA = "key BINARY, value BINARY, topic STRING, partition INT, offset BIGINT, timestamp TIMESTAMP"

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


@pytest.fixture(scope="module")
def spark():
    s = (SparkSession.builder.master("local[1]").appName("silver-tests")
         .config("spark.sql.session.timeZone", "UTC").config("spark.ui.enabled", "false")
         .config("spark.sql.defaultCatalog", "spark_catalog")   # never touch the Iceberg catalog
         .config("spark.sql.shuffle.partitions", "1").getOrCreate())
    yield s
    s.stop()


@pytest.fixture(scope="module")
def refs(spark):
    tables = build_all(LOOKUPS)
    return {name: spark.createDataFrame([tuple(r[f.name] for f in SCHEMAS[name].fields) for r in rows],
                                        SCHEMAS[name])
            for name, rows in tables.items()}


def line(**overrides) -> str:
    fields = [""] * 61
    for name, v in {**VALID, **overrides}.items():
        fields[EVENT_COLUMNS.index(name)] = v
    return "\t".join(fields)


def bronze(spark, *lines, raw_values=()):
    values = [json.dumps({"v": 1, "feed": "events", "source_set": "english",
                          "source_file": "20260101000000.export.CSV", "batch_ts": "20260101000000",
                          "ingest_ts": "2026-12-05T03:10:54.792+00:00", "line_no": i + 1, "raw": ln}).encode()
              for i, ln in enumerate(lines)] + list(raw_values)
    rows = [(b"k", bytearray(v), "gdelt.events.raw", 0, i, datetime(2026, 12, 5, 3, 10, 55))
            for i, v in enumerate(values)]
    return to_bronze(spark.createDataFrame(rows, KAFKA_SCHEMA), "events")


def test_valid_event_is_typed_enriched_and_derived(spark, refs):
    (r,) = silver_events(bronze(spark, line()), refs).collect()
    assert r.global_event_id == 1281735147 and r.event_date == date(2025, 12, 31)
    assert r.dateadded_ts == datetime(2026, 1, 1, 0, 0) and r.report_lag_days == 1 and r.is_late is False
    assert (r.event_code, r.event_base_code, r.event_root_code) == ("0841", "084", "08")
    assert r.event_root_label == "YIELD" and r.event_label and r.event_base_label
    assert (r.quad_class, r.quad_class_label) == (2, "Material Cooperation")
    assert (r.actor1_country_label, r.actor1_country_kind, r.actor1_country_iso3) == ("United States", "country", "USA")
    assert r.actor2_country_iso3 == "CHN" and r.actor1_type1_label == "Government"
    assert r.is_root_event is True and r.goldstein_scale == 7.0 and r.num_articles == 12
    assert (r.is_conflict, r.is_material, r.is_dyadic, r.is_cross_border) == (False, True, True, True)
    assert r.tone_category == "neutral"
    assert (r.action_geo_country_fips, r.action_geo_country_name, r.action_geo_country_iso3) == ("CH", "China", "CHN")
    assert r.actor1_geo_country_iso3 == "USA" and r.actor1_geo_lat == 38.8951
    assert r.actor2_geo_type is None and r.actor2_geo_fullname is None     # Geo_Type 0 -> no location
    assert (r.source_domain, r.registered_domain) == ("brandonsun.com", "brandonsun.com")
    assert r.dq_flags == []
    assert r._source_file == "20260101000000.export.CSV" and r._line_no == 1


@pytest.mark.parametrize("overrides,reason", [
    ({"GlobalEventID": "12a"}, "E02_bad_global_event_id"),
    ({"Day": "20251350"}, "E03_bad_event_date"),
    ({"DATEADDED": "2026"}, "E04_bad_dateadded"),
    ({"QuadClass": "5"}, "E05_bad_quad_class"),
    ({"EventCode": "0941"}, "E06_bad_event_code"),                       # 0941 doesn't start with base 084
    ({"GoldsteinScale": "11"}, "E07_value_out_of_range"),
    ({"AvgTone": "abc"}, "E07_value_out_of_range"),
])
def test_hard_rules_go_to_quarantine(spark, refs, overrides, reason):
    b = bronze(spark, line(**overrides))
    assert silver_events(b, refs).count() == 0
    (q,) = quarantine(b).collect()
    assert reason in q.reasons
    assert q.GlobalEventID == overrides.get("GlobalEventID", VALID["GlobalEventID"])   # Bronze row kept as is


def test_unparsed_bronze_row_is_quarantined_with_e01_only(spark, refs):
    (q,) = quarantine(bronze(spark, raw_values=[b"{not json"])).collect()
    assert q.reasons == ["E01_unparsed"] and q._raw_unparsed == "{not json"


def test_every_row_lands_in_exactly_one_place(spark, refs):
    b = bronze(spark, line(), line(GlobalEventID="2", QuadClass="9"), line(GlobalEventID="3"),
               raw_values=[b"garbage"])
    assert silver_events(b, refs).count() + quarantine(b).count() == 4


@pytest.mark.parametrize("overrides,flag", [
    ({"GoldsteinScale": "5.0"}, "goldstein_mismatch"),
    ({"QuadClass": "3"}, "quad_root_mismatch"),
    ({"EventCode": "0849"}, "unknown_event_code"),
    ({"Actor1CountryCode": "XXX"}, "unknown_actor_country"),
    ({"Actor1Type1Code": "ZZZ"}, "unknown_actor_type"),
    ({"ActionGeo_CountryCode": "QQ"}, "unknown_geo_country"),
    ({"NumSources": "20"}, "coverage_inconsistent"),
    ({"Day": "20260105"}, "event_date_future"),
    ({"Day": "20240101"}, "event_date_far_past"),
])
def test_soft_flags_keep_the_row(spark, refs, overrides, flag):
    (r,) = silver_events(bronze(spark, line(**overrides)), refs).collect()
    assert flag in r.dq_flags


def test_out_of_range_coordinates_are_nulled_and_flagged(spark, refs):
    (r,) = silver_events(bronze(spark, line(ActionGeo_Lat="95.0")), refs).collect()
    assert r.action_geo_lat is None and r.action_geo_lon is None and r.action_geo_country_fips == "CH"
    assert "geo_out_of_range" in r.dq_flags


def test_late_and_tone_and_domain(spark, refs):
    (r,) = silver_events(bronze(spark, line(Day="20251225", AvgTone="-4.2",
                                            SOURCEURL="https://news.bbc.co.uk/x")), refs).collect()
    assert r.report_lag_days == 7 and r.is_late is True
    assert r.tone_category == "negative" and r.registered_domain == "bbc.co.uk"


def test_duplicates_are_removed(spark, refs):
    b = bronze(spark, line(), line(), line(GlobalEventID="99"))
    assert sorted(r.global_event_id for r in silver_events(b, refs).collect()) == [99, 1281735147]


def test_event_locations_unpivot(spark, refs):
    rows = event_locations(silver_events(bronze(spark, line()), refs)).collect()
    assert sorted(r.role for r in rows) == ["action", "actor1"]            # actor2 has no location
    action = next(r for r in rows if r.role == "action")
    assert (action.country_iso3, action.geo_type, action.quad_class) == ("CHN", 4, 2)
