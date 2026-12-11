"""A2 (MLlib conflict classifier) tests (Spark image): features without label leakage, the time
split, the domain buckets, and a real fit + evaluation on sample events."""
from datetime import datetime

import pytest

pytest.importorskip("pyspark")

from analytics.a2_conflict_classifier import (CATEGORICAL, NONE, NUMERIC, build_pipeline,  # noqa: E402
                                              evaluate, model_input, time_split, top_domains, with_domain)
from sample_rows import FIGHT, bronze, line  # noqa: E402
from streaming.silver_pipeline import silver_events  # noqa: E402

LEAKS = {"event_code", "event_base_code", "event_root_code", "quad_class", "is_material", "goldstein_scale",
         "event_label", "event_root_label", "quad_class_label", "is_conflict"}


def sample(spark, refs, n=40):
    """n events over 4 GDELT batches; every third one a fight (conflict); two news domains."""
    lines = []
    for i in range(n):
        batch = f"2026010100{(i % 4) * 15:02d}00"
        extra = FIGHT if i % 3 == 0 else {}
        url = "https://www.bbc.co.uk/a" if i % 2 else "https://news.example.com/b"
        lines.append(line(GlobalEventID=str(1000 + i), DATEADDED=batch, SOURCEURL=url, **extra))
    return silver_events(bronze(spark, *lines), refs)


def test_features_have_no_leakage():
    assert not LEAKS & set(CATEGORICAL + NUMERIC)


def test_model_input_label_and_missing_values(spark, refs):
    events = silver_events(bronze(spark, line(GlobalEventID="1", **FIGHT),
                                  line(GlobalEventID="2", Actor2Code="", Actor2Name="", Actor2CountryCode="")), refs)
    rows = {r.label: r for r in model_input(events).collect()}
    assert set(rows) == {0.0, 1.0}                                   # fight = conflict, the other not
    assert rows[0.0].actor2_country_iso3 == NONE                     # missing actor -> "none", not null
    assert rows[1.0].source_set == "english" and rows[1.0].registered_domain == "brandonsun.com"


def test_time_split_keeps_test_data_later(spark, refs):
    data = model_input(sample(spark, refs))
    train, test, test_from = time_split(data, test_fraction=0.25)
    assert test_from == datetime(2026, 1, 1, 0, 45)                  # the last of 4 batches
    assert train.count() + test.count() == 40 and test.count() == 10
    assert train.agg({"dateadded_ts": "max"}).first()[0] < test_from


def test_top_domains_and_other(spark, refs):
    data = model_input(sample(spark, refs))
    assert top_domains(data, n=1) == ["bbc.co.uk"]                      # 20 each: a tie is broken by name
    domains = {r.domain for r in with_domain(data, ["bbc.co.uk"]).collect()}
    assert domains == {"bbc.co.uk", "other"}


def test_pipeline_fits_and_evaluates(spark, refs):
    data = model_input(sample(spark, refs))
    train, test, _ = time_split(data, test_fraction=0.25)
    domains = top_domains(train)
    model = build_pipeline().fit(with_domain(train, domains))
    m = evaluate(model.transform(with_domain(test, domains)))
    assert set(m) == {"conflict_share_test", "baseline_accuracy", "accuracy", "auc", "precision", "recall", "f1"}
    assert all(0.0 <= v <= 1.0 for v in m.values())
    assert m["baseline_accuracy"] == max(m["conflict_share_test"], 1 - m["conflict_share_test"])
