"""StreamingMetrics: the Prometheus metrics fed from streaming progress events (streaming/common.py)."""
import time

import pytest

prometheus_client = pytest.importorskip("prometheus_client")

from streaming.common import StreamingMetrics  # noqa: E402


@pytest.fixture(scope="module")
def metrics():
    return StreamingMetrics(0)   # port 0: any free port (metrics register once per process)


def value(name, query):
    return prometheus_client.REGISTRY.get_sample_value(name, {"query": query})


def test_batch_with_data_updates_counters_and_gauges(metrics):
    before = time.time()
    metrics.update({
        "name": "silver_events", "numInputRows": 1200, "processedRowsPerSecond": 600.0,
        "durationMs": {"triggerExecution": 2000},
        "eventTime": {"watermark": "2026-01-01T00:30:00.000Z"},
        "stateOperators": [{"numRowsTotal": 5000, "numRowsDroppedByWatermark": 3}],
        "sink": {"numOutputRows": 1100},
    })
    metrics.update({"name": "silver_events", "numInputRows": 800, "durationMs": {"triggerExecution": 1000},
                    "sink": {"numOutputRows": -1}})   # -1: the sink does not report output rows
    assert value("gnip_streaming_input_rows_total", "silver_events") == 2000
    assert value("gnip_streaming_batches_total", "silver_events") == 2
    assert value("gnip_streaming_output_rows_total", "silver_events") == 1100
    assert value("gnip_streaming_batch_duration_seconds", "silver_events") == 1.0     # the last batch
    assert value("gnip_streaming_state_rows", "silver_events") == 5000
    assert value("gnip_streaming_dropped_by_watermark_total", "silver_events") == 3
    assert value("gnip_streaming_watermark_timestamp_seconds", "silver_events") == 1767227400.0
    assert value("gnip_streaming_last_event_timestamp_seconds", "silver_events") >= before


def test_empty_batch_is_a_heartbeat_only(metrics):
    metrics.update({"name": "gold_events_15m", "numInputRows": 0})
    assert value("gnip_streaming_batches_total", "gold_events_15m") in (None, 0)
    assert value("gnip_streaming_last_event_timestamp_seconds", "gold_events_15m") > 0


def test_kafka_backlog_from_the_source_metrics(metrics):
    metrics.update({"name": "bronze_events", "numInputRows": 10,
                    "sources": [{"description": "KafkaV2[Subscribe[gdelt.events.raw]]",
                                 "metrics": {"maxOffsetsBehindLatest": "4200", "avgOffsetsBehindLatest": "700.0"}}]})
    assert value("gnip_kafka_offsets_behind_latest", "bronze_events") == 4200
