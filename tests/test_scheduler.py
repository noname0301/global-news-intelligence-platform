"""The producer's run loop with a fake Kafka producer: --until, the ledger, and the demo control and
status files (deployment/k8s/demo)."""
import json

import pytest

from ingestion import ingestion_scheduler as sched


class FakeProducer:
    def __init__(self, bootstrap):
        self.sent, self.failed, self.delivered = [], 0, 0

    def send(self, topic, key, value):
        self.sent.append((topic, value["batch_ts"]))

    def wait(self, seconds):
        pass

    def flush(self, timeout=120.0):
        return 0

    def reset_counters(self):
        pass


@pytest.fixture
def source(tmp_path, monkeypatch):
    """Three GDELT batches (one English file each, two events per file)."""
    raw = tmp_path / "raw"
    raw.mkdir()
    for i, ts in enumerate(["20260101000000", "20260101001500", "20260101003000"]):
        lines = []
        for j in range(2):
            fields = [""] * 61
            fields[0], fields[59] = str(1000 + 10 * i + j), ts
            lines.append("\t".join(fields))
        (raw / f"{ts}.export.CSV").write_text("\n".join(lines) + "\n", encoding="utf-8")
    producers = []
    monkeypatch.setattr(sched, "GdeltProducer", lambda b: producers.append(FakeProducer(b)) or producers[-1])
    return raw, producers


def test_until_and_ledger_split_history_from_new_data(source, tmp_path):
    raw, producers = source
    ledger = tmp_path / "ledger.jsonl"
    assert sched.run(raw, "x", ledger, None, False, None, until=sched.parse_until("2026-01-01T00:30")) == 0
    assert {ts for _, ts in producers[-1].sent} == {"20260101000000", "20260101001500"}
    # the later run publishes only what the ledger does not have yet: the new batch
    status = tmp_path / "status.json"
    assert sched.run(raw, "x", ledger, None, False, None, status=status) == 0
    assert {ts for _, ts in producers[-1].sent} == {"20260101003000"}
    s = json.loads(status.read_text())
    assert (s["state"], s["files_total"], s["files_done"], s["published"]) == ("done", 1, 1, 2)
    assert s["batch_ts"] == "20260101003000"


def test_control_file_sets_the_speed(source, tmp_path):
    raw, producers = source
    control, status = tmp_path / "control.json", tmp_path / "status.json"
    control.write_text(json.dumps({"speed": 3600, "paused": False}))
    sched.run(raw, "x", tmp_path / "l.jsonl", None, False, None, control=control, status=status)
    assert json.loads(status.read_text())["speed"] == 3600
    assert len(producers[-1].sent) == 6


@pytest.mark.parametrize("value,expected", [("2026-01-10T00:00", "20260110000000"),
                                            ("20260110000000", "20260110000000")])
def test_parse_until(value, expected):
    assert sched.parse_until(value) == expected
