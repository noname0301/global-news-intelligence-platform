"""Build the GNIP Grafana dashboard (deployment/k8s/monitoring/gnip-dashboard.json), loaded by Grafana's
dashboard sidecar from a ConfigMap (kustomization.yaml in this folder). Code is the source of truth,
as for the Superset bundle: edit here, run it, re-apply with scripts/k8s_monitoring.ps1.

    python deployment/k8s/monitoring/build_dashboard.py

Rows: streaming pipeline (our metrics, streaming/common.py), resources (cAdvisor, kube-state-metrics,
node-exporter), storage and serving (node disk, MinIO, ClickHouse), data quality (ClickHouse G6).
Grafana's time range is wall-clock time; GDELT time (replayed data) appears only as values
(the watermark panel) and in the data-quality table, which covers all loaded data.
"""
from __future__ import annotations

import json
from pathlib import Path

PROM = {"type": "prometheus", "uid": "prometheus"}           # provisioned by kube-prometheus-stack
CH = {"type": "grafana-clickhouse-datasource", "uid": "gnip-clickhouse"}   # values.yaml
_next_id = iter(range(1, 1000))


def prom(expr: str, legend: str = "") -> dict:
    return {"datasource": PROM, "expr": expr, "legendFormat": legend, "refId": "A"}


def panel(title: str, kind: str, targets: list[dict], x: int, y: int, w: int = 8, h: int = 8,
          unit: str = "short", desc: str = "", thresholds: list[tuple[str, float | None]] | None = None,
          options: dict | None = None, datasource: dict = PROM, decimals: int | None = None) -> dict:
    for i, t in enumerate(targets):
        t["refId"] = chr(ord("A") + i)
    steps = [{"color": c, "value": v} for c, v in (thresholds or [("green", None)])]
    return {"id": next(_next_id), "type": kind, "title": title, "description": desc, "datasource": datasource,
            "gridPos": {"x": x, "y": y, "w": w, "h": h}, "targets": targets,
            "fieldConfig": {"defaults": {"unit": unit, "thresholds": {"mode": "absolute", "steps": steps},
                                         **({"decimals": decimals} if decimals is not None else {})},
                            "overrides": []},
            "options": options or {"legend": {"displayMode": "list", "placement": "bottom"},
                                   "tooltip": {"mode": "multi"}}}


def row(title: str, y: int) -> dict:
    return {"id": next(_next_id), "type": "row", "title": title, "collapsed": False,
            "gridPos": {"x": 0, "y": y, "w": 24, "h": 1}, "panels": []}


def ch_sql(sql: str) -> dict:
    return {"datasource": CH, "editorType": "sql", "format": 1, "queryType": "table", "rawSql": sql, "refId": "A"}


# cAdvisor under Minikube's Docker runtime reports per pod (no container label): aggregate by pod.
NS = 'namespace="gnip"'
panels = [
    row("Streaming pipeline (Bronze, Silver, Gold)", 0),
    panel("Rows read per second", "timeseries",
          [prom("sum by (query) (rate(gnip_streaming_input_rows_total[2m]))", "{{query}}")], 0, 1,
          desc="Rows each streaming query reads, from its progress events."),
    panel("Seconds since last progress", "timeseries",
          [prom("time() - gnip_streaming_last_event_timestamp_seconds", "{{query}}")], 8, 1, unit="s",
          desc="Spark reports progress on every trigger, also when idle. A rising line means a stuck "
               "micro-batch (red above 600 s).",
          thresholds=[("green", None), ("orange", 120), ("red", 600)]),
    panel("Micro-batch duration", "timeseries",
          [prom("gnip_streaming_batch_duration_seconds", "{{query}}")], 16, 1, unit="s"),
    panel("Kafka backlog (offsets behind, Bronze)", "timeseries",
          [prom("gnip_kafka_offsets_behind_latest", "{{query}}")], 0, 9,
          desc="Messages in Kafka that Bronze has not read yet (largest partition)."),
    panel("State store rows", "timeseries",
          [prom("gnip_streaming_state_rows", "{{query}}")], 8, 9,
          desc="Silver: event IDs remembered for deduplication. Gold: open windows."),
    panel("Rows dropped by the watermark (per 15 min)", "timeseries",
          [prom("sum by (query) (increase(gnip_streaming_dropped_by_watermark_total[15m]))", "{{query}}")], 16, 9,
          desc="Late rows a windowed query ignored. Expected for G4 (event-date watermarks); elsewhere a "
               "warning sign (e.g. a split Silver snapshot)."),
    panel("Watermark per query (GDELT time)", "timeseries",
          [prom("gnip_streaming_watermark_timestamp_seconds * 1000", "{{query}}")], 0, 17, w=24, h=7,
          unit="dateTimeAsIso",
          desc="How far each windowed query has got in GDELT time. Gold behind Silver = backlog between layers."),

    row("Resources", 24),
    panel("Memory per pod (share of its limit)", "timeseries",
          [prom(f"max by (pod) (container_memory_working_set_bytes{{{NS}}}) / "
                f"sum by (pod) (kube_pod_container_resource_limits{{namespace=\"gnip\", resource=\"memory\"}})", "{{pod}}")],
          0, 25, unit="percentunit", thresholds=[("green", None), ("orange", 0.8), ("red", 0.95)],
          desc="Above ~95% the kernel kills the container (OOMKilled)."),
    panel("CPU per pod (cores)", "timeseries",
          [prom(f"max by (pod) (rate(container_cpu_usage_seconds_total{{{NS}}}[2m]))", "{{pod}}")], 8, 25),
    # Whole numbers: the counter's rise within the hour (increase() extrapolates to the window's edges and
    # shows 1.05 for one restart). Current pods only: "and kube_pod_info" drops pods that were replaced.
    panel("Restarts in the last hour and OOM kills (current pods)", "bargauge",
          [prom('sum by (pod) (max_over_time(kube_pod_container_status_restarts_total{namespace="gnip"}[1h]) '
                '- min_over_time(kube_pod_container_status_restarts_total{namespace="gnip"}[1h])) > 0 '
                'and on (pod) kube_pod_info{namespace="gnip"}', "{{pod}} restarts"),
           prom('sum by (pod) (kube_pod_container_status_last_terminated_reason{namespace="gnip", reason="OOMKilled"}) > 0 '
                'and on (pod) kube_pod_info{namespace="gnip"}', "{{pod}} last exit OOMKilled")],
          16, 25, thresholds=[("green", None), ("red", 1)],
          options={"orientation": "horizontal", "displayMode": "basic", "reduceOptions": {"calcs": ["lastNotNull"]}},
          decimals=0,
          desc="Restarts of each existing pod within the last hour (a planned Minikube restart counts as 1), "
               "and pods whose last exit was an out-of-memory kill. Replaced pods are not listed."),
    panel("Node memory pressure (share of time stalled)", "timeseries",
          [prom("rate(node_pressure_memory_stalled_seconds_total[2m])", "all tasks stalled (full)"),
           prom("rate(node_pressure_memory_waiting_seconds_total[2m])", "some tasks waiting")],
          0, 33, w=12, unit="percentunit", thresholds=[("green", None), ("orange", 0.1), ("red", 0.3)],
          desc="Linux pressure stall information. At 16 GB the node was stalled ~44% of the time."),
    panel("Node memory", "timeseries",
          [prom("node_memory_MemTotal_bytes - node_memory_MemAvailable_bytes", "used"),
           prom("node_memory_MemTotal_bytes", "total")], 12, 33, w=12, unit="bytes"),

    row("Storage and serving", 41),
    panel("Node disk usage", "timeseries",
          [prom('1 - node_filesystem_avail_bytes{fstype=~"ext4|xfs"} / node_filesystem_size_bytes{fstype=~"ext4|xfs"}', "{{mountpoint}}")],
          0, 42, unit="percentunit", thresholds=[("green", None), ("orange", 0.7), ("red", 0.8)],
          desc="Persistent volumes (Kafka, MinIO, ClickHouse) live on the node's disk."),
    panel("MinIO: lakehouse size and objects", "timeseries",
          [prom("max(minio_cluster_usage_total_bytes)", "bytes"), prom("max(minio_cluster_usage_object_total)", "objects")],
          8, 42, unit="short",
          options={"legend": {"displayMode": "list", "placement": "bottom"}, "tooltip": {"mode": "multi"}}),
    panel("ClickHouse: inserted rows/s and failed queries", "timeseries",
          [prom("sum(rate(ClickHouseProfileEvents_InsertedRows[2m]))", "inserted rows/s"),
           prom("sum(rate(ClickHouseProfileEvents_FailedQuery[5m]))", "failed queries/s")], 16, 42),

    row("Data quality (G6, all loaded data, from ClickHouse) and collection", 50),
    panel("Valid vs quarantined rows, soft flags", "table",
          [ch_sql("SELECT category, if(code = '', '-', code) AS code, sum(rows) AS rows "
                  "FROM gnip.v_data_quality_15m GROUP BY category, code ORDER BY category, rows DESC")],
          0, 51, w=12, h=9, datasource=CH, options={"showHeader": True},
          desc="valid / quarantined rows per category; 'reason' = hard rule (quarantine), 'flag' = soft flag."),
    panel("Scrape targets up", "stat",
          [prom('sum by (job_name) (up{namespace="gnip", job_name!=""}) or sum by (service) (up{namespace="gnip", service!=""})', "{{job_name}}{{service}}")],
          12, 51, w=12, h=9, thresholds=[("red", None), ("green", 1)],
          options={"reduceOptions": {"calcs": ["lastNotNull"]}, "colorMode": "background", "textMode": "value_and_name"},
          desc="1 = Prometheus is collecting from it (Spark drivers, MinIO, ClickHouse). Red = not being measured."),
]

dashboard = {
    "uid": "gnip-pipeline", "title": "GNIP pipeline (Kubernetes)", "tags": ["gnip"], "timezone": "browser",
    "schemaVersion": 39, "version": 1, "refresh": "30s", "time": {"from": "now-6h", "to": "now"},
    "panels": panels, "templating": {"list": []}, "annotations": {"list": []},
}

if __name__ == "__main__":
    out = Path(__file__).with_name("gnip-dashboard.json")
    out.write_text(json.dumps(dashboard, indent=2) + "\n", encoding="utf-8")
    print(f"dashboard written: {out} ({sum(p['type'] != 'row' for p in panels)} panels)")
