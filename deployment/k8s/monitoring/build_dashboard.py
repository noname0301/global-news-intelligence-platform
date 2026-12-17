"""Build the GNIP Grafana dashboard (deployment/k8s/monitoring/gnip-dashboard.json), loaded by Grafana's
dashboard sidecar from a ConfigMap (kustomization.yaml in this folder). Code is the source of truth,
as for the Superset bundle: edit here, run it, re-apply with scripts/k8s_monitoring.ps1.

    python deployment/k8s/monitoring/build_dashboard.py

Design: one row per question an operator asks, read top to bottom; numbers are coloured
green / orange / red, so the state is visible without reading charts:
  1. Is the pipeline healthy right now?   (stats)
  2. Is data flowing?                     (one chart, one line per layer)
  3. Are we running out of resources?     (memory per pod as sorted bars; node gauges)
  4. What has been processed?             (stats, including data quality from ClickHouse)
Detail metrics (per-query batch duration, state rows, watermarks, CPU) stay in Prometheus for
debugging; they are not on the dashboard. Time axis: wall-clock time (operations), not GDELT time.
"""
from __future__ import annotations

import json
from pathlib import Path

PROM = {"type": "prometheus", "uid": "prometheus"}                          # provisioned by the chart
CH = {"type": "grafana-clickhouse-datasource", "uid": "gnip-clickhouse"}   # values.yaml
_ids = iter(range(1, 1000))
GREEN, ORANGE, RED, BLUE = "green", "orange", "red", "blue"


def prom(expr: str, legend: str = "", instant: bool = False) -> dict:
    """instant=True: the value now only. A range query keeps every series seen in the time range,
    so a per-pod panel would also list pods deleted since (each restart or rollout is a new pod name)."""
    return {"datasource": PROM, "expr": expr, "legendFormat": legend, "instant": instant, "range": not instant}


def ch(sql: str) -> dict:
    return {"datasource": CH, "editorType": "sql", "format": 1, "queryType": "table", "rawSql": sql}


def _panel(kind, title, targets, pos, desc, unit, steps, options, datasource, decimals, extra=None):
    for i, t in enumerate(targets):
        t["refId"] = chr(ord("A") + i)
    defaults = {"unit": unit, "thresholds": {"mode": "absolute",
                                             "steps": [{"color": c, "value": v} for c, v in steps]},
                "color": {"mode": "thresholds"}}
    if decimals is not None:
        defaults["decimals"] = decimals
    defaults.update(extra or {})
    x, y, w, h = pos
    return {"id": next(_ids), "type": kind, "title": title, "description": desc, "datasource": datasource,
            "gridPos": {"x": x, "y": y, "w": w, "h": h}, "targets": targets,
            "fieldConfig": {"defaults": defaults, "overrides": []}, "options": options}


def stat(title, targets, pos, desc, unit="short", steps=((GREEN, None),), decimals=0, datasource=PROM):
    """A big coloured number (or one per series, side by side)."""
    many = len(targets) > 1 or "{{" in targets[0].get("legendFormat", "")
    return _panel("stat", title, targets, pos, desc, unit, steps,
                  {"reduceOptions": {"calcs": ["lastNotNull"], "fields": "", "values": False},
                   "colorMode": "background", "graphMode": "none", "justifyMode": "center",
                   "textMode": "value_and_name" if many else "value", "orientation": "vertical"},
                  datasource, decimals)


def gauge(title, targets, pos, desc, steps):
    return _panel("gauge", title, targets, pos, desc, "percentunit", steps,
                  {"reduceOptions": {"calcs": ["lastNotNull"]}, "showThresholdMarkers": True,
                   "showThresholdLabels": False}, PROM, 0, {"min": 0, "max": 1})


def bars(title, targets, pos, desc, steps):
    return _panel("bargauge", title, targets, pos, desc, "percentunit", steps,
                  {"orientation": "horizontal", "displayMode": "gradient", "valueMode": "color",
                   "reduceOptions": {"calcs": ["lastNotNull"]}, "showUnfilled": True,
                   "namePlacement": "left", "sizing": "auto"}, PROM, 0, {"min": 0, "max": 1})


def timeseries(title, targets, pos, desc, unit="short"):
    return _panel("timeseries", title, targets, pos, desc, unit, ((GREEN, None),),
                  {"legend": {"displayMode": "list", "placement": "right"}, "tooltip": {"mode": "multi"}},
                  PROM, 0, {"color": {"mode": "palette-classic"},
                            "custom": {"lineWidth": 2, "fillOpacity": 10, "showPoints": "never"}})


def row(title, y):
    return {"id": next(_ids), "type": "row", "title": title, "collapsed": False,
            "gridPos": {"x": 0, "y": y, "w": 24, "h": 1}, "panels": []}


def text(markdown, pos):
    x, y, w, h = pos
    return {"id": next(_ids), "type": "text", "title": "", "gridPos": {"x": x, "y": y, "w": w, "h": h},
            "options": {"mode": "markdown", "content": markdown}}


CURRENT = 'and on (pod) kube_pod_info{namespace="gnip"}'   # pods that exist now (replaced pods drop out)
RESTARTS = 'kube_pod_container_status_restarts_total{namespace="gnip"}'

panels = [
    text("**Green = fine, orange = watch, red = act.** Each row answers one question, top to bottom. "
         "Times are wall-clock (when it happened in the cluster), not GDELT time. "
         "Hover a panel title for what it measures.", (0, 0, 24, 2)),

    row("1. Is the pipeline healthy right now?", 2),
    stat("Seconds since last progress",
         [prom("max by (job_name) (time() - gnip_streaming_last_event_timestamp_seconds)", "{{job_name}}")],
         (0, 3, 9, 5), "Per streaming job. Spark reports progress on every trigger (about every 10 s), also when "
         "idle, so a growing number means a micro-batch is stuck.",
         unit="s", steps=((GREEN, None), (ORANGE, 120), (RED, 600))),
    stat("Kafka backlog",
         [prom("max(gnip_kafka_offsets_behind_latest) or vector(0)")],
         (9, 3, 3, 5), "Messages in Kafka that Bronze has not read yet. High during a replay; should return to 0.",
         steps=((GREEN, None), (ORANGE, 100000), (RED, 1000000))),
    stat("Restarts (last hour)",
         [prom(f"sum((max_over_time({RESTARTS}[1h]) - min_over_time({RESTARTS}[1h])) {CURRENT}) or vector(0)")],
         (12, 3, 3, 5), "Container restarts of the current GNIP pods within the last hour (a planned Minikube "
         "restart counts once per pod).", steps=((GREEN, None), (ORANGE, 1), (RED, 5))),
    stat("Out-of-memory kills",
         [prom('count(kube_pod_container_status_last_terminated_reason{namespace="gnip", reason="OOMKilled"} == 1 '
               f'{CURRENT}) or vector(0)')],
         (15, 3, 3, 5), "Current pods whose last exit was an out-of-memory kill. Should be 0.",
         steps=((GREEN, None), (RED, 1))),
    stat("Late rows dropped (last hour)",
         [prom('round(sum(increase(gnip_streaming_dropped_by_watermark_total{query!~"gold_daily_wm_.*"}[1h]))) or vector(0)')],
         (18, 3, 3, 5), "Rows a windowed query ignored as late. Excludes G4, which drops late reports by design "
         "(the late-data comparison). Anything above 0 elsewhere is a warning (see report lesson 11).",
         steps=((GREEN, None), (ORANGE, 1))),
    stat("Components not measured",
         [prom('count(up{namespace="gnip"} == 0) or vector(0)')],
         (21, 3, 3, 5), "Scrape targets that do not answer: Spark drivers, MinIO, ClickHouse, Polaris. Should be 0.",
         steps=((GREEN, None), (RED, 1))),

    row("2. Is data flowing?", 8),
    timeseries("Rows per second, per layer",
               [prom('sum(rate(gnip_streaming_input_rows_total{query="bronze_events"}[2m])) or vector(0)', "Bronze"),
                prom('sum(rate(gnip_streaming_input_rows_total{query="silver_events"}[2m])) or vector(0)', "Silver"),
                prom('sum(rate(gnip_streaming_input_rows_total{query="gold_events_15m"}[2m])) or vector(0)', "Gold")],
               (0, 9, 24, 8), "Rows read by each layer (one representative query per layer). During a replay the "
               "three lines rise and fall one after another; a line that stays high while the next one is flat "
               "means the next layer is not keeping up."),

    row("3. Are we running out of resources?", 17),
    bars("Memory per pod (share of its limit)",
         [prom('topk(10, (max by (pod) (container_memory_working_set_bytes{namespace="gnip"}) / '
               'sum by (pod) (kube_pod_container_resource_limits{namespace="gnip", resource="memory"})) '
               f'{CURRENT})', "{{pod}}", instant=True)],
         (0, 18, 14, 10), "The 10 fullest pods right now (pods that exist; earlier pods are not shown). "
         "At 100% the kernel kills the container (out-of-memory).",
         steps=((GREEN, None), (ORANGE, 0.8), (RED, 0.95))),
    gauge("Node memory used",
          [prom("1 - node_memory_MemAvailable_bytes / node_memory_MemTotal_bytes")],
          (14, 18, 5, 5), "Memory used on the Minikube node.", steps=((GREEN, None), (ORANGE, 0.8), (RED, 0.9))),
    gauge("Node disk used",
          [prom('max(1 - node_filesystem_avail_bytes{fstype=~"ext4|xfs"} / node_filesystem_size_bytes{fstype=~"ext4|xfs"})')],
          (19, 18, 5, 5), "Fullest disk of the node; the persistent volumes (Kafka, MinIO, ClickHouse) live there.",
          steps=((GREEN, None), (ORANGE, 0.7), (RED, 0.8))),
    gauge("Memory pressure",
          [prom("rate(node_pressure_memory_stalled_seconds_total[5m])")],
          (14, 23, 10, 5), "Share of time all tasks on the node were stalled waiting for memory. Near 0 is "
          "healthy; at 16 GB of memory it reached about 44%.", steps=((GREEN, None), (ORANGE, 0.05), (RED, 0.2))),

    row("4. What has been processed? (all loaded data)", 28),
    stat("Events validated",
         [ch("SELECT sumIf(rows, category = 'valid') AS events FROM gnip.v_data_quality_15m")],
         (0, 29, 6, 5), "Events that passed Silver's hard rules, in closed 15-minute windows (G6, from ClickHouse); "
         "the newest windows are counted once they close.",
         steps=((BLUE, None),), datasource=CH),
    stat("Quarantine share",
         [ch("SELECT sumIf(rows, category = 'quarantined') / nullIf(sumIf(rows, category IN ('valid', 'quarantined')), 0) "
             "AS share FROM gnip.v_data_quality_15m")],
         (6, 29, 6, 5), "Share of events Silver rejected (hard rules). Should be near 0.",
         unit="percentunit", steps=((GREEN, None), (ORANGE, 0.001), (RED, 0.01)), decimals=2, datasource=CH),
    stat("Lakehouse size (MinIO)",
         [prom("max(minio_cluster_usage_total_bytes)")],
         (12, 29, 6, 5), "Data, metadata and checkpoints of the Iceberg lakehouse.",
         unit="bytes", steps=((BLUE, None),), decimals=1),
    stat("ClickHouse failed queries (last hour)",
         [prom("round(sum(increase(ClickHouseProfileEvents_FailedQuery[1h]))) or vector(0)")],
         (18, 29, 6, 5), "Inserts from Gold and dashboard queries that ClickHouse rejected.",
         steps=((GREEN, None), (ORANGE, 1), (RED, 10))),
]

dashboard = {
    "uid": "gnip-pipeline", "title": "GNIP pipeline (Kubernetes)", "tags": ["gnip"], "timezone": "browser",
    "schemaVersion": 39, "version": 2, "refresh": "30s", "time": {"from": "now-3h", "to": "now"},
    "panels": panels, "templating": {"list": []}, "annotations": {"list": []},
}

if __name__ == "__main__":
    out = Path(__file__).with_name("gnip-dashboard.json")
    out.write_text(json.dumps(dashboard, indent=2) + "\n", encoding="utf-8")
    shown = [p for p in panels if p["type"] not in ("row", "text")]
    print(f"dashboard written: {out} ({len(shown)} panels)")
