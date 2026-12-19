"""Build the Superset import bundle (ZIP) for the GNIP dashboards: database, datasets, charts,
dashboards (the live overview and the analytics dashboard). Run by superset/bootstrap.sh inside the Superset container, then imported with
superset/import_assets.py (overwrite). Re-importing updates the same objects (stable UUIDs), so this file is
the source of truth for the dashboard: change it here, not only in the UI.

    python build_bundle.py OUT.zip        (needs CLICKHOUSE_SUPERSET_PASSWORD in the environment)

Superset reads the bundle files as YAML; they are written as JSON, which YAML parsers accept.
Metric names never equal a column name: ClickHouse aliases are visible in the whole query, so a
metric "events" = SUM(events) would turn SUM(conflict_events)/SUM(events) into a nested aggregate
(ILLEGAL_AGGREGATION, code 184). A check in build() enforces this.
Metrics are defined on the datasets as ratios of sums (e.g. SUM(conflict_events)/SUM(events)),
so they stay correct at any time grain or filter; averaging the per-window ratios would not be.
"""
from __future__ import annotations

import json
import os
import sys
import uuid
import zipfile

NS = uuid.UUID("6f1f6f1e-6a1b-4c55-9d5e-0b4b8f5b6a10")   # fixed namespace -> stable UUIDs


def uid(name: str) -> str:
    return str(uuid.uuid5(NS, name))


VERSION = "1.0.0"
DB_NAME = "GNIP ClickHouse"
DB_UUID = uid("database:clickhouse")

# ---------------------------------------------------------------------------
# Datasets: ClickHouse views from storage/clickhouse/schema.sql, the live ones wrapped in virtual
# datasets for the Period filter
# ---------------------------------------------------------------------------

def col(name: str, type_: str, dttm: bool = False, label: str | None = None) -> dict:
    return {"column_name": name, "verbose_name": label, "is_dttm": dttm, "is_active": True, "type": type_,
            "advanced_data_type": None, "groupby": True, "filterable": True, "expression": None,
            "description": None, "python_date_format": None, "extra": {}}


def metric(name: str, expr: str, label: str, fmt: str | None = None, desc: str | None = None) -> dict:
    return {"metric_name": name, "verbose_name": label, "metric_type": None, "expression": expr,
            "description": desc, "d3format": fmt, "currency": None, "extra": {}, "warning_text": None}


INT, FLOAT, STR, TS = "Int64", "Nullable(Float64)", "String", "DateTime('UTC')"

# Dashboard Period filter. GDELT data is replayed, so "last hour" means the last hour OF DATA: periods
# are counted back from the newest window end in G1, not from the wall clock. The window datasets are
# virtual datasets whose SQL reads the selected period with Jinja (filter_values(..., remove_filter=True))
# and keeps the windows that overlap it. No row is duplicated, so no selection (or "Clear all") is
# simply all data. The filter's options come from the small "periods" dataset. Needs
# ENABLE_TEMPLATE_PROCESSING (superset_config.py). The ClickHouse views stay one row per window.
PERIODS = [("Last hour", 1, 3600), ("Last 24 hours", 2, 86_400), ("Last week", 3, 7 * 86_400),
           ("Last month", 4, 30 * 86_400), ("Last year", 5, 365 * 86_400), ("All time", 6, 0)]
ALL_TIME = "All time"


def period_sql(view: str, select: str = "v.*", suffix: str = "") -> str:
    """SQL of a virtual dataset: the view, restricted to the windows overlapping the selected period.
    The selected value is only used as a key into a fixed map, never pasted into the SQL as is.
    select / suffix let a dataset aggregate the filtered rows (e.g. GROUP BY ... LIMIT)."""
    seconds = ", ".join(f"'{name}': {secs}" for name, _, secs in PERIODS)
    return (
        "{% set selected = filter_values('period', remove_filter=True) %}\n"
        f"{{% set seconds = {{{seconds}}} %}}\n"
        f"{{% set label = selected[0] if selected and selected[0] in seconds else '{ALL_TIME}' %}}\n"
        "WITH (SELECT max(window_end) FROM gnip.events_15m) AS latest\n"
        f"SELECT {select}, '{{{{ label }}}}' AS period\n"
        f"FROM gnip.{view} AS v\n"
        "{% if seconds[label] %}WHERE v.window_end > latest - {{ seconds[label] }}{% endif %}"
        + (f"\n{suffix}" if suffix else "")
    )


PERIODS_SQL = ("SELECT p.1 AS period, p.2 AS period_order FROM (SELECT arrayJoin(["
               + ", ".join(f"('{name}', {order})" for name, order, _ in PERIODS) + "]) AS p)")
PERIOD_COLUMNS = [col("period", STR, label="Period")]

DATASETS = {
    "periods": {   # options of the Period filter only; no chart uses it
        "table_name": "dashboard_periods",
        "sql": PERIODS_SQL,
        "main_dttm_col": None,
        "description": "The Period filter's options, in order.",
        "columns": [col("period", STR, label="Period"), col("period_order", "UInt8", label="Order")],
        "metrics": [metric("period_rank", "MIN(period_order)", "Period order")],
    },
    "events": {
        "table_name": "v_events_15m",
        "by_period": True,
        "main_dttm_col": "window_start",
        "description": "Gold G1: events per 15-minute window (DATEADDED) and action country. Update mode: "
                       "the newest windows are still filling (status 'provisional').",
        "columns": [
            col("window_start", TS, True, "Window start (UTC)"), col("window_end", TS, True),
            col("country_iso3", STR, label="Country (ISO3)"), col("country_name", STR, label="Country"),
            col("continent", STR, label="Continent"), col("status", STR, label="Window status"),
            *[col(c, INT) for c in ("events", "events_verbal_coop", "events_material_coop",
                                    "events_verbal_conflict", "events_material_conflict",
                                    "conflict_events")],
            *[col(c, FLOAT) for c in ("weighted_tone", "stability_index",
                                      "tone_x_articles", "goldstein_x_articles")],
            col("articles", "Nullable(Int64)"),
        ],
        "metrics": [
            metric("total_events", "SUM(events)", "Events", ",d"),
            metric("total_verbal_coop", "SUM(events_verbal_coop)", "Verbal cooperation", ",d"),
            metric("total_material_coop", "SUM(events_material_coop)", "Material cooperation", ",d"),
            metric("total_verbal_conflict", "SUM(events_verbal_conflict)", "Verbal conflict", ",d"),
            metric("total_material_conflict", "SUM(events_material_conflict)", "Material conflict", ",d"),
            metric("conflict_ratio", "SUM(conflict_events) / nullIf(SUM(events), 0)", "Conflict share",
                   ".1%", "Share of events in QuadClass 3-4 (verbal + material conflict)"),
            metric("tone_weighted", "SUM(tone_x_articles) / nullIf(SUM(articles), 0)",
                   "Article-weighted tone", ".2f", "Average tone weighted by number of articles"),
            metric("stability_weighted", "SUM(goldstein_x_articles) / nullIf(SUM(articles), 0)",
                   "Stability index", ".2f", "Goldstein scale weighted by number of articles (-10..10)"),
            metric("country_count", "uniqExactIf(country_iso3, country_iso3 != '')", "Countries", ",d"),
        ],
    },
    "dyads": {
        "table_name": "v_dyads_daily",
        "by_period": True,
        "main_dttm_col": "window_start",
        "description": "Gold G5: country -> country relations per publication day (directed, cross-border, "
                       "both actors with a known country).",
        "columns": [col("window_start", TS, True, "Day (UTC)"), col("window_end", TS, True),
                    col("actor1_iso3", STR, label="From (ISO3)"), col("actor2_iso3", STR, label="To (ISO3)"),
                    col("actor1_country", STR, label="From"), col("actor2_country", STR, label="To"),
                    col("pair", STR, label="Country pair"),
                    *[col(c, INT) for c in ("events", "conflict_events")],
                    col("articles", "Nullable(Int64)"),
                    col("tone_x_articles", FLOAT), col("goldstein_x_articles", FLOAT)],
        "metrics": [metric("pair_events", "SUM(events)", "Events", ",d"),
                    metric("pair_conflict_ratio", "SUM(conflict_events) / nullIf(SUM(events), 0)", "Conflict share", ".1%"),
                    metric("pair_tone_weighted", "SUM(tone_x_articles) / nullIf(SUM(articles), 0)",
                           "Article-weighted tone", ".2f"),
                    metric("pair_stability_weighted", "SUM(goldstein_x_articles) / nullIf(SUM(articles), 0)",
                           "Stability index", ".2f", "Goldstein scale weighted by articles (-10..10)")],
    },
    "relations": {   # for the graph: Superset's graph chart sends no ORDER BY, so the dataset keeps the top pairs
        "table_name": "v_dyads_daily",
        "dataset_name": "country_relations_top40",
        "by_period": True,
        "period_sql_args": {"select": "v.actor1_country, v.actor2_country, sum(v.events) AS events",
                            "suffix": "GROUP BY v.actor1_country, v.actor2_country\n"
                                      "ORDER BY events DESC, v.actor1_country, v.actor2_country LIMIT 40"},
        "main_dttm_col": None,
        "description": "Gold G5: the 40 country pairs with the most events in the selected period.",
        "columns": [col("actor1_country", STR, label="From"), col("actor2_country", STR, label="To"),
                    col("events", INT, label="Events")],
        "metrics": [metric("relation_events", "SUM(events)", "Events", ",d")],
    },
    "sliding": {
        "table_name": "v_events_hourly_sliding",
        "by_period": True,
        "main_dttm_col": "window_start",
        "description": "Gold G2: events per 1-hour window sliding every 15 minutes, by action country. "
                       "Windows overlap: compare windows, never sum them.",
        "columns": [col("window_start", TS, True, "Window start (UTC)"), col("window_end", TS, True),
                    col("country_iso3", STR, label="Country (ISO3)"), col("country_name", STR, label="Country"),
                    col("events", INT)],
        # one row per (window, country): SUM over a point = that window's value for the country/total
        "metrics": [metric("events_in_hour", "SUM(events)", "Events in the hour", ",d")],
    },
}

# ---------------------------------------------------------------------------
# Charts
# ---------------------------------------------------------------------------

KNOWN_COUNTRY = {"expressionType": "SQL", "sqlExpression": "country_iso3 != ''", "clause": "WHERE"}
# Leave out countries with few events, so a 2-of-3 country doesn't look like a hotspot.
MIN_EVENTS = {"expressionType": "SQL", "sqlExpression": "SUM(events) >= 20", "clause": "HAVING"}


def big_number(name: str, metric_name: str, fmt: str, subheader: str) -> dict:
    return {"name": name, "dataset": "events", "viz_type": "big_number_total", "params": {
        "metric": metric_name, "adhoc_filters": [], "time_range": "No filter", "y_axis_format": fmt,
        "header_font_size": 0.4, "subheader_font_size": 0.15, "subheader": subheader}}


def timeseries(name: str, dataset: str, viz: str, metrics: list[str], groupby: list[str] | None = None,
               filters: list[dict] | None = None, stack: bool = False, fmt: str = "SMART_NUMBER",
               series_limit: int = 0, grain: str = "PT15M") -> dict:
    return {"name": name, "dataset": dataset, "viz_type": viz, "params": {
        "x_axis": "window_start", "time_grain_sqla": grain, "time_range": "No filter",
        "metrics": metrics, "groupby": groupby or [], "adhoc_filters": filters or [],
        "series_limit": series_limit, "series_limit_metric": metrics[0] if series_limit else None,
        # 100,000 = Superset's maximum: "All time" over the ~16-month backfill is ~47k 15-minute windows,
        # and a smaller limit would drop the windows with the smallest values (rows are ordered by value).
        "order_desc": True, "row_limit": 100_000, "truncate_metric": True, "show_legend": True,
        "legendType": "scroll", "legendOrientation": "top", "rich_tooltip": True,
        "x_axis_time_format": "smart_date", "y_axis_format": fmt, "stack": "Stack" if stack else None,
        "only_total": True, "markerEnabled": False, "zoomable": True, "comparison_type": "values",
        "annotation_layers": [], "sort_series_type": "sum", "color_scheme": "supersetColors"}}


CHARTS = [
    big_number("Events", "total_events", ",d", "in the selected period, open windows included"),
    big_number("Conflict share", "conflict_ratio", ".1%", "verbal + material conflict"),
    big_number("Article-weighted tone", "tone_weighted", ".2f", "negative = hostile coverage"),
    big_number("Countries", "country_count", ",d", "with at least one located event"),
    # The world map formats its colour AND bubble values with one number format, so a % format
    # can't coexist with event-count bubbles ("19.6k%"). Map = conflict share only; event volume is
    # in the Events card and the Top countries table. Countries under 20 events are left out, so a
    # 2-of-3 country doesn't look like a hotspot.
    {"name": "Conflict share by country (countries with 20+ events)", "key": "Events by country",
     "dataset": "events", "viz_type": "world_map", "params": {
        "entity": "country_iso3", "country_fieldtype": "cca3", "metric": "conflict_ratio",
        "adhoc_filters": [KNOWN_COUNTRY, MIN_EVENTS],
        "time_range": "No filter", "row_limit": 10000, "show_bubbles": False, "color_by": "metric",
        "linear_color_scheme": "oranges", "y_axis_format": ".1%"}},
    {"name": "Top countries", "dataset": "events", "viz_type": "table", "params": {
        "query_mode": "aggregate", "groupby": ["country_name", "continent"],
        "metrics": ["total_events", "conflict_ratio", "tone_weighted", "stability_weighted"],
        "all_columns": [], "percent_metrics": [], "adhoc_filters": [KNOWN_COUNTRY],
        "timeseries_limit_metric": "total_events", "order_desc": True, "row_limit": 1000, "page_length": 25,
        "time_range": "No filter", "table_timestamp_format": "smart_date", "show_cell_bars": True,
        "color_pn": True, "include_search": True, "server_pagination": False}},
    timeseries("Events per 15 minutes by QuadClass", "events", "echarts_area",
               ["total_verbal_coop", "total_material_coop", "total_verbal_conflict", "total_material_conflict"], stack=True),
    # daily: at 15 minutes small continents swing between 0% and 100%, and hourly over 6 months
    # is ~4,000 points per line
    {**timeseries("Conflict share by continent (daily)", "events", "echarts_timeseries_line", ["conflict_ratio"],
                  groupby=["continent"], filters=[KNOWN_COUNTRY], fmt=".0%", grain="P1D"),   # every continent (no limit)
     "key": "Conflict share by continent"},
]

# Ordinal columns (a sequence number, not a measure): no cell bars in table charts.
NO_BAR_COLUMNS = {"step"}


def raw_table(name: str, dataset: str, columns: list[str], order: list[tuple[str, bool]],
              formats: dict[str, str], row_limit: int = 500, ts_format: str = "%Y-%m-%d") -> dict:
    """Table of rows as they are (no aggregation), e.g. a view that is already one row per item.
    Numeric columns get Superset's cell bars, except ordinal ones (NO_BAR_COLUMNS)."""
    config = {c: {"d3NumberFormat": f} for c, f in formats.items()}
    for c in NO_BAR_COLUMNS & set(columns):
        config.setdefault(c, {})["showCellBars"] = False
    return {"name": name, "dataset": dataset, "viz_type": "table", "params": {
        "query_mode": "raw", "all_columns": columns, "groupby": [], "metrics": [], "percent_metrics": [],
        "order_by_cols": [json.dumps([c, asc]) for c, asc in order], "adhoc_filters": [],
        "time_range": "No filter", "row_limit": row_limit, "server_pagination": False, "page_length": 10,
        "include_search": True, "table_timestamp_format": ts_format,
        "column_config": config}}


CHARTS += [
    {"name": "Top country pairs (who acts on whom)", "dataset": "dyads", "viz_type": "table", "params": {
        "query_mode": "aggregate", "groupby": ["actor1_country", "actor2_country"],
        "metrics": ["pair_events", "pair_conflict_ratio", "pair_tone_weighted", "pair_stability_weighted"],
        "all_columns": [], "percent_metrics": [], "adhoc_filters": [],
        "timeseries_limit_metric": "pair_events", "order_desc": True, "row_limit": 500, "page_length": 15,
        "time_range": "No filter", "show_cell_bars": True, "color_pn": True, "include_search": True,
        "server_pagination": False}},
    timeseries("Events per hour, top countries (1-hour window sliding every 15 min)", "sliding",
               "echarts_timeseries_line", ["events_in_hour"], groupby=["country_name"],
               filters=[KNOWN_COUNTRY], series_limit=8),
    # Sentiment: both measures are article-weighted means, recomputed from the additive helpers per hour.
    timeseries("Tone and stability over time (hourly, article-weighted)", "events", "echarts_timeseries_line",
               ["tone_weighted", "stability_weighted"], fmt=".2f", grain="PT1H"),
    # Sentiment by country: lowest weighted tone first; same 20-event minimum as the map. Vertical bars:
    # a horizontal bar chart draws categories bottom-up, which put the most negative country last.
    {"name": "Most negative countries (lowest article-weighted tone, 20+ events)", "dataset": "events",
     "viz_type": "echarts_timeseries_bar", "params": {
        "x_axis": "country_name", "metrics": ["tone_weighted"], "groupby": [],
        "adhoc_filters": [KNOWN_COUNTRY, MIN_EVENTS], "time_range": "No filter",
        # The SQL ORDER BY + LIMIT come from the sort metric and order_desc (default: descending, which
        # fetched the 15 MOST positive); x_axis_sort only orders the bars in the browser.
        "timeseries_limit_metric": "tone_weighted", "series_limit_metric": "tone_weighted", "order_desc": False,
        "x_axis_sort": "tone_weighted", "x_axis_sort_asc": True, "row_limit": 15,
        "orientation": "vertical", "xAxisLabelRotation": 45, "y_axis_format": ".2f", "show_legend": False,
        "show_value": True,
        "rich_tooltip": True, "color_scheme": "supersetColors", "annotation_layers": []}},
    # Relationships: directed graph of the strongest country pairs (arrow = actor 1 -> actor 2).
    {"name": "Country relations (strongest pairs, arrow = who acts on whom)", "dataset": "relations",
     "viz_type": "graph_chart", "params": {
        "source": "actor1_country", "target": "actor2_country", "metric": "relation_events",
        "adhoc_filters": [], "time_range": "No filter", "row_limit": 40,
        "layout": "force", "edgeSymbol": "none,arrow", "draggable": True, "roam": True,
        "selectedMode": "single", "showSymbolThreshold": 0, "repulsion": 1000, "gravity": 0.3,
        "edgeLength": 200, "friction": 0.2, "baseNodeSize": 20, "baseEdgeWidth": 3,
        "show_legend": False, "color_scheme": "supersetColors"}},
]

# ---------------------------------------------------------------------------
# Analytics dashboard (batch jobs A1 and A2). Separate from the main dashboard (Kappa rule 6); each
# table is empty until its job has run (`docker compose run --rm spark-analytics a1|a2`), then shows
# the latest run.
# ---------------------------------------------------------------------------

# CAMEO root codes, labels shortened from data/lookups/CAMEO.eventcodes.txt
ROOT_LABELS = {
    "01": "Make public statement", "02": "Appeal", "03": "Express intent to cooperate", "04": "Consult",
    "05": "Diplomatic cooperation", "06": "Material cooperation", "07": "Provide aid", "08": "Yield",
    "09": "Investigate", "10": "Demand", "11": "Disapprove", "12": "Reject", "13": "Threaten", "14": "Protest",
    "15": "Exhibit force posture", "16": "Reduce relations", "17": "Coerce", "18": "Assault", "19": "Fight",
    "20": "Unconventional mass violence",
}
# Only what the dashboard table shows (+ run_at for the time column, plan for ad-hoc exploring).
STUDY_COLUMNS = [col("run_at", "DateTime64(3, 'UTC')", True, "Run at (UTC)"), col("step", "UInt8", label="#"),
                 col("strategy", STR, label="Strategy"), col("description", STR, label="What it shows"),
                 col("join_operators", STR, label="Join operators"), col("shuffle_exchanges", "Int32", label="Shuffles"),
                 col("files_read", STR, label="Files read"), col("rows_out", INT, label="Rows out"),
                 col("seconds_min", "Float64", label="Seconds (best run)"), col("plan", STR, label="Executed plan")]
DATASETS.update({
    "a1_latest": {
        "table_name": "v_analytics_join_latest", "main_dttm_col": "run_at",
        "description": "A1 join / pruning / caching study, latest run (one row per experiment).",
        "columns": STUDY_COLUMNS, "metrics": [metric("a1_rows", "COUNT(*)", "Experiments", ",d")],
    },
    "a1_pivot": {
        "table_name": "v_analytics_pivot_latest", "main_dttm_col": "run_at",
        "description": "A1 pivot: events per country x CAMEO root code, latest run.",
        "columns": [col("run_at", "DateTime64(3, 'UTC')", True, "Run at (UTC)"),
                    col("country_iso3", STR, label="ISO3"), col("country_name", STR, label="Country"),
                    col("events", INT, label="Events"),
                    *[col(f"root_{c}", INT, label=f"{c} {l}") for c, l in ROOT_LABELS.items()]],
        "metrics": [metric("a1_countries", "COUNT(*)", "Countries", ",d")],
    },
    "a2_latest": {
        "table_name": "v_analytics_model_latest", "main_dttm_col": "run_at",
        "description": "A2 conflict classifier (MLlib), latest run: test metrics vs the always-'no conflict' baseline.",
        "columns": [col("run_at", "DateTime64(3, 'UTC')", True, "Run at (UTC)"), col("model", STR, label="Model"),
                    col("train_rows", INT, label="Training events"), col("test_rows", INT, label="Test events"),
                    col("test_from", "DateTime64(3, 'UTC')", True, "Test data from (GDELT time)"),
                    col("conflict_share_test", "Float64", label="Conflict share (test)"),
                    col("baseline_accuracy", "Float64", label="Baseline accuracy"),
                    col("accuracy", "Float64", label="Accuracy"), col("auc", "Float64", label="AUC"),
                    col("precision", "Float64", label="Precision (conflict)"),
                    col("recall", "Float64", label="Recall (conflict)"), col("f1", "Float64", label="F1 (conflict)"),
                    col("features", STR, label="Features")],
        "metrics": [metric("a2_runs", "COUNT(*)", "Models", ",d")],
    },
})

ANALYTICS_CHARTS = [
    raw_table("A1: join strategies, pruning and caching (latest run)", "a1_latest",
              ["step", "strategy", "description", "join_operators", "shuffle_exchanges", "files_read",
               "rows_out", "seconds_min"],
              [("step", True)], {"seconds_min": ".3f", "rows_out": ",d"}, row_limit=50),
    raw_table("A1: events by country and CAMEO root code (pivot, latest run)", "a1_pivot",
              ["country_name", "events", *[f"root_{c}" for c in ROOT_LABELS]],
              [("events", False)], {"events": ",d"}, row_limit=300),
    raw_table("A2: conflict classifier (latest run)", "a2_latest",
              ["model", "train_rows", "test_rows", "conflict_share_test", "baseline_accuracy", "accuracy", "auc",
               "precision", "recall", "f1"],
              [("model", True)],
              {"train_rows": ",d", "test_rows": ",d", "conflict_share_test": ".1%", "baseline_accuracy": ".1%",
               "accuracy": ".1%", "auc": ".3f", "precision": ".1%", "recall": ".1%", "f1": ".3f"}, row_limit=10),
]
CHARTS += ANALYTICS_CHARTS

ANALYTICS_NOTES = {
    "a1_about": (
        "**Analytics (batch jobs, run on demand).** A1, the Spark study: "
        "`docker compose run --rm spark-analytics a1`; A2, the MLlib conflict classifier: "
        "`docker compose run --rm spark-analytics a2` (useful only if it beats the baseline, always "
        "predicting *no conflict*). Stop the streaming jobs first for clean timings "
        "(`docker compose stop spark-bronze spark-silver spark-gold`). **Each table is empty until its "
        "job has run**; then it shows the latest run. Every run is kept in ClickHouse, to compare data volumes: "
        "`SELECT run_at, events_rows, experiment, seconds_min FROM gnip.v_analytics_join_runs`. "
        "The plans are the evidence: a storage-partitioned join has **0 shuffles**, a sort-merge join 2. "
        "Timings on one machine are indicative. Full executed plans: column `plan` of "
        "`gnip.v_analytics_join_latest` (ClickHouse, http://127.0.0.1:8123/play) or "
        "`lakehouse.analytics.join_study` (spark-sql)."
    ),
}
ANALYTICS_LAYOUT = [
    [("note:a1_about", 12, 14)],
    [("A1: join strategies, pruning and caching (latest run)", 12, 60)],
    [("A1: events by country and CAMEO root code (pivot, latest run)", 12, 60)],
    [("A2: conflict classifier (latest run)", 12, 22)],
]

# Text boxes on the dashboard, referenced in LAYOUT as "note:<key>" (Markdown).
NOTES = {
    "how_to_read": (
        "**How to read this dashboard.** Every chart counts events by **when GDELT published them** "
        "(`DATEADDED`), live: the newest 15-minute windows are still filling and their "
        "numbers can grow for about 30 minutes of GDELT time (they are *provisional* until then). The "
        "hourly chart shows only windows that have closed. "
        "**Period** (bar at the top; pick a value, then click *Apply*): the latest hour, 24 hours, week, "
        "month or year *of data* (counted back from the newest GDELT window, so it follows the replay), "
        "or all time. A window or day counts when it overlaps the period."
    ),
}

# Dashboard rows: (chart name, width of 12, height)
LAYOUT = [
    [("note:how_to_read", 12, 12)],
    [("Events", 3, 22), ("Conflict share", 3, 22), ("Article-weighted tone", 3, 22), ("Countries", 3, 22)],
    [("Conflict share by country (countries with 20+ events)", 8, 70), ("Top countries", 4, 70)],
    [("Events per 15 minutes by QuadClass", 6, 55), ("Conflict share by continent (daily)", 6, 55)],
    [("Tone and stability over time (hourly, article-weighted)", 6, 55),
     ("Most negative countries (lowest article-weighted tone, 20+ events)", 6, 55)],
    [("Events per hour, top countries (1-hour window sliding every 15 min)", 12, 55)],
    [("Country relations (strongest pairs, arrow = who acts on whom)", 8, 70),
     ("Top country pairs (who acts on whom)", 4, 70)],
]
# key -> uuid ("dashboard:<key>"), file name and slug. The main dashboard keeps key "overview".
DASHBOARDS = [
    {"key": "overview", "title": "GDELT global news: live overview", "slug": "gnip-overview",
     "layout": LAYOUT, "notes": NOTES, "refresh": 10,   # live demo: Gold emits a window per 15 GDELT minutes
     "period_filter": True},   # one Period filter for every chart (default: all time)
    {"key": "analytics", "title": "GNIP analytics: Spark study (A1) and conflict classifier (A2)", "slug": "gnip-analytics",
     "layout": ANALYTICS_LAYOUT, "notes": ANALYTICS_NOTES, "refresh": 0},   # batch results: no auto-refresh
]


# ---------------------------------------------------------------------------
# Bundle
# ---------------------------------------------------------------------------

def database(password: str) -> dict:
    return {"database_name": DB_NAME, "sqlalchemy_uri": f"clickhousedb://superset:{password}@clickhouse:8123/gnip",
            "cache_timeout": None, "expose_in_sqllab": True, "allow_run_async": False, "allow_ctas": False,
            "allow_cvas": False, "allow_dml": False, "allow_file_upload": False,
            "extra": {"allows_virtual_table_explore": True}, "uuid": DB_UUID, "version": VERSION}


def dataset_name(spec: dict) -> str:
    """The dataset's name in Superset (a virtual dataset needs its own name, not the view's)."""
    if spec.get("dataset_name"):
        return spec["dataset_name"]
    return f"{spec['table_name']}_by_period" if spec.get("by_period") else spec["table_name"]


def dataset(key: str, spec: dict) -> dict:
    by_period = spec.get("by_period", False)
    return {"table_name": dataset_name(spec),
            "main_dttm_col": spec["main_dttm_col"],
            "description": spec["description"], "default_endpoint": None, "offset": 0, "cache_timeout": None,
            "catalog": None, "schema": "gnip",
            "sql": period_sql(spec["table_name"], **spec.get("period_sql_args", {})) if by_period
                   else spec.get("sql"),
            "params": None, "template_params": None,
            "filter_select_enabled": True, "fetch_values_predicate": None, "extra": None,
            "normalize_columns": False, "always_filter_main_dttm": False, "uuid": uid(f"dataset:{key}"),
            "metrics": spec["metrics"], "columns": spec["columns"] + (PERIOD_COLUMNS if by_period else []),
            "version": VERSION,
            "database_uuid": DB_UUID}


def chart_uuid(spec: dict) -> str:
    """Stable per chart: "key" (if set) or the name. Renaming a chart keeps its key, so the
    re-import updates the same chart instead of leaving the old one behind."""
    return uid(f"chart:{spec.get('key', spec['name'])}")


def chart(spec: dict) -> dict:
    ds = DATASETS[spec["dataset"]]
    params = {**spec["params"], "viz_type": spec["viz_type"], "datasource": f"__{dataset_name(ds)}"}
    return {"slice_name": spec["name"], "description": None, "certified_by": None,
            "certification_details": None, "viz_type": spec["viz_type"], "params": params,
            "query_context": None, "cache_timeout": None, "uuid": chart_uuid(spec),
            "version": VERSION, "dataset_uuid": uid(f"dataset:{spec['dataset']}")}


def period_filter() -> dict:
    """The Period select filter at the top of the dashboard (see PERIODS). Default "All time"; clearing it
    also means all time. It applies to every chart on the dashboard."""
    default = ALL_TIME
    return {"id": "NATIVE_FILTER-period", "name": "Period", "filterType": "filter_select",
            "type": "NATIVE_FILTER", "description": "Latest hour / day / week / month / year of data, or all "
            "of it. Counted back from the newest GDELT window, so it follows the replay.",
            "targets": [{"datasetUuid": uid("dataset:periods"), "column": {"name": "period"}}],
            "controlValues": {"enableEmptyFilter": False, "defaultToFirstItem": False, "multiSelect": False,
                              "searchAllOptions": False, "inverseSelection": False, "sortAscending": True},
            "sortMetric": "period_rank",
            "defaultDataMask": {"extraFormData": {"filters": [{"col": "period", "op": "IN", "val": [default]}]},
                                "filterState": {"value": [default], "label": default}, "ownState": {}},
            "cascadeParentIds": [], "scope": {"rootPath": ["ROOT_ID"], "excluded": []}}


def dashboard(spec: dict) -> dict:
    by_name = {c["name"]: c for c in CHARTS}
    chart_ids: dict[str, int] = {}   # bundle-local chart ids (unique; Superset remaps them on import)
    position = {"DASHBOARD_VERSION_KEY": "v2",
                "ROOT_ID": {"id": "ROOT_ID", "type": "ROOT", "children": ["GRID_ID"]},
                "GRID_ID": {"id": "GRID_ID", "type": "GRID", "children": [], "parents": ["ROOT_ID"]},
                "HEADER_ID": {"id": "HEADER_ID", "type": "HEADER", "meta": {"text": spec["title"]}}}
    for i, row in enumerate(spec["layout"]):
        row_id = f"ROW-{i}"
        position["GRID_ID"]["children"].append(row_id)
        position[row_id] = {"id": row_id, "type": "ROW", "children": [], "parents": ["ROOT_ID", "GRID_ID"],
                            "meta": {"background": "BACKGROUND_TRANSPARENT"}}
        for j, (name, width, height) in enumerate(row):
            if name.startswith("note:"):
                md_id = f"MARKDOWN-{name[5:]}"
                position[row_id]["children"].append(md_id)
                position[md_id] = {"id": md_id, "type": "MARKDOWN", "children": [],
                                   "parents": ["ROOT_ID", "GRID_ID", row_id],
                                   "meta": {"width": width, "height": height, "code": spec["notes"][name[5:]]}}
                continue
            chart_id = f"CHART-{i}-{j}"
            chart_ids[name] = len(chart_ids) + 1
            position[row_id]["children"].append(chart_id)
            position[chart_id] = {"id": chart_id, "type": "CHART", "children": [],
                                  "parents": ["ROOT_ID", "GRID_ID", row_id],
                                  "meta": {"chartId": chart_ids[name], "uuid": chart_uuid(by_name[name]), "sliceName": name,
                                           "width": width, "height": height}}
    filters = []
    if spec.get("period_filter"):
        filters.append(period_filter())
    metadata = {"refresh_frequency": spec["refresh"], "timed_refresh_immune_slices": [], "expanded_slices": {},
                "default_filters": "{}", "color_scheme": "", "label_colors": {}, "shared_label_colors": [],
                "color_scheme_domain": [], "cross_filters_enabled": True, "native_filter_configuration": filters,
                # filter bar above the charts, with its Apply button next to the dropdown
                "filter_bar_orientation": "HORIZONTAL",
                "chart_configuration": {}}
    return {"dashboard_title": spec["title"], "description": None, "css": "", "slug": spec["slug"],
            "certified_by": None, "certification_details": None, "published": True,
            "uuid": uid(f"dashboard:{spec['key']}"), "position": position, "metadata": metadata, "version": VERSION}


def build(out_path: str, password: str) -> None:
    for key, spec in DATASETS.items():
        clash = {m["metric_name"] for m in spec["metrics"]} & {c["column_name"] for c in spec["columns"]}
        if clash:
            raise ValueError(f"dataset {key}: metric names equal to column names: {sorted(clash)}")
        known = {m["metric_name"] for m in spec["metrics"]}
        for c in CHARTS:
            if c["dataset"] != key:
                continue
            used = [c["params"].get(k) for k in ("metric", "secondary_metric", "timeseries_limit_metric",
                                                 "series_limit_metric")] + list(c["params"].get("metrics", []))
            unknown = {u for u in used if u} - known
            if unknown:
                raise ValueError(f"chart {c['name']!r}: unknown metrics {sorted(unknown)}")
    names = {c["name"] for c in CHARTS}
    laid_out = [n for d in DASHBOARDS for row in d["layout"] for n, _, _ in row if not n.startswith("note:")]
    if sorted(laid_out) != sorted(names):   # every chart on exactly one dashboard
        raise ValueError(f"layouts and charts differ: {sorted(set(laid_out) ^ names)}")
    root = "gnip_bundle"
    files = {f"{root}/metadata.yaml": {"version": VERSION, "type": "assets",
                                       "timestamp": "2026-12-05T00:00:00+00:00"},
             f"{root}/databases/gnip_clickhouse.yaml": database(password),
             **{f"{root}/dashboards/gnip_{d['key']}.yaml": dashboard(d) for d in DASHBOARDS}}
    for key, spec in DATASETS.items():
        files[f"{root}/datasets/gnip_clickhouse/{key}.yaml"] = dataset(key, spec)   # by key: two datasets may read one view
    for i, spec in enumerate(CHARTS):
        files[f"{root}/charts/chart_{i:02d}.yaml"] = chart(spec)
    with zipfile.ZipFile(out_path, "w", zipfile.ZIP_DEFLATED) as zf:
        for path, content in files.items():
            zf.writestr(path, json.dumps(content, indent=2))


if __name__ == "__main__":
    if len(sys.argv) != 2:
        sys.exit(__doc__)
    build(sys.argv[1], os.environ["CLICKHOUSE_SUPERSET_PASSWORD"])
    print(f"bundle written: {sys.argv[1]} ({len(CHARTS)} charts, {len(DASHBOARDS)} dashboards)")
