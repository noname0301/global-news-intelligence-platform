"""Build the Superset import bundle (ZIP) for the GNIP dashboards: database, datasets, charts,
dashboard. Run by superset/bootstrap.sh inside the Superset container, then imported with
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
# Datasets (ClickHouse views from storage/clickhouse/schema.sql)
# ---------------------------------------------------------------------------

def col(name: str, type_: str, dttm: bool = False, label: str | None = None) -> dict:
    return {"column_name": name, "verbose_name": label, "is_dttm": dttm, "is_active": True, "type": type_,
            "advanced_data_type": None, "groupby": True, "filterable": True, "expression": None,
            "description": None, "python_date_format": None, "extra": {}}


def metric(name: str, expr: str, label: str, fmt: str | None = None, desc: str | None = None) -> dict:
    return {"metric_name": name, "verbose_name": label, "metric_type": None, "expression": expr,
            "description": desc, "d3format": fmt, "currency": None, "extra": {}, "warning_text": None}


INT, FLOAT, STR, TS = "Int64", "Nullable(Float64)", "String", "DateTime('UTC')"

DATASETS = {
    "events": {
        "table_name": "v_events_15m",
        "main_dttm_col": "window_start",
        "description": "Gold G1: events per 15-minute window (DATEADDED) and action country. Update mode: "
                       "the newest windows are still filling (status 'provisional').",
        "columns": [
            col("window_start", TS, True, "Window start (UTC)"), col("window_end", TS, True),
            col("country_iso3", STR, label="Country (ISO3)"), col("country_name", STR, label="Country"),
            col("continent", STR, label="Continent"), col("status", STR, label="Window status"),
            *[col(c, INT) for c in ("events", "events_verbal_coop", "events_material_coop",
                                    "events_verbal_conflict", "events_material_conflict",
                                    "conflict_events", "late_events")],
            *[col(c, FLOAT) for c in ("weighted_tone", "stability_index",
                                      "tone_x_articles", "goldstein_x_articles")],
            col("articles", "Nullable(Int64)"),
        ],
        "metrics": [
            metric("total_events", "SUM(events)", "Events", ",d"),
            metric("total_articles", "SUM(articles)", "Articles", ",d"),
            metric("total_verbal_coop", "SUM(events_verbal_coop)", "Verbal cooperation", ",d"),
            metric("total_material_coop", "SUM(events_material_coop)", "Material cooperation", ",d"),
            metric("total_verbal_conflict", "SUM(events_verbal_conflict)", "Verbal conflict", ",d"),
            metric("total_material_conflict", "SUM(events_material_conflict)", "Material conflict", ",d"),
            metric("conflict_ratio", "SUM(conflict_events) / nullIf(SUM(events), 0)", "Conflict share",
                   ".1%", "Share of events in QuadClass 3-4 (verbal + material conflict)"),
            metric("material_conflict_ratio", "SUM(events_material_conflict) / nullIf(SUM(events), 0)",
                   "Material conflict share", ".1%"),
            metric("tone_weighted", "SUM(tone_x_articles) / nullIf(SUM(articles), 0)",
                   "Article-weighted tone", ".2f", "Average tone weighted by number of articles"),
            metric("stability_weighted", "SUM(goldstein_x_articles) / nullIf(SUM(articles), 0)",
                   "Stability index", ".2f", "Goldstein scale weighted by number of articles (-10..10)"),
            metric("total_late_events", "SUM(late_events)", "Late events", ",d",
                   "Events reported more than a day after the event date"),
            metric("country_count", "uniqExactIf(country_iso3, country_iso3 != '')", "Countries", ",d"),
        ],
    },
    "dyads": {
        "table_name": "v_dyads_daily",
        "main_dttm_col": "window_start",
        "description": "Gold G5: country -> country relations per publication day (directed, cross-border, "
                       "both actors with a known country).",
        "columns": [col("window_start", TS, True, "Day (UTC)"), col("window_end", TS, True),
                    col("actor1_iso3", STR, label="From (ISO3)"), col("actor2_iso3", STR, label="To (ISO3)"),
                    col("actor1_country", STR, label="From"), col("actor2_country", STR, label="To"),
                    col("pair", STR, label="Country pair"),
                    *[col(c, INT) for c in ("events", "conflict_events", "material_conflict_events")],
                    col("articles", "Nullable(Int64)"),
                    col("tone_x_articles", FLOAT), col("goldstein_x_articles", FLOAT)],
        "metrics": [metric("pair_events", "SUM(events)", "Events", ",d"),
                    metric("pair_conflict_ratio", "SUM(conflict_events) / nullIf(SUM(events), 0)", "Conflict share", ".1%"),
                    metric("pair_tone_weighted", "SUM(tone_x_articles) / nullIf(SUM(articles), 0)",
                           "Article-weighted tone", ".2f"),
                    metric("pair_stability_weighted", "SUM(goldstein_x_articles) / nullIf(SUM(articles), 0)",
                           "Stability index", ".2f", "Goldstein scale weighted by articles (-10..10)")],
    },
    "dq": {
        "table_name": "v_data_quality_15m",
        "main_dttm_col": "window_start",
        "description": "Gold G8: data-quality outcomes per 15-minute GDELT batch window.",
        "columns": [col("window_start", TS, True, "Batch window (UTC)"), col("window_end", TS, True),
                    col("category", STR, label="Category"), col("code", STR, label="Code"),
                    col("outcome", STR, label="Outcome"), col("rows", INT)],
        "metrics": [metric("total_rows", "SUM(rows)", "Rows", ",d")],
    },
    "sliding": {
        "table_name": "v_events_hourly_sliding",
        "main_dttm_col": "window_start",
        "description": "Gold G2: events per 1-hour window sliding every 15 minutes, by action country. "
                       "Windows overlap: compare windows, never sum them.",
        "columns": [col("window_start", TS, True, "Window start (UTC)"), col("window_end", TS, True),
                    col("country_iso3", STR, label="Country (ISO3)"), col("country_name", STR, label="Country"),
                    col("events", INT), col("conflict_events", INT), col("material_conflict_events", INT),
                    col("articles", "Nullable(Int64)"),
                    col("weighted_tone", FLOAT), col("stability_index", FLOAT)],
        # one row per (window, country): SUM over a point = that window's value for the country/total
        "metrics": [metric("events_in_hour", "SUM(events)", "Events in the hour", ",d"),
                    metric("conflict_ratio_hour", "SUM(conflict_events) / nullIf(SUM(events), 0)",
                           "Conflict share in the hour", ".1%")],
    },
    "late": {
        "table_name": "v_late_data_completeness",
        "main_dttm_col": "event_date",
        "description": "Gold G3 vs G4: daily totals by event date from all reports (MERGE) and with a "
                       "1-day / 7-day watermark (NULL until that watermark closes the day).",
        "columns": [col("event_date", "Date", True, "Event date"),
                    col("events_all_reports", INT, label="All reports (G3)"),
                    col("events_reported_late", INT, label="Reported > 1 day late"),
                    col("events_watermark_1d", "Nullable(Int64)", label="Kept, 1-day watermark"),
                    col("events_watermark_7d", "Nullable(Int64)", label="Kept, 7-day watermark"),
                    col("completeness_1d", FLOAT, label="Completeness 1-day"),
                    col("completeness_7d", FLOAT, label="Completeness 7-day")],
        "metrics": [metric("sum_events_all_reports", "SUM(events_all_reports)", "All reports", ",d")],
    },
    "top": {
        "table_name": "v_top_countries_daily",
        "main_dttm_col": "event_date",
        "description": "Gold G3: top 10 countries per event date (rank / row_number window functions).",
        "columns": [col("event_date", "Date", True, "Event date"), col("position", "Int32", label="#"),
                    col("rank", "Int32", label="Rank"), col("country_iso3", STR, label="ISO3"),
                    col("country_name", STR, label="Country"), col("events", INT, label="Events"),
                    col("conflict_events", INT), col("conflict_share", "Float64", label="Conflict share"),
                    col("share_of_day", "Float64", label="Share of the day")],
        "metrics": [metric("sum_top_events", "SUM(events)", "Events", ",d")],
    },
}

# ---------------------------------------------------------------------------
# Charts
# ---------------------------------------------------------------------------

KNOWN_COUNTRY = {"expressionType": "SQL", "sqlExpression": "country_iso3 != ''", "clause": "WHERE"}


def sql_filter(expr: str) -> dict:
    return {"expressionType": "SQL", "sqlExpression": expr, "clause": "WHERE"}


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
        "order_desc": True, "row_limit": 10000, "truncate_metric": True, "show_legend": True,
        "legendType": "scroll", "legendOrientation": "top", "rich_tooltip": True,
        "x_axis_time_format": "smart_date", "y_axis_format": fmt, "stack": "Stack" if stack else None,
        "only_total": True, "markerEnabled": False, "zoomable": True, "comparison_type": "values",
        "annotation_layers": [], "sort_series_type": "sum", "color_scheme": "supersetColors"}}


CHARTS = [
    big_number("Events", "total_events", ",d", "events so far, current 15-minute window included"),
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
        "adhoc_filters": [KNOWN_COUNTRY, {"expressionType": "SQL", "sqlExpression": "SUM(events) >= 20",
                                          "clause": "HAVING"}],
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
    # hourly: at 15 minutes small continents swing between 0% and 100%
    {**timeseries("Conflict share by continent (hourly)", "events", "echarts_timeseries_line", ["conflict_ratio"],
                  groupby=["continent"], filters=[KNOWN_COUNTRY], fmt=".0%", series_limit=6, grain="PT1H"),
     "key": "Conflict share by continent"},
    timeseries("Rows per batch window: valid vs quarantined", "dq", "echarts_timeseries_bar", ["total_rows"],
               groupby=["category"], filters=[sql_filter("category IN ('valid', 'quarantined')")], stack=True),
    {"name": "Data-quality flags and quarantine reasons", "dataset": "dq", "viz_type": "table", "params": {
        "query_mode": "aggregate", "groupby": ["category", "code"], "metrics": ["total_rows"],
        "all_columns": [], "percent_metrics": [], "time_range": "No filter",
        "adhoc_filters": [sql_filter("category IN ('flag', 'reason')")],
        "timeseries_limit_metric": "total_rows", "order_desc": True, "row_limit": 100, "server_pagination": False}},
]

# Ordinal columns (a sequence number or position, not a measure): no cell bars in table charts.
NO_BAR_COLUMNS = {"step", "position"}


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
    raw_table("Late data: totals by event date, all reports vs watermark", "late",
              ["event_date", "events_all_reports", "events_reported_late", "events_watermark_1d",
               "completeness_1d", "events_watermark_7d", "completeness_7d"],
              [("event_date", False)], {"completeness_1d": ".1%", "completeness_7d": ".1%"}),
    raw_table("Top 10 countries per event date", "top",
              ["event_date", "position", "country_name", "events", "share_of_day", "conflict_share"],
              [("event_date", False), ("position", True)], {"share_of_day": ".1%", "conflict_share": ".1%"}),
]

# ---------------------------------------------------------------------------
# Analytics dashboard (batch job A6). Separate from the main dashboard (Kappa rule 6); its tables
# are empty until `docker compose run --rm spark-analytics a6` has run, and then show the latest run.
# ---------------------------------------------------------------------------

# CAMEO root codes, labelled as in ref.cameo_event_codes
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
    "a6_latest": {
        "table_name": "v_analytics_join_latest", "main_dttm_col": "run_at",
        "description": "A6 join / pruning / caching study, latest run (one row per experiment).",
        "columns": STUDY_COLUMNS, "metrics": [metric("a6_rows", "COUNT(*)", "Experiments", ",d")],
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
    "a6_pivot": {
        "table_name": "v_analytics_pivot_latest", "main_dttm_col": "run_at",
        "description": "A6 pivot: events per country x CAMEO root code, latest run.",
        "columns": [col("run_at", "DateTime64(3, 'UTC')", True, "Run at (UTC)"),
                    col("country_iso3", STR, label="ISO3"), col("country_name", STR, label="Country"),
                    col("events", INT, label="Events"),
                    *[col(f"root_{c}", INT, label=f"{c} {l}") for c, l in ROOT_LABELS.items()]],
        "metrics": [metric("a6_countries", "COUNT(*)", "Countries", ",d")],
    },
})

ANALYTICS_CHARTS = [
    raw_table("A6: join strategies, pruning and caching (latest run)", "a6_latest",
              ["step", "strategy", "description", "join_operators", "shuffle_exchanges", "files_read",
               "rows_out", "seconds_min"],
              [("step", True)], {"seconds_min": ".3f", "rows_out": ",d"}, row_limit=50),
    raw_table("A2: conflict classifier (latest run)", "a2_latest",
              ["model", "train_rows", "test_rows", "conflict_share_test", "baseline_accuracy", "accuracy", "auc",
               "precision", "recall", "f1"],
              [("model", True)],
              {"train_rows": ",d", "test_rows": ",d", "conflict_share_test": ".1%", "baseline_accuracy": ".1%",
               "accuracy": ".1%", "auc": ".3f", "precision": ".1%", "recall": ".1%", "f1": ".3f"}, row_limit=10),
    raw_table("A6: events by country and CAMEO root code (pivot, latest run)", "a6_pivot",
              ["country_name", "events", *[f"root_{c}" for c in ROOT_LABELS]],
              [("events", False)], {"events": ",d"}, row_limit=300),
]
CHARTS += ANALYTICS_CHARTS

ANALYTICS_NOTES = {
    "a6_about": (
        "**Analytics (batch jobs, run on demand).** A6, the Spark study: "
        "`docker compose run --rm spark-analytics a6`; A2, the MLlib conflict classifier: "
        "`docker compose run --rm spark-analytics a2` (useful only if it beats the baseline, always "
        "predicting *no conflict*). Stop the streaming jobs first for clean timings "
        "(`docker compose stop spark-bronze spark-silver spark-gold`). **Empty until A6 has run**; then "
        "the tables show the latest run. Every run is kept in ClickHouse, to compare data volumes: "
        "`SELECT run_at, events_rows, experiment, seconds_min FROM gnip.v_analytics_join_runs`. "
        "The plans are the evidence: a storage-partitioned join has **0 shuffles**, a sort-merge join 2. "
        "Timings on one machine are indicative. Full executed plans: column `plan` of "
        "`gnip.v_analytics_join_latest` (ClickHouse, http://127.0.0.1:8123/play) or "
        "`lakehouse.analytics.join_study` (spark-sql)."
    ),
}
ANALYTICS_LAYOUT = [
    [("note:a6_about", 12, 14)],
    [("A6: join strategies, pruning and caching (latest run)", 12, 60)],
    [("A2: conflict classifier (latest run)", 12, 22)],
    [("A6: events by country and CAMEO root code (pivot, latest run)", 12, 60)],
]

# Dashboard rows: (chart name, width of 12, height)
# Text boxes on the dashboard, referenced in LAYOUT as "note:<key>" (Markdown).
NOTES = {
    "how_to_read": (
        "**How to read this dashboard.** The cards, map and time charts count events by **when GDELT "
        "published them** (`DATEADDED`), live: the newest 15-minute windows are still filling and their "
        "numbers can grow for about 30 minutes of GDELT time (they are *provisional* until then). The "
        "hourly chart and the data-quality charts show only windows that have closed. The two tables at "
        "the bottom group events by **when they happened** (event date) and include every report, also "
        "those published days later. *Late data* compares that with what a 1-day and a 7-day watermark "
        "would have kept."
    ),
}

LAYOUT = [
    [("note:how_to_read", 12, 12)],
    [("Events", 3, 22), ("Conflict share", 3, 22), ("Article-weighted tone", 3, 22), ("Countries", 3, 22)],
    [("Conflict share by country (countries with 20+ events)", 8, 70), ("Top countries", 4, 70)],
    [("Events per 15 minutes by QuadClass", 6, 55), ("Conflict share by continent (hourly)", 6, 55)],
    [("Rows per batch window: valid vs quarantined", 8, 45), ("Data-quality flags and quarantine reasons", 4, 45)],
    [("Events per hour, top countries (1-hour window sliding every 15 min)", 8, 55),
     ("Top country pairs (who acts on whom)", 4, 55)],
    [("Late data: totals by event date, all reports vs watermark", 7, 60), ("Top 10 countries per event date", 5, 60)],
]
# key -> uuid ("dashboard:<key>"), file name and slug. The main dashboard keeps key "overview".
DASHBOARDS = [
    {"key": "overview", "title": "GDELT global news: live overview", "slug": "gnip-overview",
     "layout": LAYOUT, "notes": NOTES, "refresh": 10},   # live demo: Gold emits a window per 15 GDELT minutes
    {"key": "analytics", "title": "GNIP analytics: Spark study (A6) and conflict classifier (A2)", "slug": "gnip-analytics",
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


def dataset(key: str, spec: dict) -> dict:
    return {"table_name": spec["table_name"], "main_dttm_col": spec["main_dttm_col"],
            "description": spec["description"], "default_endpoint": None, "offset": 0, "cache_timeout": None,
            "catalog": None, "schema": "gnip", "sql": None, "params": None, "template_params": None,
            "filter_select_enabled": True, "fetch_values_predicate": None, "extra": None,
            "normalize_columns": False, "always_filter_main_dttm": False, "uuid": uid(f"dataset:{key}"),
            "metrics": spec["metrics"], "columns": spec["columns"], "version": VERSION,
            "database_uuid": DB_UUID}


def chart_uuid(spec: dict) -> str:
    """Stable per chart: "key" (if set) or the name. Renaming a chart keeps its key, so the
    re-import updates the same chart instead of leaving the old one behind."""
    return uid(f"chart:{spec.get('key', spec['name'])}")


def chart(spec: dict) -> dict:
    ds = DATASETS[spec["dataset"]]
    params = {**spec["params"], "viz_type": spec["viz_type"], "datasource": f"__{ds['table_name']}"}
    return {"slice_name": spec["name"], "description": None, "certified_by": None,
            "certification_details": None, "viz_type": spec["viz_type"], "params": params,
            "query_context": None, "cache_timeout": None, "uuid": chart_uuid(spec),
            "version": VERSION, "dataset_uuid": uid(f"dataset:{spec['dataset']}")}


def dashboard(spec: dict) -> dict:
    by_name = {c["name"]: c for c in CHARTS}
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
            position[row_id]["children"].append(chart_id)
            position[chart_id] = {"id": chart_id, "type": "CHART", "children": [],
                                  "parents": ["ROOT_ID", "GRID_ID", row_id],
                                  "meta": {"chartId": 0, "uuid": chart_uuid(by_name[name]), "sliceName": name,
                                           "width": width, "height": height}}
    metadata = {"refresh_frequency": spec["refresh"], "timed_refresh_immune_slices": [], "expanded_slices": {},
                "default_filters": "{}", "color_scheme": "", "label_colors": {}, "shared_label_colors": [],
                "color_scheme_domain": [], "cross_filters_enabled": True, "native_filter_configuration": [],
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
        files[f"{root}/datasets/gnip_clickhouse/{spec['table_name']}.yaml"] = dataset(key, spec)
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
