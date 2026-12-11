-- Serving copy of the Gold tables (Gold Iceberg tables are the system of record).
-- Applied on every `docker compose up` by the one-shot clickhouse-init service (init.sh), so it must stay
-- idempotent: CREATE TABLE IF NOT EXISTS, CREATE OR REPLACE VIEW. Changing an existing table's
-- columns needs an ALTER statement here (or a reset + replay).
--
-- Retry safety: the Gold job may write the same micro-batch twice after a failure, and a replay
-- rewrites rows that already exist. ReplacingMergeTree keeps one row per ORDER BY key (the newest
-- _gold_processed_at). Merges happen in the background, so readers use FINAL (the v_* views do).
-- Gold NULL keys are stored as '' (ClickHouse sort keys should not be Nullable):
--   country_iso3 = ''  -> GDELT gave no action location
--   code = ''          -> category 'valid' / 'quarantined' (no code)

CREATE DATABASE IF NOT EXISTS gnip;

-- G1: events per 15-minute window (DATEADDED) x action country, update mode (see v_events_15m)
CREATE TABLE IF NOT EXISTS gnip.events_15m
(
    window_start             DateTime('UTC'),
    window_end               DateTime('UTC'),
    country_iso3             LowCardinality(String),
    events                   Int64,
    events_verbal_coop       Int64,
    events_material_coop     Int64,
    events_verbal_conflict   Int64,
    events_material_conflict Int64,
    conflict_events          Int64,
    late_events              Int64,
    articles                 Nullable(Int64),
    weighted_tone            Nullable(Float64),
    stability_index          Nullable(Float64),
    _gold_processed_at       DateTime64(3, 'UTC')
)
ENGINE = ReplacingMergeTree(_gold_processed_at)
PARTITION BY toYYYYMM(window_start)
ORDER BY (window_start, country_iso3);
-- Removed 2026-12-10 (never read: ratios and plain means don't combine across windows). Kept
-- idempotent for volumes created before that.
ALTER TABLE gnip.events_15m
    DROP COLUMN IF EXISTS conflict_share, DROP COLUMN IF EXISTS material_conflict_share,
    DROP COLUMN IF EXISTS mentions, DROP COLUMN IF EXISTS avg_tone, DROP COLUMN IF EXISTS avg_goldstein;

-- G2: events per 1-hour window sliding every 15 minutes x action country. Windows overlap: never
-- sum events across windows (each event is in 4 of them); compare windows instead.
CREATE TABLE IF NOT EXISTS gnip.events_hourly_sliding
(
    window_start             DateTime('UTC'),
    window_end               DateTime('UTC'),
    country_iso3             LowCardinality(String),
    events                   Int64,
    conflict_events          Int64,
    material_conflict_events Int64,
    articles                 Nullable(Int64),
    weighted_tone            Nullable(Float64),
    stability_index          Nullable(Float64),
    _gold_processed_at       DateTime64(3, 'UTC')
)
ENGINE = ReplacingMergeTree(_gold_processed_at)
PARTITION BY toYYYYMM(window_start)
ORDER BY (window_start, country_iso3);
ALTER TABLE gnip.events_hourly_sliding DROP COLUMN IF EXISTS conflict_share;   -- removed 2026-12-10

-- G8: data-quality outcomes per 15-minute window (GDELT batch time)
CREATE TABLE IF NOT EXISTS gnip.data_quality_15m
(
    window_start       DateTime('UTC'),
    window_end         DateTime('UTC'),
    category           LowCardinality(String),
    code               LowCardinality(String),
    rows               Int64,
    _gold_processed_at DateTime64(3, 'UTC')
)
ENGINE = ReplacingMergeTree(_gold_processed_at)
PARTITION BY toYYYYMM(window_start)
ORDER BY (window_start, category, code);

-- Country dimension (from lakehouse.ref.iso_countries; loaded by the Gold job at start-up)
CREATE TABLE IF NOT EXISTS gnip.dim_country
(
    iso3           String,
    iso2           String,
    name           String,
    continent      LowCardinality(String),
    continent_name LowCardinality(String),
    _loaded_at     DateTime64(3, 'UTC')
)
ENGINE = ReplacingMergeTree(_loaded_at)
ORDER BY iso3;

-- Dashboard views: deduplicated (FINAL) and labelled.
-- G1 runs in update mode: windows still open are re-sent with their running counts on every
-- micro-batch; the newest version wins (ReplacingMergeTree + FINAL).
-- status: 'final' once Gold's watermark (latest event time - 30 min) has passed the window's end,
-- 'provisional' while the window can still grow. This matches Spark exactly: the newest window in
-- the table carries the latest event time, and from the next micro-batch on Spark rejects rows
-- older than that minus 30 min, so a 'final' window can no longer change. (Spark frees the
-- window's state one micro-batch later, which is not visible here.) The 30 minutes repeat
-- WATERMARK in streaming/gold_pipeline.py: change both together.
CREATE OR REPLACE VIEW gnip.v_events_15m AS
SELECT
    v.*,
    if(v.window_end <= (SELECT max(window_start) FROM gnip.events_15m) - INTERVAL 30 MINUTE,
       'final', 'provisional') AS status
FROM
(
    SELECT
        e.window_start, e.window_end, e.country_iso3,
        if(e.country_iso3 = '', 'Unknown location', if(c.name = '', e.country_iso3, c.name)) AS country_name,
        if(e.country_iso3 = '', 'Unknown', if(c.continent_name = '', 'Other', c.continent_name)) AS continent,
        e.events, e.events_verbal_coop, e.events_material_coop, e.events_verbal_conflict,
        e.events_material_conflict, e.conflict_events, e.late_events,
        e.articles, e.weighted_tone, e.stability_index,
        -- additive helpers, so dashboards can re-aggregate weighted means correctly over any range
        e.weighted_tone * e.articles   AS tone_x_articles,
        e.stability_index * e.articles AS goldstein_x_articles
    FROM gnip.events_15m AS e FINAL
    LEFT JOIN (SELECT * FROM gnip.dim_country FINAL) AS c ON c.iso3 = e.country_iso3
) AS v;

-- G1-live (a separate update-mode copy of G1) was merged into G1 on 2026-12-10.
DROP VIEW IF EXISTS gnip.v_events_15m_live;
DROP TABLE IF EXISTS gnip.events_15m_live;

CREATE OR REPLACE VIEW gnip.v_data_quality_15m AS
SELECT window_start, window_end, category, code,
       if(code = '', category, concat(category, ': ', code)) AS outcome,
       rows
FROM gnip.data_quality_15m FINAL;

-- G3: totals by EVENT date (GDELT Day) x action country x CAMEO root code; MERGEd in Gold, so rows
-- are rewritten as late reports arrive (ReplacingMergeTree keeps the newest).
CREATE TABLE IF NOT EXISTS gnip.daily_by_event_date
(
    event_date               Date,
    country_iso3             LowCardinality(String),
    event_root_code          LowCardinality(String),
    event_root_label         Nullable(String),
    events                   Int64,
    conflict_events          Int64,
    material_conflict_events Int64,
    late_events              Int64,
    articles                 Int64,
    weighted_tone            Nullable(Float64),
    _gold_processed_at       DateTime64(3, 'UTC')
)
ENGINE = ReplacingMergeTree(_gold_processed_at)
PARTITION BY toYear(event_date)
ORDER BY (event_date, country_iso3, event_root_code);
ALTER TABLE gnip.daily_by_event_date   -- removed 2026-12-10 (never read)
    DROP COLUMN IF EXISTS conflict_share, DROP COLUMN IF EXISTS mentions, DROP COLUMN IF EXISTS avg_goldstein;

-- G3: top countries per event date (window functions rank/row_number in Gold)
CREATE TABLE IF NOT EXISTS gnip.top_countries_daily
(
    event_date         Date,
    position           Int32,
    rank               Int32,
    country_iso3       String,
    events             Int64,
    conflict_events    Int64,
    conflict_share     Float64,
    share_of_day       Float64,
    _gold_processed_at DateTime64(3, 'UTC')
)
ENGINE = ReplacingMergeTree(_gold_processed_at)
PARTITION BY toYear(event_date)
ORDER BY (event_date, position);

-- G4: totals by event date with a watermark (1 or 7 days); a row exists only once its day closed.
CREATE TABLE IF NOT EXISTS gnip.daily_by_event_date_wm
(
    watermark_days     Int32,
    event_date         Date,
    country_iso3       LowCardinality(String),
    events             Int64,
    _gold_processed_at DateTime64(3, 'UTC')
)
ENGINE = ReplacingMergeTree(_gold_processed_at)
PARTITION BY toYear(event_date)
ORDER BY (watermark_days, event_date, country_iso3);
ALTER TABLE gnip.daily_by_event_date_wm   -- removed 2026-12-10 (G4 only measures completeness)
    DROP COLUMN IF EXISTS conflict_events, DROP COLUMN IF EXISTS articles;

-- Late data: G3 (accepts any lateness) vs G4 (1-day / 7-day watermark) per event date.
-- A day counts as closed for a watermark once G4 has written that day or any later day for it
-- (watermarks only move forward). A closed day without any G4 row lost all its reports: 0 kept.
-- events_watermark_* is NULL while the day may still be open.
CREATE OR REPLACE VIEW gnip.v_late_data_completeness AS
WITH
    g3 AS (SELECT event_date, sum(events) AS all_events, sum(late_events) AS late_reports
           FROM gnip.daily_by_event_date FINAL GROUP BY event_date),
    wm AS (SELECT event_date,
                  sumIf(events, watermark_days = 1) AS wm1_events,
                  sumIf(events, watermark_days = 7) AS wm7_events
           FROM gnip.daily_by_event_date_wm FINAL GROUP BY event_date),
    closed AS (SELECT maxIf(event_date, watermark_days = 1) AS last_closed_1d,
                      maxIf(event_date, watermark_days = 7) AS last_closed_7d
               FROM gnip.daily_by_event_date_wm FINAL)
SELECT
    g3.event_date AS event_date,
    g3.all_events AS events_all_reports,
    g3.late_reports AS events_reported_late,
    if(g3.event_date <= closed.last_closed_1d, wm.wm1_events, NULL) AS events_watermark_1d,
    if(g3.event_date <= closed.last_closed_7d, wm.wm7_events, NULL) AS events_watermark_7d,
    events_watermark_1d / events_all_reports AS completeness_1d,
    events_watermark_7d / events_all_reports AS completeness_7d
FROM g3
LEFT JOIN wm ON wm.event_date = g3.event_date
CROSS JOIN closed;

CREATE OR REPLACE VIEW gnip.v_top_countries_daily AS
SELECT t.event_date, t.position, t.rank, t.country_iso3,
       if(c.name = '', t.country_iso3, c.name) AS country_name,
       t.events, t.conflict_events, t.conflict_share, t.share_of_day
FROM gnip.top_countries_daily AS t FINAL
LEFT JOIN (SELECT * FROM gnip.dim_country FINAL) AS c ON c.iso3 = t.country_iso3;

-- Each view is defined after the tables it reads (needed on a fresh volume).
CREATE OR REPLACE VIEW gnip.v_events_hourly_sliding AS
SELECT s.window_start, s.window_end, s.country_iso3,
       if(s.country_iso3 = '', 'Unknown location', if(c.name = '', s.country_iso3, c.name)) AS country_name,
       s.events, s.conflict_events, s.material_conflict_events, s.articles,
       s.weighted_tone, s.stability_index
FROM gnip.events_hourly_sliding AS s FINAL
LEFT JOIN (SELECT * FROM gnip.dim_country FINAL) AS c ON c.iso3 = s.country_iso3;

-- G5: country -> country relations per publication day (directed, cross-border, ISO3 both sides).
-- Update mode: today's pairs are re-sent as they grow; the newest version wins. Edge list for the
-- country relations graph (A4, GraphFrames).
CREATE TABLE IF NOT EXISTS gnip.dyads_daily
(
    window_start             DateTime('UTC'),
    window_end               DateTime('UTC'),
    actor1_iso3              LowCardinality(String),
    actor2_iso3              LowCardinality(String),
    events                   Int64,
    conflict_events          Int64,
    material_conflict_events Int64,
    articles                 Nullable(Int64),
    weighted_tone            Nullable(Float64),
    stability_index          Nullable(Float64),
    _gold_processed_at       DateTime64(3, 'UTC')
)
ENGINE = ReplacingMergeTree(_gold_processed_at)
PARTITION BY toYYYYMM(window_start)
ORDER BY (window_start, actor1_iso3, actor2_iso3);

CREATE OR REPLACE VIEW gnip.v_dyads_daily AS
SELECT
    d.window_start, d.window_end, d.actor1_iso3, d.actor2_iso3,
    if(c1.name = '', d.actor1_iso3, c1.name) AS actor1_country,
    if(c2.name = '', d.actor2_iso3, c2.name) AS actor2_country,
    concat(if(c1.name = '', d.actor1_iso3, c1.name), ' → ', if(c2.name = '', d.actor2_iso3, c2.name)) AS pair,
    d.events, d.conflict_events, d.material_conflict_events, d.articles,
    -- additive helpers, so weighted means re-aggregate correctly over any range
    d.weighted_tone * d.articles   AS tone_x_articles,
    d.stability_index * d.articles AS goldstein_x_articles
FROM gnip.dyads_daily AS d FINAL
LEFT JOIN (SELECT * FROM gnip.dim_country FINAL) AS c1 ON c1.iso3 = d.actor1_iso3
LEFT JOIN (SELECT * FROM gnip.dim_country FINAL) AS c2 ON c2.iso3 = d.actor2_iso3;

-- ---------------------------------------------------------------------------
-- Analytics (batch job A6, analytics/a6_join_study.py): copied here at the end of each run for the
-- separate "analytics" dashboard. Never part of the main dashboard (Kappa rule 6). Every run is
-- kept, keyed by run_id (a retried insert replaces the same rows); the views show the latest run.
-- Empty until A6 has run: the views then return no rows (no error).
-- ---------------------------------------------------------------------------

CREATE TABLE IF NOT EXISTS gnip.analytics_join_study
(
    run_id              String,
    run_at              DateTime64(3, 'UTC'),
    experiment          LowCardinality(String),
    strategy            String,
    description         String,
    events_rows         Int64,
    locations_rows      Int64,
    rows_out            Int64,
    seconds_min         Float64,
    seconds_runs        Array(Float64),
    join_operators      String,
    shuffle_exchanges   Int32,
    broadcast_exchanges Int32,
    cached_scans        Int32,
    files_planned       Nullable(Int64),
    files_total         Nullable(Int64),
    plan                String
)
ENGINE = ReplacingMergeTree
ORDER BY (run_id, experiment);

CREATE TABLE IF NOT EXISTS gnip.analytics_country_root_pivot
(
    run_id                   String,
    run_at                   DateTime64(3, 'UTC'),
    country_iso3             LowCardinality(String),
    root_01                  Int64,
    root_02                  Int64,
    root_03                  Int64,
    root_04                  Int64,
    root_05                  Int64,
    root_06                  Int64,
    root_07                  Int64,
    root_08                  Int64,
    root_09                  Int64,
    root_10                  Int64,
    root_11                  Int64,
    root_12                  Int64,
    root_13                  Int64,
    root_14                  Int64,
    root_15                  Int64,
    root_16                  Int64,
    root_17                  Int64,
    root_18                  Int64,
    root_19                  Int64,
    root_20                  Int64,
    events                   Int64
)
ENGINE = ReplacingMergeTree
ORDER BY (run_id, country_iso3);

-- step: the experiments in the order A6 runs them (for sorting the dashboard tables)
CREATE OR REPLACE VIEW gnip.v_analytics_join_runs AS
SELECT
    run_id, run_at, experiment,
    transform(CAST(experiment AS String), ['broadcast_join', 'sort_merge_same_join', 'sort_merge_large', 'storage_partitioned', 'multi_join', 'scan_all_days', 'scan_one_day', 'aggregate_no_cache', 'aggregate_cached'], [1, 2, 3, 4, 5, 6, 7, 8, 9], 99) AS step,
    strategy, description, events_rows, locations_rows, rows_out, seconds_min, seconds_runs,
    join_operators, shuffle_exchanges, broadcast_exchanges, cached_scans, files_planned, files_total,
    -- partition pruning rows only: "16 of 160"
    if(files_total IS NULL, '', concat(toString(files_planned), ' of ', toString(files_total))) AS files_read,
    plan
FROM gnip.analytics_join_study FINAL;

CREATE OR REPLACE VIEW gnip.v_analytics_join_latest AS
SELECT *
FROM gnip.v_analytics_join_runs
WHERE run_id = (SELECT argMax(run_id, run_at) FROM gnip.analytics_join_study);

CREATE OR REPLACE VIEW gnip.v_analytics_pivot_latest AS
SELECT
    p.run_at, p.country_iso3,
    if(c.name = '', p.country_iso3, c.name) AS country_name,
    p.events, p.root_01, p.root_02, p.root_03, p.root_04, p.root_05, p.root_06, p.root_07, p.root_08, p.root_09, p.root_10, p.root_11, p.root_12, p.root_13, p.root_14, p.root_15, p.root_16, p.root_17, p.root_18, p.root_19, p.root_20
FROM gnip.analytics_country_root_pivot AS p FINAL
LEFT JOIN (SELECT * FROM gnip.dim_country FINAL) AS c ON c.iso3 = p.country_iso3
WHERE p.run_id = (SELECT argMax(run_id, run_at) FROM gnip.analytics_country_root_pivot);

-- A2 (analytics/a2_conflict_classifier.py): MLlib conflict classifier, one row per run (and model).
CREATE TABLE IF NOT EXISTS gnip.analytics_model_metrics
(
    run_id              String,
    run_at              DateTime64(3, 'UTC'),
    model               LowCardinality(String),
    features            String,
    train_rows          Int64,
    test_rows           Int64,
    test_from           DateTime64(3, 'UTC'),
    conflict_share_test Float64,
    baseline_accuracy   Float64,
    accuracy            Float64,
    auc                 Float64,
    precision           Float64,
    recall              Float64,
    f1                  Float64,
    seconds_train       Float64
)
ENGINE = ReplacingMergeTree
ORDER BY (run_id, model);

CREATE OR REPLACE VIEW gnip.v_analytics_model_latest AS
SELECT *
FROM gnip.analytics_model_metrics FINAL
WHERE run_id = (SELECT argMax(run_id, run_at) FROM gnip.analytics_model_metrics);
