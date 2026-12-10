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

-- G1: events per 15-minute window (DATEADDED) x action country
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
CREATE OR REPLACE VIEW gnip.v_events_15m AS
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
LEFT JOIN (SELECT * FROM gnip.dim_country FINAL) AS c ON c.iso3 = e.country_iso3;

-- G1-live: G1's aggregation in update mode. Rows of windows that are still open are re-sent on
-- every micro-batch with their running counts (provisional); the newest version wins, and once
-- the watermark closes a window its last version equals G1's row.
CREATE TABLE IF NOT EXISTS gnip.events_15m_live AS gnip.events_15m
ENGINE = ReplacingMergeTree(_gold_processed_at)
PARTITION BY toYYYYMM(window_start)
ORDER BY (window_start, country_iso3);
ALTER TABLE gnip.events_15m_live
    DROP COLUMN IF EXISTS conflict_share, DROP COLUMN IF EXISTS material_conflict_share,
    DROP COLUMN IF EXISTS mentions, DROP COLUMN IF EXISTS avg_tone, DROP COLUMN IF EXISTS avg_goldstein;

-- status: 'final' once Gold's watermark (latest event time - 30 min) has passed the window's end,
-- the same rule that makes G1 write the window; 'provisional' while it can still change.
-- Approximate by one micro-batch: Spark applies a new watermark from the next batch on.
-- in_latest_6h: the newest 6 hours of GDELT time (data is replayed, so "now" is the newest window,
-- not the clock). Computed here because Superset rejects sub-queries in a chart's SQL filter.
CREATE OR REPLACE VIEW gnip.v_events_15m_live AS
SELECT
    v.*,
    if(v.window_end <= (SELECT max(window_start) FROM gnip.events_15m_live) - INTERVAL 30 MINUTE,
       'final', 'provisional') AS status,
    v.window_start >= (SELECT max(window_start) FROM gnip.events_15m_live) - INTERVAL 6 HOUR AS in_latest_6h
FROM
(
    SELECT
        e.window_start, e.window_end, e.country_iso3,
        if(e.country_iso3 = '', 'Unknown location', if(c.name = '', e.country_iso3, c.name)) AS country_name,
        e.events, e.conflict_events, e.articles, e.weighted_tone,
        e.weighted_tone * e.articles AS tone_x_articles
    FROM gnip.events_15m_live AS e FINAL
    LEFT JOIN (SELECT * FROM gnip.dim_country FINAL) AS c ON c.iso3 = e.country_iso3
) AS v;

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
