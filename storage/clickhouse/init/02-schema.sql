-- Serving copy of the Gold tables (Gold Iceberg tables are the system of record).
-- Runs once, when the ClickHouse data volume is empty.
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
    conflict_share           Float64,
    material_conflict_share  Float64,
    articles                 Nullable(Int64),
    mentions                 Nullable(Int64),
    avg_tone                 Nullable(Float64),
    weighted_tone            Nullable(Float64),
    avg_goldstein            Nullable(Float64),
    stability_index          Nullable(Float64),
    _gold_processed_at       DateTime64(3, 'UTC')
)
ENGINE = ReplacingMergeTree(_gold_processed_at)
PARTITION BY toYYYYMM(window_start)
ORDER BY (window_start, country_iso3);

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
CREATE VIEW IF NOT EXISTS gnip.v_events_15m AS
SELECT
    e.window_start, e.window_end, e.country_iso3,
    if(e.country_iso3 = '', 'Unknown location', if(c.name = '', e.country_iso3, c.name)) AS country_name,
    if(e.country_iso3 = '', 'Unknown', if(c.continent_name = '', 'Other', c.continent_name)) AS continent,
    e.events, e.events_verbal_coop, e.events_material_coop, e.events_verbal_conflict,
    e.events_material_conflict, e.conflict_events, e.late_events, e.conflict_share,
    e.material_conflict_share, e.articles, e.mentions, e.avg_tone, e.weighted_tone,
    e.avg_goldstein, e.stability_index,
    -- additive helpers, so dashboards can re-aggregate weighted means correctly over any range
    e.weighted_tone * e.articles   AS tone_x_articles,
    e.stability_index * e.articles AS goldstein_x_articles
FROM gnip.events_15m AS e FINAL
LEFT JOIN (SELECT * FROM gnip.dim_country FINAL) AS c ON c.iso3 = e.country_iso3;

CREATE VIEW IF NOT EXISTS gnip.v_data_quality_15m AS
SELECT window_start, window_end, category, code,
       if(code = '', category, concat(category, ': ', code)) AS outcome,
       rows
FROM gnip.data_quality_15m FINAL;
