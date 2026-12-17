# Transformation Design: Bronze → Silver → Gold → Analytics

The data model and processing logic of the platform, as built. Scope: **GDELT 2.0 Events**, English and translated feeds.
Related: [PROGRESS.md](../PROGRESS.md) (status, Kappa rules, layer contract), [eda/EDA_SUMMARY.md](../eda/EDA_SUMMARY.md) (data findings), [report.md](report.md) (project report).

---

## 1. Overview

```text
Kafka ──▶ BRONZE ──────────▶ SILVER ─────────────────────────▶ GOLD ──────────────▶ ClickHouse ─▶ Superset
          raw strings,       typed, validated, deduplicated,   dashboard tables     serving copy  dashboards
          lossless           enriched, one row per event                 │
                                  ▲                                       └──▶ batch analytics (A1, A2)
                    REF (static lookup tables, broadcast-joined)
```

| Layer | Job (Compose service) | Reads | Writes | Write mode |
|---|---|---|---|---|
| Bronze | `spark-bronze` (streaming) | Kafka `gdelt.events.raw` | `bronze.events` | append |
| Ref | `spark-ref-seed` (one-off batch) | `data/lookups/` | `ref.*` | replace (static reference data) |
| Silver | `spark-silver` (streaming) | `bronze.events` | `silver.events`, `silver.events_quarantine` | append only |
| Gold | `spark-gold` (streaming) | `silver.events`, `silver.events_quarantine` | `gold.*` + ClickHouse | `foreachBatch`: append (closed windows) or `MERGE` (upserts) |
| Analytics | `spark-analytics` (batch, on demand) | Silver, Gold, `ref.*` | `analytics.*` + ClickHouse | replace or append per run |

**Rules:**
- every hop from Bronze to Gold is a streaming job;
- Silver is append-only, because Gold reads it as a stream;
- only Gold updates rows in place;
- nothing streams from Gold;
- batch jobs never compute the main dashboard's data (Kappa rule 6).

---

## 2. Bronze

- One row per Kafka message. The 61 GDELT columns are kept as **strings**, unchanged; the original line can be rebuilt exactly.
- Messages that can't be split into 61 fields are kept with `_parse_ok = false` and the whole message in `_raw_unparsed`.
- Metadata columns: `_parse_ok`, `_raw_unparsed`, `_envelope_version`, `_source_set`, `_source_file`, `_line_no`, `_batch_ts`, `_kafka_partition`, `_kafka_offset`, `_kafka_timestamp`, `_bronze_ingested_at` (72 columns in total).
- Partitioned by `days(_batch_ts)`. Exactly-once from Kafka (checkpointed offsets + Iceberg's idempotent commit).

---

## 3. Reference data (`lakehouse.ref.*`)

**Source:** `data/lookups/`, never edited. All fixes are applied in code ([streaming/reference/lookups.py](../streaming/reference/lookups.py)), and provenance is in [data/lookups/SOURCES.md](../data/lookups/SOURCES.md).

### 3.1 Files used

| File | Rows | Header | Problems found and handled |
|---|---|---|---|
| `CAMEO.eventcodes.txt` | 310 (20 root, 146 base, 144 full) | yes | 25 trailing spaces; `044` corrupted text; line 156 fuses `1056` and `106` |
| `CAMEO.goldsteinscale.txt` | 310 | yes | `106` missing (restored from the fused line) |
| `CAMEO.quadclass.txt` | 4 | yes | project-made from the codebook |
| `CAMEO.country.txt` | 261 | yes | 28 entries are not countries (25 regions, territories `WSB`/`GZS`, city `BAG`); old codes `ROM`, `TMP`, `IMY`, `MTN`; `SSD` missing |
| `CAMEO.type.txt` | 40 | yes | `UIS` listed twice (identical) |
| `FIPS.country.txt` | 274 | **no** | no ISO column; `RB`, `OC`, `YI` missing |
| `GEONAMES.countryInfo.txt` | ~250 | `#` comments | FIPS → ISO2/ISO3/continent; some FIPS codes need explicit mappings |

All files are tab-separated with CRLF line endings. `data/lookups` also holds the known-group, ethnic and religion files and `CAMEO.codebook.json` (reference only); the pipeline does not read them.

### 3.2 Seed job (`spark-ref-seed`, run once and whenever the lookups change)

1. Read each file with an explicit layout; trim every cell.
2. Fix: collapse exact duplicates; explicit corrections (`044`, the fused `1056`/`106` line); supplements for codes GDELT uses but the files lack (`106`, `SSD`, `RB`, `OC`, `YI`); codes with two different meanings would get a merged label `"A / B"` and `is_ambiguous` (none in the files used).
3. Derive: `cameo_countries.kind` (country / region / territory / city) and `iso3` (null for regions; territories and the city mapped to their country's ISO3, e.g. `GZS` → `PSE`, `BAG` → `IRQ`; `ROM` → `ROU`, `TMP` → `TLS`, `IMY` → `IMN`, `MTN` → `MNE`); `cameo_event_codes.level` and `quad_class` (from the root code: 01–05→1, 06–09→2, 10–14→3, 15–20→4).
4. **Assert, failing before anything is written:** keys unique, codes match their pattern, Goldstein ∈ [−10, 10], every country code classified.
5. Replace each `ref.*` table atomically; Iceberg keeps the previous snapshot.

| Table | Key | Columns |
|---|---|---|
| `ref.cameo_event_codes` | `code` | `level`, `label`, `is_ambiguous`, `goldstein_scale`, `root_code`, `base_code`, `quad_class` |
| `ref.quad_classes` | `quad_class` | `label`, `is_conflict`, `is_material` |
| `ref.cameo_countries` | `code` | `label`, `is_ambiguous`, `kind`, `iso3` |
| `ref.cameo_actor_types` | `code` | `label`, `is_ambiguous` |
| `ref.fips_countries` | `fips` | `name`, `iso2`, `iso3`, `continent` |
| `ref.iso_countries` | `iso3` | `iso2`, `name`, `continent`, `continent_name` (copied to ClickHouse `dim_country` by the Gold job) |

Silver reads the ref tables once at start-up: restart it after re-seeding.

---

## 4. Silver

**One application (`spark-silver`) with two streaming queries**, each reading `bronze.events` with its own checkpoint: `silver_events` → `silver.events` and `silver_events_quarantine` → `silver.events_quarantine`. Two queries rather than one `foreachBatch` writing both tables keep Iceberg's exactly-once sink, and deduplication applies to valid rows only. Both use the same rule function, so every row ends up in exactly one table.

### 4.1 Pipeline steps

| # | Step | Detail |
|---|---|---|
| 1 | Read | `readStream.format("iceberg").load("lakehouse.bronze.events")` |
| 2 | Hard rules | E01–E07 (§4.3) → failing rows go to quarantine, unchanged, with their reasons |
| 3 | Clean and type | `""` → null; trim; upper-case country codes; strings → int / double / date / timestamp; codes stay strings; `Geo_Type = 0` → the whole location group null; impossible coordinates nulled |
| 4 | Deduplicate | `withWatermark("dateadded_ts", D2)` + `dropDuplicatesWithinWatermark(["global_event_id"])`, RocksDB state store |
| 5 | Enrich | 11 broadcast left joins on the cached `ref.*` tables: event, base and root labels; QuadClass label; actor countries (label, kind, ISO3) and types; location countries (FIPS → name, ISO3) |
| 6 | Flag and derive | soft rules → `dq_flags` (§4.3); derived columns (§4.2); the `registered_domain` pandas UDF |
| 7 | Write | append to `silver.events`; checkpoint `s3a://gnip-lakehouse/checkpoints/silver_events` |

A row older than the deduplication watermark is dropped as late. For re-sent data that is intended: the original copy is already in Silver.

### 4.2 `silver.events` schema (83 columns, snake_case)

| Group | Columns |
|---|---|
| Identity and time | `global_event_id` BIGINT · `event_date` DATE · `dateadded_ts` TIMESTAMP UTC (**event-time column**) · `report_lag_days` INT · `is_late` BOOLEAN (lag > D3) |
| Actor 1 and actor 2 (`actor1_` / `actor2_`) | `code` · `name` · `country_code` · `country_label` · `country_kind` · `country_iso3` · `type1_code` · `type1_label` |
| Event | `is_root_event` · `event_code` · `event_label` · `event_base_code` · `event_base_label` · `event_root_code` · `event_root_label` · `quad_class` INT · `quad_class_label` · `goldstein_scale` DOUBLE · `num_mentions` · `num_sources` · `num_articles` INT · `avg_tone` DOUBLE |
| Derived | `is_conflict` (quad 3–4) · `is_material` (quad 2, 4) · `is_dyadic` · `is_cross_border` · `tone_category` (D5) |
| Locations (`actor1_geo_`, `actor2_geo_`, `action_geo_`) | `type` INT · `fullname` · `country_fips` · `country_name` · `country_iso3` · `adm1_code` · `adm2_code` · `lat` · `lon` DOUBLE · `feature_id` |
| Source | `source_url` · `source_domain` · `registered_domain` (**custom pandas UDF**, Public Suffix List: `news.bbc.co.uk` → `bbc.co.uk`) |
| Quality | `dq_flags` ARRAY<STRING> |
| Lineage | `_source_set` · `_source_file` · `_line_no` · `_kafka_partition` · `_kafka_offset` · `_batch_ts` · `_kafka_timestamp` · `_bronze_ingested_at` · `_silver_processed_at` |

Left in Bronze: `MonthYear`, `Year`, `FractionDate` (derivable or approximate) and the rarely populated actor attributes (Type2/Type3, known group, ethnic, religion; each ≤ 2.2% filled).
**Partitioning:** `days(dateadded_ts)` + `bucket(D8, global_event_id)`.

Silver is the conformed event layer: it keeps labels and attributes that no Gold table uses today, for queries, the analytics jobs and future Gold tables.

### 4.3 Validation rules

**Hard rules** (row → `silver.events_quarantine` with every reason that applies):

| Code | Rule |
|---|---|
| E01 | Bronze `_parse_ok = false` (reported alone) |
| E02 | `GlobalEventID` missing or not an integer (the deduplication key) |
| E03 | `Day` doesn't parse as `yyyyMMdd` |
| E04 | `DATEADDED` doesn't parse as `yyyyMMddHHmmss` |
| E05 | QuadClass ∉ {1, 2, 3, 4} |
| E06 | event code not 2–4 digits, or the code / base / root hierarchy is broken |
| E07 | Goldstein ∉ [−10, 10] or tone ∉ [−100, 100], or either is missing |

**Soft rules** (row kept; the code is added to `dq_flags`):

| Code | Rule |
|---|---|
| `unknown_event_code` / `unknown_actor_country` / `unknown_actor_type` / `unknown_geo_country` | code present but not in `ref.*`; the label stays null |
| `goldstein_mismatch` | Goldstein ≠ the lookup value for the event code |
| `quad_root_mismatch` | QuadClass ≠ the QuadClass of the root code |
| `coverage_inconsistent` | not (sources ≤ articles ≤ mentions) |
| `event_date_future` | event date after the publication date |
| `event_date_far_past` | report lag > 365 days |
| `geo_out_of_range` | latitude / longitude out of range; the coordinates are set to null |

Quarantine table: every Bronze column (unchanged) plus `reasons` and `_quarantined_at`; partitioned by `days(_batch_ts)`; not deduplicated (a record of everything rejected).

---

## 5. Gold

**One application (`spark-gold`) with seven streaming queries** (G4 runs one query per watermark). Each micro-batch is written by a `foreachBatch` sink to the Gold Iceberg table (system of record) and to ClickHouse (serving copy); both writes are retry-safe.

Spark 3.5 does not allow `pivot` or ranking window functions on streams: per-QuadClass counts are conditional sums, and ranking runs inside G3's `foreachBatch`.

| # | Table | Grain | Columns | Technique | Watermark / output mode | Sink |
|---|---|---|---|---|---|---|
| G1 | `gold.events_15m` | 15-min window (`dateadded_ts`) × action country (ISO3) | events; one count per QuadClass; conflict events; articles; article-weighted tone; stability index | tumbling window; conditional sums (streaming stand-in for pivot) | 30 min / **update** | `MergeSink` (upsert by window × country) |
| G2 | `gold.events_hourly_sliding` | 1-h window sliding every 15 min × action country | events | sliding window | 30 min / append | `GoldSink` |
| G3 | `gold.daily_by_event_date` (+ `_log`, `top_countries_daily`) | event date × action country × CAMEO root code | events; conflict events; late events; weighted tone (**custom UDAF**) | `foreachBatch`: batch totals appended to the log once, touched dates recomputed from the log and `MERGE`d; top 10 countries per date with `row_number` and a windowed share of the day | none (any lateness) / append + `MERGE` in the sink | `DailyByEventDateSink` |
| G4 | `gold.daily_by_event_date_wm` | event date × action country, per watermark | events | watermark on the event date: D6 (1 day, 7 days) | 1 or 7 days / append | `GoldSink` |
| G5 | `gold.dyads_daily` | day (`dateadded_ts`) × actor-1 country → actor-2 country (ISO3, directed, cross-border only) | events; conflict events; articles; article-weighted tone; stability index | tumbling 1-day window | 30 min / **update** | `MergeSink` (upsert by day × pair) |
| G6 | `gold.data_quality_15m` | 15-min window of `_batch_ts` × category (`valid` / `flag` / `quarantined` / `reason`) × code | rows | union of the Silver and quarantine streams; `_batch_ts` exists even when `DATEADDED` is unreadable | 30 min / append | `GoldSink` |

`gold.top_countries_daily`: event date × position (1–10): country, events, conflict share, share of the day. Rows that drop out of the top 10 are deleted by the `MERGE`. Kept in Gold (Iceberg only, no ClickHouse copy) for the window-function requirement; not on the dashboard.

**Output modes:**

- **Update (G1, G5):** every micro-batch re-emits the windows whose counts changed, so the dashboard shows the current window filling up. A window is *provisional* until the watermark passes its end, then *final*; the ClickHouse view labels it (`status`). The sink upserts, so each window is one row.
- **Append (G2, G4, G6):** a window is written once, when the watermark passes its end.
- **G3:** the query itself is stateless (append); the updating is a `MERGE` in `foreachBatch`, so G3 accepts reports of any lateness without unbounded streaming state. It recomputes touched dates from its small per-batch log, not from Silver (Silver is partitioned by publication time, not event date).

**Column rule:** Gold stores counts, sums and article-weighted means only. Shares and plain averages can't be combined across windows, days, countries or pairs, so the dashboard computes them from the counts. Exception: the top-10 table's shares, one row per (day, position), shown as they are.

**Metric definitions:**

| Metric | Definition |
|---|---|
| Article-weighted tone | Σ(`avg_tone` · `num_articles`) / Σ `num_articles` |
| Stability index | Σ(`goldstein_scale` · `num_articles`) / Σ `num_articles` |
| Conflict share | count(QuadClass 3–4) / count |
| Late reports | events whose report lag > D3 |

**Custom aggregate (UDAF):** the article-weighted tone in G3 is a pandas grouped-aggregate UDF (`weighted_mean`, [streaming/aggregations.py](../streaming/aggregations.py)). Spark runs it in its own aggregation (it can't share an `agg()` with native aggregates), joined back on the key; the log keeps the weight, so totals recombine batches exactly. G1 and G5 use the equivalent native Σ(v·w)/Σw expression.

---

## 6. Batch analytics (`lakehouse.analytics.*`)

Run on demand (`docker compose run --rm spark-analytics <job>`); downstream only. Results also go to ClickHouse (every run kept, keyed by `run_id`) for the separate analytics dashboard.

| Job | Technique (course requirement) | Input | Output |
|---|---|---|---|
| A1 Join, pivot and plan study ([analytics/a1_join_study.py](../analytics/a1_join_study.py)) | **`pivot`** (country × CAMEO root code); **unpivot** (`stack` of the 3 location groups into `analytics.event_locations`, written with `silver.events`' layout); **broadcast vs sort-merge vs storage-partitioned (bucketed) join**; multi-join; **partition pruning**; **caching**; executed plans and timings (AQE off, so the recorded plan is the plan that ran) | Silver, G3, `ref.*` | `analytics.country_root_pivot`, `analytics.event_locations`, `analytics.join_study` |
| A2 Conflict classifier ([analytics/a2_conflict_classifier.py](../analytics/a2_conflict_classifier.py)) | **MLlib** `Pipeline`: `StringIndexer` → `OneHotEncoder` → `VectorAssembler` → `LogisticRegression`, predicting `is_conflict` from actor types and countries, action country, feed, news domain (top 200 `registered_domain` + "other"), tone and coverage. No leakage (event codes, QuadClass, `is_material`, Goldstein are not features); split by time (earliest 80% / latest 20%); compared with the always-"no conflict" baseline | `silver.events` | `analytics.model_metrics` |

G1 is in update mode: analytics that read it use only its final windows (`window_end` ≤ newest window − 30 min), or the event-date tables.

**Unpivot query** (the shape A1 writes; usable ad hoc on `silver.events`):

```sql
SELECT global_event_id, dateadded_ts, role, geo_type, country_iso3, lat, lon
FROM silver.events
LATERAL VIEW stack(3,
  'actor1', actor1_geo_type, actor1_geo_country_iso3, actor1_geo_lat, actor1_geo_lon,
  'actor2', actor2_geo_type, actor2_geo_country_iso3, actor2_geo_lat, actor2_geo_lon,
  'action', action_geo_type, action_geo_country_iso3, action_geo_lat, action_geo_lon
) s AS role, geo_type, country_iso3, lat, lon
WHERE geo_type IS NOT NULL      -- Silver nulls a whole group when GDELT found no location
```

---

## 7. Spark requirements coverage

| Requirement (guidelines) | Where |
|---|---|
| Window functions, advanced aggregations | G1, G2, G5 time windows; G3 top 10 (`row_number`, `sum` over the day) |
| Pivot / unpivot | A1 (`pivot`, `stack`); G1 (conditional sums, the streaming stand-in for pivot) |
| Custom aggregation functions | `weighted_mean` pandas UDAF (G3) |
| Multi-stage transformations, chaining, custom UDFs | Silver (§4.1); `registered_domain` pandas UDF |
| Broadcast joins | Silver ⋈ `ref.*` (11 joins); A1 |
| Sort-merge joins, multi-join optimisation | A1 |
| Partition pruning, bucketing | `days(...)` / `months(...)` partitions; `bucket(D8, global_event_id)`; A1 (files pruned, join without shuffle) |
| Caching / persistence, execution plans | cached ref tables (Silver); `persist` in the Gold sinks; A1 (cached run, recorded plans) |
| Structured Streaming, output modes | append (Bronze, Silver, G2, G4, G6), update (G1, G5) |
| Watermarks, late data | Silver deduplication (1 day); G1, G2, G5, G6 (30 min); G4 (1 vs 7 days) vs G3 (any lateness) |
| State management, exactly-once | RocksDB state (deduplication, windows); checkpoints + Iceberg's idempotent sink; retry-safe `foreachBatch` sinks |
| Machine learning (MLlib) | A2 |

---

## 8. Decisions

| # | Decision | Choice |
|---|---|---|
| D1 | FIPS → ISO mapping | GeoNames `countryInfo.txt` (CC BY 4.0) added to `data/lookups` |
| D2 | Silver deduplication watermark | 1 day |
| D3 | `is_late` threshold | report lag > 1 day |
| D4 | Lookup codes with two meanings | merged label `"A / B"` + `is_ambiguous` |
| D5 | `tone_category` thresholds | < −1.5 negative, > +1.5 positive |
| D6 | Watermarks compared in G4 | 1 day and 7 days |
| D7 | Translated Events feed | included, tagged by `_source_set` |
| D8 | Silver bucket count | 16 |

---

## 9. Known limitations

- **No Iceberg maintenance job.** Every micro-batch commits a snapshot, and the `MERGE` tables (G1, G3, G5) leave replaced files on disk until snapshots expire; Iceberg never expires them by itself. Fine for the project's short, regularly reset runs. For long runs, expire by hand from `spark-sql`: `CALL lakehouse.system.expire_snapshots(table => '<ns.table>', older_than => TIMESTAMP '<...>', retain_last => 100)`, never past what Silver and Gold have already read (they read Bronze and Silver by snapshot).
- **DLQ messages stay in Kafka** (14-day retention); they don't reach the lakehouse.
- **The quarantine table is not deduplicated.**
- **Single Kafka broker, replication factor 1** (Docker Compose).
