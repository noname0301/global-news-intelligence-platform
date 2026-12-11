# Transformation Plan: Bronze → Silver → Gold (Events only)

**Status: APPROVED 2026-12-05 (defaults D1–D9).** Implemented: Bronze (§2), reference data (§3), Silver (§4), Gold G1, G2, G3, G4, G5, G8 (§5). Next: G6 optional; G7 dropped (2026-12-10).
**Scope:** GDELT Events only. Mentions were dropped on 2026-12-05 to simplify the project.
Open decisions are collected in §9.

Related: [PROGRESS.md](../PROGRESS.md) (Kappa rules, layer contract, late-data scenarios) and [eda/EDA_SUMMARY.md](../eda/EDA_SUMMARY.md) (data findings).

---

## 1. Overview

```text
Kafka ──▶ BRONZE ──────────▶ SILVER ─────────────────────────▶ GOLD ──────────────▶ ClickHouse ─▶ Superset
          raw strings,       typed, validated, deduplicated,   aggregates,          (ClickHouse copy written by the Gold sinks)
          lossless           enriched, one row per event       dashboard tables
                                  ▲
                    REF (static lookup tables, broadcast-joined)
```

| Layer | Job (Compose service) | Reads (as a stream) | Writes | Write mode |
|---|---|---|---|---|
| Bronze | `spark-bronze` ✅ | Kafka `gdelt.events.raw` | `bronze.events` | append |
| Ref | `spark-ref-seed` (one-off batch) | `data/lookups/*.txt` | `ref.*` | overwrite (static reference data) |
| Silver | `spark-silver` | `bronze.events` | `silver.events`, `silver.events_quarantine` | **append only** |
| Gold | `spark-gold` | `silver.events` | `gold.*` | every query writes through `foreachBatch`: append (closed windows; `GoldSink`, Iceberg append made retry-safe by batch-id snapshot tags, then ClickHouse) or `MERGE` (G3) |
| Analytics | batch jobs, run on demand | Silver/Gold tables | `analytics.*` | overwrite |

**Rules carried over from PROGRESS.md:**
- every hop from Bronze to Gold is a streaming job;
- Silver is append-only, because Gold reads it as a stream;
- only Gold may update rows in place;
- nothing streams from Gold;
- batch jobs never compute dashboard data from the event stream.

---

## 2. Bronze (done, for reference)

- One row per Kafka message. The 61 GDELT columns are kept as **strings**, unchanged.
- Metadata columns: `_parse_ok`, `_raw_unparsed`, `_envelope_version`, `_source_set`, `_source_file`, `_line_no`, `_batch_ts`, `_kafka_partition`, `_kafka_offset`, `_kafka_timestamp`, `_bronze_ingested_at`.
- Partitioned by `days(_batch_ts)`.

---

## 3. Reference data (`lakehouse.ref.*`)

**Source:** `data/lookups/`, committed to git and never edited. All fixes are applied in the seed job's code.

### 3.1 Files and findings (checked against both raw batches, 2,607 events)

| File | Rows | Header | Coverage of sample | Problems found |
|---|---|---|---|---|
| `CAMEO.eventcodes.txt` | 310 (20 root, 146 base, 144 full) | yes | 100% of Event/Base/RootCode | 25 trailing spaces; `044` corrupted text (`Ã’hirdÃ“`) |
| `CAMEO.goldsteinscale.txt` | 310 | yes | 100%; **all 109 values used equal the data** | none |
| `CAMEO.quadclass.txt` | 4 | yes | 100% | project-made from the codebook |
| `CAMEO.country.txt` | 261 | yes | 100% of Actor*CountryCode | **28 entries are not countries** (25 regions `AFR`, `EUR`, `SEA`, …; territories `WSB`, `GZS`; city `BAG`); old codes `ROM`, `TMP`, `IMY`, `MTN` differ from ISO3 |
| `CAMEO.type.txt` | 40 | yes | 100% | `UIS` listed twice (identical) |
| `CAMEO.knowngroup.txt` | 117 | yes | 100% | `CEM` = two different organisations; `WTO` twice |
| `CAMEO.ethnic.txt` | 646 | yes | 100% | `bod`, `moh`, `mon` each mean two groups; `srr` exact duplicate; `wel` typo duplicate; mixed case |
| `CAMEO.religion.txt` | 31 | yes | 100% | none |
| `FIPS.country.txt` | 274 | **no** | 100% of all `*Geo_CountryCode` (82 codes) | no ISO column (see D1) |
| `GEONAMES.countryInfo.txt` | ~250 countries | `#` comments, `#ISO…` header | used for FIPS → ISO2/ISO3/continent and `ref.iso_countries` | some FIPS codes have no GeoNames match (explicit mappings in `lookups.py`) |

The known-group, ethnic and religion files are kept in `data/lookups` but **not seeded** since 2026-12-10: Silver no longer keeps those columns (each ≤ 2.2% populated, unused).

All files are tab-separated with CRLF line endings.

### 3.2 Seed job: `spark-ref-seed` (batch, run once and whenever the lookups change)

1. Read each file with an explicit schema and a per-file header setting; trim; strip `\r`.
2. Fix:
   - drop exact duplicates;
   - explicit corrections (`044` → `Meet at a 'third' location`, the fused `1056`/`106` line);
   - merge codes with genuinely different meanings into one label (`"A / B"`) with `is_ambiguous = true` (none left in the seeded files since 2026-12-10; the known-group and ethnic files, where they were, are not seeded).
3. Derive:
   - `cameo_countries.kind` (country / region / territory / city) and `iso3` (null for regions; territories and the city mapped to their country's ISO3, e.g. `GZS` → `PSE`, `BAG` → `IRQ`; `ROM` → `ROU`, `TMP` → `TLS`, `IMY` → `IMN`, `MTN` → `MNE`);
   - `cameo_event_codes.level`;
   - `cameo_event_codes.quad_class` from the root code (01–05→1, 06–09→2, 10–14→3, 15–20→4, verified against the data). A separate `eventroot_quadclass` table was dropped on 2026-12-10: the root rows of `cameo_event_codes` carry the same mapping.
4. **Assert, failing the job on any violation:** keys unique, codes match their pattern, Goldstein ∈ [-10, 10].
5. Overwrite `ref.*`. Iceberg keeps the previous snapshot, so a bad seed can be rolled back.

| Table | Key | Columns |
|---|---|---|
| `ref.cameo_event_codes` | `code` | `level`, `label`, `is_ambiguous`, `goldstein_scale`, `root_code`, `base_code`, `quad_class` |
| `ref.quad_classes` | `quad_class` | `label`, `is_conflict`, `is_material` |
| `ref.cameo_countries` | `code` | `label`, `is_ambiguous`, `kind`, `iso3` |
| `ref.cameo_actor_types` | `code` | `label`, `is_ambiguous` |
| `ref.fips_countries` | `fips` | `name`, `iso2`, `iso3`, `continent` (D1) |
| `ref.iso_countries` | `iso3` | `iso2`, `name`, `continent`, `continent_name` (copied to ClickHouse `dim_country` by the Gold job) |

---

## 4. Silver

**One application (`spark-silver`) with one streaming query per output table**, each reading `bronze.events` with its own checkpoint.

The alternative, one query writing several tables from `foreachBatch`, was rejected: Spark only guarantees at-least-once for writes made inside `foreachBatch`. All queries share the same transformation functions, so a row's classification (valid or quarantined) is decided by one piece of code.

| Query | Output |
|---|---|
| `silver_events` | `silver.events` |
| `silver_events_quarantine` | `silver.events_quarantine` |

### 4.1 Pipeline steps

| # | Step | Detail |
|---|---|---|
| 1 | Read | `readStream.format("iceberg").load("lakehouse.bronze.events")` |
| 2 | Split unparsed | `_parse_ok = false` → quarantine, reason `E01_unparsed` |
| 3 | Clean | `""` → null; trim; upper-case FIPS and CAMEO country codes; `Geo_Type = 0` → null the whole location group |
| 4 | Cast and rename | see §4.2; failed casts become null and are caught in step 5 |
| 5 | Validate | hard rules → quarantine; soft rules → `dq_flags` (§4.3) |
| 6 | Deduplicate | `withWatermark("dateadded_ts", <D2>)` + `dropDuplicatesWithinWatermark(["global_event_id"])` (RocksDB state store) |
| 7 | Enrich | broadcast joins with `ref.*` |
| 8 | Derive | business columns (§4.2) and the `registered_domain` UDF |
| 9 | Write | append to `silver.events`; checkpoint `s3a://gnip-lakehouse/checkpoints/silver_events` |

**Deduplication and late data:** a row whose `dateadded_ts` is older than the watermark is dropped as late. That's intended for duplicates. A genuinely new but very late batch (late-data scenario 4) is also dropped if it falls outside the window; this shows up in `numRowsDroppedByWatermark`.

### 4.2 `silver.events` schema (snake_case)

Dropped from Bronze: `MonthYear` and `Year` (derivable) and `FractionDate` (approximate). They remain in Bronze.

| Group | Columns |
|---|---|
| Identity and time | `global_event_id` BIGINT · `event_date` DATE · `dateadded_ts` TIMESTAMP UTC (**event-time column**) · `report_lag_days` INT · `is_late` BOOLEAN (lag > D3) |
| Actor 1 and actor 2 (prefix `actor1_` / `actor2_`) | `code` · `name` · `country_code` · `country_label` · `country_kind` · `country_iso3` · `type1_code` · `type1_label` |
| Event | `is_root_event` BOOLEAN · `event_code` · `event_label` · `event_base_code` · `event_base_label` · `event_root_code` · `event_root_label` · `quad_class` INT · `quad_class_label` · `goldstein_scale` DOUBLE · `num_mentions` · `num_sources` · `num_articles` INT · `avg_tone` DOUBLE |
| Derived | `is_conflict` (quad 3–4) · `is_material` (quad 2, 4) · `is_dyadic` · `is_cross_border` · `tone_category` (D5) |
| Locations: `actor1_geo_`, `actor2_geo_`, `action_geo_` | `type` INT · `fullname` · `country_fips` · `country_name` · `country_iso3` (D1) · `adm1_code` · `adm2_code` · `lat` · `lon` DOUBLE · `feature_id` |
| Source | `source_url` · `source_domain` · `registered_domain` (**custom pandas UDF**: `news.bbc.co.uk` → `bbc.co.uk`; consumer: A2, since G7 was dropped) |
| Quality | `dq_flags` ARRAY<STRING> |
| Lineage | `_source_set` · `_source_file` · `_line_no` · `_kafka_partition` · `_kafka_offset` · `_batch_ts` · `_kafka_timestamp` · `_bronze_ingested_at` · `_silver_processed_at` |

Type2/Type3, known group, ethnic and religion codes are **not carried into Silver** (each ≤ 2.2% populated, unused; removed 2026-12-10). They remain in Bronze. `num_mentions`, `num_sources` and `num_articles` are the Events table's own coverage counts for the first 15 minutes; they don't need the Mentions dataset.

**Partitioning:** `days(dateadded_ts)` and `bucket(16, global_event_id)`.

### 4.3 Validation rules

**Hard rules** (row → `silver.events_quarantine` with every reason that applies):

| Code | Rule |
|---|---|
| E01 | Bronze `_parse_ok = false` |
| E02 | `global_event_id` missing or not an integer |
| E03 | `event_date` doesn't parse as `yyyyMMdd` |
| E04 | `dateadded_ts` doesn't parse as `yyyyMMddHHmmss` |
| E05 | `quad_class` ∉ {1, 2, 3, 4} |
| E06 | `event_code` not 2–4 digits, or the code/base/root hierarchy is broken |
| E07 | `goldstein_scale` ∉ [-10, 10] or `avg_tone` ∉ [-100, 100] |

**Soft rules** (row kept; the code is added to `dq_flags`):

| Code | Rule |
|---|---|
| `unknown_event_code` / `unknown_actor_country` / `unknown_actor_type` / `unknown_geo_country` | code not in `ref.*`; the label stays null |
| `goldstein_mismatch` | `goldstein_scale` ≠ lookup value for `event_code` |
| `quad_root_mismatch` | `quad_class` ≠ the `quad_class` of the `event_root_code` row in `ref.cameo_event_codes` |
| `coverage_inconsistent` | not (`num_sources` ≤ `num_articles` ≤ `num_mentions`) |
| `event_date_future` | `event_date` > date(`dateadded_ts`) |
| `event_date_far_past` | `report_lag_days` > 365 |
| `geo_out_of_range` | lat/lon out of range; the coordinates are set to null |

**Quarantine table:** every Bronze column (unchanged) plus `reasons` ARRAY<STRING>, `_quarantined_at` and lineage.

**Invariant** (checked in e2e): Bronze rows = Silver rows + quarantine rows + duplicates removed.

### 4.4 Locations: unpivot at query time (no Silver table)
A `silver.event_locations` table (one row per event per location role) was removed on 2026-12-10: it duplicated `silver.events` and nothing read it. Queries that need one row per location unpivot the three groups when they run:

```sql
SELECT global_event_id, role, geo_type, country_iso3, lat, lon
FROM silver.events
LATERAL VIEW stack(3,
  'actor1', actor1_geo_type, actor1_geo_country_iso3, actor1_geo_lat, actor1_geo_lon,
  'actor2', actor2_geo_type, actor2_geo_country_iso3, actor2_geo_lat, actor2_geo_lon,
  'action', action_geo_type, action_geo_country_iso3, action_geo_lat, action_geo_lon
) s AS role, geo_type, country_iso3, lat, lon
WHERE geo_type IS NOT NULL      -- Silver nulls a whole group when GDELT found no location
```

This covers the **unpivot** requirement (in A6).

---

## 5. Gold

**One application (`spark-gold`) with one streaming query per Gold table**, each reading `silver.events` as a stream.

**Probed on this stack (Spark 3.5.9):** `pivot` and ranking window functions such as `rank()` are **not allowed on streams**, so they run inside `foreachBatch` or in the analytics jobs (§6). Unpivot, time-window aggregation (append and update), chained stateful operators, `dropDuplicatesWithinWatermark` and stream-static broadcast joins all work.

| # | Table | Grain | Technique | Watermark / output | Write | Used by |
|---|---|---|---|---|---|---|
| G1 | `gold.events_15m` | 15-min window × `country_iso3` (from `action_geo_country_iso3`); one count column per QuadClass | **Tumbling window** on `dateadded_ts`: event count, conflict and late counts, Σ articles, **article-weighted tone** and **stability index** (weighted Goldstein), **conditional sums per QuadClass** (the streaming equivalent of a pivot). Only additive values and weighted means: ratios and plain means are computed in the dashboard from these (per-window shares, plain averages and mentions were dropped 2026-12-10, never read) | 30 min / **update** (since 2026-12-10; was append) | `MERGE` | All event charts: open windows included, `status` = provisional / final |
| G2 | `gold.events_hourly_sliding` | 1-h window sliding every 15 min × country | **Sliding window** | 30 min / append | append | Smoothed trends, anomaly input |
| G3 | `gold.daily_by_event_date` | `event_date` × country × root code | `foreachBatch`: append the batch's partial totals to `gold.daily_by_event_date_log` (once per batch id), **recompute** the touched `event_date`s from that log, `MERGE` into Gold. Idempotent, so safe on retry. Also writes `gold.top_countries_daily` using `rank()`. | none / update | `MERGE` | Late-data scenario 2 |
| G4 | `gold.daily_by_event_date_wm` | `event_date` × country (no root code, to keep state small) | Streaming aggregation **with a watermark on `event_date`** (D6: 1 day vs 7 days) | 1 or 7 days / append | append | Late-data scenario 1, measured against G3 |
| G5 | `gold.dyads_daily` | 1-day window (`dateadded_ts`) × `actor1_iso3` → `actor2_iso3` (directed; cross-border pairs of two known countries only) | events, conflict and material-conflict counts, Σ articles, article-weighted tone and stability index (additive / re-aggregatable; shares computed downstream). **Built 2026-12-10 in update mode + `MERGE`** (plan: append, 1 h watermark): today's pairs are visible before the day closes, and the 2-hour dev e2e can verify it (an append-mode day never closes in 2 hours) | 30 min / **update** | `MERGE` | Country-pairs table, **GraphFrames** input (A4) |
| G6 | `gold.country_alerts` | one row per alert | **Arbitrary stateful processing** (`applyInPandasWithState`) per country: keeps a rolling baseline of 15-min event counts and emits an alert when a window exceeds it (D7), with an event-time state timeout | event-time timeout / append | append | Alerts panel, Grafana |
| ~~G7~~ | ~~`gold.sources_daily`~~ | **Dropped 2026-12-10** (out of scope). Was: 1-day window × `registered_domain` | — | — | — | `registered_domain` is now used by A2 (source as a feature) |
| G8 | `gold.data_quality_15m` | 15-min window of `_batch_ts` × `category` (`valid` / `flag` / `quarantined` / `reason`) × `code` | **Union of streams**: `silver.events` + quarantine | 30 min / append | append | Data-quality dashboard, alerts |

**G1 in update mode (2026-12-10):** G1 was built in append mode, then an update-mode copy (G1L, `gold.events_15m_live`) was added for the dashboard's open windows. Its closed windows equalled G1 exactly, so the two were merged: `gold.events_15m` is now produced in update mode and upserted by `MERGE`; the ClickHouse view's `status` column (provisional / final) carries the difference. Append mode remains in G2, G4 and G8.

**Column rule (2026-12-10):** Gold tables store counts, sums and article-weighted means only. Ratios (shares) and plain means are not stored: they can't be combined across windows, days, countries or pairs, so the dashboard computes them from the counts. Applied to G1 (5 columns removed), G2 (`conflict_share`), G3 (`conflict_share`, `mentions`, `avg_goldstein`, and the log's `mentions`, `goldstein_sum`, `goldstein_n`) and G4 (keeps only `events`: it measures completeness against G3). G3 keeps `weighted_tone`, the output of the custom UDAF. The top-10 table keeps `conflict_share` and `share_of_day`: one row per (day, position), shown as is.

**Implementation notes (G3, G4):**
- G3 recomputes touched event dates from a per-batch log table (`gold.daily_by_event_date_log`), not from `silver.events`. Silver isn't partitioned by event date, so that would scan all of Silver every batch.
- The weighted-tone UDAF runs in its own aggregation and is joined back (Spark rejects mixing it with native aggregates, also in batch mode).
- G4's grain is event date × country (no root code), to keep the streaming state small.
- Details in PROGRESS.md section 5c.

**Implementation notes (G1, G8):**
- G1's grain is window × country, with one count column per QuadClass.
- Weighted tone and stability index use a native Σ(v·w)/Σw expression, because Spark rejects a pandas UDAF in the same `agg()` as native aggregates.
- G8 leaves out quarantined messages that have no batch time.

Details in PROGRESS.md section 5.

**Metric definitions:**

| Metric | Definition |
|---|---|
| Article-weighted tone | Σ(`avg_tone` · `num_articles`) / Σ `num_articles` |
| Stability index | Σ(`goldstein_scale` · `num_articles`) / Σ `num_articles` |
| Conflict share | count(quad 3–4) / count |
| Material conflict share | count(quad 4) / count |

Rolling 7-day versions are computed when queried, in ClickHouse or the analytics jobs.

**Custom aggregate (UDAF):** article-weighted tone as a pandas grouped-aggregate UDF (`weighted_mean`, `streaming/aggregations.py`). Spark 3.5 runs it in streaming aggregations, but never in the same `agg()` as native aggregates, so it runs in its own aggregation in G3's `foreachBatch` and is joined back; G1/G2 use the equivalent native Σ(v·w)/Σw expression.

---

## 6. Batch analytics (downstream, `analytics.*`)

These read Silver and Gold, never feed the main dashboards' event counts (Kappa rule 6), and run on demand. **Reduced on 2026-12-10 to what the requirements still need** (§7): everything else is already covered by the streaming layers.

| Job | Technique (course requirement) | Input | Output |
|---|---|---|---|
| A6 Join, pivot and plan study (**built 2026-12-11**, [analytics/a6_join_study.py](../analytics/a6_join_study.py)) | **`pivot`** (country × CAMEO root code) and **unpivot** (`stack` of the 3 location groups, §4.4, written as a scratch table with `bucket(16, global_event_id)`); **sort-merge vs broadcast vs bucketed join** of `silver.events` ⋈ that unpivot; **partition pruning**; **cache/persist**; `explain()` plans and timings | Silver, G3 | report material |
| A2 Conflict classifier (**built 2026-12-11**, [analytics/a2_conflict_classifier.py](../analytics/a2_conflict_classifier.py): logistic regression, time split, no saved model) | **MLlib** pipeline (indexers, encoder, assembler, LogisticRegression / RandomForest) predicting `is_conflict` from actor types, countries, source (`registered_domain`, the Silver UDF; top-N + "other") and tone; metrics. Event code and QuadClass are **not** features (they define `is_conflict`) | `silver.events` | `analytics.model_metrics` + saved model |
| A4 Country relations graph | **GraphFrames**: PageRank, connected components, conflict-weighted edges (needs the GraphFrames package in the Spark image) | G5 | `analytics.country_graph_*` |

G1 is in update mode: analytics read only its **final** windows (`window_end` ≤ newest window − 30 min), or the event-date tables.

**Dropped 2026-12-10:** A1 Country profiles (its `pivot` moved to A6), A3 Country clusters (MLlib already covered by A2), A5 Actor network (GraphFrames already covered by A4; actor names are noisy), A7 Statistics / time series (dropped 2026-12-11: window functions are already covered by Gold; *statistics / time series* is listed under Advanced Analytics with MLlib and GraphFrames, which A2 and A4 cover), A8 Table maintenance (not a course requirement; see the note below).

**Known limitation, no maintenance job:** every micro-batch commits an Iceberg snapshot (wall-clock driven), and the MERGE tables (G1, G5, G3) leave the files they replace on disk until snapshots expire; Iceberg never expires them by itself. Fine for the short, regularly reset runs of this project. For the 30 GB backfill, use few large micro-batches (unpaced or high `--speed`). If disk runs low, expire by hand from `spark-sql`: `CALL lakehouse.system.expire_snapshots(table => '<ns.table>', older_than => TIMESTAMP '<...>', retain_last => 100)`, never past what Silver / Gold have already read (they read Bronze / Silver by snapshot). Report material for the Data Storage and Fault Tolerance lessons.

---

## 7. Spark requirements coverage

| Requirement (guidelines) | Where |
|---|---|
| Window functions, advanced aggregations | G1, G2 (time windows); G3 `foreachBatch` (`rank`, `row_number`, windowed share) |
| Pivot / unpivot | A6 (`pivot` → `analytics.country_root_pivot`, `stack` unpivot → `analytics.event_locations`); G1 (conditional sums, the streaming stand-in for pivot) |
| Custom aggregation functions | Weighted-tone pandas UDAF `weighted_mean` (implemented in G3) |
| Multi-stage transformations, chaining, UDFs | Silver §4.1; `registered_domain` pandas UDF |
| Broadcast joins | Silver ⋈ `ref.*` (11 broadcast joins on 5 tables) |
| Sort-merge joins, multi-join optimisation | A6; Silver's broadcast chain (`explain()`) |
| Partition pruning, bucketing | `days(...)` partitions; `bucket(16, global_event_id)`; A6 |
| Caching / persistence, execution plans | Silver (cached ref tables), Gold sinks (`persist`), A6 (`explain()`, cache comparison) |
| Structured Streaming, output modes | every Silver and Gold query; **append** (G2, G4, G8), **update** (G1, G5, upserted by `MERGE`); G3 runs in append mode with a `MERGE` inside `foreachBatch` |
| Watermarks, late data | Silver deduplication; G1, G2, G4–G8; late-data scenarios 1, 2, 4, 5 |
| State management, exactly-once | deduplication state, window state, `applyInPandasWithState` (G6); checkpoints with the Iceberg sink; idempotent `MERGE` (G3) |
| MLlib, GraphFrames, statistics, time series | A2 (MLlib), A4 (GraphFrames); statistics / time series not built (A7 dropped) |

---

## 8. Infrastructure changes this plan needs

> **Historical (pre-implementation plan, approved 2026-12-05).** What was actually built, and when, is recorded in [PROGRESS.md](../PROGRESS.md).

| Change | Why |
|---|---|
| Spark image: add `pandas`, `pyarrow` (pinned, checked against PySpark 3.5) | `pandas_udf`, `applyInPandasWithState`, UDAF |
| Spark image: add GraphFrames for Spark 3.5 / Scala 2.12 | A4 |
| RocksDB state store for Silver and Gold | bounded memory for state |
| Mount `./data/lookups` into the Spark containers (read-only) | ref seed job |
| `SPARK_WORKER_CORES` 2 → **6** (or a second worker) | Bronze 1 + Silver 2 + Gold 2 + ad-hoc 1 |
| New Compose services `spark-ref-seed`, `spark-silver`, `spark-gold` | one driver per job |
| `scripts/e2e_test.ps1`: add Silver and Gold checks | regression test (§10) |

---

## 9. Decisions needed (my defaults in **bold**)

| # | Decision | Default |
|---|---|---|
| D1 | FIPS → ISO: add GeoNames `countryInfo.txt` (CC-BY) to `data/lookups/` | **Yes** (Superset maps need ISO codes) |
| D2 | Silver deduplication watermark | **1 day** |
| D3 | `is_late` threshold | **report lag > 1 day** |
| D4 | Ambiguous lookup codes (CEM, bod, moh, mon; moot since 2026-12-10, their files are not seeded) | **merged label `"A / B"` + `is_ambiguous`** |
| D5 | `tone_category` thresholds | **< −1.5 negative, > +1.5 positive** |
| D6 | Watermark lengths compared in G4 | **1 day and 7 days** |
| D7 | G6 alert rule | **15-min count > 3× rolling 24-h average and ≥ 20 events; state timeout 24 h** |
| D8 | Include the translated Events feed (`*.translation.export.CSV`) | **Yes**, tagged by `_source_set` |
| D9 | Silver bucket count | **16** (revisit after the backfill benchmark) |

---

## 10. Testing and done criteria

> **Historical (pre-implementation plan, approved 2026-12-05).** What was actually built, and when, is recorded in [PROGRESS.md](../PROGRESS.md).

**Unit tests** (in the Spark image):
- casts and null handling;
- each hard rule and soft flag;
- ref seed assertions and fixes;
- derived columns;
- the `registered_domain` UDF;
- the G6 alert logic.

**E2E additions:**
1. `ref.*` keys are unique, and the sample produces no `unknown_*` flags.
2. Bronze = Silver + quarantine + duplicates removed.
3. Re-send a batch (`--force`): Silver unchanged.
4. Restart `spark-silver` and `spark-gold`: no row changes.
5. G1 totals equal Silver counts in closed windows; G3 totals equal Silver counts grouped by `event_date`.

**Done when:** all of the above pass on the sample batches, and every Gold table is non-empty after its watermark passes.

---

## 11. Build order (after approval)

> **Historical (pre-implementation plan, approved 2026-12-05).** What was actually built, and when, is recorded in [PROGRESS.md](../PROGRESS.md).

1. **Image and infrastructure** (§8).
2. **Ref seed job and tests.**
3. **Silver:** events and quarantine, with tests and e2e checks (`event_locations` built, then removed 2026-12-10, §4.4).
4. **Gold**, in this order:
   - G1 (windowed aggregate), G8 (quality);
   - G3 (`MERGE`), G4;
   - G5 (built 2026-12-10; G7 dropped);
   - G6 (stateful alerts).
5. **Analytics A6, A2, A4**, after the backfill provides meaningful volume.
