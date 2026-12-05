# EDA Summary: GDELT 2.0 Events + Mentions (batch `20260101000000`)

> **Scope change (2026-12-05):** Mentions were dropped from the project; only the Events dataset is processed, and the mentions raw files were deleted. The Mentions findings below are kept as a historical record of the EDA, but no longer apply to the pipeline. [eda_output.txt](eda_output.txt) still contains the full original output; the Mentions analysis code was removed from `eda_gdelt.py`, so re-running it prints the Events sections only.

Script: [eda_gdelt.py](eda_gdelt.py), full output: [eda_output.txt](eda_output.txt).
Scope: **one 15-minute batch** (00:00 UTC, 1 Jan 2026). Distributions are specific to that batch. It is a holiday midnight batch and is US-heavy. Use it to understand structure and data quality. Do not use it for volume planning beyond rough orders of magnitude.

## 1. File format (verified against raw data)

| | Events (`*.export.CSV`) | Mentions (`*.mentions.CSV`) |
|---|---|---|
| Rows | 1,562 | 2,104 |
| Columns | 61, fixed on every row | 16, fixed on every row |
| Delimiter / header | Tab, no header row (the `.CSV` extension is misleading) | Tab, no header row |
| Encoding | UTF-8 (contains non-ASCII place names) | ASCII in this sample |
| Size | ~0.64 MB | ~0.45 MB |
| Grain | 1 row = 1 event (`GlobalEventID` unique) | 1 row = 1 mention of 1 event in 1 document |

Column order: 5 date fields, Actor1 ×10, Actor2 ×10, 10 action fields, Actor1Geo ×8, Actor2Geo ×8, ActionGeo ×8, `DATEADDED`, `SOURCEURL`.
**The schema docs do not state column positions or the column count.** The parser must hard-code this order (see `EVENT_COLS` in the script).

Rough volume, if this batch is representative: ~1.5k events and ~2k mentions per 15 min, so about 150k events/day, about 200k mentions/day and about 55M events/year. Historical backfill through Kafka gives you as much volume as you choose to replay.

## 2. Discrepancies: schema docs vs. observed data (per AGENTS.md rule 8)

1. **`Geo_Type = 0` exists** (ActionGeo 4.7%, Actor1Geo 15.5%, Actor2Geo 38.3%) and means "no geographic match". The documented lookup lists only 1–5.
2. **`Geo_FeatureID` is not always numeric and not blank for types 1/2/5.** For country and state matches it holds codes such as `UP`, `NY` or `AE`, and some IDs are negative (`-1580121`). Store it as a **string**.
3. **`MentionSourceName` and `MentionIdentifier` are strings** (domains and URLs). The codebook says Integer.
4. **Character offsets use `-1` as a sentinel** for "not found": Actor2 38.8%, Actor1 10.0%, Action 0.9%. This is undocumented. Also, 40 rows (1.9%) have `ActionCharOffset > MentionDocLen`. Treat offsets as approximate.
5. **`NumMentions` / `NumArticles` ≠ Mentions row count.** `NumArticles` exceeds the number of mention rows for 87.5% of events (median ratio 4×; totals 8,924 vs 2,089). The Mentions file holds about one row per (event, document) and does not reproduce those counts. `NumSources` does equal the number of distinct mention sources for 100% of events. `NumMentions == NumArticles` for 97.6% of events, and their Spearman correlation is 1.0, so the two columns are redundant.
6. **Actor country codes and geo country codes use different code systems.** `Actor*CountryCode` uses CAMEO alpha-3 (`USA`, `GBR`, `CHN`). `*Geo_CountryCode` uses FIPS 10-4 alpha-2 (`US`, `UK`, `CH` = China, `IS` = Israel, `AS` = Australia, `NI` = Nigeria, `UP` = Ukraine, `RS` = Russia). **FIPS is not ISO.** You need a mapping table before joining or comparing the two, and before drawing Superset maps, which expect ISO codes.

## 3. Key data characteristics

**Time**
- `DATEADDED` has a single value per file (`20260101000000`) and matches the filename stamp. It is clean and ordered, which makes it a good **event-time field for streaming**.
- `Day` (event date) is **late by up to a year**: 98.3% of events fall on the same day, 0.4% are 1 day late, 0.4% are 3–7 days late, and **1.0% (15 events) carry `Day=20250101`**. Those 15 come from articles published on 31 Dec 2025, which looks like a year-boundary date-resolution artifact.
- In Mentions, 99.3% of rows refer to events first recorded in the same batch (`EventTimeDate == MentionTimeDate`). The other 0.7% re-mention events recorded 1 day to 1 year earlier. The oldest `EventTimeDate` is 2025-01-01, so the late-data tail is long.
- `FractionDate` is approximate (error up to 0.011), as documented. Do not use it.

**Actors**
- Actor1 is present in 88.5% of events, Actor2 in 63.7%. Both are present (a dyadic event) in 52.2%. No event lacks both.
- Actor country codes are much sparser: Actor1 56.2%, Actor2 37.0%. Only 17.9% of events have both country codes, i.e. a country dyad; 48.6% of those are same-country.
- KnownGroup, Ethnic, Religion and Type2/Type3 codes are each under 1% populated, so they are almost useless. Type1Code is 43% populated (GOV, JUD, COP, ...).
- The top cross-country dyads are USA→ISR, UKR→RUS, USA→CHN, CHN→USA.

**Event classification**
- 67.9% of `EventCode` values have a leading zero, so they **must be strings**. Code lengths are 3 or 4.
- The `EventCode` ⊃ `EventBaseCode` ⊃ `EventRootCode` hierarchy is 100% consistent, across 88 / 78 / 19 distinct codes.
- `GoldsteinScale` is fully determined by `EventCode` (no code has more than one value), and `EventRootCode` determines `QuadClass` (consistent mapping). Both can be reproduced or validated from lookup tables.
- QuadClass split: Verbal Cooperation 55.2%, Material Conflict 17.2%, Verbal Conflict 14.9%, Material Cooperation 12.7%.
- `IsRootEvent = 1` for 48.7% of events.

**Coverage and tone** (heavily right-skewed)
- `NumMentions`: median 4, p99 31, max 218.
- `NumSources`: median 1, max 13.
- `AvgTone`: mean −2.6, range −13.8 to +10.3. Coverage is mostly negative.
- Spearman correlation of Goldstein vs AvgTone is **0.29**. They are related but different signals, as the codebook warns.
- Mean tone by class: Material Conflict −5.0, Verbal Conflict −3.5, Material Cooperation −3.0, Verbal Cooperation −1.6.
- `AvgTone` ≈ mean(`MentionDocTone`) for 98% of events (within 0.01).

**Geography**
- `ActionGeo` is the best-populated location group (95.3%). Lat/long values are all in valid ranges.
- Resolution: city-level matches (types 3 and 4) make up 58%, state-level 25% and country-level 13%.
- 5 FeatureIDs have more than one spelling of `Fullname`, which confirms the codebook advice to group by FeatureID.

**Sources**
- 289 distinct `SOURCEURL`s across 1,562 events, an average of 5.4 events per article. There are 120 distinct domains.
- In Mentions, all rows have `MentionType = WEB`. There are 130 sources and 363 documents.
- `MentionDocTranslationInfo` is 100% blank in this batch, because this is the English feed. The translingual feed is a separate GDELT file set. `Extras` is 100% blank.
- `InRawText` is 0 for 57% of mentions. Mean confidence is 67.6 when `InRawText = 1` and 24.8 when it is 0.

**Duplicates**
- Events have no duplicate rows, even ignoring the ID.
- Mentions have no duplicate (`GlobalEventID`, `MentionIdentifier`) pairs.
- Duplicates will appear through **replay and backfill** (Kafka at-least-once delivery), not from the source. Deduplicate on these keys.

## 4. Relationships

```
                 1 : N   (100% of events have >=1 mention; mean 1.34, max 22)
Events.GlobalEventID ───────────────> Mentions.GlobalEventID
Events.DATEADDED  ==  Mentions.EventTimeDate         (for first-batch mentions)
Events.SOURCEURL  ∈   Mentions.MentionIdentifier     (100% of events)
Events.NumSources ==  count(distinct MentionSourceName)
Events.AvgTone    ≈   avg(MentionDocTone)            (98%)
EventCode → EventBaseCode → EventRootCode → QuadClass     (strict hierarchy)
EventCode → GoldsteinScale                                (deterministic)
Actor*CountryCode (CAMEO-3)  ⟷ needs mapping ⟷  *Geo_CountryCode (FIPS-2)
```

- **Referential integrity across batches:** 11 events (0.7%) referenced in this Mentions file are *not* in this Events file, because they are older events. A stream-stream join therefore needs either long state retention or a lookup against the Silver events table in Iceberg.
- **Natural graphs:**
  - Actor-country dyads: countries are vertices; a directed edge carries count, average Goldstein and average tone.
  - Source co-coverage: sources are linked when they cover the same event. This batch already has 187 edges and shows clear syndication clusters, for example `katv.com`–`keprtv.com`–`nebraska.tv`.

## 5. Metrics for the Gold layer and dashboards

| Metric | Definition | Grain / use |
|---|---|---|
| Event volume | count(events) | 15-min, hour or day × ActionGeo country × root code. Trend charts |
| Conflict share | (Q3 + Q4) / all | country × day. Conflict monitor |
| Material conflict share | Q4 / all | country × day. Escalation alert |
| Stability index | Σ(Goldstein · NumArticles) / Σ NumArticles | country × day, rolling 7-day |
| Weighted tone | Σ(AvgTone · NumArticles) / Σ NumArticles, plus % negative | country, dyad, topic |
| Media attention | Σ NumArticles, distinct sources, distinct domains | event or country. Top stories |
| Prominence | % IsRootEvent; % mentions with SentenceID ≤ 3 | event importance |
| Dyad relationship score | avg Goldstein and count per (Actor1Country → Actor2Country) | geopolitical relations, graph |
| Mention delay / story longevity | MentionTimeDate − EventTimeDate; % of re-mentions of events older than 1 day | late data, story lifetime |
| Extraction quality | avg Confidence, % InRawText | data-quality dashboard, filters |
| Geo precision | % ActionGeo type ≥ 3; % Geo_Type = 0 | data-quality dashboard |
| Source diversity / syndication | sources per event; co-coverage degree, PageRank | media network |
| Volume anomaly | z-score of hourly volume vs. rolling mean | per country. Alerting |

## 6. How the data maps to the Spark requirements

| Requirement | Concrete use on this data |
|---|---|
| **Window functions** | `rank()` of top-N countries or root codes per day; `lag()` for day-over-day volume change; rolling 7-day average tone and stability; `percent_rank` of attention |
| **Pivot / unpivot** | Pivot country × QuadClass counts. **Unpivot** the three geo groups (Actor1Geo, Actor2Geo, ActionGeo) into a long `event_location` table, and Actor1/Actor2 into a long `event_actor` table |
| **Custom aggregation** | Article-weighted tone and Goldstein, and a conflict index, as a `pandas_udf` (grouped aggregate) or Aggregator |
| **UDFs** | FIPS→ISO and CAMEO→ISO conversion, domain extraction from URL, mention-delay bucketing, translation-info parser (`srclc:`), offset sanitising (`-1` → null) |
| **Broadcast joins** | Small lookup tables: CAMEO event codes (~300 rows), CAMEO root, QuadClass, actor type, FIPS↔ISO countries (~250 rows) |
| **Sort-merge joins** | Events ⋈ Mentions on `GlobalEventID`. Both are large and Mentions is the bigger side |
| **Multiple-join optimisation** | Events ⋈ Mentions ⋈ 3–4 broadcast dimensions; show the effect of join order and AQE in `explain()` |
| **Partition pruning / bucketing** | Iceberg `days(dateadded_ts)` partition for both tables, plus `bucket(N, GlobalEventID)` on both so the join needs no shuffle. Do **not** partition by actor or event ID |
| **Caching** | Cache the broadcast dimensions and the Silver events slice reused by several Gold aggregates |
| **Streaming windows and watermarks** | Use `DATEADDED` / `MentionTimeDate` as event time: 15-min tumbling and 1-hour sliding windows, watermark around 30–60 min. **Do not watermark on `Day`**, which can be up to a year late. Aggregate by `Day` in Iceberg with `MERGE`/upsert instead |
| **State and deduplication** | `dropDuplicatesWithinWatermark` on `GlobalEventID` (events) and (`GlobalEventID`, `MentionIdentifier`) (mentions), for replay safety. Stream-stream join of events and mentions with a time-range condition; the 0.7% of mentions about older events go to an Iceberg lookup |
| **Exactly-once** | Kafka offsets + checkpoint + Iceberg's idempotent commit give exactly-once into Iceberg. ClickHouse needs `ReplacingMergeTree` or deterministic keys (at-least-once + dedup) |
| **MLlib** | Classifier predicting QuadClass or negative tone from actor type, country, root code and source; KMeans clustering of countries by event-mix profile; anomaly detection on volume |
| **GraphFrames** | Country dyad graph (PageRank, communities, conflict edges); source co-coverage graph (connected components show syndication networks) |
| **Statistics / time series** | Correlations (Goldstein vs tone 0.29, sources vs tone −0.13); volume seasonality across 96 batches per day; z-score anomalies |

## 7. Silver-layer validation rules derived from the EDA

- 61 or 16 fields per line, otherwise send the record to the DLQ.
- `GlobalEventID` is a non-null integer.
- `DATEADDED` / `*TimeDate` parse as `yyyyMMddHHmmss` UTC.
- `Day` parses as `yyyyMMdd`. Flag rows where `Day` is more than 30 days before `DATEADDED`, but keep them.
- CAMEO codes stay strings matching `^\d{2,4}$`, and `EventCode` starts with `EventRootCode`.
- `QuadClass ∈ {1..4}`, `Goldstein ∈ [-10, 10]`, `AvgTone ∈ [-100, 100]`, `NumSources ≤ NumArticles ≤ NumMentions`.
- `Geo_Type ∈ {0..5}`; `0` → null geo. Lat ∈ [-90, 90], Long ∈ [-180, 180].
- `Confidence ∈ [10, 100]` in steps of 10, `InRawText ∈ {0, 1}`, `-1` offsets → null.
- Empty string → null for all optional fields. Never infer missing actors or locations.
- Keep `DATEADDED`, `Day`, the Kafka ingest timestamp and the Spark processing timestamp as four distinct columns.
