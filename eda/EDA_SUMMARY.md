# EDA Summary: GDELT 2.0 Events (10 days, 2026-01-01 → 01-10)

Script: [eda_gdelt.py](eda_gdelt.py) · full output: [eda_output.txt](eda_output.txt) · re-run (about 1 minute, inside the Spark image, which has pandas and pyarrow):

```powershell
docker run --rm -v "${PWD}:/w:ro" -w /w gnip/spark:3.5.9-iceberg1.10.1 python3 eda/eda_gdelt.py > eda/eda_output.txt
```

**Scope:** every Events export file in `data/raw`: **960 batches (no gaps), 979,990 events, English feed only.** Mentions and GKG are out of the project's scope. An earlier version of this EDA analysed one batch of Events plus its Mentions file; it is in the git history.

**Caveat:** ten days in early January (the New Year holiday, and news dominated by Venezuela and Greenland). Distributions such as top countries are period-specific. Format, quality and relationships are not.

## 1. Format and volume

| | Value |
|---|---|
| Columns | 61 on every line (0 lines with another count) |
| Delimiter / header | Tab, **no header** (the `.CSV` extension is misleading); UTF-8 |
| Grain | 1 row = 1 event; `GlobalEventID` unique **across all files** |
| Batches | 96 per day (one every 15 min); 960 present, 0 missing |
| Events per batch | median 950 (265 – 2,968) |
| Events per day | mean 98k; 63k (1 Jan) – 130k (7 Jan). Holiday and weekend days ~65–80k, working days ~110–130k |
| Hour of day (UTC) | peak 00:00–01:00 (6.4k/h), trough 04:00 (3.0k/h); busiest / quietest = 2.1× |
| Size | 61 MB zipped, **399 MB unzipped** (6.5×); **407 bytes per event** as text |
| Projection | ~36M events/year; ~2.2 GB/year zipped, ~14.6 GB/year unzipped (English feed) |

**30 GB requirement:** 30 GB of unzipped English text is about **750 days (~2 years)** of GDELT. The translated feed (~32 MB/day, from 2025 samples) shortens that to about 14 months. Kafka, Bronze and Silver each store a copy, so plan disk on top.

Column order: 5 date fields, Actor1 ×10, Actor2 ×10, 10 event fields, Actor1Geo ×8, Actor2Geo ×8, ActionGeo ×8, `DATEADDED`, `SOURCEURL`. The codebook does not state positions, so the parser hard-codes them.

## 2. Discrepancies: codebook vs observed data (AGENTS.md rule 8)

1. **`Geo_Type = 0` exists** and means "no location": ActionGeo 2.7%, Actor1Geo 11.3%, Actor2Geo 29.5%. The codebook lists only 1–5.
2. **`Geo_FeatureID` is a string, not a number.** 39% of ActionGeo FeatureIDs are codes (`UP`, `NY`, `AE`) for country- and state-level matches; some IDs are negative. 467 FeatureIDs have more than one `Fullname` spelling, so group by FeatureID, not by name.
3. **Two country code systems.** `Actor*CountryCode` is CAMEO alpha-3 (`USA`, `GBR`); `*Geo_CountryCode` is **FIPS 10-4** alpha-2 (`US`, `UK`, `CH` = China, `IS` = Israel, `AS` = Australia, `RS` = Russia, `UP` = Ukraine, `GL` = Greenland). Neither is ISO; maps need a FIPS → ISO mapping.
4. **GDELT uses codes its own lookup files lack** (section 6).
5. **`NumMentions` ≈ `NumArticles`:** equal for 98.1% of events, Spearman 1.00. They are redundant as signals.

## 3. Time fields: the two clocks

- **`DATEADDED`** (publication, 15-minute steps) equals the file stamp for 100% of events and only moves forward: a clean **event-time column for streaming windows**.
- **`Day`** (when the event happened) has only 47 distinct values in 10 days. Report lag, `date(DATEADDED) − Day`:

| Lag | Share |
|---|---|
| same day | 97.79% |
| 1 day | 0.25% |
| 2 days | 0.00% |
| 3–7 days | 0.58% |
| 8–31 days | 0.49% |
| 32–366 days | 0.87% |
| > 1 year | 0.02% (oldest `Day`: 2016-01-04) |
| future | 0 |

- **GDELT rounds vague past dates.** 97.3% of reports more than 31 days late have the same day of month as their publication date: "last month" becomes exactly one month earlier, "last year" exactly one year earlier. That explains the few distinct `Day` values and the clusters at `2025-01-0x` and `2025-12-0x`.
- `MonthYear` and `Year` always agree with `Day`. `FractionDate` is approximate (error up to 0.011); don't use it.

**Consequence for the design:** windows use `DATEADDED` (G1, G2, G8, with a 30-minute watermark). Totals by `Day` either accept any lateness by updating earlier days (G3, `MERGE`) or use a watermark measured in days (G4: 1 vs 7 days). About 2% of events are reported more than a day late.

## 4. Content

**Actors**
- Actor1 present 91.1%, Actor2 72.3%, both (dyadic) 63.4%. No event lacks both.
- Actor country codes are sparser: Actor1 58.5%, Actor2 46.6%. Country dyads 27.9% of events, of which 76% are cross-border (6,628 directed country pairs).
- Top cross-border dyads in this period: USA→VEN, VEN→USA, DNK→USA, RUS→UKR, USA→DNK, UKR→RUS, ISR→PSE.
- Type1 is present for 33–43% (GOV, COP, CVL, BUS, JUD, MIL). KnownGroup, Ethnic, Religion and Type2/3 codes are each ≤ 2.4% populated.

**Event classification (CAMEO)**
- 69.9% of `EventCode`s have a leading zero, so codes must stay **strings**. Lengths are 3 or 4.
- The hierarchy `EventCode` ⊃ `EventBaseCode` ⊃ `EventRootCode` holds for 100% of events (231 / 140 / 20 distinct codes).
- `GoldsteinScale` is fully determined by `EventCode`, and `EventRootCode` determines `QuadClass` (both 100% consistent), so both can be validated against the lookups.
- QuadClass: Verbal Cooperation 58.8%, Verbal Conflict 15.3%, Material Conflict 14.9%, Material Cooperation 11.1%. **Conflict share 30.1%.**
- Most frequent root codes: Consult (21.9%), Make public statement (15.2%), Diplomatic cooperation, Disapprove, Appeal, **Fight (6.7%)**.
- `IsRootEvent = 1` for 53.3%.

**Numeric measures** (heavily right-skewed)
- `NumArticles`: median 3, p99 14, max 375. `NumMentions` max 800. `NumSources`: median 1, p99 2, max 32.
- `AvgTone`: mean −2.37 (article-weighted −2.27), range −36.4 to +21.9. 58.8% of events are negative (< −1.5) and 16.7% positive (> +1.5).
- `GoldsteinScale` mean +0.25 (−10 … +10, all in range). Spearman correlation with tone: **0.34**, related but distinct signals.
- `NumSources ≤ NumArticles ≤ NumMentions` holds for 100% of events.

| QuadClass | Avg tone | Avg Goldstein | Avg articles |
|---|---|---|---|
| Verbal Cooperation | −1.36 | +2.38 | 4.39 |
| Material Cooperation | −2.10 | +5.12 | 4.77 |
| Verbal Conflict | −3.85 | −3.47 | 4.36 |
| Material Conflict | −5.06 | −7.94 | 4.42 |

**Geography**
- ActionGeo is the best-populated location (97.3%). Resolution: city 55.9%, country 25.1%, state 16.3%, none 2.7%. All lat/long values are in range.
- Top action countries (FIPS): US 32.6%, VE 6.5%, IN 4.8%, UK 4.4%, CH, IS, NI, RS, CA, AS, IR, UP, **GL (Greenland)**, FR, PK.

**Sources**
- All `SOURCEURL`s are http(s). 194k distinct articles, 5.0 events per article on average (max 277). 7,751 domains.
- Concentrated: **273 domains cover 50% of events** and 1,294 cover 80%. Top: yahoo.com, dailymail.co.uk, timesofindia, globalsecurity.org, hindustantimes, thehindu.

**Duplicates**
- None in the source: IDs are unique across all files, no event repeats under another ID, and ID ranges of consecutive batches never overlap.
- Duplicates come only from **replay** (at-least-once delivery, `--force`). Silver deduplicates on `GlobalEventID`.

## 5. Relationships within the Events data

```
EventCode → EventBaseCode → EventRootCode → QuadClass     (strict hierarchy, 100%)
EventCode → GoldsteinScale                                (deterministic, 100%)
DATEADDED == file stamp; GlobalEventID increases with DATEADDED
Day ≤ date(DATEADDED); lag rounded to whole months / years for old reports
Actor*CountryCode (CAMEO-3)  ⟷ needs mapping ⟷  *Geo_CountryCode (FIPS-2) ⟷ ISO-3 (maps)
NumSources ≤ NumArticles ≤ NumMentions;  NumArticles ≈ NumMentions
SOURCEURL 1 : N events (an article yields ~5 events)
```

**Natural graph:** countries are vertices, and a directed edge Actor1Country → Actor2Country carries a count, average Goldstein and average tone (6,628 edges in 10 days). This is the planned G5 table and the GraphFrames input.

## 6. Lookup coverage: codes in the data that GDELT's lookup files lack

| Lookup | Unknown codes in 10 days | Handling |
|---|---|---|
| CAMEO event codes (310) | `106` (88 events) | Supplement "Demand withdrawal", Goldstein −5.0 |
| CAMEO actor countries (261) | `SSD` South Sudan (669) | Supplement |
| CAMEO actor types (39) | none | — |
| FIPS countries (274) | `RB` Serbia (466), `OC` oceans (92), `YI` Yugoslavia (15) | Supplements → SRB, none, SCG |

All are handled in [streaming/reference/lookups.py](../streaming/reference/lookups.py) and documented in [data/lookups/SOURCES.md](../data/lookups/SOURCES.md). Silver flags any new unknown code (`unknown_*`), and the e2e test fails on it.

## 7. What Silver's rules catch (share of all events)

| Rule / derived column | Share |
|---|---|
| `is_late` (report lag > 1 day) | 1.97% |
| `event_date_far_past` (lag > 365 days) | 0.02% |
| `event_date_future` | 0% |
| No action location (`ActionGeo_Type` 0 / blank) | 2.71% |
| Not dyadic (one actor missing) | 36.6% |
| Negative tone (< −1.5) | 58.8% |
| Conflict (QuadClass 3–4) | 30.1% |
| Structural rejects (DLQ) / hard-rule quarantine | 0 / 0 |

## 8. Metrics for Gold and the dashboards

| Metric | Definition | Where |
|---|---|---|
| Event volume | count(events) | G1 (15 min), G2 (1 h sliding), G3 (event date) |
| Conflict share | (Q3 + Q4) / all | G1, G2, G3 |
| Material conflict share | Q4 / all | G1, G3 |
| Article-weighted tone | Σ(AvgTone · NumArticles) / Σ NumArticles | G1, G2, G3 (UDAF) |
| Stability index | Σ(Goldstein · NumArticles) / Σ NumArticles | G1, G2 |
| Late reports / completeness | lag > 1 day; G4 kept ÷ G3 all | G3, G4 |
| Data quality | valid / flagged / quarantined per batch | G8 |
| Dyad relationship | count, avg Goldstein, avg tone per Actor1Country → Actor2Country | G5 (planned), GraphFrames |
| Source attention | events, tone, conflict share per domain | G7 (planned) |
| Volume anomaly | 15-min count vs rolling baseline per country | G6 (planned) |

## 9. How the data maps to the Spark requirements

| Requirement | Use on this data |
|---|---|
| Window functions | `rank` / `row_number` of top countries per event date (G3); `lag` and rolling 7-day averages (analytics) |
| Pivot / unpivot | Pivot country × QuadClass (conditional sums in streaming, `pivot` in analytics); **unpivot** the three geo groups into `silver.event_locations` |
| Custom aggregation | Article-weighted tone as a pandas UDAF (G3) |
| UDFs | Domain from `SOURCEURL` (pandas UDF, tldextract) |
| Broadcast joins | 12 small lookup tables joined in Silver (≤ 650 rows each) |
| Sort-merge joins | Large-to-large joins in analytics (e.g. events × events by dyad over time) |
| Partitioning / bucketing | Silver `days(dateadded_ts)` + `bucket(16, global_event_id)`; Gold by day / month |
| Streaming | Watermarks on `DATEADDED` (30 min) and on `Day` (1 vs 7 days); deduplication state; append and `MERGE` outputs |
| MLlib / GraphFrames / statistics | Clustering countries by event mix; dyad graph (PageRank, communities); hourly volume seasonality (2.1× daily cycle) and anomalies |

## 10. Validation rules derived from the EDA (implemented in Silver)

- 61 fields per line, `GlobalEventID` numeric, `DATEADDED` a 14-digit timestamp; otherwise the line goes to the DLQ (ingestion).
- `Day` parses as `yyyyMMdd`; `DATEADDED` parses as UTC. Unparseable → quarantine.
- CAMEO codes stay strings (`^\d{2,4}$`), and `EventCode` starts with `EventRootCode`.
- `QuadClass ∈ {1..4}`, `Goldstein ∈ [−10, 10]`, `AvgTone ∈ [−100, 100]`, `NumSources ≤ NumArticles ≤ NumMentions`.
- `Geo_Type ∈ {0..5}`, where `0` means no location; Lat ∈ [−90, 90], Long ∈ [−180, 180]; FeatureID kept as a string.
- Every code must exist in its lookup (with the supplements), otherwise it gets an `unknown_*` flag.
- Empty string → null for optional fields; missing actors and locations are never inferred.
- `DATEADDED`, `Day`, the Kafka timestamp and the processing time are kept as separate columns.
