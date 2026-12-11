# EDA Summary: GDELT 2.0 Events, English + translated feeds (10 days, 2026-01-01 → 01-10)

Script: [eda_gdelt.py](eda_gdelt.py) · full output: [eda_output.txt](eda_output.txt) · re-run (about 1.5 minutes, inside the Spark image, which has pandas and pyarrow):

```powershell
docker run --rm -v "${PWD}:/w:ro" -w /w gnip/spark:3.5.9-iceberg1.10.1 python3 eda/eda_gdelt.py > eda/eda_output.txt
```

**Scope:** every Events export file in `data/raw`: **1,920 files = 960 batches × 2 feeds (English and translated), no gaps, 1,524,281 events.** Mentions and GKG are out of the project's scope. An earlier version of this EDA (one batch, Events + Mentions) is in the git history.

**Caveat:** ten days in early January (the New Year holiday; news dominated by Venezuela, Russia–Ukraine and Greenland). Distributions such as top countries are period-specific. Format, quality and relationships are not.

## 1. Format and volume

| | English | Translated | Both |
|---|---|---|---|
| Files | 960 | 960 | 1,920 (0 missing batches) |
| Events | 979,990 | 544,291 (35.7%) | 1,524,281 |
| Events per day | 98k | 54k | **152k** (97k on 1 Jan – 197k on 7 Jan) |
| Unzipped per year | 14.6 GB | 7.6 GB | **22.2 GB** (3.8 GB zipped, 5.9×) |
| 30 GB of unzipped text ≈ | 753 days | 1,440 days | **494 days (~16 months)** |

- 61 tab-separated fields on every line (0 exceptions), **no header** (the `.CSV` extension is misleading), UTF-8. **398 bytes per event** as text.
- Daily cycle: peak 00:00 UTC (8.7k/h), trough 04:00 (4.2k/h), 2.1×. Working days are ~1.5× holiday and weekend days.
- Column order: 5 date fields, Actor1 ×10, Actor2 ×10, 10 event fields, Actor1Geo ×8, Actor2Geo ×8, ActionGeo ×8, `DATEADDED`, `SOURCEURL`. The codebook does not state positions, so the parser hard-codes them.

**30 GB requirement:** with both feeds, about **16 months** of GDELT as unzipped text. Kafka, Bronze and Silver each store a copy, so plan disk on top.

## 2. The two feeds

| | English | Translated |
|---|---|---|
| Same-day reports | 97.79% | 98.87% |
| Reported > 1 day late | 1.97% | 0.78% |
| Conflict share | 30.1% | 30.0% |
| Avg tone | −2.37 | −1.96 |
| Avg articles per event | 4.43 | 7.32 |
| No action location | 2.71% | 3.74% |
| Dyadic (both actors) | 63.4% | 52.8% |
| Top action countries | US 33.5%, VE, IN, UK, CH | **US 9.5%, VE 9.0%, UP 6.8%, RS 6.4%**, SP, IS, FR, IT, MX |
| Distinct domains | 7,751 | 5,777 (zazoom.it, inewsgr.com, dostor.org, news.mail.ru, tass.ru, dw.com, …) |

- **No `GlobalEventID` and no `SOURCEURL` is shared between the feeds.** Silver's deduplication on `GlobalEventID` is therefore safe for both feeds together.
- **The translated feed rebalances the map.** It supplies 75–91% of events for Brazil, Argentina, Indonesia, Sweden, Romania, Croatia, Czechia, Bulgaria and North Macedonia. Without it, coverage outside the English-speaking world is thin.
- IDs of the two feeds interleave within a batch, so `GlobalEventID` increases with `DATEADDED` only within one feed.

## 3. Discrepancies: codebook vs observed data (AGENTS.md rule 8)

1. **`Geo_Type = 0` exists** and means "no location": ActionGeo 3.1%, Actor1Geo 12.1%, Actor2Geo 33.0%. The codebook lists only 1–5.
2. **`Geo_FeatureID` is a string, not a number.** 42% of ActionGeo FeatureIDs are codes (`UP`, `NY`, `AE`) for country- and state-level matches; some IDs are negative. 757 FeatureIDs have more than one `Fullname` spelling, so group by FeatureID, not by name.
3. **Two country code systems.** `Actor*CountryCode` is CAMEO alpha-3 (`USA`, `GBR`); `*Geo_CountryCode` is **FIPS 10-4** alpha-2 (`US`, `UK`, `CH` = China, `IS` = Israel, `AS` = Australia, `RS` = Russia, `UP` = Ukraine, `SP` = Spain, `GL` = Greenland). Neither is ISO; maps need a FIPS → ISO mapping.
4. **GDELT uses codes its own lookup files lack** (section 7).
5. **`NumMentions` ≈ `NumArticles`:** equal for 98.1% of events, Spearman 0.99. They are redundant as signals.

## 4. Time fields: the two clocks

- **`DATEADDED`** (publication, 15-minute steps) equals the file stamp for 100% of events: a clean **event-time column for streaming windows**.
- **`Day`** (when the event happened) has only 47 distinct values in 10 days. Report lag, `date(DATEADDED) − Day`:

| Lag | Share |
|---|---|
| same day | 98.17% |
| 1 day | 0.28% |
| 2 days | 0.00% |
| 3–7 days | 0.46% |
| 8–31 days | 0.35% |
| 32–366 days | 0.71% |
| > 1 year | 0.02% (oldest `Day`: 2016-01-04) |
| future | 0 |

- **GDELT rounds vague past dates.** 97.8% of reports more than 31 days late have the same day of month as their publication date: "last month" becomes exactly one month earlier, "last year" exactly one year earlier. That explains the few distinct `Day` values.
- `MonthYear` and `Year` always agree with `Day`. `FractionDate` is approximate (error up to 0.011); don't use it.

**Consequence for the design:** windows use `DATEADDED` (G1, G2) or the batch time `_batch_ts` (G8, so quarantined rows count too), with a 30-minute watermark. Totals by `Day` either accept any lateness by updating earlier days (G3, `MERGE`) or use a watermark measured in days (G4: 1 vs 7 days). About 1.5% of events are reported more than a day late.

## 5. Content (both feeds)

**Actors**
- Actor1 present 90.6%, Actor2 69.0%, both (dyadic) 59.6%. No event lacks both.
- Actor country codes: Actor1 55.8%, Actor2 43.9%. Country dyads 25.9% of events, of which 78% are cross-border (**7,764 directed country pairs**).
- Top cross-border dyads: USA→VEN, VEN→USA, RUS→UKR, UKR→RUS, DNK→USA, USA→DNK, RUS→USA, ISR→PSE, RUS→VEN.
- Type1 is present for 32–44% (GOV, COP, CVL, MIL, BUS). KnownGroup, Ethnic, Religion and Type2/3 codes are each ≤ 2.2% populated.

**Event classification (CAMEO)**
- 69.9% of `EventCode`s have a leading zero, so codes must stay **strings**. Lengths are 3 or 4.
- The hierarchy `EventCode` ⊃ `EventBaseCode` ⊃ `EventRootCode` holds for 100% of events (234 / 140 / 20 distinct codes).
- `GoldsteinScale` is fully determined by `EventCode`, and `EventRootCode` determines `QuadClass` (both 100% consistent).
- QuadClass: Verbal Cooperation 58.6%, Verbal Conflict 15.3%, Material Conflict 14.8%, Material Cooperation 11.3%. **Conflict share 30.1%** (the same in both feeds).
- `IsRootEvent = 1` for 60.1%.

**Numeric measures** (heavily right-skewed)
- `NumArticles`: median 4, p99 18, max 375. `NumSources`: median 1, p99 2, max 32.
- `AvgTone`: mean −2.22 (article-weighted −2.13), range −36.4 to +28.9. 57.3% of events are negative (< −1.5) and 16.5% positive (> +1.5).
- `GoldsteinScale` mean +0.26 (−10 … +10, all in range). Spearman correlation with tone: **0.33**, related but distinct signals.
- `NumSources ≤ NumArticles ≤ NumMentions` holds for 100% of events.

| QuadClass | Avg tone | Avg Goldstein | Avg articles |
|---|---|---|---|
| Verbal Cooperation | −1.26 | +2.45 | 5.42 |
| Material Cooperation | −1.96 | +4.96 | 5.81 |
| Verbal Conflict | −3.66 | −3.54 | 5.39 |
| Material Conflict | −4.77 | −8.06 | 5.44 |

**Geography**
- ActionGeo is the best-populated location (96.9%). Resolution: city 53.4%, country 31.9%, state 11.6%, none 3.1%. All lat/long values are in range.
- Top action countries (FIPS): US 24.2%, VE 7.3%, IN, RS, UP, UK, IS, CH, FR, IR, NI, CA, SP. 250 distinct country codes.

**Sources**
- All `SOURCEURL`s are http(s). 430k distinct articles, 3.5 events per article on average (max 389). 13,302 domains.
- Concentrated: **577 domains cover 50% of events** and 2,411 cover 80%.

**Duplicates**
- None in the source: IDs are unique across all files and both feeds, and no event repeats under another ID.
- Duplicates come only from **replay** (at-least-once delivery, `--force`). Silver deduplicates on `GlobalEventID`.

## 6. Relationships within the Events data

```
EventCode → EventBaseCode → EventRootCode → QuadClass     (strict hierarchy, 100%)
EventCode → GoldsteinScale                                (deterministic, 100%)
DATEADDED == file stamp; GlobalEventID unique across feeds (increasing within a feed)
Day ≤ date(DATEADDED); lag rounded to whole months / years for old reports
Actor*CountryCode (CAMEO-3)  ⟷ needs mapping ⟷  *Geo_CountryCode (FIPS-2) ⟷ ISO-3 (maps)
NumSources ≤ NumArticles ≤ NumMentions;  NumArticles ≈ NumMentions
SOURCEURL 1 : N events (an article yields ~3.5 events); no article in both feeds
```

**Natural graph:** countries are vertices, and a directed edge Actor1Country → Actor2Country carries a count, average Goldstein and average tone (7,764 edges in 10 days). This is the planned G5 table and the GraphFrames input.

## 7. Lookup coverage: codes in the data that GDELT's lookup files lack

| Lookup | Unknown codes: English / translated | Handling |
|---|---|---|
| CAMEO event codes (310) | `106`: 88 / 36 | Supplement "Demand withdrawal", Goldstein −5.0 |
| CAMEO actor countries (261) | `SSD` South Sudan: 669 / 111 | Supplement |
| CAMEO actor types (39) | none | — |
| FIPS countries (274) | `RB` Serbia: 466 / **3,509**; `YI` Yugoslavia: 15 / 101; `OC` oceans: 92 / 9 | Supplements → SRB, SCG, none |

The translated feed adds **no new unknown codes**, only more of the same. All are handled in [streaming/reference/lookups.py](../streaming/reference/lookups.py) and documented in [data/lookups/SOURCES.md](../data/lookups/SOURCES.md). Silver flags any new unknown code (`unknown_*`), and the e2e test fails on it.

## 8. What Silver's rules catch (share of all events, both feeds)

| Rule / derived column | Share |
|---|---|
| `is_late` (report lag > 1 day) | 1.54% |
| `event_date_far_past` (lag > 365 days) | 0.02% |
| `event_date_future` | 0% |
| No action location (`ActionGeo_Type` 0 / blank) | 3.08% |
| Not dyadic (one actor missing) | 40.4% |
| Negative tone (< −1.5) | 57.3% |
| Conflict (QuadClass 3–4) | 30.1% |
| Structural rejects (DLQ) / hard-rule quarantine | 0 / 0 |

## 9. Metrics for Gold and the dashboards

| Metric | Definition | Where |
|---|---|---|
| Event volume | count(events) | G1 (15 min), G2 (1 h sliding), G3 (event date) |
| Conflict share | (Q3 + Q4) / all | G1, G2, G3 |
| Material conflict share | Q4 / all | G1 (G3 stores the Q4 count) |
| Article-weighted tone | Σ(AvgTone · NumArticles) / Σ NumArticles | G1, G2, G3 (UDAF) |
| Stability index | Σ(Goldstein · NumArticles) / Σ NumArticles | G1, G2 |
| Late reports / completeness | lag > 1 day; G4 kept ÷ G3 all | G3, G4 |
| Data quality | valid / flagged / quarantined per batch | G8 |
| Translated share | translated events / all, per country | candidate (Silver keeps `_source_set`) |
| Dyad relationship | count, avg Goldstein, avg tone per Actor1Country → Actor2Country | G5 (built; the planned GraphFrames job was dropped) |
| Source attention | events, tone, conflict share per domain | not built (G7 dropped 2026-12-10); `registered_domain` feeds A2 |
| Volume anomaly | 15-min count vs rolling baseline per country | G6 (planned) |

## 10. How the data maps to the Spark requirements

| Requirement | Use on this data |
|---|---|
| Window functions | `rank` / `row_number` of top countries per event date (G3); `lag` and rolling 7-day averages (analytics) |
| Pivot / unpivot | Pivot country × QuadClass (conditional sums in streaming, `pivot` in analytics); **unpivot** the three geo groups with `stack` at query time (transformation plan §4.4; `silver.event_locations` removed 2026-12-10) |
| Custom aggregation | Article-weighted tone as a pandas UDAF (G3) |
| UDFs | Domain from `SOURCEURL` (pandas UDF, tldextract) |
| Broadcast joins | 11 broadcast joins on 5 small lookup tables in Silver (≤ 311 rows each) |
| Sort-merge joins | Large-to-large joins in analytics (e.g. events × events by dyad over time; English vs translated coverage) |
| Partitioning / bucketing | Silver `days(dateadded_ts)` + `bucket(16, global_event_id)`; Gold by day / month |
| Streaming | Watermarks on `DATEADDED` (30 min) and on `Day` (1 vs 7 days); deduplication state; append and `MERGE` outputs |
| MLlib / GraphFrames / statistics | Built: an MLlib conflict classifier (A2). Ideas not built: clustering countries by event mix; dyad graph (PageRank, communities); hourly seasonality (2.1× daily cycle) and anomalies |

## 11. Validation rules derived from the EDA (implemented in Silver)

- 61 fields per line, `GlobalEventID` numeric, `DATEADDED` a 14-digit timestamp; otherwise the line goes to the DLQ (ingestion).
- `Day` parses as `yyyyMMdd`; `DATEADDED` parses as UTC. Unparseable → quarantine.
- CAMEO codes stay strings (`^\d{2,4}$`), and `EventCode` starts with `EventRootCode`.
- `QuadClass ∈ {1..4}`, `Goldstein ∈ [−10, 10]`, `AvgTone ∈ [−100, 100]`, `NumSources ≤ NumArticles ≤ NumMentions`.
- `Geo_Type` `0` or blank means no location (the whole group becomes null; other values are not range-checked); Lat ∈ [−90, 90], Long ∈ [−180, 180] (otherwise the coordinates are nulled and flagged); FeatureID kept as a string.
- Every code must exist in its lookup (with the supplements), otherwise it gets an `unknown_*` flag.
- Empty string → null for optional fields; missing actors and locations are never inferred.
- `DATEADDED`, `Day`, the feed (`_source_set`), the Kafka timestamp and the processing time are kept as separate columns.
