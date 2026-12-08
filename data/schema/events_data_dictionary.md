# GDELT 2.0 Events: field reference

One row per field, in file column order (files are tab-separated, no header, 61 columns). **Example** is one real event, read down the column: GDELT `GlobalEventID` 1282191942 from batch `20260105001500.export.CSV.zip` (English feed). An Israeli government actor makes a pessimistic comment (CAMEO `012`) about Palestinians, located in Gaza. **Meaning** follows the GDELT 2.0 Event Table Codebook. **Observed** is measured on this project's data (`data/raw`, 2026-01-01 → 01-10, English + translated feeds, 1,524,281 events; see [eda/EDA_SUMMARY.md](../../eda/EDA_SUMMARY.md)); "blank" = empty field.

| # | Field | Type | Example | Meaning (codebook) | Observed in the data |
|---|---|---|---|---|---|
| 1 | `GlobalEventID` | Integer | `1282191942` | Globally unique identifier of the event record. IDs often increase with date but are not guaranteed to be chronological; the sequence was reset at the GDELT 2.0 transition. Not a sort key. | Never blank; unique across all files and both feeds. Increases with `DATEADDED` within one feed only (the two feeds' IDs interleave). |
| 2 | `Day` | Integer | `20260105` | Date the event took place, `YYYYMMDD` (daily resolution). | Never blank; only 47 distinct values. 98.2% equal the date of `DATEADDED`; up to 10 years earlier. Vague past dates are rounded to exactly one month / one year before publication. Never after `DATEADDED`. |
| 3 | `MonthYear` | Integer | `202601` | Event date as `YYYYMM`. | Always equals `Day[:6]`. |
| 4 | `Year` | Integer | `2026` | Event year as `YYYY`. | Always equals `Day[:4]`. |
| 5 | `FractionDate` | Float | `2026.0137` | Approximate date as `YYYY.FFFF` (fraction of the year completed); ignores month lengths and leap years. | Approximate (error up to 0.011); not used. |
| 6 | `Actor1Code` | String | `ISRGOV` | Complete raw CAMEO code of Actor1 (the actor performing the action), combining geographic, class, ethnic, religious and type/role parts. Blank if Actor1 could not be identified. | Blank 9.4%; e.g. `USAGOV`. Never blank together with `Actor2Code`. |
| 7 | `Actor1Name` | String | `ISRAELI` | Human-readable name of Actor1: a person, organisation, country or city, ethnic or religious group, or actor type. | Blank 9.4% (same rows as `Actor1Code`). |
| 8 | `Actor1CountryCode` | String | `ISR` | Three-character **CAMEO** country code of Actor1's country affiliation (not necessarily where the actor was). Blank if unknown. | Blank 44.2%; mostly ISO alpha-3, plus CAMEO regions (`EUR`, `AFR`, …), territories (`WSB`, `GZS`), a city (`BAG`) and legacy codes (`ROM`); `SSD` is missing from the CAMEO lookup. |
| 9 | `Actor1KnownGroupCode` | String | *(blank)* | CAMEO code of a known IGO, NGO, rebel organisation or other recognised group, when available. | Blank 99.1%. |
| 10 | `Actor1EthnicCode` | String | *(blank)* | CAMEO code of an ethnic affiliation stated in the source and represented in CAMEO. Experimental. | Blank 99.5%. |
| 11 | `Actor1Religion1Code` | String | *(blank)* | Primary religious affiliation code, when stated and represented in CAMEO. Experimental. | Blank 98.9%. |
| 12 | `Actor1Religion2Code` | String | *(blank)* | Secondary religious affiliation code, when several apply. | Blank 99.8%. |
| 13 | `Actor1Type1Code` | String | `GOV` | Primary CAMEO actor type or role (Government, Military, Political Opposition, Rebels, Education, Elites, Media, …). | Blank 56.2%; most common `GOV`, `COP`, `CVL`, `MIL`, `BUS`. |
| 14 | `Actor1Type2Code` | String | *(blank)* | Second CAMEO actor type/role code, when present. | Blank 97.8%. |
| 15 | `Actor1Type3Code` | String | *(blank)* | Third CAMEO actor type/role code, when present. | Blank ~100% (0.03% populated). |
| 16 | `Actor2Code` | String | `PSE` | Complete raw CAMEO code of Actor2 (the actor the action is directed at or who is affected); same structure as `Actor1Code`. | Blank 31.0%; events with both actors ("dyadic"): 59.6%. |
| 17 | `Actor2Name` | String | `PALESTINIAN` | Human-readable name of Actor2. | Blank 31.0%. |
| 18 | `Actor2CountryCode` | String | `PSE` | CAMEO country code of Actor2's affiliation. | Blank 56.1%; same code system as `Actor1CountryCode`. |
| 19 | `Actor2KnownGroupCode` | String | *(blank)* | CAMEO known-group code of Actor2. | Blank 99.2%. |
| 20 | `Actor2EthnicCode` | String | *(blank)* | CAMEO ethnic code of Actor2. Experimental. | Blank 99.6%. |
| 21 | `Actor2Religion1Code` | String | *(blank)* | Primary religious code of Actor2. Experimental. | Blank 99.2%. |
| 22 | `Actor2Religion2Code` | String | *(blank)* | Secondary religious code of Actor2. | Blank 99.8%. |
| 23 | `Actor2Type1Code` | String | *(blank)* | Primary CAMEO type/role of Actor2. | Blank 68.5%. |
| 24 | `Actor2Type2Code` | String | *(blank)* | Second CAMEO type/role of Actor2. | Blank 98.5%. |
| 25 | `Actor2Type3Code` | String | *(blank)* | Third CAMEO type/role of Actor2. | Blank ~100% (0.02% populated). |
| 26 | `IsRootEvent` | Integer | `1` | 1 if the event appeared in the lead paragraph of the first report mentioning it (rough prominence proxy; not updated by later reports), else 0. | Values `0`/`1`; 1 for 60.1%. |
| 27 | `EventCode` | String | `012` | Full CAMEO action code: what Actor1 did to Actor2. Keep as a string: leading zeros are meaningful. | Never blank; 3 or 4 digits, 69.9% with a leading zero; 234 distinct. Always starts with `EventBaseCode`. `106` has no line of its own in GDELT's lookup file (fused into the `1056` line). |
| 28 | `EventBaseCode` | String | `012` | Intermediate CAMEO category (level-two parent of a level-three code), e.g. `0251` → `025`. String. | Never blank; 140 distinct. Always starts with `EventRootCode`. |
| 29 | `EventRootCode` | String | `01` | Root CAMEO category, e.g. `0251` → `02`. String. | Never blank; the 20 roots `01`–`20`. Most common: `04` Consult, `01` Make public statement. |
| 30 | `QuadClass` | Integer | `1` | Broad class: `1` Verbal Cooperation, `2` Material Cooperation, `3` Verbal Conflict, `4` Material Conflict. | Never blank; fully determined by `EventRootCode`. Shares 58.6% / 11.3% / 15.3% / 14.8% (conflict = 3 + 4 = 30.1%). |
| 31 | `GoldsteinScale` | Float | `-0.4` | Theoretical potential impact of the event **type** on country stability, −10 to +10. Not the severity of the individual event. | Never blank; all in range; fully determined by `EventCode` (42 distinct values); mean +0.26. |
| 32 | `NumMentions` | Integer | `3` | Total mentions of the event across documents in the 15-minute update where it was first seen (several per document possible). Initial update only. | Never blank; median 4, max 800. Equals `NumArticles` for 98.1% of events. |
| 33 | `NumSources` | Integer | `1` | Number of information sources with at least one mention in the initial 15-minute update. | Never blank; median 1, p99 2, max 32. |
| 34 | `NumArticles` | Integer | `3` | Number of documents with at least one mention in the initial 15-minute update. | Never blank; median 4, p99 18, max 375. `NumSources ≤ NumArticles ≤ NumMentions` always holds. |
| 35 | `AvgTone` | Numeric | `-5.47112462006078` | Average tone of the documents mentioning the event in the initial 15-minute update: −100 (extremely negative) to +100 (extremely positive), usually −10 … +10, 0 neutral. | Never blank; −36.4 … +28.9, mean −2.22; 57% below −1.5. Spearman 0.33 with `GoldsteinScale`. |
| 36 | `Actor1Geo_Type` | Integer | `4` | Resolution of the location matched for Actor1: `1` country, `2` US state, `3` US city/landmark, `4` world city/landmark, `5` world first-level division. | Never blank; also `0` = **no location** (undocumented), 12.1%. |
| 37 | `Actor1Geo_Fullname` | String | `Gaza, Israel (general), Israel` | Location name as matched in the text; spellings and transliterations vary. | Blank 12.2%. |
| 38 | `Actor1Geo_CountryCode` | String | `IS` | **FIPS 10-4** two-character country code of the location (not ISO). | Blank 12.1%. Not in `FIPS.country.txt`: `RB` (Serbia), `OC` (oceans), `YI` (Yugoslavia). |
| 39 | `Actor1Geo_ADM1Code` | String | `IS00` | FIPS country code plus first-level administrative division code (US: state abbreviation). | Blank 12.1%. |
| 40 | `Actor1Geo_ADM2Code` | String | `18315` | Second-level administrative division; format differs for US and non-US; may be blank (e.g. country-level matches). | Blank 51.5%. |
| 41 | `Actor1Geo_Lat` | Float | `31.4167` | Latitude of the feature's centroid (also set for country/state matches). | Blank 12.2%; all in range. |
| 42 | `Actor1Geo_Long` | Float | `34.3333` | Longitude of the feature's centroid. | Blank 12.2%; all in range. |
| 43 | `Actor1Geo_FeatureID` | String | `-797156` | GNS/GNIS feature identifier, the stable key for a place across spellings; may be blank for types 1, 2, 5. | Blank 12.1%. **A string**: country/state matches hold codes (`UP`, `NY`), some IDs are negative. |
| 44 | `Actor2Geo_Type` | Integer | `4` | Location resolution for Actor2 (same values as #36). | Never blank; `0` (no location) 33.0%. |
| 45 | `Actor2Geo_Fullname` | String | `Gaza, Israel (general), Israel` | Location name for Actor2. | Blank 33.0%. |
| 46 | `Actor2Geo_CountryCode` | String | `IS` | FIPS 10-4 country code of Actor2's location. | Blank 32.9%. |
| 47 | `Actor2Geo_ADM1Code` | String | `IS00` | FIPS country + first-level division for Actor2. | Blank 32.9%. |
| 48 | `Actor2Geo_ADM2Code` | String | `18315` | Second-level division for Actor2. | Blank 66.3%. |
| 49 | `Actor2Geo_Lat` | Float | `31.4167` | Latitude for Actor2's location. | Blank 33.0%. |
| 50 | `Actor2Geo_Long` | Float | `34.3333` | Longitude for Actor2's location. | Blank 33.0%. |
| 51 | `Actor2Geo_FeatureID` | String | `-797156` | Feature identifier for Actor2's location. | Blank 32.9%; string (as #43). |
| 52 | `ActionGeo_Type` | Integer | `4` | Resolution of the location closest to the action; **the preferred location for mapping an event**. Values as #36. | Never blank; `0` (no location) 3.1%. City 53.4%, country 31.9%, state 11.6%. |
| 53 | `ActionGeo_Fullname` | String | `Gaza, Israel (general), Israel` | Name of the action location. | Blank 3.1%; 757 FeatureIDs have more than one spelling. |
| 54 | `ActionGeo_CountryCode` | String | `IS` | FIPS 10-4 country code of the action location. | Blank 3.1%; 250 distinct; most common `US`, `VE`, `IN`, `RS`, `UP`. |
| 55 | `ActionGeo_ADM1Code` | String | `IS00` | FIPS country + first-level division of the action location. | Blank 3.1%. |
| 56 | `ActionGeo_ADM2Code` | String | `18315` | Second-level division of the action location. | Blank 50.6%. |
| 57 | `ActionGeo_Lat` | Float | `31.4167` | Latitude of the action location. | Blank 3.1%; all in range. |
| 58 | `ActionGeo_Long` | Float | `34.3333` | Longitude of the action location. | Blank 3.1%; all in range. |
| 59 | `ActionGeo_FeatureID` | String | `-797156` | Feature identifier of the action location; use instead of `Fullname` to group places. | Blank 3.1%; 42% non-numeric (string). |
| 60 | `DATEADDED` | Integer | `20260105001500` | UTC time the event was added to the master database, `YYYYMMDDHHMMSS`: GDELT's 15-minute publication time, not the time of the real-world event. | Never blank; always equals the file's batch stamp (multiples of 15 minutes). The event-time column for streaming windows. |
| 61 | `SOURCEURL` | String | `https://mondoweiss.net/2026/01/weekly-briefing-zohran-mamdani-gives-us-a-glimpse-of-justice-in-power/` | URL or citation of the first news report where GDELT found the event (generally among the first, not guaranteed the first). | Never blank; always http(s). One article yields ~3.5 events; no article appears in both feeds. |
