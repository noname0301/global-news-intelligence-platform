# GDELT 2.0 Event Table --- Agent Context

## Purpose

This document is a compact field reference for the GDELT 2.0 Event
table. Use it as source-grounded context when querying, transforming,
analyzing, or explaining GDELT event records.

The Event table describes an event involving two actors, the action
between them, associated event classifications and coverage indicators,
geographic references, and data-management metadata.

## Important interpretation rules

-   `GlobalEventID` is a unique event identifier. Do **not** use it to
    sort events chronologically.
-   `Day`, `MonthYear`, and `Year` represent the event date at daily
    resolution.
-   `DATEADDED` records when the event was added to the master database,
    in UTC. Use it for GDELT's 15-minute update-time analysis. It is an
    ingestion timestamp, not necessarily the exact time the real-world
    event occurred.
-   Actor country affiliation (`Actor1CountryCode`, `Actor2CountryCode`)
    is distinct from the geographic location associated with an actor
    (`Actor1Geo_CountryCode`, `Actor2Geo_CountryCode`).
-   `ActionGeo_*` is generally the most appropriate geographic group for
    mapping the location associated with the described action.
-   Use `Geo_FeatureID` rather than `Geo_Fullname` to consistently
    identify a geographic feature across spelling variants.
-   Preserve CAMEO event codes as **strings**. Leading zeros are
    meaningful.
-   Coverage fields (`NumMentions`, `NumSources`, `NumArticles`,
    `AvgTone`) describe the initial 15-minute update and are legacy
    fields. For more precise article-positioning and mention-level
    analysis, the codebook recommends using the Mentions table.
-   Actor attributes other than `CountryCode` are primarily derived from
    the TABARI ACTORS dictionary, not supplemented from article text.
    Actor fields may be blank or minimally populated when an actor
    cannot be identified.

------------------------------------------------------------------------

## 1. Event ID and date attributes

  -----------------------------------------------------------------------
  Field                   Type                    Meaning
  ----------------------- ----------------------- -----------------------
  `GlobalEventID`         Integer                 Globally unique
                                                  identifier for an event
                                                  record. IDs may often
                                                  increase with date but
                                                  are not guaranteed to
                                                  be chronological. The
                                                  sequence was reset at
                                                  the GDELT 2.0
                                                  transition.

  `Day`                   Integer                 Date the event took
                                                  place, formatted as
                                                  `YYYYMMDD`. Daily
                                                  resolution.

  `MonthYear`             Integer                 Event date formatted as
                                                  `YYYYMM`.

  `Year`                  Integer                 Event year formatted as
                                                  `YYYY`.

  `FractionDate`          Float                   Approximate date as
                                                  `YYYY.FFFF`; the
                                                  fractional component
                                                  estimates the portion
                                                  of the year completed.
                                                  It is approximate and
                                                  does not correctly
                                                  account for varying
                                                  month lengths or leap
                                                  years.
  -----------------------------------------------------------------------

**Agent guidance:** Use `Day` for event-date grouping at daily
resolution. Use `DATEADDED` when analyzing the 15-minute
ingestion/update timeline.

## 2. Actor attributes

Each event has two actor groups:

-   **Actor1**: the actor performing the action.
-   **Actor2**: the actor toward whom the action is directed or who is
    affected.

The same ten fields are provided for each actor. Replace the `Actor1`
prefix with `Actor2` to obtain the corresponding Actor2 field.

  ------------------------------------------------------------------------
  Actor1 field             Type                    Meaning
  ------------------------ ----------------------- -----------------------
  `Actor1Code`             String                  Complete raw CAMEO code
                                                   for Actor1, including
                                                   geographic, class,
                                                   ethnic, religious, and
                                                   type/role attributes.
                                                   May be blank if Actor1
                                                   could not be
                                                   identified.

  `Actor1Name`             String                  Human-readable actor
                                                   name, such as a person,
                                                   organization,
                                                   country/city, ethnic or
                                                   religious group, or
                                                   actor type.

  `Actor1CountryCode`      String                  Three-character CAMEO
                                                   country code for
                                                   Actor1's country
                                                   affiliation. May be
                                                   blank if unknown.

  `Actor1KnownGroupCode`   String                  CAMEO code for a known
                                                   IGO, NGO, rebel
                                                   organization, or other
                                                   recognized group, when
                                                   available.

  `Actor1EthnicCode`       String                  CAMEO code for an
                                                   ethnic affiliation
                                                   specified in the source
                                                   and represented in
                                                   CAMEO. The codebook
                                                   describes this field as
                                                   experimental.

  `Actor1Religion1Code`    String                  Primary religious
                                                   affiliation code, when
                                                   specified and
                                                   represented in CAMEO.
                                                   The codebook describes
                                                   this field as
                                                   experimental.

  `Actor1Religion2Code`    String                  Secondary religious
                                                   affiliation code, when
                                                   multiple religion codes
                                                   apply.

  `Actor1Type1Code`        String                  Primary CAMEO actor
                                                   type or role, such as
                                                   Government, Military,
                                                   Political Opposition,
                                                   Rebels, Education,
                                                   Elites, or Media.

  `Actor1Type2Code`        String                  Second CAMEO actor
                                                   type/role code, when
                                                   present.

  `Actor1Type3Code`        String                  Third CAMEO actor
                                                   type/role code, when
                                                   present.
  ------------------------------------------------------------------------

The corresponding Actor2 fields are:

-   `Actor2Code`
-   `Actor2Name`
-   `Actor2CountryCode`
-   `Actor2KnownGroupCode`
-   `Actor2EthnicCode`
-   `Actor2Religion1Code`
-   `Actor2Religion2Code`
-   `Actor2Type1Code`
-   `Actor2Type2Code`
-   `Actor2Type3Code`

Their meanings and data types are identical to the corresponding Actor1
fields.

**Actor interpretation cautions:**

-   The actor's country affiliation is not necessarily the place where
    the actor was physically located in the event.
-   A field may be blank when the actor or its attribute cannot be
    identified.
-   The codebook recommends the GDELT Global Knowledge Graph for richer
    ethnic, religious, and social-group enrichment rather than relying
    solely on the experimental actor affiliation fields.

## 3. Event action attributes

These fields describe the action, its CAMEO classification, theoretical
stability impact, and initial media coverage.

  -----------------------------------------------------------------------
  Field                   Type                    Meaning
  ----------------------- ----------------------- -----------------------
  `IsRootEvent`           Integer                 Indicates whether the
                                                  event appeared in the
                                                  lead paragraph of the
                                                  first report that
                                                  mentioned it. A rough
                                                  proxy for prominence in
                                                  that initial report; it
                                                  is not updated based on
                                                  later reports.

  `EventCode`             String                  Full CAMEO action code
                                                  describing what Actor1
                                                  did to Actor2. Store as
                                                  a string to preserve
                                                  leading zeros.

  `EventBaseCode`         String                  Intermediate CAMEO
                                                  category. For a
                                                  level-three event code,
                                                  this is its level-two
                                                  parent category. For
                                                  example, `0251` maps to
                                                  `025`. Store as a
                                                  string.

  `EventRootCode`         String                  Broad/root CAMEO
                                                  category. For example,
                                                  `0251` maps to `02`.
                                                  Store as a string.

  `QuadClass`             Integer                 Broad event class: `1`
                                                  = Verbal Cooperation;
                                                  `2` = Material
                                                  Cooperation; `3` =
                                                  Verbal Conflict; `4` =
                                                  Material Conflict.

  `GoldsteinScale`        Float                   Theoretical potential
                                                  impact of the event
                                                  **type** on country
                                                  stability, from -10 to
                                                  +10. It does not
                                                  measure the actual
                                                  severity of the
                                                  individual event.

  `NumMentions`           Integer                 Total mentions of the
                                                  event across source
                                                  documents during the
                                                  15-minute update in
                                                  which it was first
                                                  seen. Includes multiple
                                                  references within a
                                                  document.

  `NumSources`            Integer                 Number of information
                                                  sources containing one
                                                  or more mentions during
                                                  the initial 15-minute
                                                  update.

  `NumArticles`           Integer                 Number of source
                                                  documents containing
                                                  one or more mentions
                                                  during the initial
                                                  15-minute update.

  `AvgTone`               Numeric                 Average tone of
                                                  documents mentioning
                                                  the event during the
                                                  initial 15-minute
                                                  update. Range: -100
                                                  (extremely negative) to
                                                  +100 (extremely
                                                  positive); common
                                                  values are between -10
                                                  and +10, with 0
                                                  neutral.
  -----------------------------------------------------------------------

### CAMEO event-code hierarchy

CAMEO event codes support analysis at different levels of detail:

  ------------------------------------------------------------------------
  Field                                      Example Interpretation
  --------------------- ---------------------------- ---------------------
  `EventRootCode`                               `02` Broad category:
                                                     Appeal

  `EventBaseCode`                              `025` Intermediate
                                                     category: Appeal to
                                                     yield

  `EventCode`                                 `0251` Specific category:
                                                     Appeal for easing of
                                                     administrative
                                                     sanctions
  ------------------------------------------------------------------------

### QuadClass lookup

    Value Class
  ------- ----------------------
      `1` Verbal Cooperation
      `2` Material Cooperation
      `3` Verbal Conflict
      `4` Material Conflict

### GoldsteinScale and tone are different measures

-   `GoldsteinScale` is assigned based on the CAMEO event type and
    represents its theoretical potential impact on country stability.
-   `AvgTone` summarizes the tone of the initial set of documents
    mentioning the event.
-   Neither field should be interpreted as a direct measurement of
    real-world casualties, damage, or event severity.

### Coverage-field limitations

`NumMentions`, `NumSources`, `NumArticles`, and `AvgTone` refer to the
initial 15-minute update and are not updated when the event appears in
later reporting contexts. The codebook recommends normalizing coverage
counts when comparing periods because the overall volume of sources and
documents changes over time. For more precise mention-level analysis,
use the Mentions table.

## 4. Event geography

GDELT provides three geographic groups:

-   `Actor1Geo_*`: geographic reference associated with Actor1.
-   `Actor2Geo_*`: geographic reference associated with Actor2.
-   `ActionGeo_*`: geographic reference closest to the described action;
    generally the best location group for mapping the event.

Each group has the same eight fields. The following table uses the
common `Geo_*` suffix; prepend the relevant group prefix (`Actor1`,
`Actor2`, or `Action`) to form the full column name.

  -----------------------------------------------------------------------
  Suffix                  Type                    Meaning
  ----------------------- ----------------------- -----------------------
  `Geo_Type`              Integer                 Geographic match
                                                  resolution. See lookup
                                                  below.

  `Geo_Fullname`          String                  Human-readable location
                                                  name as
                                                  expressed/matched in
                                                  the text. Spellings and
                                                  transliterations may
                                                  vary.

  `Geo_CountryCode`       String                  Two-character FIPS 10-4
                                                  country code for the
                                                  location.

  `Geo_ADM1Code`          String                  FIPS 10-4 country plus
                                                  first-level
                                                  administrative division
                                                  code. For the US, the
                                                  state abbreviation is
                                                  used.

  `Geo_ADM2Code`          String                  Second-level
                                                  administrative division
                                                  identifier. The format
                                                  differs for
                                                  international and US
                                                  locations; it may be
                                                  blank when unavailable
                                                  or for country-level
                                                  matches.

  `Geo_Lat`               Float                   Latitude of the
                                                  geographic feature's
                                                  centroid.

  `Geo_Long`              Float                   Longitude of the
                                                  geographic feature's
                                                  centroid.

  `Geo_FeatureID`         String                  GNS or GNIS feature
                                                  identifier used to
                                                  identify the geographic
                                                  feature consistently.
  -----------------------------------------------------------------------

### Geo_Type lookup

  ------------------------------------------------------------------------
                         Value Resolution            Meaning
  ---------------------------- --------------------- ---------------------
                           `1` COUNTRY               Country-level match.

                           `2` USSTATE               US state-level match.

                           `3` USCITY                US city or
                                                     landmark-level match.

                           `4` WORLDCITY             City or landmark
                                                     outside the US.

                           `5` WORLDSTATE            First-level
                                                     administrative
                                                     division outside the
                                                     US, roughly
                                                     equivalent to a
                                                     state.
  ------------------------------------------------------------------------

Country- and state-level matches can still have latitude/longitude
centroids, but the `Geo_FeatureID` may be blank for `Geo_Type` values 1,
2, and 5.

### Geographic interpretation cautions

-   Geographic actor locations can differ from actor country
    affiliation. For example, an official affiliated with one country
    may be reported as visiting a city in another country.
-   `ActionGeo_*` is generally the preferred set for plotting the
    event's action location.
-   Use `Geo_FeatureID` for stable geographic filtering or grouping.
    `Geo_Fullname` reflects names/spellings in the text and may
    represent the same place in multiple ways.
-   Geographic matches can be missing when the system cannot identify a
    location.
-   When identifying events related to a country, actor country codes
    and geographic country codes answer different questions. Actor
    country codes identify actor affiliation; geographic country codes
    identify the location referenced in the article.

## 5. Data management fields

  -----------------------------------------------------------------------
  Field                   Type                    Meaning
  ----------------------- ----------------------- -----------------------
  `DATEADDED`             Integer                 UTC timestamp when the
                                                  event was added to the
                                                  master database,
                                                  formatted as
                                                  `YYYYMMDDHHMMSS`. Use
                                                  this field for
                                                  15-minute update-time
                                                  analysis.

  `SOURCEURL`             String                  URL or citation for the
                                                  first news report in
                                                  which GDELT found the
                                                  event. It is generally
                                                  among the first reports
                                                  seen by the processing
                                                  pipeline, but is not
                                                  guaranteed to be the
                                                  absolute first report.
  -----------------------------------------------------------------------

## 6. Practical field selection by analysis task

  -----------------------------------------------------------------------
  Analysis task           Useful fields           Notes
  ----------------------- ----------------------- -----------------------
  Unique event            `GlobalEventID`         Identifier only; not a
  identification                                  chronological sort key.

  Event-date trends       `Day`, `MonthYear`,     These are event dates
                          `Year`                  at daily resolution.

  15-minute event         `DATEADDED`             Parse as UTC
  ingestion trends                                `YYYYMMDDHHMMSS`.

  Actor interaction       `Actor1Name`,           Check for missing or
  analysis                `Actor2Name`, actor     minimally identified
                          code fields             actors.

  Actor country           `Actor1CountryCode`,    These represent
  affiliation             `Actor2CountryCode`     affiliation, not
                                                  necessarily event
                                                  location.

  Actor role analysis     `Actor1Type1Code`,      Use the full actor type
                          `Actor2Type1Code` and   fields when multiple
                          additional type fields  roles matter.

  Specific event analysis `EventCode`             Preserve as a string.

  Aggregated event        `EventBaseCode`,        Use broader hierarchy
  analysis                `EventRootCode`         levels to aggregate
                                                  specific codes.

  Cooperation/conflict    `QuadClass`             Four broad classes.
  analysis                                        

  Theoretical             `GoldsteinScale`        Score belongs to the
  stability-impact                                event type, not the
  analysis                                        observed event's
                                                  measured severity.

  Media attention         `NumMentions`,          Initial 15-minute
                          `NumSources`,           update only; consider
                          `NumArticles`           normalization over
                                                  time.

  Initial media tone      `AvgTone`               Article tone, not a
                                                  direct measure of event
                                                  severity.

  Event mapping           `ActionGeo_Lat`,        Use the action location
                          `ActionGeo_Long`        where available.

  Geographic entity       `ActionGeo_FeatureID`   Prefer feature IDs over
  matching                                        text names for
                                                  consistent matching.

  Source traceability     `SOURCEURL`             Link/citation for an
                                                  early report.
  -----------------------------------------------------------------------

## 7. Suggested compact analysis schema

For a general-purpose event-analysis dataset, consider retaining:

``` text
GlobalEventID
Day
DATEADDED
Actor1Name
Actor1CountryCode
Actor1Type1Code
Actor2Name
Actor2CountryCode
Actor2Type1Code
EventCode
EventBaseCode
EventRootCode
QuadClass
GoldsteinScale
NumMentions
NumSources
NumArticles
AvgTone
ActionGeo_Type
ActionGeo_Fullname
ActionGeo_CountryCode
ActionGeo_Lat
ActionGeo_Long
ActionGeo_FeatureID
SOURCEURL
```

This is a suggested working subset, not a replacement for the full
table. Retain additional actor, geography, or date fields when the
analysis requires them.

## 8. Data handling checklist for an agent

1.  Treat all CAMEO code columns (`EventCode`, `EventBaseCode`,
    `EventRootCode`, actor CAMEO codes and subcodes) as strings; do not
    strip leading zeros.
2.  Do not sort events by `GlobalEventID`; sort by the relevant
    date/timestamp field.
3.  Distinguish event occurrence date (`Day`) from database ingestion
    time (`DATEADDED`).
4.  Interpret `DATEADDED` in UTC.
5.  Distinguish actor country affiliation from geographic location.
6.  Prefer `ActionGeo_*` for mapping the action location, while
    recognizing that the location may be missing or ambiguous.
7.  Prefer `Geo_FeatureID` for geographic entity matching over
    `Geo_Fullname`.
8.  Interpret `GoldsteinScale` as a theoretical score for the event
    type, not an observed severity measure.
9.  Treat coverage and tone fields as initial-update/legacy indicators;
    use the Mentions table for more detailed mention-level analysis.
10. Preserve missing values. Do not infer actor identities,
    affiliations, or event locations when the source record does not
    provide them.

## Source

Based on the user-provided **GDELT 2.0 Event Table Codebook**. This
reference summarizes the codebook's Event Table sections: Event ID and
Date Attributes, Actor Attributes, Event Action Attributes, Event
Geography, and Data Management Fields.
