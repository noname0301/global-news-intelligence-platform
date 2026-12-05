# GDELT 2.0 Mentions Table --- Agent Context

## Purpose

This document is a compact field reference for the GDELT 2.0 Mentions
table. Use it as source-grounded context when querying, transforming,
analyzing, or explaining GDELT mention records.

The Mentions table records each individual mention of an event from the
Event table in a source document. It makes it possible to study how a
story travels through the global media system, including its timing,
sources, position within articles, extraction confidence, and
translation provenance.

## Core data model

-   **One row represents one mention of one event in one source
    document.**
-   An event mentioned in 100 articles can therefore have 100 rows in
    the Mentions table, all linked by the same `GlobalEventID`.
-   If one article mentions multiple events, each event mention is
    recorded separately.
-   Mentions are recorded regardless of when the original event
    occurred. A current article can mention an event from a year
    earlier.
-   For translated documents, the measures described in the codebook are
    based on the English translation.
-   The table supports analysis of story trajectories, source networks,
    event reappearances, and the confidence of individual event
    extractions.

## Important interpretation rules

1.  `GlobalEventID` links a mention to its event record in the Event
    table.
2.  `EventTimeDate` is the original event record's `DATEADDED`
    timestamp: when GDELT first recorded that event.
3.  `MentionTimeDate` is the timestamp of the current mention-table
    update. Comparing it with `EventTimeDate` helps distinguish early
    mentions from later references to older events.
4.  `MentionType` tells you how to interpret `MentionIdentifier`. Do not
    assume every identifier is a web URL.
5.  `MentionSourceName` is intended as a human-friendly source label and
    for source-network analysis.
6.  `SentenceID` and the three character-offset fields locate the event
    components within the article. Offsets can differ slightly from
    positions in a browser-rendered page because of GDELT processing.
7.  `InRawText = 1` means the event was found in the original unaltered
    article text. `InRawText = 0` means advanced NLP processing was
    needed to synthesize or rewrite the text for event extraction.
8.  `Confidence` is a percentage from 10 to 100 describing GDELT's
    confidence in extracting that event from that particular article.
    Higher values generally indicate less aggressive linguistic
    reconstruction and a more unambiguous extraction.
9.  `MentionDocLen` is the document length in English characters. Use it
    to help distinguish short, event-focused articles from longer
    articles that may mention an event only in passing.
10. `MentionDocTone` is the tone of the individual source document, not
    the aggregate tone across all sources.
11. `MentionDocTranslationInfo` records machine-translation provenance.
    It is blank for documents originally in English and, according to
    the codebook, also blank for human-translated material supplied to
    GDELT in English.
12. `Extras` is currently blank and reserved for future use.

------------------------------------------------------------------------

## 1. Mention identity and timing

  -----------------------------------------------------------------------
  Field                   Type                    Meaning
  ----------------------- ----------------------- -----------------------
  `GlobalEventID`         Integer                 ID of the event from
                                                  the Event table that
                                                  was mentioned in this
                                                  source document. Use it
                                                  to join Mentions
                                                  records to the
                                                  corresponding Event
                                                  record.

  `EventTimeDate`         Integer                 The 15-minute timestamp
                                                  (`YYYYMMDDHHMMSS`) when
                                                  the event was first
                                                  recorded by GDELT. It
                                                  corresponds to the
                                                  original Event table
                                                  record's `DATEADDED`
                                                  value.

  `MentionTimeDate`       Integer                 The 15-minute timestamp
                                                  (`YYYYMMDDHHMMSS`) of
                                                  the current Mentions
                                                  update. All entries in
                                                  the same update file
                                                  have the same value; it
                                                  is included to simplify
                                                  database loading.
  -----------------------------------------------------------------------

### Timing interpretation

Comparing `EventTimeDate` and `MentionTimeDate` helps answer questions
such as:

-   Is this among the first recorded mentions of the event?
-   How long after GDELT first recorded the event did this source
    mention it?
-   Are current articles discussing events that happened or were first
    recorded much earlier?
-   Are historical or anniversary events being reintroduced into current
    news coverage?

**Caution:** These are GDELT recording/update timestamps. They should
not automatically be interpreted as the real-world time when the event
occurred or the exact publication time of an article.

## 2. Source identification and document access

  -----------------------------------------------------------------------
  Field                   Type in codebook        Meaning
  ----------------------- ----------------------- -----------------------
  `MentionType`           Integer                 Numeric identifier for
                                                  the source collection.
                                                  It specifies how to
                                                  interpret
                                                  `MentionIdentifier`.

  `MentionSourceName`     Integer                 Human-friendly source
                                                  identifier/name, such
                                                  as a top-level web
                                                  domain,
                                                  `BBC Monitoring`, or
                                                  `JSTOR`. Intended for
                                                  display and
                                                  source-network
                                                  analysis.

  `MentionIdentifier`     Integer                 Unique external
                                                  identifier for the
                                                  source document.
                                                  Depending on
                                                  `MentionType`, it may
                                                  contain a URL, textual
                                                  citation, or DOI.
                                                  Access may require a
                                                  subscription or
                                                  authorization.
  -----------------------------------------------------------------------

**Schema note:** The codebook labels `MentionSourceName` and
`MentionIdentifier` as integer fields, while their descriptions say they
can contain human-readable names, URLs, citations, or DOI strings.
Preserve and inspect the actual source data representation rather than
coercing these fields to integers without validation.

### MentionType lookup

  -------------------------------------------------------------------------
                         Value Type                  How to interpret
                                                     `MentionIdentifier`
  ---------------------------- --------------------- ----------------------
                           `1` `WEB`                 Open-web document. The
                                                     identifier is a fully
                                                     qualified URL that can
                                                     be used to access the
                                                     document.

                           `2` `CITATIONONLY`        Broadcast, print, or
                                                     other offline source.
                                                     The identifier
                                                     contains a textual
                                                     citation rather than a
                                                     direct web URL.

                           `3` `CORE`                Document from the CORE
                                                     archive. The
                                                     identifier contains a
                                                     DOI for accessing the
                                                     original through CORE.

                           `4` `DTIC`                Document from the DTIC
                                                     archive. The
                                                     identifier contains a
                                                     DOI for accessing the
                                                     original through DTIC.

                           `5` `JSTOR`               Document from JSTOR.
                                                     The identifier
                                                     contains a DOI that
                                                     can be used through
                                                     JSTOR, subject to
                                                     institutional
                                                     subscription/access.

                           `6` `NONTEXTUALSOURCE`    A non-textual source
                                                     represented by a
                                                     textual proxy, such as
                                                     television closed
                                                     captions. The
                                                     identifier provides a
                                                     URL for the original
                                                     non-textual source,
                                                     not necessarily the
                                                     transcript used for
                                                     metadata extraction.
  -------------------------------------------------------------------------

**Agent guidance:** Always interpret `MentionIdentifier` together with
`MentionType`. Do not treat every identifier as a directly accessible
article URL.

### MentionSourceName use

`MentionSourceName` is designed to avoid having to parse the document
identifier to identify the source. For open-web material it can contain
the top-level domain; other examples in the codebook include
`BBC Monitoring` and `JSTOR`.

Use it as a source label for grouping and network analysis, while
recognizing that its declared type in the codebook is integer despite
the human-readable examples.

## 3. Article position and character offsets

  -----------------------------------------------------------------------
  Field                   Type                    Meaning
  ----------------------- ----------------------- -----------------------
  `SentenceID`            Integer                 Sentence number in
                                                  which the event was
                                                  mentioned. The first
                                                  sentence is `1`, the
                                                  second is `2`, and so
                                                  on.

  `Actor1CharOffset`      Integer                 Position, in English
                                                  characters, where
                                                  Actor1 was found in the
                                                  article.

  `Actor2CharOffset`      Integer                 Position, in English
                                                  characters, where
                                                  Actor2 was found in the
                                                  article.

  `ActionCharOffset`      Integer                 Position, in English
                                                  characters, where the
                                                  core action description
                                                  was found in the
                                                  article.
  -----------------------------------------------------------------------

### Position interpretation

-   `SentenceID` provides sentence-level position and can help assess
    whether an event is introduced early or mentioned later in an
    article.
-   Character offsets provide finer-grained positions for Actor1,
    Actor2, and the action.
-   Offsets can be used with the GDELT Global Knowledge Graph (GKG) or
    other analysis to investigate characteristics and attributes
    associated with the referenced text.
-   Character offsets may be slightly different from positions in a
    browser-rendered article because GDELT processes the article text.

**Agent guidance:** Treat these offsets as positions in GDELT's
processed English text representation, not guaranteed browser-visible
character positions.

## 4. Extraction method and confidence

  -----------------------------------------------------------------------
  Field                   Type                    Meaning
  ----------------------- ----------------------- -----------------------
  `InRawText`             Integer                 Indicates whether the
                                                  event was found in the
                                                  original, unaltered raw
                                                  article text (`1`) or
                                                  required advanced NLP
                                                  algorithms to
                                                  synthesize/rewrite the
                                                  text for extraction
                                                  (`0`).

  `Confidence`            Integer                 Percentage confidence
                                                  in GDELT's extraction
                                                  of this event from this
                                                  particular article. The
                                                  codebook gives a range
                                                  of 10 to 100.
  -----------------------------------------------------------------------

### How to interpret extraction confidence

News writing often contains ambiguous references, pronouns, implicit
context, and complex grammatical structures. GDELT uses NLP techniques
such as coreference resolution and deep parsing with whole-document
context to identify events in such text. These techniques improve
extraction coverage but can introduce additional uncertainty.

-   `InRawText = 1` indicates that the event was found in the original
    text and, according to the codebook, likely represents a strong,
    detail-rich reference.
-   `InRawText = 0` indicates that advanced NLP processing was needed to
    identify the event.
-   `Confidence` quantifies GDELT's confidence in the extraction for
    that article. The codebook describes it as reflecting how
    aggressively techniques such as coreference or grammatical
    restructuring had to be applied.
-   Sorting mentions of the same event by `Confidence` can help identify
    articles with the strongest and least ambiguous discussion of the
    event.

**Agent guidance:** Use `Confidence` and `InRawText` as
extraction-quality indicators. They are not measures of whether the
reported event is factually true. A high-confidence extraction does not
independently verify the underlying news claim.

## 5. Document length and article tone

  -----------------------------------------------------------------------
  Field                   Type                    Meaning
  ----------------------- ----------------------- -----------------------
  `MentionDocLen`         Integer                 Length of the source
                                                  document in English
                                                  characters. Can help
                                                  distinguish short
                                                  articles focused on an
                                                  event from long
                                                  articles that mention
                                                  it only in passing.

  `MentionDocTone`        Integer                 Tone score for this
                                                  particular article. It
                                                  has the same measure as
                                                  the Event table's
                                                  `AvgTone`, but is
                                                  calculated for the
                                                  individual document.
  -----------------------------------------------------------------------

### Tone interpretation

The codebook describes the tone measure as ranging from -100 (extremely
negative) to +100 (extremely positive), with common values between -10
and +10 and `0` indicating neutral tone.

-   `MentionDocTone` is article-specific.
-   `AvgTone` in the Event table summarizes the tone of documents
    associated with the event during its initial 15-minute update.
-   Do not confuse article tone with the event's actual severity or with
    the theoretical stability impact represented by `GoldsteinScale`.
-   For richer emotional and thematic analysis, the codebook recommends
    joining the Mentions table with the GKG table to access the GCAM
    system's emotions and themes.

## 6. Translation provenance

  -----------------------------------------------------------------------------
  Field                         Type                    Meaning
  ----------------------------- ----------------------- -----------------------
  `MentionDocTranslationInfo`   String                  Semicolon-delimited
                                                        provenance information
                                                        for machine-translated
                                                        documents, including
                                                        the original source
                                                        language and a textual
                                                        citation of the
                                                        translation system used
                                                        for processing.

  -----------------------------------------------------------------------------

The field is generally blank for documents originally written in
English. According to the codebook, it is also currently blank for
human-translated documents supplied to GDELT in English. At the time
described by the codebook, it records machine-translation provenance
rather than human translation pipelines.

### Components inside MentionDocTranslationInfo

The codebook describes two internal components:

  -----------------------------------------------------------------------
  Component                           Meaning
  ----------------------------------- -----------------------------------
  `SRCLC`                             Source Language Code: three-letter
                                      ISO 639-2 code for the original
                                      source language.

  `ENG`                               Textual citation string identifying
                                      the translation engine(s),
                                      model(s), and potentially other
                                      language-processing systems used.
                                      Its format can vary across engines
                                      and over time.
  -----------------------------------------------------------------------

Example format from the codebook:

``` text
srclc:fra; eng:Moses 2.1.1 / MosesCore Europarl fr-en / GT-FRA 1.0
```

The translation-engine portion is provenance text, not a standardized
field with a guaranteed ordering or format.

### Translation caveats

-   Machine translation may be less accurate than human translation.
-   Analysts requiring the highest possible confidence may choose to
    exclude events whose only mentions are in translated reports.
-   Analysts seeking broad coverage of the non-Western world may retain
    translated reports, since they can provide early indications of
    breaking events or smaller events receiving less attention in
    Western media.
-   Make the inclusion/exclusion decision explicit; do not silently
    discard translated mentions.

## 7. Reserved field

  -----------------------------------------------------------------------
  Field                   Type                    Meaning
  ----------------------- ----------------------- -----------------------
  `Extras`                String                  Currently blank.
                                                  Reserved for future
                                                  special additional
                                                  measurements for
                                                  selected material.

  -----------------------------------------------------------------------

## 8. Practical field selection by analysis task

  -----------------------------------------------------------------------------
  Analysis task           Useful fields                 Notes
  ----------------------- ----------------------------- -----------------------
  Join mentions to events `GlobalEventID`               Join to the Event
                                                        table's
                                                        `GlobalEventID`.

  Measure delay between   `EventTimeDate`,              Compare timestamps;
  event recording and     `MentionTimeDate`             these are GDELT
  mention update                                        recording/update times.

  Identify older events   `EventTimeDate`,              Useful for anniversary
  mentioned now           `MentionTimeDate`,            and historical-event
                          `GlobalEventID`               coverage analysis.

  Analyze source          `MentionType`,                Interpret the
  distribution            `MentionSourceName`,          identifier using
                          `MentionIdentifier`           `MentionType`.

  Retrieve source         `MentionType`,                Access depends on
  documents               `MentionIdentifier`           source type,
                                                        availability, and
                                                        permissions.

  Study article placement `SentenceID`                  Sentence-level position
                                                        of the mention.

  Study actor/action text `Actor1CharOffset`,           Offsets refer to
  locations               `Actor2CharOffset`,           GDELT-processed English
                          `ActionCharOffset`            text and may not
                                                        exactly match browser
                                                        display.

  Filter extraction       `Confidence`, `InRawText`     These measure
  quality                                               extraction
                                                        characteristics, not
                                                        factual truth.

  Distinguish focused     `MentionDocLen`               Use document length as
  articles from passing                                 a contextual filter,
  mentions                                              not as a definitive
                                                        focus label.

  Analyze article-level   `MentionDocTone`              Individual document
  tone                                                  tone.

  Analyze translation     `MentionDocTranslationInfo`   Inspect source language
  coverage/provenance                                   and translation
                                                        pipeline when present.

  Analyze richer          `MentionIdentifier` plus GKG  The codebook recommends
  emotion/theme signals   linkage                       merging with GKG for
                                                        GCAM emotions and
                                                        themes.
  -----------------------------------------------------------------------------

## 9. Suggested analysis patterns

### A. Find the source mentions for an event

1.  Select Mentions rows for the target `GlobalEventID`.
2.  Inspect `MentionTimeDate` to understand when each mention was
    recorded.
3.  Use `MentionType` to interpret `MentionIdentifier`.
4.  Group by `MentionSourceName` to understand which sources covered it.

### B. Identify later coverage of an older event

1.  Compare `EventTimeDate` with `MentionTimeDate`.
2.  Identify mentions where the mention update is substantially later
    than the event's first GDELT recording.
3.  Group by source, date, and event to study renewed coverage or
    historical references.

### C. Prioritize less ambiguous extractions

1.  Filter or rank by `Confidence`.
2.  Inspect `InRawText`.
3.  Consider the article position (`SentenceID`) and document length
    (`MentionDocLen`) as additional context.
4.  Do not treat these indicators as independent verification of the
    event.

### D. Study media-source networks

1.  Group mentions by `MentionSourceName`.
2.  Link mentions by `GlobalEventID` to identify which sources discuss
    the same events.
3.  Use `MentionTimeDate` to study the temporal flow of coverage.
4.  Interpret `MentionIdentifier` according to `MentionType` when
    tracing individual documents.

## 10. Data handling checklist for an agent

1.  Treat each row as an individual event mention, not as a unique
    event.
2.  Use `GlobalEventID` to link a mention to its Event table record.
3.  Distinguish `EventTimeDate` (when GDELT first recorded the event)
    from `MentionTimeDate` (the current mention update).
4.  Do not assume either timestamp is the real-world event time or the
    article's exact publication time.
5.  Interpret `MentionIdentifier` only in conjunction with
    `MentionType`.
6.  Do not assume every `MentionIdentifier` is a URL; it may be a
    citation or DOI.
7.  Use `MentionSourceName` for source grouping, but validate its actual
    stored representation because the codebook's declared integer type
    conflicts with its textual examples.
8.  Treat `SentenceID` as a sentence index starting at 1.
9.  Treat character offsets as positions in GDELT-processed English
    text; small differences from browser display are expected.
10. Interpret `InRawText` and `Confidence` as extraction-process
    indicators, not factual verification.
11. Use `MentionDocLen` as a heuristic for article focus, not a
    definitive classification.
12. Interpret `MentionDocTone` as individual article tone, not event
    severity.
13. Inspect translation provenance when available and document any
    decision to include or exclude translated mentions.
14. Do not infer translation details when `MentionDocTranslationInfo` is
    blank.
15. Preserve `Extras` even though it is currently blank, if retaining
    the complete source schema.

## 11. Relationship to the Event table

  -----------------------------------------------------------------------
  Concept                 Event table             Mentions table
  ----------------------- ----------------------- -----------------------
  Row represents          An event record         One mention of an event
                                                  in a source document

  Main identifier         `GlobalEventID`         `GlobalEventID` links
                                                  to the event

  Time focus              Event date and          Original event-record
                          event-record ingestion  timestamp and current
                          timestamp               mention update
                                                  timestamp

  Actor/action details    Structured actor and    Article positions of
                          event attributes        Actor1, Actor2, and
                                                  action

  Media coverage          Initial aggregate       Individual
                          counts and tone         source-document mention
                                                  records

  Extraction confidence   Not represented with    `Confidence` and
                          the same per-mention    `InRawText`
                          detail                  

  Source traceability     `SOURCEURL` for an      `MentionType`,
                          early report            `MentionSourceName`,
                                                  `MentionIdentifier` for
                                                  each mention

  Best suited for         What happened, who was  Where, when, and how an
                          involved, event         event was discussed
                          classification, event   across source documents
                          geography               
  -----------------------------------------------------------------------

## Source

Based on the user-provided **GDELT 2.0 Mentions Table Codebook**. This
reference summarizes the table description and field definitions
supplied in that codebook.
