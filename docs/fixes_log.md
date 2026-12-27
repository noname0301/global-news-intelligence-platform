# Fixes log: every mistake found and corrected (2026-12-05 → 2026-12-27)

A catalog of each time something turned out to be wrong and was changed: bugs, wrong assumptions, designs that did not work, misleading charts, tests that did not test what they claimed, docs that contradicted the code. It is the raw material for choosing the report's lessons learned (guideline section II.4).

**Sources:** the development session transcripts, the git history, and the report's existing lessons. Numbers are quoted from test runs and measurements recorded at the time.

**How to read it**
- Grouped by the guideline's lesson categories (1–11), then a group for wrong claims made along the way.
- **Weight:** **H** high (data loss, wrong results, outage), **M** medium, **L** low.
- **Report:** *L3* means Lesson 3 in [report.md](report.md) section 4 covers it, *3.3.4* a section of the report; *—* means it is not in the report.
- Each entry: what went wrong → how it was found → root cause → fix → evidence. The last line is the lesson in one sentence.

---

## Index

| # | Date | Category | Mistake | Weight | Report |
|---|---|---|---|---|---|
| 1.1 | 12-05 | Ingestion | Kafka only advertised `localhost:9092`; invalid cluster ID; `:latest` image | M | — |
| 1.2 | 12-05 | Ingestion | Windows `localhost` → IPv6 first: 2 s delay on every connection | M | — |
| 1.3 | 12-05 | Ingestion | Rate pacing sent ~1/3 of the requested rate on Windows | M | — |
| 1.4 | 12-05 | Ingestion | Batch delay also slept on batches the ledger skipped | L | — |
| 1.5 | 12-05 | Ingestion | Approved decision "include the translated feed" never implemented | M | — |
| 1.6 | 12-08 | Ingestion | A raw file unzipped by hand: wrong sizes, a skipped download, a stale ledger | L | — |
| 1.7 | 12-10 | Ingestion | `--starting-offsets latest` option: a Kappa replay trap | L | — |
| 1.8 | 12-05→08 | Ingestion | Data volume sized from 3 batches; off by a factor of 2–4 | M | — |
| 2.1 | 12-05 | Spark | Draft plan used operations Spark rejects on streams (`pivot`, `rank`) | M | — |
| 2.2 | 12-10 | Spark | `silver.event_locations` re-ran the whole Silver pipeline (12 joins for 3) | M | L2 |
| 2.3 | 12-10 | Spark | Redundant join, hand-copied column list, unused columns in Silver | L | L2 |
| 2.4 | 12-11 | Spark | A1's join plan changed with data size (broadcast below 10 MB) | M | — |
| 2.5 | 12-16 | Spark | Default executor memory overhead too small: OOMKilled | H | L8 |
| 2.6 | 12-17 | Spark | Executors at 95–97% memory: S3A client per checkpoint call, ~100 malloc arenas | H | L8 (partly) |
| 2.7 | 12-17 | Spark | G3 and G6 read every Silver micro-batch twice; caching the whole batch made G3 slower | M | L2 |
| 2.8 | 12-18 | Spark | A1 out of heap at 6 months: Iceberg's fanout writer, one open Parquet writer per partition (~2,650) | H | L8, L7 |
| 3.1 | 12-05 | Streaming | Unpaced replay made watermarks keep 100% of late data | H | L1 |
| 3.2 | 12-11 | Streaming | "Late data" table misleading on short runs (first micro-batch keeps all) | M | L1 |
| 3.3 | 12-10 | Streaming | Every query was append mode; a MERGE in `foreachBatch` is not an output mode | M | 3.1.6 |
| 3.4 | 12-10 | Streaming | G5 designed as a 1-day append window: would never emit in tests | M | — |
| 3.5 | 12-10 | Streaming | G1 and G1-live stored the same data twice | L | 3.1.6 |
| 3.6 | 12-16 | Streaming | Row cap on Gold's input dropped up to 91k events a day | H | L3 |
| 3.7 | 12-05 | Streaming | Silver crashed when it started before Bronze had created its table | M | — |
| 3.8 | 12-05 | Streaming | Approved G3 design would scan all of Silver on every micro-batch | M | — |
| 3.9 | 12-17 | Streaming | Gold's once-only append would skip re-run batches after a rollback | H | L11 |
| 3.10 | 12-18 | Streaming | Scaling up with larger batches lost events in Gold's windows (rejected) | H | L3 |
| 3.11 | 12-18 | Streaming | Silver's row cap reordered a day boundary: Gold dropped 12,153 events (6-month preload) | H | L3, L8 |
| 4.1 | 12-05 | Storage | ClickHouse schema applied only when the volume was empty | M | — |
| 4.2 | 12-05 | Storage | ClickHouse schema failed on an empty volume (view before its table) | M | — |
| 4.3 | 12-08 | Storage | ClickHouse users and passwords applied only on first start | M | — |
| 4.4 | 12-10 | Storage | Gold stored ratios and plain averages that cannot be re-aggregated | M | L6 |
| 4.5 | 12-05 | Storage | Gold columns created NOT NULL; later nullable writes would be rejected | L | — |
| 4.6 | 12-16 | Storage | SQLite catalog failed concurrent commits and corrupted a checkpoint | H | L5 |
| 5.1 | 12-05 | Integration | `foreachBatch(f).toTable(t)` silently ignored `f`: Gold never reached ClickHouse | H | L11 |
| 5.2 | 12-16 | Integration | Gold's 7 queries shared one ClickHouse session: stalled 2 hours | H | L5 |
| 5.3 | 12-05 | Integration | Superset metric named like its column: ClickHouse nested-aggregate error | H | L6 (partly) |
| 5.4 | 12-05 | Integration | Superset re-import did not update datasets and charts | M | — |
| 5.5 | 12-16 | Integration | Kubernetes service links injected `KAFKA_PORT=tcp://…` and broke images | M | — |
| 5.6 | 12-16 | Integration | Port-forwards in the data path failed under load | M | — |
| 5.7 | 12-17 | Integration | Port 9000 removed as "unused"; the ClickHouse setup Job needed it | M | — |
| 5.8 | 12-17 | Integration | Port-forward script killed a process whose ID Windows had reused | M | — |
| 5.9 | 12-05→12-16 | Integration | Duplicated definitions and docs that drifted from the code | M | — |
| 5.10 | 12-17 | Integration | Iceberg guessed the REST auth type and token URI (a warning on every start) | L | 3.3.4 |
| 5.11 | 12-19 | Integration | `k8s_up.ps1` pipes rendered manifests through PowerShell 5.1, which re-encodes non-ASCII (not fixed yet) | L | — |
| 5.12 | 12-27 | Integration | Port-forwards never stopped: the saved PID was a kubectl shim's | M | — |
| 6.1 | 12-10 | Performance | End-to-end test too slow: mostly waiting, not work | M | L9 |
| 6.2 | 12-05 | Performance | Dashboard up to 2 minutes behind (60 s refresh + 60 s cache) | L | — |
| 6.3 | 12-11 | Performance | Charts capped at 10,000 rows sorted by value: would drop windows at scale | M | — |
| 7.1 | 12-16 | Monitoring | Pod "running" but Gold made no progress for 2 hours | H | L7 |
| 7.2 | 12-16 | Monitoring | Per-pod panels empty: cAdvisor metrics have no `container` label | L | — |
| 7.3 | 12-16 | Monitoring | Restarts panel showed 1.05 / 1.95 and deleted pods | L | — |
| 7.4 | 12-16 | Monitoring | First Grafana dashboard was unreadable (17 line charts) | M | L7 |
| 7.5 | 12-17 | Monitoring | Memory panel listed dozens of deleted pods | M | L7 |
| 7.6 | 12-17 | Monitoring | Grafana looked frozen: a fixed time range in the URL | L | — |
| 7.7 | 12-17 | Monitoring | Prepare script waited on log lines that a pod restart erased | M | — |
| 7.8 | 12-18 | Monitoring | Durations printed as mm:ss: a 1:09:13 publish showed as "09:13" | L | — |
| 7.9 | 12-27 | Monitoring | Grafana slow (15–75 s per request) at its 512 MiB limit | M | — |
| 8.1 | 12-16 | Scaling | Pending executor pods: two 1-core executors did not fit | L | — |
| 8.2 | 12-16 | Scaling | The cluster did not fit a 16 GB VM: Kafka fenced itself | H | L8 |
| 8.3 | 12-17 | Scaling | Silver executor OOMKilled 3 times preloading 9 days | M | — |
| 8.4 | 12-19 | Scaling | Gold's driver out of heap once in an 18× longer run (default 1 GB) | M | L8 |
| 8.5 | 12-19 | Scaling | Polaris at its memory limit after the 6-month preload: catalog unreachable, Silver and Gold crash-looping | H | L8 |
| 9.1 | 12-05→12-08 | Quality | GDELT's lookup files: duplicate keys, garbled and fused lines | H | L9 |
| 9.2 | 12-05 | Quality | CAMEO actor countries assumed to be ISO3 (regions, old codes) | M | — |
| 9.3 | 12-05→12-08 | Quality | Codes GDELT uses but its lookups lack (found 5 times) | M | L9 |
| 9.4 | 12-10 | Quality | Chart broken in the browser while every test passed (sub-query filter) | H | L9 |
| 9.5 | 12-11 | Quality | Period filter multiplied totals by 5.4 when cleared | H | — |
| 9.6 | 12-11 | Quality | "Most negative countries" showed the most positive ones | H | — |
| 9.7 | 12-05 | Quality | Misleading charts: ratio as bubble size, 0/100% swings, "1,957,600%" | M | — |
| 9.8 | 12-11 | Quality | Country graph showed alphabetical pairs; a dataset overwrote another | M | — |
| 9.9 | 12-05 | Quality | False "duplicate rows" from 32-bit hash collisions in the test | M | L9 |
| 9.10 | 12-16 | Quality | `-Reset` did not reset: old volumes came back (31,977 vs 10,659) | H | L11 |
| 9.11 | 12-11 | Quality | A2 time split put the boundary batch in the test set | M | — |
| 9.12 | 12-05 | Quality | Test setup: package name clash, cached catalog in a cloned session | L | — |
| 9.13 | 12-16 | Quality | Kubernetes test assumed tools and output formats that were not there | L | — |
| 9.14 | 12-10→12-11 | Quality | Ordinal bars, duplicate and orphan charts; e2e reset wiped analytics | L | — |
| 9.15 | 12-19 | Quality | Hourly continent chart unreadable over 6 months (~4,000 points per line) | L | — |
| 10.1 | 12-19 | Security | A debugging command printed the whole Kubernetes Secret into the session output | M | L10 |
| 11.1 | 12-05 | Fault tol. | Restart policy `on-failure:3` could leave a job stopped for good | M | — |
| 11.2 | 12-05 | Fault tol. | Docker VM stalled 5 min: the ledger kept the producer safe | L | — |
| 11.3 | 12-16 | Fault tol. | A check script run inside the driver's container OOM-killed it | L | — |
| 11.4 | 12-17 | Fault tol. | A demo "reset" needs every store at the same point (Kafka cannot rewind) | M | L11 |
| 11.5 | 12-18 | Fault tol. | The PC's sleep paused the whole cluster for 14 minutes mid-test | L | 3.3.4 |
| 12.x | all | Claims | Wrong statements made from memory, corrected by measurement | L | — |

---

## 1. Data Ingestion

**1.1 Kafka config did not work for containers** (12-05, M)
- *Wrong:* Kafka advertised only `localhost:9092` (fine for Windows Python, unreachable from Spark containers); `CLUSTER_ID: "my-cluster"` is not a valid KRaft ID (22-character base64 UUID); the image used `:latest`.
- *Found:* review before building stage 1.
- *Fix:* two listeners (`kafka:29092` inside Docker, the host address outside), a valid cluster ID, cp-kafka pinned to 8.4.1, topic auto-creation off.
- *Evidence:* a client inside Docker read through `kafka:29092`; 1,562 events landed.
- *Lesson:* containers and the host need separate advertised listeners; pin image versions.

**1.2 IPv6-first `localhost` on Windows** (12-05, M)
- *Wrong:* every host connection first failed on `::1`, then fell back to IPv4: 2 s delay and error lines each time.
- *Fix:* advertise and connect to `127.0.0.1:9092`.
- *Evidence:* the same command took 0.25 s with no errors.
- *Lesson:* use the IPv4 literal on Windows hosts.

**1.3 Rate pacing ran at a third of the requested rate** (12-05, M)
- *Wrong:* `--rate 3000` produced about 1,000 msg/s.
- *Found:* a live run; the unit tests passed because their fake clock slept exactly as asked.
- *Root cause:* Windows sleeps overshoot by ~15 ms, and the pacer discarded that lost time after every wait.
- *Fix:* make up small losses (capped at 0.25 s); a test with a simulated late clock. (The rate mode was later removed as unused.)
- *Lesson:* a perfect fake clock hides real timer behaviour; test against real time once.

**1.4 Pacing slept on skipped batches** (12-05, L)
- *Wrong:* a resumed run waited between batches the ledger said were already sent.
- *Fix:* the new Pacer only paces what is actually sent.

**1.5 The translated feed was approved but never ingested** (12-05 → 12-08, M)
- *Wrong:* decision D8 said both feeds; `data/raw` held English only (0 translated rows).
- *Found:* a consistency audit requested by the user.
- *Fix:* downloaded with `--translation` (1,920 files, 1,524,281 events), EDA rerun; it confirmed the feeds share no event IDs, so deduplication cannot drop translated events.
- *Lesson:* check approved decisions against the data, not against the plan.

**1.6 A raw file unzipped by hand** (12-08, L)
- *Wrong:* one file had been unzipped for the first EDA; the downloader skips a batch if either form exists, the EDA counted the unzipped size, and the ledger named the `.CSV`.
- *Found:* the user.
- *Fix:* the original zip verified byte-identical (same SHA-256) and swapped in; the stale ledger deleted (otherwise the zip would have been re-sent as a new file).
- *Lesson:* never modify raw data in place, even temporarily.

**1.7 An option that would skip all history** (12-10, L)
- *Wrong:* Bronze accepted `--starting-offsets latest`, which skips everything already in Kafka and breaks Kappa replay.
- *Fix:* `earliest` hard-coded; the option removed.

**1.8 Volume estimate from 3 batches** (12-05 → 12-08, M)
- *Wrong:* 30 GB estimated at 4–6, then 5–12 months; the full 10-day EDA measured ~407 bytes/event: ~16 months with both feeds. The translated feed was predicted at +80%, measured at +36%.
- *Fix:* sizing redone from the full sample. (The 30 GB target was dropped on 12-17.)
- *Lesson:* size from a full, representative sample.

## 2. Data Processing with Spark

**2.1 The plan relied on operations Spark rejects on streams** (12-05, M)
- *Wrong:* `pivot` and `rank()` fail on streaming DataFrames; the image had no pandas/pyarrow for pandas UDFs.
- *Found:* an engine probe on Spark 3.5.9 before writing the plan.
- *Fix:* pivot and window ranks moved to `foreachBatch` or batch analytics; the image gained pandas and pyarrow.
- *Lesson:* probe the engine before committing to a design.

**2.2 A table that re-ran the whole Silver pipeline** (12-10, M) · *Report L2*
- *Wrong:* `silver.event_locations` called the Silver pipeline again: re-read Bronze, a second deduplication state, **12 broadcast joins where 3 were needed**. Spark removed the unused UDF but cannot remove left joins (it does not know the lookup keys are unique).
- *Found:* counting `BroadcastHashJoin` in the executed plans during a redundancy review.
- *Fix:* table removed; the unpivot is a `stack(3, …)` query (25,379 rows, identical).
- *Lesson:* each streaming output with its own query repeats its whole upstream plan; check `explain()`.

**2.3 Redundant join and hand-copied schema** (12-10, L) · *Report L2*
- *Wrong:* a join duplicating `cameo_event_codes.quad_class`; a hand-maintained metadata column list; an unused option; 12 mostly empty columns.
- *Fix:* 12 → 11 joins; quarantine columns derived from `bronze.columns`; Silver 95 → 83 columns.
- *Lesson:* derive schemas from the source DataFrame, never copy lists.

**2.4 A1's experiment changed with data size** (12-11, M)
- *Wrong:* on the sample, Spark broadcast the locations table (under 10 MB), so the "multi-join" experiment showed a different plan than on full data.
- *Fix:* a `merge` hint; a test asserts 0 shuffles with the settings and 2 without.
- *Lesson:* plans depend on data size; pin the strategy you want to demonstrate.

**2.5 Default memory overhead too small on Kubernetes** (12-16, H) · *Report L8*
- *Wrong:* Gold's executor OOMKilled (exit 137): the default 410 MB outside the heap cannot hold two Python workers plus RocksDB.
- *Fix:* explicit `memoryOverhead` (768 MB, later 1.5 GB for Silver and Gold), RocksDB capped at 256 MB, Gold driver 3 GiB.
- *Lesson:* a container limit counts the heap and everything outside it.

**2.6 Executors at 95–97% memory: native waste inside the JVM** (12-17, H) · *Report L8, partly*
- *Wrong:* Gold and Silver executors peaked at 97% and 95% of their limits; Silver's was killed 3 times. After raising Silver's limit, its idle usage grew from 1.88 to 2.25 GB.
- *Found:* splitting memory into RSS and cache (it was real RSS), then looking inside the process: the JVM held 2.2 GB with a 1 GB heap; **1,645 threads** in Gold's executor.
- *Root cause:* (1) Spark's default checkpoint manager (`FileContext`) builds a new S3A client, with its own thread pool, on almost every call: 96 pools, up to 1,800 threads; (2) glibc kept 92–107 malloc arenas (185–356 MB).
- *Fix:* `checkpointFileManagerClass = FileSystemBasedCheckpointFileManager`; `MALLOC_ARENA_MAX=2`.
- *Evidence:* 9-day preload peaks: Gold executor 97% → 83% (1,783 → 321 threads), Silver 95% → 79%, Gold driver 74% → 56%; e2e 51/51 and 48/48.
- *Lesson:* before raising a limit, look inside the process; usage grew into every increase.

**2.7 Every micro-batch read twice, and a cache that made it worse** (12-17, M) · *Report L2*
- *Wrong:* in the load audit, G3 and G6 read 2.89 M input rows while Silver held 1.44 M. G3 joins two aggregations of the micro-batch (the pandas UDAF needs its own aggregation), so the plan scans the batch twice; G6 unioned two selects of the same stream (one row per event, one per flag).
- *Found:* comparing each query's input rows with Silver's in the audit (`gnip_streaming_input_rows_total`).
- *First fix, rejected:* caching the whole batch in G3 made its micro-batches 27% slower (11.7 s → 14.9 s) and fewer (19 → 15): serialising ~90 columns cost more than reading the batch twice.
- *Fix:* G3 caches only the 7 columns it uses; G6 builds all its rows from one scan with `explode`.
- *Evidence:* both read 1× the rows; G3 10.3 s average, 21 batches (was 11.7 s, 19); identical results in three runs.
- *Lesson:* a plan that uses one input twice reads it twice; measure the cure as well, since caching has its own cost.

**2.8 A1 out of heap at 6 months: one open writer per partition** (12-18, H) · *Report L8, L7*
- *Wrong:* the first 6-month preload failed in A1: four executors in turn died with `OutOfMemoryError: Java heap space` writing `event_locations`; the job gave up after 4 executor failures.
- *Found:* the driver log only said "Lost task … OutOfMemoryError"; the executor logs, followed with `kubectl logs -f` during a rerun, showed `FanoutDataWriter` → `ParquetWriter.<init>` → `HeapBytesCompressor` and dictionary buffers. (Two attempts to capture them failed first: a follower started from PowerShell never ran, and one stopped at once because the previous run's failed Job still existed.)
- *Root cause:* `event_locations` is partitioned like `silver.events`, day × 16 buckets: ~160 partitions at 10 days, ~2,650 at 6 months. For a partitioned batch write with no sort order, Iceberg uses its fanout writer, one open Parquet writer (with its compression and dictionary buffers) per partition a task touches; with 8 shuffle partitions each task held about 330.
- *Fix:* analytics writes set `fanout-enabled=false`: Iceberg sorts each task's rows by partition (spillable) and keeps one file open. The partitioning stays (it is what the storage-partitioned join needs).
- *Evidence:* A1 succeeded in 7:46 on the same data, then 7:20 in the clean run; 68,539,907 rows; executors peaked at ~96% of their limit.
- *Lesson:* memory per task can grow with the number of partitions, not the number of rows; a layout that is fine at 10 days can fail at 6 months.

## 3. Stream Processing

**3.1 An unpaced replay gave wrong watermark results** (12-05, H) · *Report L1*
- *Wrong:* the 1-day watermark "kept" 100% of Jan 1 and 91% of Dec 25 although ~1,000 reports a day were late. Unpaced e2e runs had been suggested as "pacing isn't what the test checks".
- *Root cause:* a watermark only moves between micro-batches; unpaced, several days land in one batch.
- *Fix:* late-data measurements, the e2e test and the demo preload are paced (`--speed 3600`).
- *Evidence:* Dec 26–30: 1-day watermark 0%, 7-day 100%; Jan 1: 98.4% (exactly its 1,003 late reports lost).
- *Lesson:* streaming results depend on how data is chunked; control the pace when measuring.

**3.2 The late-data table misled on short runs** (12-11, M) · *Report L1*
- *Wrong:* it showed the 1-day watermark keeping 47 of 47 reports that were 7 days late: the first micro-batch has no watermark yet.
- *Fix:* chart removed from the news dashboard; numbers read from the view for the report.

**3.3 Only one output mode** (12-10, M) · *Report 3.1.6*
- *Wrong:* every query was append; G3's MERGE was counted as "update mode", but it is custom code in `foreachBatch`. Append also kept the dashboard 30 minutes of GDELT time behind.
- *Fix:* G1 (and later G5) in update mode with a generic `MergeSink`.
- *Lesson:* an output mode is how Spark emits a stateful aggregation, not a sink pattern.

**3.4 A window that would never emit in tests** (12-10, M)
- *Wrong:* G5 planned as a 1-day append window: a day's row appears only after midnight plus the watermark, never within the 2-hour test.
- *Found:* checking the spec against the test data before building.
- *Fix:* update mode. *Evidence:* 1,089 cross-border events in 286 pairs.

**3.5 The same data stored twice** (12-10, L) · *Report 3.1.6*
- *Wrong:* G1 (append) and G1-live (update): two queries and state stores; G1's rows equalled G1-live's final rows.
- *Fix:* one update-mode G1 with a final/provisional status.

**3.6 A row cap that silently dropped data** (12-16, H) · *Report L3*
- *Wrong:* to stop OOM kills, Gold's Iceberg input was capped (`--max-rows`). The cap split Silver snapshots mid-way; the watermark jumped to the snapshot's latest time and the rest arrived "late": G1 missed 1,235 / 49,493 / 27,570 / 58,969 events on Jan 5–8 (up to 91k a day).
- *Found:* G1 stuck at 1,281,455 while G3 reached 1,524,281; a per-day comparison.
- *Fix:* no cap on Gold (documented in code); only Bronze and Silver are capped.
- *Lesson:* capping a source interacts with watermarks; a fix for memory caused silent loss.

**3.7 Start-up race** (12-05, M)
- *Wrong:* Silver crashed if it started before Bronze had created its table.
- *Fix:* downstream jobs wait for their input tables (later also init containers on Kubernetes).

**3.8 A design that would not scale** (12-05, M)
- *Wrong:* G3 was to recompute touched event dates from Silver, which is partitioned by publication date: every 10-second batch would scan all of Silver.
- *Fix:* a per-batch log table, recomputed from the log and MERGEd. Documented as a deviation (and later as the exception to "Gold reads only Silver").

**3.9 Idempotency check that would lose data after a rollback** (12-17, H) · *Report L11*
- *Wrong:* Gold skips a micro-batch if any snapshot with the same (query id, batch id) exists. After the demo restore rolls a table back, the discarded snapshots are still in its history: the re-run batches would be skipped.
- *Found:* designing the restore, before the first run; a unit test reproduces it.
- *Fix:* check only snapshots in the table's current lineage (`history.is_current_ancestor`).
- *Evidence:* restore + re-stream gives exactly the full run (1,524,281 events, no duplicates).
- *Lesson:* "already committed?" is a question about the table's current state, not its history.

**3.10 Faster, but not correct: scaling up with larger batches** (12-18, H) · *Report L3*
- *Wrong:* in the capacity test, two scaled-up settings processed a flood 25–30% faster than the deployed ones but lost events in Gold's windows: B (Bronze 200,000 and Silver 100,000 rows per micro-batch, 3-core Gold) 15,423 events from G1 (1%), and G2/G5/G6 rows too; C (Silver uncapped) 47.
- *Found:* each run compared Gold's totals in ClickHouse with the 1,524,281 published events and read the rows dropped by watermarks.
- *Root cause:* Gold's 30-minute watermark assumes rows arrive in publication-time order. In B, Silver's cap split Bronze's larger micro-batches; in C, Bronze's capped reads of a large backlog let Kafka's 6 partitions drift apart in time. Either way, rows arrived more than 30 minutes behind the watermark and were dropped as late.
- *Decision:* keep the deployed settings: about 8,000 events/s end to end on one node, no loss under the same flood. Safe scaling would need a longer watermark or more nodes.
- *Lesson:* throughput gained by bigger batches can cost correctness in event-time streaming; measure both, as in lesson 11.

**3.11 Silver's row cap reordered a day boundary** (12-18, H) · *Report L3, L8*
- *Wrong:* after the first 6-month preload G1 held 27,432,961 events while Silver and G3 held 27,445,114: 12,153 missing (0.044%), all of 2026-02-05 22:00–24:00 (the 22:00 window partly).
- *Found:* the settle check's numbers (G1 < G3); confirmed in Iceberg (not a ClickHouse lag); a per-window comparison of Silver and G1 found the two hours; joining Silver's rows with the `entries` metadata table showed the commit order: sequence 89 Feb 5 18:00–22:00, **90 Feb 6 00:00–04:00, 91 Feb 5 22:00–23:45 (12,153 rows)**.
- *Root cause:* Silver capped its Bronze reads at 50,000 rows (`streaming-max-rows-per-micro-batch`), which Iceberg applies file by file. Bronze is partitioned by day, so a Bronze snapshot spanning midnight has a file per day; the cap took the Feb 6 file first and Feb 5's in the next micro-batch. Silver's 1-day watermark tolerated it, but Gold read the two Silver commits in that order: its 30-minute watermark moved past Feb 5 and dropped the rest as late. This is entry 3.6's mechanism one stage up, judged safe at the time because only Silver's own watermark was considered.
- *Fix:* Silver reads whole Bronze snapshots (the `--max-rows` option removed from the code, the reason in a comment); only Bronze is capped, on Kafka offsets, which follow publication order. A Gold replay alone could not have repaired it: the wrong order is in Silver's history, so the preload was redone from a reset.
- *Evidence:* second preload: G1 = G3 = Silver = 27,445,114 in Iceberg and ClickHouse.
- *Lesson:* a split that reorders input harms every stage downstream, not only the one that splits; and a rare coincidence (one midnight in 165) needs the full volume to show up.

## 4. Data Storage

**4.1 Schema applied only on the first start** (12-05, M) — ClickHouse's init folder runs only on an empty volume; new Gold tables never reached an existing ClickHouse. *Fix:* idempotent `schema.sql` (`IF NOT EXISTS`, `CREATE OR REPLACE VIEW`) applied on every start.

**4.2 Schema failed on an empty volume** (12-05, M) — a new view referenced `dim_country` before the file created it; worked on the running stack, failed on the 10-day e2e from scratch. *Fix:* views at the end. *Lesson:* test DDL from empty, and twice.

**4.3 Users applied only on the first start** (12-08, M) — a password changed in `.env` never reached an existing ClickHouse; stale file paths in two places. *Fix:* one idempotent init service with `ALTER USER`, run on every start.

**4.4 Non-additive columns** (12-10, M) · *Report L6* — G1 stored conflict share, plain averages and mentions; ratios cannot be combined across windows. *Fix:* counts and weighted means only (G1 19 → 14 columns); shares computed at query time.

**4.5 NOT NULL columns** (12-05, L) — `count()` is NOT NULL; a later `sum()` or MERGE write of the same column is nullable and Iceberg rejects it. *Fix:* tables created with nullable columns (preventive).

**4.6 A test-grade catalog under concurrent writers** (12-16, H) · *Report L5*
- *Wrong:* the SQLite REST catalog failed commits (`SQLITE_BUSY`); one failed commit left Gold's checkpoint pointing at a Silver snapshot that never existed, so Gold could not resume. WAL + busy timeout, then `IMMEDIATE` transactions reduced the failures; the 8-table replay burst still failed.
- *Fix:* Apache Polaris on PostgreSQL.
- *Evidence:* 120 concurrent commits from 8 threads, 0 errors; replay 36 s; e2e 51/51.
- *Lesson:* tuning made failures rarer, not gone; exactly-once between layers depends on the catalog.

## 5. System Integration

**5.1 The sink was silently ignored** (12-05, H) · *Report L11*
- *Wrong:* `writeStream.foreachBatch(f).toTable(t)` replaces `f` with Iceberg's own sink: Gold reached Iceberg, never ClickHouse.
- *Found:* the e2e check "Superset reads ClickHouse" (0 vs 62,272); the unit test had called the sink directly, not through the job's entry point.
- *Fix:* `.start()`; a regression test through `start_query`.
- *Lesson:* test the production entry point, not only the component.

**5.2 A shared client stalled Gold for 2 hours** (12-16, H) · *Report L5*
- *Wrong:* 7 parallel queries shared one ClickHouse client and session; ClickHouse runs one query per session: micro-batches of 7,221,861 ms while the pod looked healthy.
- *Fix:* a session-less client per driver thread with a request timeout. A latent bug in Compose too.

**5.3 Metric named like its column** (12-05, H) · *Report L6, partly*
- *Wrong:* metric `events` = `SUM(events)`; ClickHouse applies aliases to the whole query, so `SUM(conflict_events)/SUM(events)` nested aggregates (ILLEGAL_AGGREGATION).
- *Found:* the user, in the dashboard; the import had only been checked through the API.
- *Fix:* no metric may share a column's name (enforced by the bundle builder); a browser check that every chart renders.

**5.4 Re-import did not apply changes** (12-05, M) — `superset import-dashboards` updates only the dashboard, not datasets and charts; chart IDs derived from names orphaned renamed charts. *Fix:* assets importer with overwrite; stable keys.

**5.5 Implicit environment variables** (12-16, M) — a Service named `kafka`/`superset`/`polaris` injects `KAFKA_PORT=tcp://…`, which those images read as their own setting and crash. *Fix:* `enableServiceLinks: false`.

**5.6 Port-forwards in the data path** (12-16, M) — a forward dies after one failed connection or a pod restart; the producer failed twice under load. *Fix:* in-cluster producer Job; checks via `kubectl exec`; forwards only for browsers, with health checks.

**5.7 Removing an "unused" port without a full search** (12-17, M) — ClickHouse port 9000 removed during simplification; the setup Job used it, so Gold and Superset waited forever. *Fix:* restored; repo-wide search for every removed port. *Lesson:* "unused" needs a search of the whole repo, including scripts outside the code.

**5.8 Killing a reused process ID** (12-17, M) — the port-forward script stopped saved PIDs without checking them; Windows had reused one for the prepare script, which died. *Fix:* only stop `kubectl` processes.

**5.10 Guessed configuration** (12-17, L) · *Report 3.3.4* — the Iceberg client warned on every start that it inferred `rest.auth.type=oauth2` and a default token URI. *Fix:* both set explicitly; warnings gone under load.

**5.11 Manifests re-encoded by PowerShell** (12-19, L) — `k8s_up.ps1` pipes `kubectl kustomize` output into `kubectl apply` through Windows PowerShell 5.1, which re-encodes non-ASCII characters (comments and scripts in ConfigMaps). Found when an apply of the same render from bash reported ConfigMaps, the Secret and five StatefulSets as "configured" (no pod restarted; the Secret matched `.env`). `Submit-Manifest` already avoids this with a temporary UTF-8 file. *Not fixed yet.*

**5.12 Port-forwards that could not be stopped** (12-27, M) — after the Spark drivers were restarted, the Spark UI forwards (4041–4043) did not answer. `kubectl` here is a Chocolatey shim: `k8s_ports.ps1` saved the shim's PID, the shim exited, and the real `kubectl` kept forwarding under another PID. `-Stop` and re-runs therefore never stopped the old forwards: new ones could not bind the ports and exited, and the old ones still pointed at the deleted driver pods. (5.8's PID check made this silent: the saved PIDs were simply gone.) *Fix:* stop each forward by its command line (`port-forward` + its target and ports), and health-check the Spark UIs too. Verified: `-Stop` leaves 0 forwards, two re-runs in a row keep 9 forwards (18 processes with the shims), and all 9 UIs answer.

**5.9 Duplicated definitions and drifting docs** (12-05 → 12-16, M)
- Two copies of the Gold → ClickHouse table list had already diverged → one registry; the job fails at start if a table is missing.
- README quick start started the jobs before topics and reference tables existed → Silver crash-looped.
- An audit found **49 places** where docs contradicted the code (one introduced the same day); a scripted edit put a comment mid-line and silently disabled two dashboard settings; another swallowed an argument and put Superset in a restart loop.
- *Lesson:* one source of truth per definition; audit docs against code after each stage; run generated configs locally before deploying.

## 6. Performance Optimization

**6.1 A slow test was mostly waiting** (12-10, M) · *Report L9* — ~5.5 min, estimated at "~10 min" without measuring. Step timings showed waiting; `spark-sql` polls cost ~15 s each. *Fix:* progress from logs and ClickHouse, `-Quick` mode: 4:34 full, 2:34 quick.

**6.2 Dashboard behind by up to 2 minutes** (12-05, L) — 60 s refresh plus 60 s result cache. *Fix:* both 10 s.

**6.3 Row limits that would drop data at scale** (12-05, 12-11, M) — tables capped at 50 rows (205 countries); time series at 10,000 rows sorted by value would drop the smallest windows at backfill scale (~47,000 windows). *Fix:* limits raised (100,000), paging.

## 7. Monitoring & Debugging

**7.1 Running is not progressing** (12-16, H) · *Report L7* — see 5.2. *Fix:* a heartbeat metric (time of each query's last progress event) on the dashboard.

**7.2 Empty per-pod panels** (12-16, L) — this cluster's cAdvisor metrics have no `container` label. *Fix:* aggregate by pod. (Forgotten once more on 12-17.)

**7.3 Restarts as 1.05 and deleted pods** (12-16, L) — `increase()` extrapolates; replaced pods kept their series. *Fix:* max − min over the window, current pods only, whole numbers; edited in the dashboard builder, not the generated JSON.

**7.4 An unreadable dashboard** (12-16, M) · *Report L7* — 17 line charts, one line per query ("visual clutter"). *Fix:* 4 rows, one operator question each, coloured thresholds; 15 panels.

**7.5 Deleted pods in the memory panel** (12-17, M) · *Report L7* — a range query keeps every pod seen in the window, and `topk(10)` over a range unions each step's top 10. *Fix:* instant query, current pods only.

**7.6 "Grafana froze"** (12-17, L) — a fixed `from`/`to` in the URL (from zooming) ended at 00:33; the 30 s refresh re-ran the same past window. No code change; documented.

**7.7 A wait that a restart erased** (12-17, M) — the demo prepare counted processed rows from the driver's log; Silver's driver restarted, its new log started from zero, and the script would have waited an hour. *Fix:* count rows in the tables. *Lesson:* a progress signal must survive the failures it is meant to observe.

**7.8 Durations without hours** (12-18, L) — every script formatted elapsed time as `mm\:ss`, so the 6-month publish (1:09:13) printed "published in 09:13" and step headers wrapped at 60 minutes; only the "step took 4154 s" line showed the truth. *Fix:* `hh\:mm\:ss` in all six scripts.

**7.9 Grafana at its memory limit** (12-27, M) — after a cluster restart the dashboard took 15–75 s per request and the Grafana container was 2/3 ready (readiness probe timing out). Prometheus answered every dashboard query in < 0.1 s and ClickHouse in 0.6 s: the problem was Grafana itself, at 511 of its 512 MiB. Its cgroup showed ~290 MiB of its own memory plus ~560 MiB of mapped files (the Grafana 13 binary and the ClickHouse plugin), which do not fit in 512 MiB, so the kernel kept evicting Grafana's own code. *Fix:* limit 1 GiB, request 384 MiB ([values.yaml](../deployment/k8s/monitoring/values.yaml)); applied with `k8s_monitoring.ps1` in 84 s; then 3/3 ready and every page in < 50 ms. `kubectl top` still shows ~1 GiB, because it counts the file cache, which can be reclaimed. *Lesson:* split a container's memory into anon and file before sizing it (as in 8.3).

## 8. Scaling

**8.1 Pending executors** (12-16, L) — two 1-core executors did not fit the node. *Fix:* one 2-core executor (same parallelism).

**8.2 The platform did not fit a 16 GB VM** (12-16, H) · *Report L8* — node memory pressure 43%, Kafka at its 1.5 GB limit on 9 cores missed controller heartbeats and fenced itself; the producer failed. *Fix:* VM 24 GB, cluster 18 GB / 14 CPUs, Kafka 3 GiB (1 GB heap, rest page cache). *Evidence:* 10 days published in 4:24, results equal to Compose.

**8.3 Silver killed while preloading 9 days** (12-17, M) — idle at 1.9 of 2 GB. *First fix:* overhead 1 → 1.5 GB; the real cause came out in 2.6.

**8.4 Gold's driver out of heap in a long run** (12-19, M) · *Report L8* — 25 minutes into the 6-month publish Gold's driver failed ("Task serialization failed: OutOfMemoryError: Java heap space" writing G6) and restarted from its checkpoint (no loss). It ran Spark's default 1 GB heap for 7 queries; 11 minutes after the restart 79% of the old generation was still live after a full GC. The class histogram (generic maps, byte arrays, buffers) did not isolate the cause; long-running driver history (UI records, table metadata) is the likely one. *Fix:* `--driver-memory 1536m` (within its 3 GiB limit), applied mid-run; no further error, peak 2.35 GB.

**8.5 The catalog starved by its own JVM sizing** (12-19, H) · *Report L8* — found when starting the rehearsal: the panel showed Silver and Gold not ready; both had crash-looped for 14 minutes on "Connect to http://polaris:8181 failed: Connection refused". Polaris was running but not ready: readiness probe timeouts for 10+ minutes, memory 1,023 MiB of its 1 GiB limit, ~8.2 cores busy. Table metadata was small (≤ 424 KB per table) and only 53 MB of heap was live after a full GC, so not a leak: the image starts the JVM with `MaxRAMPercentage=80` (parallel GC), so the heap may take ~820 MB of 1 GiB and the rest (classes, threads, buffers) is squeezed; under the preload's ~4,000 commits it ended in constant collection. *Fix:* limit 2 GiB and `JAVA_MAX_MEM_RATIO=50` (heap ≤ 1 GB). *Evidence:* a full stream of the half month and a restore afterwards: peak 1,194 MiB, no probe failure, counts back to the snapshot. *Lesson:* a container limit is not a heap size; check what the image's JVM does with it.

## 9. Data Quality & Testing

**9.1 Defects in GDELT's lookup files** (12-05 → 12-08, H) · *Report L9* — duplicate keys (`CEM` = two organisations; `bod`, `moh`, `mon` with two meanings; exact duplicates) that would silently duplicate Silver rows in joins; a garbled label; 25 trailing spaces; a **fused line** (`1056`'s label contained the next entry `106`), which was also the real cause of the "missing" code 106. *Fix:* corrections in code with an `is_ambiguous` flag, the loader refuses duplicate keys, a test that no label contains digits or brackets, sources documented. *Lesson:* validate lookup data like main data; trace a "missing code" to its root cause.

**9.2 CAMEO actor countries are not ISO3** (12-05, M) — 25 codes are regions (`AFR`, `EUR`), some territories or a city (`BAG`), some old codes (`ROM` = `ROU`). *Fix:* a `kind` column and explicit ISO3 mapping; GeoNames for FIPS → ISO.

**9.3 Codes the lookups lack** (12-05 → 12-08, M) · *Report L9* — found five times by the e2e check "no unknown codes": FIPS `RB` (Serbia), CAMEO `SSD` (South Sudan, 78 events), event code `106`, FIPS `OC`, FIPS `YI`. *Fix:* documented supplements; Silver is append-only, so each fix took effect by replaying the data.

**9.4 A broken chart with every test green** (12-10, H) · *Report L9* — "Custom SQL fields cannot contain sub-queries", found by the user; the test only counted charts. *Fix:* the filter moved into the ClickHouse view; a check runs every chart's own query (negative-tested).

**9.5 A filter that multiplied totals** (12-11, H)
- *Wrong:* the Period dropdown was built by repeating each row once per period it belongs to; "Clear all" counted every copy: **57,691 events instead of 10,659**.
- *Found:* the user. The catch had been flagged but shipped.
- *Fix:* the filter applied inside each dataset's SQL (Jinja `filter_values`), nothing duplicated.
- *Lesson:* a design that is only correct while a filter is set is a bug.

**9.6 "Most negative" showed the most positive** (12-11, H)
- *Wrong:* the chart fetched `ORDER BY tone DESC LIMIT 15`, then sorted client-side. The first diagnosis (bar orientation) was wrong; a hand-written check query had its own sort, not the chart's.
- *Found:* the user; root cause from ClickHouse's `system.query_log`.
- *Fix:* ascending order, confirmed in the query log. The same audit found a chart dropping the 7th continent (limit 6).
- *Lesson:* verify a chart by the SQL it actually sends.

**9.7 Misleading charts** (12-05, M) — bubble size was a ratio (tiny countries largest); continent shares at 15-minute grain swung 0–100%; the map formatted 19,576 events as "1,957,600%". *Fix:* size = volume, colour = share, hourly grain, ≥ 20 events per country. *Lesson:* ratios on small counts mislead.

**9.8 Arbitrary graph pairs** (12-11, M) — the graph chart sends no order, so its 40-row limit took pairs alphabetically; the fix's dataset then overwrote another because bundle files were named after the view. *Fix:* a top-40 dataset; files named by dataset key.

**9.9 The test's measuring tool was wrong** (12-05, M) · *Report L9* — "2 duplicate rows" came from 32-bit `hash()` collisions over 101,600 keys. *Fix:* `xxhash64`.

**9.10 A reset that did not reset** (12-16, H) · *Report L11* — Minikube's storage provisioner reuses a folder per claim name: Kafka came back with **31,977 events instead of 10,659**. *Fix:* the reset deletes the old volumes and their folders. *Lesson:* verify the clean state is clean.

**9.11 Boundary batch in the wrong split** (12-11, M) — A2's time split used `>=` at the cut: a 20% test share could become 50%. Found by a unit test. *Fix:* `>`.

**9.12 Test setup** (12-05, L) — a `tests/streaming/__init__.py` shadowed the real package; a module imported pyspark at load time; tests depended on the running catalog; `foreachBatch` runs in a cloned session whose catalog cache hid the sink's commits (`assert 4 == 6`). *Fix:* each corrected; local catalog without cache.

**9.13 Kubernetes test assumptions** (12-16, L) — the MinIO image has no `find`/`grep`; silent `spark-sql` prints table names differently (0 tables found). *Fix:* `ls -R` with host filtering; marker rows.

**9.14 Dashboard details and test side effects** (12-10 → 12-11, L) — percentage bars on ordinal columns; a duplicate "every run" table; orphan charts (the importer never deletes); the e2e reset wiped the analytics results shown in the demo.

**9.15 A chart sized for 10 days** (12-19, L) — "Conflict share by continent (hourly)": 240 points per line over 10 days, ~4,000 over 6 months, too dense to read. *Fix:* daily grain (`P1D`); the ratio metric divides summed counts, so daily values stay event-weighted.

## 10. Security & Governance

**10.1 A debugging command printed the Secret** (12-19, M) · *Report L10* — checking that an apply had not altered `gnip-secrets`, a `kubectl get secret -o jsonpath=…` failed and kubectl printed the whole object as debugging output, all 20 values base64-encoded, into the session's tool output (local only; base64 is not encryption). *Lesson:* compare secrets by computing the comparison where they live and printing only the result (as the follow-up check did: "mismatch []"), never fetch the object to a terminal. *Remedy if the transcript is shared:* rotate the `.env` passwords and redeploy.

Related design choices that held up: least-privilege MinIO and ClickHouse users, credentials only in `.env`/Secrets (the Polaris credential is written into each pod by an init container, never in a ConfigMap or command line), and ports bound to 127.0.0.1.

## 11. Fault Tolerance

**11.1 A job that could stop for good** (12-05, M) — restart policy `on-failure:3`: a short hiccup could leave Gold stopped with no sign on the dashboard. *Fix:* `unless-stopped` (on Kubernetes: Deployments).

**11.2 A 5-minute VM stall** (12-05, L) — the producer timed out (`_MSG_TIMED_OUT`); because a file enters the ledger only after Kafka acknowledges it, nothing was lost and the rerun passed. *Lesson:* record progress only after the acknowledgement.

**11.3 A check that killed what it checked** (12-16, L) — `spark-sql` run inside the Silver driver's container used its memory and got it OOM-killed. *Fix:* checks run in separate SQL pods.

**11.5 The host went to sleep** (12-18, L) · *Report 3.3.4* — a capacity run showed one Silver micro-batch of 868 s and a 9.5-minute gap in Prometheus; Windows' log showed the PC asleep from 12:59:33 to 13:13:52. Everything resumed without loss. *Fix:* sleep disabled for long runs and demos (in the demo checklist). *Lesson:* before suspecting the software, check whether the monitoring stopped too: a gap everywhere points to the host.

**11.4 Restoring a streaming system** (12-17, M) · *Report L11* — the demo needs a reproducible start state across Kafka, Iceberg tables, checkpoints (offsets and state), ClickHouse and the producer ledger. Kafka cannot cut off the end of its log; copying everything grows with the history. *Fix:* each store with its own mechanism (Kafka volume copy, Iceberg tag + rollback, checkpoint copy, ClickHouse BACKUP/RESTORE, ledger copy), with the writers stopped; found 3.9 on the way. *Evidence:* restore in 96 s to the exact snapshot counts; re-stream = full 10-day run.

## 12. Wrong claims corrected by measurement

Statements made during development that turned out wrong when checked (useful for a "verify, don't assume" lesson):
- Silver's column count quoted from memory as 79; a query showed 95.
- "`_ingest_ts` ≈ `_kafka_timestamp`": one was set per file at read start, the other per message at send time.
- "The translated feed was never run": the sample already contained it.
- "librdkafka and Java choose the same partition for a key": different default hash functions.
- "The final/provisional label can be one micro-batch off": re-examined, it is exact.
- "The e2e test takes ~10 minutes": measured 5:22–5:37.
- "A New Year date-parsing error" in a one-batch EDA: the full EDA showed GDELT rounding vague past dates to one month or one year earlier.
- "Silver's row cap is safe, its 1-day watermark tolerates a split" (lesson 11's fix): the split reordered Silver's commits and Gold dropped 12,153 events at 6 months.
- "The deployed settings sustain ~8,000 events/s with no loss" (capacity test): true for 10 days; the 6-month preload lost a day boundary with the same settings.

---

## Lesson candidates

The report has one lesson per guideline category (section 4). Candidates and where they went:

| Candidate | Entries | Category | In the report |
|---|---|---|---|
| A test at 10 days proves 10 days: what grows with partitions, rare coincidences or run time needs the real volume | 2.8, 3.11, 8.4, 8.5, 9.15 | Scaling | **Lesson 8** |
| Look inside the process before raising a memory limit | 2.6, 8.3 | Monitoring / Scaling | **Lessons 7 and 8** |
| Idempotency must be checked against the current state (rollback) | 3.9, 11.4 | Fault Tolerance | **Lesson 11** |
| Lookup data is data: duplicate keys, fused lines, missing codes | 9.1, 9.2, 9.3 | Data Quality | **Lesson 9** |
| Verify a dashboard by the SQL it actually sends | 9.5, 9.6, 9.7 | Data Quality & Testing | Partly (Lesson 9: every chart's query is tested) |
| Probe the engine and the test data before committing to a design | 2.1, 3.4, 2.4 | Data Processing with Spark | No (alternative to Lesson 2) |
| A progress signal must survive the failure it observes | 7.7, 7.1 | Monitoring & Debugging | No (alternative to Lesson 7) |
| Implicit behaviour at boundaries (service links, PID reuse, IPv6, port-forwards) | 5.5, 5.8, 1.2, 5.6 | System Integration | No (mentioned in section 3.3.1) |
| "Unused" needs a repository-wide search | 5.7, 5.9 | System Integration | No |
