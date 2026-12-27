# Presentation script: Global News Intelligence Platform

Group 24 · Big Data Storage and Processing · about 15 minutes, including a 3-minute live demo.

The slides follow the four sections of the report (`docs/report.md`, `latex/main.tex`). They are numbered in their own order (1.1 to 4.2); the timing plan gives the matching report section. The spoken text below is also in each slide's speaker notes in `Global News Intelligence Plaform.pptx`. Lines starting with `>` are cues for the presenter and are not spoken. At about 130 words a minute, each slide's text fits its time.

## Before the talk (not timed)

> Start the cluster at least 10 minutes before: Docker Desktop, then `minikube -p gnip start`, then `scripts\k8s_ports.ps1`. Turn sleep off.
> Open, in this order: the slides; the control panel at <http://127.0.0.1:8090>; Grafana at <http://127.0.0.1:3000/d/gnip-pipeline>; Superset at <http://127.0.0.1:8088> (overview dashboard).
> Check that the panel shows the snapshot cutoff of June 15 and that nothing is streaming.

## Timing plan

| # | Slide | Section | Report section | Time | Ends at |
|---|---|---|---|---|---|
| 1 | Title | | | 0:25 | 0:25 |
| 2 | Outline | | | 0:10 | 0:35 |
| 3 | GDELT: the world's news as events | 1.1 | 1.1 | 0:55 | 1:30 |
| 4 | Why GDELT is a big-data problem | 1.2 | 1.2 | 0:50 | 2:20 |
| 5 | Scope and limitations | 1.3 | 1.3 | 0:30 | 2:50 |
| 6 | Kappa architecture: one path for all data | 2.1 | 2.1–2.2 | 1:00 | 3:50 |
| 7 | Data flow: Bronze, Silver, Gold | 2.2 | 2.3 | 0:55 | 4:45 |
| 8 | Delivery guarantees, hop by hop | 2.3 | 2.3.4 | 0:45 | 5:30 |
| 9 | Gold: six tables for the dashboards | 3.1 | 3.1.6 | 0:45 | 6:15 |
| 10 | Batch analytics: A1 joins and A2 MLlib | 3.2 | 3.1.7 | 0:55 | 7:10 |
| 11 | Coverage of the Spark requirements | 3.3 | 3.1.9 | 0:25 | 7:35 |
| 12 | Deployment and monitoring on Kubernetes | 3.4 | 3.2–3.3 | 0:45 | 8:20 |
| 13 | Results: the six-month run | 3.5 | 3.1.10, 3.3.4–3.3.5 | 0:45 | 9:05 |
| 14 | What the dashboard shows | 3.6 | 3.1.8 | 0:40 | 9:45 |
| 15 | Live demo | | 3.3.1 | 3:00 | 12:45 |
| 16 | Lessons learned: one per category | 4.1 | 4 | 0:40 | 13:25 |
| 17 | Lesson 8: a test at 10 days proves 10 days | 4.2 | 4 | 0:55 | 14:20 |
| 18 | Thank you | | | 0:20 | 14:40 |

That leaves about 20 seconds of slack. If you run late, say one sentence each on slides 5, 11 and 12; the demo and the lessons matter most.

---

## Slide 1: Title (0:25)

Good morning. We are Group 24, and our project is the Global News Intelligence Platform. It takes the GDELT news-event stream, which publishes a new batch every fifteen minutes, and turns it into dashboards that stay up to date as the data arrives.

## Slide 2: Outline (0:10)

The talk follows our report: problem, architecture, implementation and lessons, with a live demo before the lessons.

## Slide 3: GDELT: the world's news as events (0:55)

GDELT reads news from around the world and turns each reported event into a record of sixty-one fields: who did what to whom, where, when, how widely it was reported, and in what tone. Every record has two dates: the day the event happened, and DATEADDED, when GDELT published it. We want to answer four questions: how much activity and conflict each country sees right now; which country pairs interact, and how; how complete a daily total is, when old events keep being reported; and how much of the data is invalid. Our goals were an end-to-end pipeline on Kubernetes, a Kappa architecture, correct results under failure, and the course's Spark requirements.

## Slide 4: Why GDELT is a big-data problem (0:50)

Each dimension shaped the design. Volume: about a hundred and fifty thousand events a day, twenty-two gigabytes of text a year, so we use Spark and compressed, partitioned Parquet. Velocity: a batch every fifteen minutes, around the clock, so we use Structured Streaming with Kafka as a buffer. Variety: sixty-one fields and two different country-code systems, so we clean in layers and map everything to one ISO-3 key. Veracity: missing codes, duplicates, and reports up to ten years late, so we quarantine, flag and deduplicate. And value over time: daily totals keep changing, so we need upserts.

## Slide 5: Scope and limitations (0:30)

We cover GDELT Events, both feeds. Instead of polling GDELT live, we replay downloaded files on GDELT's own timeline, at any speed, without changing any timestamp. We developed on ten days and present six months. The limitations are deliberate: one node, effectively-once rather than exactly-once results, about eight thousand events a second, and no alerting.

## Slide 6: Kappa architecture: one path for all data (1:00)

This is the architecture. A Python producer publishes the GDELT files to Kafka. Spark Structured Streaming runs three layers, Bronze, Silver and Gold, on Apache Iceberg tables in MinIO, registered in the Polaris catalog. Gold also writes a copy to ClickHouse, which Superset queries. Everything runs on Kubernetes, monitored by Prometheus and Grafana. We chose Kappa over Lambda for three reasons. History and live data take the same path; only the pace differs. Reprocessing is just a replay, because Kafka and Bronze keep the raw log. And there is nothing to reconcile, because every number on the dashboard comes from one code path.

## Slide 7: Data flow: Bronze, Silver, Gold (0:55)

Bronze stores every message unchanged, sixty-one string columns plus lineage, so the original line can always be rebuilt. Silver applies seven hard rules; rows that fail go to quarantine with their reasons. It deduplicates on the event ID, enriches each event through eleven broadcast joins, and adds quality flags. Gold runs seven streaming queries into six tables, written to Iceberg and to ClickHouse. After the five-and-a-half-month preload, twenty-seven point four million rows flowed through, ninety-six were quarantined, and the Gold totals matched Silver exactly. Every window and watermark uses GDELT time, never wall-clock time, so a paced replay behaves like live data.

## Slide 8: Delivery guarantees, hop by hop (0:45)

We checked delivery hop by hop. The producer is at-least-once, and its ledger of acknowledged files prevents re-sending after a restart. Bronze and Silver are exactly-once per query through checkpoints. Silver removes any upstream duplicates. Gold's writes to Iceberg skip a batch that is already committed, and ClickHouse replaces a retried row with the same key. So we claim that retries, restarts, killed pods and re-sent data never change the results. We do not claim end-to-end exactly-once.

## Slide 9: Gold: six tables for the dashboards (0:45)

Gold has six tables. G1 counts events per fifteen-minute window and country; G2 is a one-hour sliding window. G3 keeps totals by event date and updates old dates with MERGE, so it accepts reports of any lateness. G4 does the same with a watermark, for comparison. G5 counts directed country pairs, and G6 tracks data quality. On ten days, one and a half percent of events arrived more than a day late: for January first, G4's one-day watermark lost all thirteen hundred and sixty-one late reports, while G3 kept them.

## Slide 10: Batch analytics: A1 joins and A2 MLlib (0:55)

Two batch jobs complete the Spark work. A1 compares join strategies on sixty-eight and a half million location rows. Because both tables share the same partitioning and bucketing, the storage-partitioned join needs no shuffle and runs thirty-eight percent faster. Broadcasting the small country table takes five seconds instead of twenty-seven. Partition pruning and caching cut queries from about eleven seconds to under one. A2 is an MLlib logistic regression that predicts whether an event is a conflict from its context. We split by time and left out every feature that defines the label. It reaches seventy-five point one percent accuracy against a seventy-three percent baseline, with an AUC of zero point seven four: real signal, but modest.

## Slide 11: Coverage of the Spark requirements (0:25)

These are the guideline's six Spark areas, each with our strongest example: a custom aggregation, a UDF, a four-table join without a shuffle, partition pruning, two ways to handle late data, and an MLlib model. The report lists every requirement.

## Slide 12: Deployment and monitoring on Kubernetes (0:45)

On Kubernetes, the stateful services run as StatefulSets with volumes. Each Spark job is a Deployment: its pod is the driver, which asks Kubernetes for its own executor pods. The Recreate strategy means two drivers never share a checkpoint. Setup steps are idempotent Jobs, and Kustomize generates the configuration and the secret from the repository. One script deploys everything in about three minutes. Our Grafana dashboard answers one question per row: is it healthy, is data flowing, are we running out of resources, and what has been processed.

## Slide 13: Results: the six-month run (0:45)

Here is the final run. Preparing January to mid-June from an empty cluster took one hour thirty-seven minutes. Nothing was lost: Bronze, Silver and both Gold rollups agree, in Iceberg and in ClickHouse, and no pod restarted. With the rest of June, the total is twenty-nine point eight million events. On a two-hour sample we also broke it on purpose: we deleted Kafka and every driver, killed executors in the middle of a full re-send, and the results stayed the same. A hundred and two unit tests cover the code.

## Slide 14: What the dashboard shows (0:40)

> If the demo fails, come back to this slide.

This is our overview dashboard, with everything up to June fifteenth. Twenty-eight percent of all events are conflict. The United States has the most events, about six point two million. Of the ten busiest countries, Israel has the highest conflict share, forty-three percent. The average tone is minus one point nine, so the coverage is slightly negative overall. Further down, the same dashboard shows trends over time and which countries act on which. Now let's see it live.

## Slide 15: Live demo: stream the second half of June (3:00)

> Switch to the control panel.

This is our control panel. The cluster holds everything up to June fifteenth. I'll press Start at nine hundred times speed; the producer begins sending the second half of June.

> Press Start at 900×. Wait for the panel to show GDELT time moving (about 15 s).

> Switch to Grafana.

In Grafana, the rows per second rise in Bronze first, then Silver, then Gold. The time since each job's last progress stays low, so nothing is stuck.

> Switch back to the panel. Change the speed to 3600×.

We can change the speed while it runs; the next batch already goes four times faster, without restarting anything.

> Switch to Superset, overview dashboard. Set Period to the last 24 hours and click Apply (the default, All time, hides single windows).

In Superset, looking at the last twenty-four hours of GDELT time, the newest fifteen-minute windows appear and fill up as batches arrive. That is the whole path, from a GDELT file to the dashboard.

> Press Pause in the panel and return to the slides. Restore the snapshot after the talk; it takes about three minutes.

When we're done, Restore brings every store back to June fifteenth, in about three minutes, so the demo can be repeated.

## Slide 16: Lessons learned: one per category (0:40)

The report has eleven lessons, one for each category in the guideline, each with the problem, what we tried, the solution, and the takeaways. For example: late data comes from the source itself; capping a streaming read can silently drop data; and monitoring should track progress, not just whether a pod is alive. I'll go deeper into one: scaling.

## Slide 17: Lesson 8: a test at 10 days proves 10 days (0:55)

Everything passed on ten days. Then the first six-month preload failed in four ways. Each problem grew with something ten days kept small. More partitions made A1 run out of memory. A rare coincidence, a row cap splitting a snapshot at midnight, lost twelve thousand events. Longer running time exhausted Gold's driver heap. And after four thousand commits, the catalog stalled. After the fixes, the second preload ran without a restart or a lost event. The lesson: run the real volume early, and size memory by measurement.

## Slide 18: Thank you (0:20)

To sum up: one pipeline handles history and new data, the dashboards update as data arrives, and the counts match across every layer, even through failures. Thank you. We're happy to take your questions.

---

## Likely questions

- **Why Kappa and not Lambda?** One code path for history and new data. A replay is the producer at a higher speed, so there is no second batch implementation to keep consistent.
- **Is it exactly-once?** Effectively-once, per hop (slide 8). We do not claim end-to-end exactly-once.
- **Why ClickHouse and not a NoSQL store?** The dashboards run aggregations over millions of rows; a column store is built for that. The lecturer approved it for the database requirement.
- **What is the throughput?** About 8,000 events/s end to end on one node, measured on 10 days. Live GDELT averages about 1.8 events/s.
- **What happens above that?** The backlog waits in Kafka; nothing is lost, and the dashboards fall behind until Spark catches up.
- **Why is A2's recall low (23%)?** The default 0.5 threshold, a linear model, and no event codes in the features by design. A2 is there to show an MLlib pipeline.
- **How does restore work?** Kafka's volume is copied back, every Iceberg table is rolled back to the tag `demo_cutoff`, the checkpoints and the producer's ledger are copied back, and ClickHouse is restored from its backup. It takes 160–181 s.
- **Why Polaris and not the simpler REST catalog?** The SQLite-based reference catalog failed under concurrent commits from several streaming jobs (Lesson 5).
- **What would you add next?** More nodes with Kafka replication, alerting on the Grafana thresholds, Iceberg maintenance (compaction and snapshot expiry), and a least-privilege catalog principal.
