# Demo runbook: Global News Intelligence Platform

A 15-minute live demonstration on Kubernetes (Minikube), followed by questions. It shows the Kappa pipeline end to end, live dashboards, exactly-once results under re-sends and pod failures, late data, reprocessing by replay, and the batch analytics.

Each step lists the command, what to show, and what to say. Commands run in PowerShell from the repository root. Two terminal windows are needed: **T1** for long-running commands (the live replay), **T2** for everything else.

**Timings** marked *(measured)* come from runs on this machine; the others are estimates to confirm in the rehearsal.

---

## 1. Preparation (the day before)

| # | Check | Command / action |
|---|---|---|
| 1 | Docker Desktop has 24 GB | `C:\Users\<you>\.wslconfig` with `memory=24GB`, `processors=16` (README, "Run on Kubernetes") |
| 2 | Tests pass | `powershell -ExecutionPolicy Bypass -File scripts\k8s_e2e_test.ps1 -Yes -RawDir <2-hour folder>`: 51/51 *(measured: 7 min)* |
| 3 | Full rehearsal | Run sections 2 and 3 once, start to finish, and note the real timings in this file |

## 2. Setup (40 minutes before the demo)

**2.1 Start from an empty cluster** *(measured: about 3.5 min)*

```powershell
minikube -p gnip start
powershell -ExecutionPolicy Bypass -File scripts\k8s_up.ps1 -Reset -SkipBuild
powershell -ExecutionPolicy Bypass -File scripts\k8s_monitoring.ps1      # only if monitoring is not installed
```

**2.2 Preload history: days 1–9, fast but paced** *(measured for all 10 days: 4.5 min)*

```powershell
powershell -ExecutionPolicy Bypass -File scripts\k8s_publish.ps1 -SourceDir data\raw -Speed 3600 -LimitBatches 864
```

Paced, not unpaced: a watermark only moves between micro-batches, so an unpaced replay would keep late reports that G4 should drop (report lesson 3). `-LimitBatches 864` = 9 days × 96 batches; each batch sends its English and translated file.

**2.3 Run the batch analytics once** (about 2 min; they pause the streaming jobs while they run)

```powershell
powershell -ExecutionPolicy Bypass -File scripts\k8s_job.ps1 a1
powershell -ExecutionPolicy Bypass -File scripts\k8s_job.ps1 a2
```

**2.4 Open the browser tabs** (`powershell -ExecutionPolicy Bypass -File scripts\k8s_ports.ps1` first; logins in `.env`)

| Tab | Address |
|---|---|
| A. Superset, live overview | http://127.0.0.1:8088/superset/dashboard/gnip-overview/ |
| B. Grafana, pipeline | http://127.0.0.1:3000/d/gnip-pipeline |
| C. Superset, analytics | http://127.0.0.1:8088/superset/dashboard/gnip-analytics/ |
| D. Superset SQL Lab | http://127.0.0.1:8088/sqllab/ |

**2.5 Last check:** in Grafana, every number in row 1 is green (Restarts may be orange right after a deploy; that is expected). In T2, `kubectl --context gnip -n gnip get pods` shows every pod Running or Completed.

---

## 3. The demo (15 minutes)

### Step 1: The architecture (2 min)

**Show:** the Kappa diagram in the report (section 3.1), then in T2:

```powershell
kubectl --context gnip -n gnip get pods
```

**Say:**
- One processing path: Kafka → Bronze → Silver → Gold, all Spark Structured Streaming, on Iceberg tables in MinIO with the Polaris catalog; ClickHouse serves the dashboards. History and live data take the same path; only the pace differs.
- Everything runs on Kubernetes. Point at the pods: each streaming job is a driver pod (`spark-bronze-…`), and the driver starts its own executor pods (`bronze-exec-1`).

### Step 2: Live data (start it now; 3 min to explain, then it runs in the background)

**T1:**
```powershell
powershell -ExecutionPolicy Bypass -File scripts\k8s_publish.ps1 -SourceDir data\raw -Speed 180
```

The producer's ledger skips days 1–9 and streams day 10 at 180× real time: one GDELT batch every 5 seconds, the whole day in about 8 minutes, while you continue with the next steps.

**Show:** tab B (Grafana), row 2 "Is data flowing?": Bronze, Silver and Gold rise one after another. Then tab A (Superset, 10-second refresh): the Events card and the 15-minute chart grow. Set the **Period** filter to *Last 24 hours* and click *Apply*.

**Say:**
- The producer runs as a Kubernetes Job next to Kafka; the files are GDELT's original 15-minute batches, replayed with their original timestamps, so the pipeline behaves exactly as it would live.
- The newest 15-minute windows are *provisional*: Gold runs in update mode, so a window appears at once and is final when the watermark (30 minutes of GDELT time) has passed it.
- Grafana shows wall-clock time (operations); Superset shows GDELT time (the news).

### Step 3: Re-sent data changes nothing (2 min)

**T2** (re-sends the first hour of day 1, 8 files, while day 10 is still streaming; `-JobName` keeps it from replacing the live publish):
```powershell
powershell -ExecutionPolicy Bypass -File scripts\k8s_publish.ps1 -SourceDir data\raw -LimitBatches 4 -Force -JobName producer-resend
```

**Show:** Superset with the Period filter on *All time*: the totals do not jump.

**Say:**
- The producer is at-least-once, so duplicates can reach Kafka. Bronze keeps everything as received; Silver removes duplicates by event ID within a 1-day watermark; Gold and ClickHouse writes are idempotent.
- The guarantee is stated per hop ("effectively-once" results), not as end-to-end exactly-once (report section 3.5, lesson 4).

### Step 4: Kill pods while data flows (3 min)

**T2:**
```powershell
kubectl --context gnip -n gnip delete pod -l app=spark-gold
kubectl --context gnip -n gnip delete pod kafka-0
kubectl --context gnip -n gnip get pods -w        # Ctrl+C once spark-gold and kafka-0 are Running again
```

**Show:** tab B: *Seconds since last progress* for spark-gold rises, then returns to green; *Restarts* counts the new pods. The producer in T1 continues (it retries while Kafka restarts). Tab A keeps updating.

**Say:**
- Kubernetes recreates the pods; each streaming query resumes from its checkpoint on MinIO, and Kafka's log survives on its volume.
- The automated end-to-end test does this, and more, with exact count checks: 51 of 51 pass (report section 13).

### Step 5: Late data (2 min)

**Show:** tab D (SQL Lab, database *GNIP ClickHouse*):

```sql
SELECT * FROM gnip.v_late_data_completeness ORDER BY event_date DESC LIMIT 15
```

**Say:**
- GDELT keeps reporting old events: 1.5% of events arrive more than a day late, some years late. The lateness is in the source, not in the pipeline.
- G3 accepts every report (it merges updates into earlier days); G4 uses 1-day and 7-day watermarks on the event date and drops what arrives later. The completeness columns show the trade-off: the 1-day watermark loses each day's late reports, the 7-day watermark keeps everything closed (report section 8.4).

### Step 6: Reprocessing is a replay (2 min)

**T2** *(measured on 2 hours of data: 36 s; on 10 days: measure in the rehearsal)*:
```powershell
powershell -ExecutionPolicy Bypass -File scripts\k8s_replay.ps1
```

**Show:** the comparison table at the end: live Gold vs the replay.

**Say:**
- In a Kappa architecture there is no separate batch layer to rerun. To change the logic, run the new version from the start of the log, with its own checkpoints, into new tables (`lakehouse.gold_v2`), next to the live one; then compare and switch.
- G1, G2, G3, G5 and G6 are identical. G4 may differ, and that is expected: the replay reads everything in a few large micro-batches, and a watermark only moves between batches (report lesson 3).

### Step 7: Batch analytics (1 min)

**Show:** tab C (analytics dashboard): A1's join strategies (the storage-partitioned join with **0 shuffles** against 2 for sort-merge; partition pruning; caching), and A2's classifier against its baseline.

**Say:** batch Spark exists only downstream of the stream (Kappa rule 6): A1 studies joins, pivot/unpivot and execution plans; A2 is an MLlib classifier trained by time, compared with an always-"no conflict" baseline.

**Close:** the two decisions that shaped the project: Iceberg (atomic commits make streaming between layers exactly-once) and ClickHouse (a columnar store for dashboard aggregations), and one lesson: "running" is not "progressing" (report lessons 1, 2, 12).

---

## 4. If something goes wrong

| Symptom | Fix |
|---|---|
| A browser tab says "refused to connect" | `powershell -ExecutionPolicy Bypass -File scripts\k8s_ports.ps1`, then reload |
| Superset shows no change after the Period filter | Click *Apply* in the filter bar (filters are not applied on selection) |
| Grafana's row 2 is flat | Data is not flowing: check T1. During steps 3–7 the live replay may have finished, which is fine |
| A pod is in CrashLoopBackOff | `kubectl --context gnip -n gnip logs deploy/<name> -c driver --previous`; the deploy can be repeated with `scripts\k8s_up.ps1 -SkipBuild` |
| The live replay (T1) stopped with an error | Run the same command again: the ledger resumes where it stopped |
| Step 6 fails | `powershell -ExecutionPolicy Bypass -File scripts\k8s_replay.ps1 -Clean`, then run it again |
| Short on time | Skip step 7 (the dashboard tab can be shown during questions), then step 6 |

## 5. After the demo

```powershell
powershell -ExecutionPolicy Bypass -File scripts\k8s_replay.ps1 -Clean   # removes lakehouse.gold_v2
minikube -p gnip stop                                                    # frees 18 GB; data stays on the volumes
```
