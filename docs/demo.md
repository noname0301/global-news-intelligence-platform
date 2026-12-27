# Demo runbook: Global News Intelligence Platform

A live demonstration on Kubernetes (Minikube), driven from a **control panel**: the system starts with the history already processed (all data before a cutoff), the panel streams the later events as "newly arrived" news at a chosen speed, and a restore button brings everything back to the start state for the next run.

| | History (already in the pipeline) | Streamed live in the demo |
|---|---|---|
| Testing (now) | 2026-01-01 → 01-09 (9 days, 1,396,185 events) | 2026-01-10 (1 day, 128,096 events) |
| Final product | 5.5 months from 2026-01-01 | the last 0.5 month |

Commands run in PowerShell from the repository root.

---

## 1. Prepare the start state (once per cutoff)

```powershell
powershell -ExecutionPolicy Bypass -File scripts\k8s_demo_prepare.ps1      # -Until 2026-01-10T00:00 by default
powershell -ExecutionPolicy Bypass -File scripts\k8s_monitoring.ps1        # only if monitoring is not installed
```

[k8s_demo_prepare.ps1](../scripts/k8s_demo_prepare.ps1) resets the cluster, publishes every batch before `-Until` (paced at 3600×), waits until Bronze, Silver and Gold have processed it, runs the batch analytics A1 and A2, and takes the **snapshot** the panel restores. *(measured for 9 days: 7 min 45 s after the deploy, about 10 min with the reset; for the final 5.5 months: 1 h 37 min, of which 1 h 09 min publishing; see PROGRESS)*

For the final data: download the months, then `-Until <start of the last half month>`.

## 2. Before the audience arrives

0. Make sure the PC will not sleep: a sleeping PC pauses the whole cluster (`powercfg /change standby-timeout-ac 0`; restore your usual timeout afterwards). Disable it for the long final preload too.
1. If the last run streamed anything: open the panel and press **Restore** *(measured: 96 s on 10 days, 160–181 s on the final 6 months)*.
2. `powershell -ExecutionPolicy Bypass -File scripts\k8s_ports.ps1` (port-forwards), then open the tabs:

| Tab | Address |
|---|---|
| A. Control panel | http://127.0.0.1:8090 |
| B. Superset, live overview | http://127.0.0.1:8088/superset/dashboard/gnip-overview/ |
| C. Grafana, pipeline | http://127.0.0.1:3000/d/gnip-pipeline |
| D. Superset, analytics | http://127.0.0.1:8088/superset/dashboard/gnip-analytics/ |

3. Check: the panel says *Start state: everything before … is already in the pipeline* and all three streaming jobs show ✓; Grafana's first row is green.

### Presenting from another computer (optional)

The cluster runs on the PC; a laptop on the same [Tailscale](https://tailscale.com) account can show the tabs in its own browser. Only devices signed in to that account can reach them, and Tailscale encrypts the traffic between the two machines. Nothing in the project changes: `tailscale serve` passes the laptop's requests to the port-forwards above, which still listen only on 127.0.0.1.

| Tab | Address on the laptop |
|---|---|
| A. Control panel | http://desktop-qdpb0lf:8090 |
| B. Superset, live overview | http://desktop-qdpb0lf:8088/superset/dashboard/gnip-overview/ |
| C. Grafana, pipeline | http://desktop-qdpb0lf:3000/d/gnip-pipeline |
| D. Superset, analytics | http://desktop-qdpb0lf:8088/superset/dashboard/gnip-analytics/ |

If the short name does not resolve, use the full one: `desktop-qdpb0lf.tail97de6c.ts.net`.

One-time setup on the PC (done 2026-12-27):

```powershell
tailscale serve --bg --http=8090 http://127.0.0.1:8090    # likewise 8088 and 3000; kept across restarts
tailscale serve status                                    # lists what is shared; `tailscale serve reset` stops it
```

- The port-forwards must still be running on the PC (step 2 above); after a PC restart, start Docker Desktop, `minikube -p gnip start` and `k8s_ports.ps1` again.
- The kubectl commands of step 4 need a terminal on the PC. Remote Desktop is enabled as the fallback, allowed by the firewall only from Tailscale addresses (100.64.0.0/10): `mstsc` → `100.64.200.96`, user `PC` with the Windows password (a PIN does not work). It locks the PC's own screen while connected. When it was first enabled, the PC had to restart before port 3389 opened.
- Before the presentation day, open all four tabs from the laptop and log in to Superset and Grafana once.

## 3. The demo (about 15 minutes)

### Step 1: The architecture (2 min)

Show the Kappa diagram (report section 2.3.1), then `kubectl --context gnip -n gnip get pods`:
- One processing path: Kafka → Bronze → Silver → Gold, all Spark Structured Streaming on Iceberg tables in MinIO (Polaris catalog); ClickHouse serves the dashboards. History and new data take the same path; only the pace differs.
- Each streaming job is a driver pod that starts its own executor pods.

### Step 2: The history is already there (2 min)

Tab B (Superset): the history, 5.5 months of world news (9 days in testing), by publication time: events per 15 minutes, countries, conflict share, country pairs. Set **Period** to *All time*, *Apply*.

### Step 3: New events arrive (4 min)

Tab A: choose **900×** (one GDELT 15-minute batch every second) and press **Start**. The panel shows the GDELT time advancing and the events sent.
- Tab C (Grafana), row 2: Bronze, Silver and Gold rise one after another.
- Tab B, Period *Last 24 hours*: the newest 15-minute windows appear and grow; they are *provisional* until the watermark (30 minutes of GDELT time) passes them.
- Change the speed in the panel to **3600×** (four batches a second): the stream speeds up from the next batch on, without restarting anything. These are the rehearsed speeds (the slides and `slides/presentation_script.md` use them); a slower speed such as 180× (a batch every 5 s) makes single windows easier to follow. **Pause** and **Resume** stop and continue the producer between batches.

Say: the producer replays GDELT's own files with their original timestamps, so the pipeline behaves as it would live; only wall-clock pacing changes.

### Step 4: Failures and duplicates (3 min)

While it streams:
```powershell
kubectl --context gnip -n gnip delete pod -l app=spark-gold
```
Grafana: *Seconds since last progress* for spark-gold rises, then returns to green; Superset keeps updating. Kubernetes recreates the pod and the job resumes from its checkpoint on MinIO.

Say: the producer is at-least-once; Silver removes duplicates by event ID, and Gold's writes to Iceberg and ClickHouse are idempotent. The automated end-to-end test proves this with exact counts (51 of 51 checks, report section 13).

### Step 5: Spark analytics (2 min)

Tab D: A1's join strategies (the storage-partitioned join with 0 shuffles), partition pruning and caching; A2's MLlib classifier against its baseline. Batch Spark exists only downstream of the stream (Kappa rule 6).

### Step 6: Close (1 min)

The two decisions that shaped the project: Iceberg (atomic commits make streaming between layers exactly-once) and ClickHouse (columnar serving for dashboard aggregations), and one lesson: "running" is not "progressing" (report Lessons 4, 6, 7).

---

## 4. Reset for the next run: Restore

The panel's **Restore** puts the whole system back to the snapshot, so every run starts from the same state. It is for reproducibility between runs, not for the audience. The streaming jobs are stopped while it runs; each store is restored with its own mechanism:

| Store | Snapshot | Restore |
|---|---|---|
| Kafka | its volume copied to the `kafka-snapshot` volume (Kafka cannot cut off the end of its log) | copied back |
| Iceberg tables | every table tagged `demo_cutoff` | rolled back to the tag (metadata only); later snapshots expired, which deletes the streamed data's files |
| Spark checkpoints | copied in MinIO (`demo-snapshot/checkpoints`) | copied back |
| ClickHouse | `BACKUP DATABASE gnip` to MinIO | `RESTORE` |
| Producer ledger | copied on its volume | copied back |

Verified on 9 + 1 days: after a restore every count (Kafka, Bronze, Silver, Gold, ClickHouse, ledger, analytics) equals the snapshot's; streaming the last day again then gives exactly the results of a full 10-day run. Verified again on the final 5.5 + 0.5 months (2026-12-19): restore 160 s (Kafka's log 46 s, Iceberg rollback 92 s, checkpoints 14 s), every ClickHouse and Iceberg count back to the snapshot's.

## 5. If something goes wrong

| Symptom | Fix |
|---|---|
| A browser tab says "refused to connect" | `powershell -ExecutionPolicy Bypass -File scripts\k8s_ports.ps1`, then reload |
| A tab on the laptop does not load | On the PC: `tailscale status` (both machines listed), `tailscale serve status` (three pages shared), then the port-forwards as above |
| Superset shows no change after the Period filter | Click *Apply* in the filter bar |
| Start does nothing; the panel says *finished* | Everything after the cutoff was already streamed: press Restore first |
| A Restore step failed | The panel shows the step and the error; press Restore again (every step can be repeated) |
| A pod is in CrashLoopBackOff | `kubectl --context gnip -n gnip logs deploy/<name> -c driver --previous`; redeploy with `scripts\k8s_up.ps1 -SkipBuild` |

## 6. After the demo

```powershell
minikube -p gnip stop      # frees 18 GB; the data and the snapshot stay on the volumes
```
