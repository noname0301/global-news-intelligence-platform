# Demo commands

Every command for presentation day, in order. Run them in **PowerShell from the repository root**
(`C:\Users\PC\Desktop\Class\global-news-intelligence-platform-2`). What each step means and what to
say is in [demo.md](demo.md); times were measured on the final 5.5 + 0.5-month data.

---

## 1. Start the cluster (about 5 minutes)

1. Start **Docker Desktop** and wait until it says *Engine running*. Check:

   ```powershell
   docker info --format '{{.ServerVersion}}'
   ```

2. Start Minikube (about 22 s):

   ```powershell
   minikube -p gnip start
   ```

3. Wait until every pod is ready (about 2 minutes). `Running` with all containers ready (`1/1`, `2/2`), or
   `Completed` for the one-off setup jobs:

   ```powershell
   kubectl --context gnip -n gnip wait --for=condition=Available deployment --all --timeout=600s
   kubectl --context gnip -n gnip get pods
   kubectl --context gnip -n monitoring get pods
   ```

4. If old executor pods (`bronze-exec-1`, `silver-exec-1`, `gold-exec-1`) show **Error**, delete them and restart
   the three Spark drivers, so the executors are named `exec-1` again (about 1 minute). Optional: the
   pipeline works either way.

   ```powershell
   kubectl --context gnip -n gnip get pods --no-headers | Where-Object { $_ -match '-exec-\d+\s+0/1\s+Error' } | ForEach-Object { kubectl --context gnip -n gnip delete pod ($_ -split '\s+')[0] }
   kubectl --context gnip -n gnip rollout restart deployment/spark-bronze deployment/spark-silver deployment/spark-gold
   kubectl --context gnip -n gnip rollout status deployment/spark-gold --timeout=420s
   ```

5. Start the port-forwards (all nine: panel, Superset, Grafana, Prometheus, ClickHouse, MinIO, three Spark UIs):

   ```powershell
   powershell -ExecutionPolicy Bypass -File scripts\k8s_ports.ps1
   ```

6. Check the start state. The panel must show the cutoff `2026-06-16T00:00` and all three streaming jobs at 1:

   ```powershell
   Invoke-RestMethod http://127.0.0.1:8090/api/status | Select-Object streaming, snapshot
   ```

   If anything was streamed since the snapshot, press **Restore** in the panel first (160–181 s).

## 2. Open the tabs

| Tab | On this PC | On the laptop (Tailscale) |
|---|---|---|
| A. Control panel | http://127.0.0.1:8090 | http://desktop-qdpb0lf:8090 |
| B. Superset, live overview | http://127.0.0.1:8088/superset/dashboard/gnip-overview/ | http://desktop-qdpb0lf:8088/superset/dashboard/gnip-overview/ |
| C. Grafana, pipeline | http://127.0.0.1:3000/d/gnip-pipeline | http://desktop-qdpb0lf:3000/d/gnip-pipeline |
| D. Superset, analytics | http://127.0.0.1:8088/superset/dashboard/gnip-analytics/ | http://desktop-qdpb0lf:8088/superset/dashboard/gnip-analytics/ |

Log in to Superset and Grafana once before the audience arrives.

**Presenting from the laptop:** Tailscale must be connected on both machines. On the PC:

```powershell
tailscale status          # both machines listed: desktop-qdpb0lf and pc
tailscale serve status    # 8090, 8088 and 3000 shared (tailnet only)
```

If the short name does not resolve on the laptop, use `desktop-qdpb0lf.tail97de6c.ts.net` or `100.64.200.96`.
For a terminal on the PC from the laptop: Remote Desktop (`mstsc`) → `100.64.200.96`, user `PC`, the Windows password.

## 3. During the demo

**Step 1, the architecture:** the pods of the pipeline.

```powershell
kubectl --context gnip -n gnip get pods
```

**Step 3, new events arrive:** in tab A choose **900×**, press **Start**; later switch to **3600×**. No command.

**Step 4, failures:** while it streams, kill the Gold driver; Kubernetes recreates it and it resumes from its
checkpoint. Watch it come back in a second window:

```powershell
kubectl --context gnip -n gnip delete pod -l app=spark-gold
kubectl --context gnip -n gnip get pods -w | Select-String 'gold'      # Ctrl+C to stop watching
```

In Grafana, *Seconds since last progress* for spark-gold rises, then turns green again.

## 4. Reset for the next run

Press **Restore** in tab A (160–181 s). Every store goes back to the snapshot.

## 5. If something goes wrong

| Symptom | Command |
|---|---|
| A tab says "refused to connect" | `powershell -ExecutionPolicy Bypass -File scripts\k8s_ports.ps1`, then reload |
| Stop the port-forwards | `powershell -ExecutionPolicy Bypass -File scripts\k8s_ports.ps1 -Stop` |
| A pod is not ready | `kubectl --context gnip -n gnip get pods` |
| A Spark job keeps restarting | `kubectl --context gnip -n gnip logs deploy/spark-gold -c driver --previous --tail 50` (or `spark-bronze`, `spark-silver`) |
| Another pod keeps restarting | `kubectl --context gnip -n gnip logs <pod name> --previous --tail 50` |
| Redeploy without rebuilding images | `powershell -ExecutionPolicy Bypass -File scripts\k8s_up.ps1 -SkipBuild` |
| A tab on the laptop does not load | on the PC: `tailscale status`, `tailscale serve status`, then the port-forwards as above |

## 6. Optional: batch analytics

Not needed for the demo: A1 and A2 already ran when the snapshot was made, so tab D is filled. They pause the
streaming jobs while they run, so never run them while streaming.

```powershell
powershell -ExecutionPolicy Bypass -File scripts\k8s_job.ps1 a1    # 7 min 20 s
powershell -ExecutionPolicy Bypass -File scripts\k8s_job.ps1 a2    # 3 min 04 s
kubectl --context gnip -n gnip logs -f job/spark-a1 -c driver      # follow a run in a second window
```

## 7. After the demo

```powershell
powershell -ExecutionPolicy Bypass -File scripts\k8s_ports.ps1 -Stop
minikube -p gnip stop      # about 15 s; the data and the snapshot stay on the volumes
```
