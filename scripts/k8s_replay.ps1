<#
Reprocessing demo on Kubernetes (Kappa rule 4: "reprocessing means replay"). The live pipeline keeps
running; the Gold job runs a second time from the START of Silver, with its own checkpoints, into new
tables (lakehouse.gold_v2), then exits. Its results are compared with the live Gold. In a real change
the new version would hold changed logic, and serving would be switched to its tables afterwards.

  powershell -ExecutionPolicy Bypass -File scripts\k8s_replay.ps1          # clean, replay, compare
  powershell -ExecutionPolicy Bypass -File scripts\k8s_replay.ps1 -Clean   # remove the replay's tables and checkpoints

Uses scripts/k8s_job.ps1 gold-replay; queries run in a temporary spark-sql pod (replay-sql).
#>
param([switch]$Clean)
# Continue, not Stop: spark-sql and kubectl write progress to stderr, which Windows PowerShell 5.1 turns into
# terminating errors under Stop (even with 2>$null). Failures are checked explicitly instead.
$ErrorActionPreference = 'Continue'
Set-Location (Split-Path -Parent $PSScriptRoot)
$ctx = @('--context', 'gnip', '-n', 'gnip')
$replayNs = 'lakehouse.gold_v2'
$tables = 'events_15m', 'dyads_daily', 'events_hourly_sliding', 'data_quality_15m', 'daily_by_event_date',
          'daily_by_event_date_log', 'top_countries_daily', 'daily_by_event_date_wm'

function Start-SqlPod {
    $conf = & kubectl @ctx get deployment spark-silver -o 'jsonpath={.spec.template.spec.volumes[0].configMap.name}'
    $spec = @"
apiVersion: v1
kind: Pod
metadata: {name: replay-sql, namespace: gnip}
spec:
  enableServiceLinks: false
  initContainers:
    - name: spark-conf
      image: busybox:1.37
      command: ["sh", "/tools/spark-conf.sh"]
      env:
        - {name: POLARIS_ROOT_CLIENT_ID, valueFrom: {secretKeyRef: {name: gnip-secrets, key: POLARIS_ROOT_CLIENT_ID}}}
        - {name: POLARIS_ROOT_CLIENT_SECRET, valueFrom: {secretKeyRef: {name: gnip-secrets, key: POLARIS_ROOT_CLIENT_SECRET}}}
      volumeMounts: [{name: conf-template, mountPath: /conf-template}, {name: conf, mountPath: /conf}, {name: tools, mountPath: /tools}]
  containers:
    - name: sql
      image: gnip/spark-app:dev
      imagePullPolicy: Never
      command: ["sleep", "infinity"]
      env:
        - {name: AWS_ACCESS_KEY_ID, valueFrom: {secretKeyRef: {name: gnip-secrets, key: LAKEHOUSE_S3_ACCESS_KEY}}}
        - {name: AWS_SECRET_ACCESS_KEY, valueFrom: {secretKeyRef: {name: gnip-secrets, key: LAKEHOUSE_S3_SECRET_KEY}}}
        - {name: AWS_REGION, valueFrom: {secretKeyRef: {name: gnip-secrets, key: S3_REGION}}}
      resources: {requests: {memory: 1Gi}, limits: {memory: 4Gi}}
      volumeMounts: [{name: conf, mountPath: /opt/spark/conf/spark-defaults.conf, subPath: spark-defaults.conf}]
  volumes: [{name: conf-template, configMap: {name: $conf}}, {name: conf, emptyDir: {}}, {name: tools, configMap: {name: catalog-tools}}]
"@
    $file = Join-Path $env:TEMP 'gnip-replay-sql.yaml'
    [IO.File]::WriteAllText($file, $spec, (New-Object Text.UTF8Encoding $false))
    & kubectl --context gnip apply -f $file | Out-Null
    & kubectl @ctx wait --for=condition=Ready pod/replay-sql --timeout=120s | Out-Null
}

function Invoke-Sql([string]$sql) {
    & kubectl @ctx exec replay-sql -- /opt/spark/bin/spark-sql --master 'local[4]' --driver-memory 3g -S -e $sql 2>$null
}

function Remove-Replay {
    Write-Host "removing $replayNs and its checkpoints"
    $drops = ($tables | ForEach-Object { "DROP TABLE IF EXISTS $replayNs.$_ PURGE;" }) -join ' '
    Invoke-Sql "$drops DROP NAMESPACE IF EXISTS $replayNs;" | Out-Null
    # The replay's checkpoints, through the S3 API with the lakehouse service account (MinIO client).
    # A manifest file, not kubectl run --overrides: Windows PowerShell 5.1 strips the JSON's quotes.
    $pod = @"
apiVersion: v1
kind: Pod
metadata: {name: replay-mc, namespace: gnip}
spec:
  restartPolicy: Never
  enableServiceLinks: false
  containers:
    - name: mc
      image: pgsty/mc:RELEASE.2026-10-26T00-00-00Z
      command: ["bash", "-c", "mc alias set l http://minio:9000 `$AK `$SK >/dev/null && mc rm --recursive --force l/gnip-lakehouse/checkpoints-replay/ >/dev/null 2>&1; echo checkpoints removed"]
      env:
        - {name: AK, valueFrom: {secretKeyRef: {name: gnip-secrets, key: LAKEHOUSE_S3_ACCESS_KEY}}}
        - {name: SK, valueFrom: {secretKeyRef: {name: gnip-secrets, key: LAKEHOUSE_S3_SECRET_KEY}}}
"@
    $file = Join-Path $env:TEMP 'gnip-replay-mc.yaml'
    [IO.File]::WriteAllText($file, $pod, (New-Object Text.UTF8Encoding $false))
    & kubectl @ctx delete pod replay-mc --ignore-not-found | Out-Null
    & kubectl --context gnip apply -f $file | Out-Null
    & kubectl @ctx wait --for=jsonpath='{.status.phase}'=Succeeded pod/replay-mc --timeout=120s | Out-Null
    & kubectl @ctx logs replay-mc | ForEach-Object { "  $_" }
    & kubectl @ctx delete pod replay-mc --wait=false | Out-Null
}

Start-SqlPod
try {
    Remove-Replay
    if ($Clean) { return }

    Write-Host "`nreplaying Gold from the start of Silver into $replayNs (the live pipeline keeps running)"
    $watch = [Diagnostics.Stopwatch]::StartNew()
    & powershell -ExecutionPolicy Bypass -File scripts\k8s_job.ps1 gold-replay
    if ($LASTEXITCODE -ne 0) { throw 'gold-replay failed' }
    Write-Host ("replay finished in {0:mm\:ss}`n" -f $watch.Elapsed)

    $sql = "SELECT 'G1 events (15 min)', (SELECT sum(events) FROM lakehouse.gold.events_15m), (SELECT sum(events) FROM $replayNs.events_15m) " +
           "UNION ALL SELECT 'G1 windows', (SELECT count(*) FROM lakehouse.gold.events_15m), (SELECT count(*) FROM $replayNs.events_15m) " +
           "UNION ALL SELECT 'G2 hourly windows', (SELECT count(*) FROM lakehouse.gold.events_hourly_sliding), (SELECT count(*) FROM $replayNs.events_hourly_sliding) " +
           "UNION ALL SELECT 'G3 events (event date)', (SELECT sum(events) FROM lakehouse.gold.daily_by_event_date), (SELECT sum(events) FROM $replayNs.daily_by_event_date) " +
           "UNION ALL SELECT 'G4 rows (watermarks)', (SELECT count(*) FROM lakehouse.gold.daily_by_event_date_wm), (SELECT count(*) FROM $replayNs.daily_by_event_date_wm) " +
           "UNION ALL SELECT 'G5 cross-border events', (SELECT sum(events) FROM lakehouse.gold.dyads_daily), (SELECT sum(events) FROM $replayNs.dyads_daily) " +
           "UNION ALL SELECT 'G6 valid rows', (SELECT sum(rows) FROM lakehouse.gold.data_quality_15m WHERE category = 'valid'), (SELECT sum(rows) FROM $replayNs.data_quality_15m WHERE category = 'valid')"
    $rows = @(Invoke-Sql $sql | Where-Object { $_ -match "^G\d" })
    "{0,-26} {1,14} {2,14}" -f 'Gold table', 'live', 'replay'
    foreach ($r in $rows) {
        $f = $r -split "`t"
        $mark = if ($f[1] -eq $f[2]) { '' } elseif ($f[0] -like 'G4*') { '   <- expected: see below' } else { '   <- DIFFERS' }
        "{0,-26} {1,14} {2,14}{3}" -f $f[0], $f[1], $f[2], $mark
    }
    Write-Host "`nSame code, same input, replayed from the log: the same results for G1, G2, G3, G5 and G6."
    Write-Host "G4 (event-date watermarks) may differ: a watermark only moves between micro-batches, and the replay"
    Write-Host "reads everything in a few large batches, so it keeps late reports the paced live run dropped"
    Write-Host "(report lesson 3). Windows on publication time do not depend on it. Remove the replay with -Clean."
} finally {
    & kubectl @ctx delete pod replay-sql --wait=false 2>$null | Out-Null
}
