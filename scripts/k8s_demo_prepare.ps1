<#
Prepare the demo's start state on Kubernetes (Minikube profile "gnip") and snapshot it, so the demo
control panel (deployment/k8s/demo, http://127.0.0.1:8090) can stream the rest and restore this state.

  1. Reset and deploy (scripts/k8s_up.ps1 -Reset; -NoReset keeps the cluster's data)
  2. Publish the history: every batch before -Until, paced (--speed 3600: a watermark only moves
     between micro-batches, so an unpaced load would keep late reports the live run drops)
  3. Wait until Bronze, Silver and Gold have processed all of it
  4. Run the batch analytics A1 and A2, so the analytics dashboard is filled
  5. Snapshot (the panel's snapshot operation): Kafka's log, Iceberg tags, Spark checkpoints,
     ClickHouse and the producer ledger

  powershell -ExecutionPolicy Bypass -File scripts\k8s_demo_prepare.ps1                       # 9 + 1 days
  powershell -ExecutionPolicy Bypass -File scripts\k8s_demo_prepare.ps1 -Until 2026-06-16T00:00   # final data

Afterwards open the panel (scripts\k8s_ports.ps1 starts its port-forward) and press Start.
#>
param(
    [string]$SourceDir = 'data\raw',
    [string]$Until = '2026-01-10T00:00',   # the cutoff (UTC): earlier batches are the history
    [double]$Speed = 3600,
    [switch]$NoReset,                      # keep the cluster's current data (no k8s_up -Reset)
    [switch]$SkipBuild,                    # do not rebuild the app images
    [switch]$SkipAnalytics,
    [int]$TimeoutSec = 3600
)
$ErrorActionPreference = 'Continue'   # native tools write progress to stderr; exit codes are checked instead
Set-Location (Split-Path -Parent $PSScriptRoot)
. (Join-Path $PSScriptRoot 'e2e_lib.ps1')   # Write-Step, Invoke-SparkSql, Wait-GoldSettled, Invoke-Required
. (Join-Path $PSScriptRoot 'k8s_lib.ps1')   # Start-SqlPod, Invoke-ClickHouse, Read-EnvFile
function Invoke-SparkSqlRaw([string]$sql) { Invoke-SqlPod 'demo-sql' $sql }   # used by Invoke-SparkSql
$envVars = Read-EnvFile
$python = Join-Path (Get-Location) '.venv\Scripts\python.exe'
$source = (Resolve-Path $SourceDir).Path
$nodeDir = '/data/gnip/' + (Split-Path $source -Leaf)   # where k8s_publish.ps1 copies the files

Write-Step "Pre-flight: history = batches before $Until"
$expected = & $python scripts\e2e_helpers.py expected --source-dir $SourceDir --until $Until | ConvertFrom-Json
$all = & $python scripts\e2e_helpers.py expected --source-dir $SourceDir | ConvertFrom-Json
Write-Host ("history: {0} files, {1} events; left to stream in the demo: {2} files, {3} events" -f `
    $expected.files, $expected.events, ($all.files - $expected.files), ($all.events - $expected.events))
if ($expected.files -eq 0 -or $all.files -eq $expected.files) {
    Write-Host "ABORT: -Until must fall inside the data in $SourceDir" -ForegroundColor Red; exit 2
}

if (-not $NoReset) {
    Write-Step '1. Reset and deploy (scripts/k8s_up.ps1 -Reset)'
    $upArgs = @('-Reset'); if ($SkipBuild) { $upArgs += '-SkipBuild' }
    Invoke-Required 'deploy' { powershell -ExecutionPolicy Bypass -File scripts\k8s_up.ps1 @upArgs }
}

Write-Step "2. Publish the history (--speed $Speed --until $Until)"
Invoke-Required 'publish' { powershell -ExecutionPolicy Bypass -File scripts\k8s_publish.ps1 -SourceDir $SourceDir -Speed $Speed -Until $Until }

Write-Step '3. Wait for Bronze, Silver and Gold to process it'
# Counted in the tables (spark-sql in a client pod), not from the drivers' logs: a driver restarted by
# Kubernetes resumes from its checkpoint, but its new log no longer shows what it had processed.
Start-SqlPod 'demo-sql'
$sql = 'SELECT (SELECT count(*) FROM lakehouse.bronze.events), ' +
       '(SELECT count(*) FROM lakehouse.silver.events) + (SELECT count(*) FROM lakehouse.silver.events_quarantine)'
$deadline = (Get-Date).AddSeconds($TimeoutSec)
do {
    $n = Invoke-SparkSql $sql 2
    if ($n) { Write-Host ("  bronze={0} silver+quarantine={1} (expected {2} / {3})" -f $n[0], $n[1], $expected.events, $expected.distinct_ids) }
    if ($n -and $n[0] -ge $expected.events -and $n[1] -ge $expected.distinct_ids) { break }
    Start-Sleep -Seconds 15
} while ((Get-Date) -lt $deadline)
& kubectl @kctx delete pod demo-sql --wait=false | Out-Null
if (-not ($n -and $n[0] -ge $expected.events -and $n[1] -ge $expected.distinct_ids)) {
    Write-Host "ABORT: Bronze and Silver did not catch up in ${TimeoutSec}s" -ForegroundColor Red; exit 2
}
Wait-GoldSettled $TimeoutSec

if (-not $SkipAnalytics) {
    Write-Step '4. Batch analytics A1 and A2'
    Invoke-Required 'A1' { powershell -ExecutionPolicy Bypass -File scripts\k8s_job.ps1 a1 }
    Invoke-Required 'A2' { powershell -ExecutionPolicy Bypass -File scripts\k8s_job.ps1 a2 }
}

Write-Step '5. Snapshot (demo control panel)'
& kubectl @kctx rollout status deployment/demo-panel --timeout 300s | Out-Null
& kubectl @kctx exec deploy/demo-panel -- python /app/panel.py call snapshot --cutoff $Until --node-dir $nodeDir
if ($LASTEXITCODE -ne 0) { Write-Host 'ABORT: snapshot failed' -ForegroundColor Red; exit 2 }

& powershell -ExecutionPolicy Bypass -File scripts\k8s_ports.ps1 | Out-Null
Write-Host ("`nDemo ready ({0:hh\:mm\:ss}): history before $Until is in the pipeline and snapshotted." -f $runWatch.Elapsed) -ForegroundColor Green
Write-Host 'Control panel: http://127.0.0.1:8090   Superset: http://127.0.0.1:8088   Grafana: http://127.0.0.1:3000'
