<#
.SYNOPSIS
  End-to-end test on Kubernetes (Minikube profile "gnip"): the same checks as scripts/e2e_test.ps1
  (shared in scripts/e2e_lib.ps1), plus failure tests that kill pods.

.DESCRIPTION
  1-5. Reset and deploy: scripts/k8s_up.ps1 -Reset (DELETES the gnip namespace: Kafka log, lakehouse,
       ClickHouse, Superset). Reference tables seeded, keys unique; the three streaming jobs started.
  6.   Publish the files with the producer running in the cluster (scripts/k8s_publish.ps1).
  7.   Kafka counts = counts expected from the files (computed with the producer's parser).
  8-9. Bronze, Silver and every Gold table checked against Silver (spark-sql in a client pod);
       ClickHouse = Gold Iceberg; Superset reads it and every chart's query returns data.
  10.  Catalog lists the tables; MinIO holds Parquet files, checkpoint commits and state files.
  11.  Pod failures while idle: delete the Kafka pod, then the three driver pods and an executor.
       Kubernetes recreates them, the jobs resume from their checkpoints: every count unchanged.
  12.  Producer re-run: the ledger (on a volume) skips every file.
  13.  Re-send everything (--force) and kill pods while it is processed (the Gold driver, the Silver
       and Bronze executors): Bronze doubles; Silver, Gold and ClickHouse unchanged.
  -Quick skips 11-13 and publishes unpaced unless -Speed is given. All checks run inside the cluster
  (kubectl exec, a spark-sql client pod), never through port-forwards, except Superset's.

.EXAMPLE
  powershell -ExecutionPolicy Bypass -File scripts\k8s_e2e_test.ps1 -Yes -Quick -RawDir <2-hour subset>
  powershell -ExecutionPolicy Bypass -File scripts\k8s_e2e_test.ps1 -Yes -Speed 3600 -TimeoutSec 3600   # 10 days
#>
param(
    [switch]$Yes,
    [switch]$Quick,
    [double]$Speed = 300,
    [int]$TimeoutSec = 600,
    [string]$RawDir = 'data/raw',
    [switch]$SkipBuild            # do not rebuild the app images (scripts/k8s_up.ps1 -SkipBuild)
)

$ErrorActionPreference = 'Continue'   # native tools write progress to stderr; we check exit codes instead
Set-Location (Split-Path -Parent $PSScriptRoot)
. (Join-Path $PSScriptRoot 'e2e_lib.ps1')   # checks shared with scripts/e2e_test.ps1
. (Join-Path $PSScriptRoot 'k8s_lib.ps1')   # kubectl helpers shared with the other k8s scripts

# ---- how this test reaches the system (the lib calls these) -------------------------------------
# spark-sql (local mode) in the e2e-sql client pod: its own memory, never a driver's container.
function Invoke-SparkSqlRaw([string]$sql) { Invoke-SqlPod 'e2e-sql' $sql }

function Invoke-ClickHouse([string]$q) {
    & kubectl @kctx exec clickhouse-0 -- clickhouse-client --user $envVars['CLICKHOUSE_ADMIN_USER'] --password $envVars['CLICKHOUSE_ADMIN_PASSWORD'] -q $q 2>$null
}

function Get-JobLog([string]$job) { (& kubectl @kctx logs "deploy/$job" -c driver 2>$null | Out-String) }   # the current pod's log

# ---- Kubernetes-specific helpers ------------------------------------------------------------------
function Get-KafkaCount([string]$topic) {
    # Sum of the end offsets of all partitions (= messages ever written: the topic is never compacted).
    $out = & kubectl @kctx exec kafka-0 -- kafka-get-offsets --bootstrap-server localhost:29092 --topic $topic --time -1 2>$null
    $sum = [long]0
    foreach ($l in @($out)) { if ($l -match ':(\d+)$') { $sum += [long]$Matches[1] } }
    return $sum
}

function Get-PodName([string]$selector) { (& kubectl @kctx get pods -l $selector -o 'jsonpath={.items[0].metadata.name}' 2>$null) }

function Remove-Pods([string[]]$names) {
    foreach ($n in $names) { if ($n) { Write-Host "  deleting pod $n"; & kubectl @kctx delete pod $n --wait=false | Out-Null } }
}

function Wait-Rollouts([int]$timeout) {
    foreach ($d in 'spark-bronze', 'spark-silver', 'spark-gold') {
        & kubectl @kctx rollout status "deployment/$d" --timeout "${timeout}s" | Out-Null
        if ($LASTEXITCODE -ne 0) { return $false }
    }
    return $true
}

# ---------------------------------------------------------------------------------------------------
Write-Step 'Pre-flight'
Initialize-E2E $RawDir $Yes 'the gnip namespace on Minikube (Kafka log, lakehouse, ClickHouse, Superset)'
if ($Quick -and -not $PSBoundParameters.ContainsKey('Speed')) { $Speed = 0 }

Write-Step '1-5. Reset and deploy (scripts/k8s_up.ps1 -Reset): infrastructure, topics, reference tables, jobs'
$upArgs = @('-Reset'); if ($SkipBuild) { $upArgs += '-SkipBuild' }
Invoke-Required 'deploy' { powershell -ExecutionPolicy Bypass -File scripts\k8s_up.ps1 @upArgs }
Start-SqlPod 'e2e-sql'
Test-RefTables
Test-JobsStarted

$pub = @('-SourceDir', $RawDir); if ($Speed -gt 0) { $pub += @('-Speed', $Speed) }
Write-Step "6. Publish $RawDir with the in-cluster producer ($(if ($Speed -gt 0) { "--speed $Speed" } else { 'unpaced' }))"
Invoke-Required 'publish' { powershell -ExecutionPolicy Bypass -File scripts\k8s_publish.ps1 @pub }

Write-Step '7. Kafka counts'
$kafkaEvents = Get-KafkaCount 'gdelt.events.raw'
Test-Check 'kafka events' ($kafkaEvents -eq $expected.events) "$kafkaEvents (expected $($expected.events))"
$kafkaDlq = Get-KafkaCount 'gdelt.dlq'
Test-Check 'kafka dlq' ($kafkaDlq -eq $expected.dlq) "$kafkaDlq (expected $($expected.dlq))"

Write-Step "8-9. Wait for Bronze, Silver and Gold to catch up (timeout ${TimeoutSec}s per layer)"
$c = Wait-PipelineCounts $expected $TimeoutSec
Test-PipelineCounts $c $expected

Write-Step '9b. ClickHouse serving copy and Superset (through the port-forward)'
$ch = Test-ServingCopy $c
foreach ($i in 1..4) {   # a fresh forward can drop its first connection: retry with a new one
    powershell -ExecutionPolicy Bypass -File scripts\k8s_ports.ps1 -Only superset | Out-Null
    try { if ((Invoke-WebRequest -UseBasicParsing http://127.0.0.1:8088/health -TimeoutSec 15).Content -eq 'OK') { break } } catch { }
}
Test-Superset $c

Write-Step '10. Catalog and MinIO'
try {
    # through spark-sql in the client pod: Polaris's API needs an OAuth token, spark-sql has one
    # (silent spark-sql prints table names only: a marker row before each namespace tells them apart)
    $show = ('bronze', 'silver', 'gold', 'ref' | ForEach-Object { "SELECT 'NS:$_'; SHOW TABLES IN lakehouse.$_;" }) -join ' '
    $out = Invoke-SqlPod 'e2e-sql' $show
    $names = @(); $ns = $null
    foreach ($line in @($out)) {
        if ($line -match '^NS:(\w+)$') { $ns = $Matches[1] } elseif ($ns -and $line -match '^(\w+)$') { $names += "$ns.$($Matches[1])" }
    }
    Test-CatalogTables $names
} catch { Test-Check 'catalog tables' $false $_.Exception.Message }
# MinIO stores each object as a directory named after its key (single-drive layout): `ls -R` prints one
# "<dir>:" header per object (the image has no find or grep, so the filtering happens here).
$listing = @(& kubectl @kctx exec minio-0 -- ls -R /data/gnip-lakehouse 2>$null | Where-Object { $_ -match ':$' } | ForEach-Object { $_.TrimEnd(':') })
Test-LakehouseFiles $listing

if ($Quick) {
    Write-Step '11-13. Skipped (-Quick): pod failures, ledger re-run and re-send under failures'
} else {
Write-Step '11. Pod failures while idle: Kafka, the three drivers and an executor are deleted'
Remove-Pods @('kafka-0')
Start-Sleep -Seconds 5
& kubectl @kctx rollout status statefulset/kafka --timeout 300s | Out-Null
$kafkaBack = Get-KafkaCount 'gdelt.events.raw'
Test-Check 'kafka recovered, log intact' ($kafkaBack -eq $expected.events) "kafka-0 recreated; events=$kafkaBack (on its volume)"
$before = @('spark-bronze', 'spark-silver', 'spark-gold' | ForEach-Object { Get-PodName "app=$_" })
Remove-Pods ($before + @(Get-PodName 'spark-role=executor'))
Start-Sleep -Seconds 10
$rolled = Wait-Rollouts 300
$after = @('spark-bronze', 'spark-silver', 'spark-gold' | ForEach-Object { Get-PodName "app=$_" })
$replaced = $rolled -and -not (@($after | Where-Object { $before -contains $_ }).Count)
$started = (Wait-Started 'spark-bronze' 240) -and (Wait-Started 'spark-silver' 240) -and (Wait-Started 'spark-gold' 300)
Test-Check 'drivers recreated and resumed' ($replaced -and $started) "new driver pods: $($after -join ', ')"
Start-Sleep -Seconds 30   # a few triggers: reprocessing would show up here
Test-Unchanged 'pod failures' $c $ch

Write-Step '12. Producer re-run: the ledger skips every file'
Invoke-Required 'publish re-run' { powershell -ExecutionPolicy Bypass -File scripts\k8s_publish.ps1 @pub }
$kafka2 = Get-KafkaCount 'gdelt.events.raw'
Test-Check 'ledger prevents re-send' ($kafka2 -eq $expected.events) "kafka events=$kafka2"

Write-Step '13. Re-send everything (--force) while pods are killed: Silver must deduplicate'
# Silver's driver keeps running (its log counts what it read); the Gold driver and the Bronze and
# Silver executors are killed while the re-send is processed.
$silverBase = Get-LoggedRows 'spark-silver' 'silver_events'
$job = Start-Job -ScriptBlock { param($dir, $p) Set-Location $dir; powershell -ExecutionPolicy Bypass -File scripts\k8s_publish.ps1 @p -Force 2>&1 } -ArgumentList (Get-Location).Path, $pub
$deadline = (Get-Date).AddSeconds(300)
while ((Get-LoggedRows 'spark-silver' 'silver_events') -le $silverBase -and (Get-Date) -lt $deadline) { Start-Sleep -Seconds 3 }
Remove-Pods @((Get-PodName 'spark-role=executor,spark-app-name=gnip-silver'), (Get-PodName 'spark-role=executor,spark-app-name=gnip-bronze'))
Start-Sleep -Seconds 15
Remove-Pods @((Get-PodName 'app=spark-gold'))
$pubOut = Receive-Job $job -Wait -AutoRemoveJob
$pubOk = [bool]($pubOut | Select-String 'published in')
Test-Check 'producer re-sent everything' $pubOk (($pubOut | Select-String 'done:') -join ' ')
Wait-LoggedRows 'spark-silver' 'silver_events' ($silverBase + $expected.events) $TimeoutSec
$null = Wait-Rollouts 300
Wait-GoldSettled $TimeoutSec
Test-Resend $c $ch $expected
$restarts = & kubectl @kctx get pods --no-headers | ForEach-Object { $f = $_ -split '\s+'; if ($f[2] -notin 'Running', 'Completed') { "$($f[0])=$($f[2])" } }
Test-Check 'all pods healthy at the end' (-not $restarts) $(if ($restarts) { $restarts -join ', ' } else { 'every pod Running or Completed' })
}

& kubectl @kctx delete pod e2e-sql --wait=false | Out-Null
Write-Summary 'Cluster left running (Minikube profile gnip). UIs: powershell -ExecutionPolicy Bypass -File scripts\k8s_ports.ps1'
