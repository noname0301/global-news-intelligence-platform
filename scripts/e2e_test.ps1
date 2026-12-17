<#
.SYNOPSIS
  End-to-end test: files -> producer -> Kafka -> Bronze -> Silver -> Gold (Iceberg tables in MinIO)
  -> ClickHouse serving copy -> Superset.

.DESCRIPTION
  1. Reset: docker compose down -v (DELETES Kafka, MinIO, catalog, ClickHouse and Superset volumes)
     + ingestion ledger.
     data/raw and data/lookups are never touched.
  2. Start Kafka, MinIO, Iceberg REST catalog, Spark master + worker, ClickHouse.
  3. Create Kafka topics.
  4. Seed the reference tables (lakehouse.ref.*) and check the keys of the 4 coded lookups are unique.
  5. Start the Bronze, Silver and Gold streaming jobs, and Superset (imports the dashboard bundle).
  6. Publish every file in data/raw with the producer (--speed).
  7. Kafka counts = counts expected from data/raw (computed with the producer's parser).
  8. Bronze = expected rows, all parsed.
  9. Silver + quarantine = distinct event IDs, Silver IDs unique, no unknown codes.
     G1 (update mode) = all Silver events, its final windows = Silver in closed windows; append-mode Gold = Silver in closed windows; G5 = Silver cross-border events. ClickHouse (FINAL) = Gold Iceberg (row counts and sums); Superset reads it, and every dashboard chart's query returns data.
 10. Catalog lists the tables; MinIO holds Parquet files, checkpoint commits and state files.
 11. Restart Bronze, Silver and Gold: Bronze, Silver, Gold and ClickHouse counts don't change (checkpoints).
 12. Producer re-run: the ledger skips every file.
 13. Re-send everything (--force): Bronze doubles; Silver, Gold and ClickHouse unchanged.
  Gold: windows close only when the watermark (latest event time - 30 min) passes their end, so
  with batches up to T the windows ending <= T-30min are expected in gold.events_15m.
  The stack is left running for inspection. Exit code 0 = all checks passed.
  -Quick skips steps 11-13 (restart, ledger re-run, re-send) and sends unpaced unless -Speed is
  given: for development. Run the full test before committing.
  Waiting: Bronze and Silver progress is read from the jobs' progress log lines and Gold progress
  from ClickHouse (both cheap); spark-sql (a new JVM per call, ~15 s) only confirms the final counts.
  Each step prints its duration; the summary lists them.

.EXAMPLE
  powershell -ExecutionPolicy Bypass -File scripts\e2e_test.ps1          # asks before deleting data
  powershell -ExecutionPolicy Bypass -File scripts\e2e_test.ps1 -Yes     # no prompt
  powershell -ExecutionPolicy Bypass -File scripts\e2e_test.ps1 -Yes -Quick -RawDir <2-hour subset>
#>
param(
    [switch]$Yes,                 # skip the confirmation prompt for the reset
    [switch]$Quick,               # skip steps 11-13; unpaced unless -Speed is given
    [double]$Speed = 300,         # producer --speed (GDELT time multiplier); 0 = unpaced (fastest)
    [int]$TimeoutSec = 300,       # max wait for each layer to reach the expected counts
    [string]$RawDir = 'data/raw'  # GDELT files to stream (a subset folder gives a quick run; needs >= 2 hours)
)

$ErrorActionPreference = 'Continue'   # native tools write progress to stderr; we check exit codes instead
Set-Location (Split-Path -Parent $PSScriptRoot)
. (Join-Path $PSScriptRoot 'e2e_lib.ps1')   # checks shared with scripts/k8s_e2e_test.ps1

# ---- how this test reaches the system (the lib calls these) -------------------------------------
function Invoke-SparkSqlRaw([string]$sql) {   # one spark-sql call (a new JVM: ~15 s)
    docker exec gnip-spark-master /opt/spark/bin/spark-sql -S --conf spark.cores.max=1 -e $sql 2>$null
}

function Invoke-ClickHouse([string]$q) {
    docker exec gnip-clickhouse clickhouse client --user $envVars['CLICKHOUSE_ADMIN_USER'] --password $envVars['CLICKHOUSE_ADMIN_PASSWORD'] -q $q 2>$null
}

function Get-JobLog([string]$job) { (docker logs "gnip-$job" 2>&1 | Out-String) }   # docker keeps lines across restarts

# ---------------------------------------------------------------------------
Write-Step 'Pre-flight'
Initialize-E2E $RawDir $Yes 'all Kafka, MinIO, Iceberg catalog, ClickHouse and Superset data (docker compose down -v)'

Write-Step '1. Reset (docker compose down -v, remove ledger)'
Invoke-Required 'compose down' { docker compose down -v }
Remove-Item 'state\ingestion_ledger.jsonl' -ErrorAction SilentlyContinue

Write-Step '2. Start infrastructure'
Invoke-Required 'compose up' { docker compose up -d --build --wait kafka minio minio-init iceberg-rest spark-master spark-worker clickhouse }

Write-Step '3. Create topics'
Invoke-Required 'topic creation' { & $python -m ingestion.topics create }

Write-Step '4. Seed reference tables'
Invoke-Required 'reference seed' { docker compose run --rm spark-ref-seed }
Test-RefTables

Write-Step '5. Start Bronze, Silver and Gold streaming jobs, and Superset'
Invoke-Required 'start jobs' { docker compose up -d --build spark-bronze spark-silver spark-gold superset }
Test-JobsStarted

if ($Quick -and -not $PSBoundParameters.ContainsKey('Speed')) { $Speed = 0 }
$pace = @('--source-dir', $RawDir); if ($Speed -gt 0) { $pace += @('--speed', $Speed) }

Write-Step "6. Produce $RawDir -> Kafka ($(if ($Speed -gt 0) { "--speed $Speed" } else { 'unpaced' }))"
Invoke-Required 'producer' { & $python -m ingestion.ingestion_scheduler @pace }

Write-Step '7. Kafka counts'
$kafka = & $python scripts\e2e_helpers.py kafka-counts | ConvertFrom-Json
Test-Check 'kafka events' ($kafka.events -eq $expected.events) "$($kafka.events) (expected $($expected.events))"
Test-Check 'kafka dlq' ($kafka.dlq -eq $expected.dlq) "$($kafka.dlq) (expected $($expected.dlq))"

Write-Step "8-9. Wait for Bronze, Silver and Gold to catch up (timeout ${TimeoutSec}s per layer)"
$c = Wait-PipelineCounts $expected $TimeoutSec
Test-PipelineCounts $c $expected

Write-Step '9b. ClickHouse serving copy and Superset'
$ch = Test-ServingCopy $c
Test-Superset $c

Write-Step '10. Catalog and MinIO'
try {
    $names = @()
    foreach ($ns in 'bronze', 'silver', 'gold', 'ref') {
        $t = Invoke-RestMethod -Uri "http://127.0.0.1:8181/v1/namespaces/$ns/tables" -TimeoutSec 10
        $names += @($t.identifiers | ForEach-Object { "$ns.$($_.name)" })
    }
    Test-CatalogTables $names
} catch { Test-Check 'catalog tables' $false $_.Exception.Message }

$listing = docker run --rm --network gnip_default -e "AK=$($envVars['LAKEHOUSE_S3_ACCESS_KEY'])" -e "SK=$($envVars['LAKEHOUSE_S3_SECRET_KEY'])" `
    --entrypoint bash pgsty/mc:RELEASE.2026-10-26T00-00-00Z -c 'mc alias set l http://minio:9000 $AK $SK >/dev/null && mc ls -r l/gnip-lakehouse/' 2>$null
Test-LakehouseFiles $listing

if ($Quick) {
    Write-Step '11-13. Skipped (-Quick): restart, ledger re-run and re-send'
} else {
Write-Step '11. Restart Bronze, Silver and Gold: counts must not change'
$b0 = Get-StartedCount 'spark-bronze'; $s0 = Get-StartedCount 'spark-silver'; $g0 = Get-StartedCount 'spark-gold'
Invoke-Required 'restart jobs' { docker compose restart spark-bronze spark-silver spark-gold }
$ok = (Wait-Started 'spark-bronze' 180 $b0) -and (Wait-Started 'spark-silver' 180 $s0) -and (Wait-Started 'spark-gold' 240 $g0)
Test-Check 'jobs restarted' $ok 'queries resumed from checkpoints'
Start-Sleep -Seconds 12   # one 10-s trigger after start-up: reprocessing would begin in the first batch
Test-Unchanged 'restart' $c $ch

Write-Step '12. Producer re-run: ledger skips every file'
Invoke-Required 'producer re-run' { & $python -m ingestion.ingestion_scheduler @pace }
$kafka2 = & $python scripts\e2e_helpers.py kafka-counts | ConvertFrom-Json
Test-Check 'ledger prevents re-send' ($kafka2.events -eq $expected.events) "kafka events=$($kafka2.events)"

Write-Step '13. Re-send everything (--force): Silver must deduplicate'
Invoke-Required 'producer --force' { & $python -m ingestion.ingestion_scheduler @pace --force }
# Bronze and both Silver queries must have read the re-sent rows (Silver drops them as duplicates)
Wait-LoggedRows 'spark-bronze' 'bronze_events' (2 * $expected.events) $TimeoutSec
Wait-LoggedRows 'spark-silver' 'silver_events' (2 * $expected.events) $TimeoutSec
Wait-LoggedRows 'spark-silver' 'silver_events_quarantine' (2 * $expected.events) $TimeoutSec
Test-Resend $c $ch $expected
}

# ---------------------------------------------------------------------------
Write-Summary 'Stack left running: Superset http://127.0.0.1:8088, ClickHouse http://127.0.0.1:8123/play, MinIO http://localhost:9001, Spark UIs: Bronze :4041, Silver :4042, Gold :4043'
