<#
.SYNOPSIS
  End-to-end test: files -> producer -> Kafka -> Spark Bronze -> Iceberg tables in MinIO.

.DESCRIPTION
  1. Reset: docker compose down -v (DELETES Kafka, MinIO and catalog volumes) + ingestion ledger.
     data/raw is never touched.
  2. Start Kafka, MinIO, Iceberg REST catalog, Spark master + worker.
  3. Create Kafka topics.
  4. Start the Bronze streaming job and wait until its queries run.
  5. Publish every file in data/raw with the producer (--speed).
  6. Check Kafka counts = counts expected from data/raw (computed with the producer's parser).
  7. Wait until the Bronze tables hold exactly those rows, all parsed.
  8. Check the catalog lists the tables and MinIO holds Parquet files.
  9. Restart the Bronze job: row counts must not change (checkpoint / exactly-once).
 10. Run the producer again: the ledger must skip every file (Kafka counts unchanged).
  The stack is left running for inspection. Exit code 0 = all checks passed.

.EXAMPLE
  powershell -ExecutionPolicy Bypass -File scripts\e2e_test.ps1          # asks before deleting data
  powershell -ExecutionPolicy Bypass -File scripts\e2e_test.ps1 -Yes     # no prompt
#>
param(
    [switch]$Yes,                 # skip the confirmation prompt for the reset
    [double]$Speed = 300,         # producer --speed (GDELT time multiplier)
    [int]$TimeoutSec = 300        # max wait for Bronze to reach the expected counts
)

$ErrorActionPreference = 'Continue'   # native tools write progress to stderr; we check exit codes instead
$root = Split-Path -Parent $PSScriptRoot
Set-Location $root
$python = Join-Path $root '.venv\Scripts\python.exe'
$env:PYTHONIOENCODING = 'utf-8'
$results = New-Object System.Collections.Generic.List[object]

function Write-Step([string]$text) { Write-Host "`n=== $text" -ForegroundColor Cyan }

function Test-Check([string]$name, [bool]$ok, [string]$detail) {
    $results.Add([pscustomobject]@{ Check = $name; Result = $(if ($ok) { 'PASS' } else { 'FAIL' }); Detail = $detail })
    $color = if ($ok) { 'Green' } else { 'Red' }
    Write-Host ("[{0}] {1}: {2}" -f $(if ($ok) { 'PASS' } else { 'FAIL' }), $name, $detail) -ForegroundColor $color
}

function Invoke-Required([string]$what, [scriptblock]$block) {
    & $block
    if ($LASTEXITCODE -ne 0) { Write-Host "ABORT: $what failed (exit $LASTEXITCODE)" -ForegroundColor Red; exit 2 }
}

function Get-BronzeCounts {
    # One spark-sql call (JVM start ~15 s). Returns events, mentions, unparsed rows.
    $sql = 'SELECT (SELECT count(*) FROM lakehouse.bronze.events), (SELECT count(*) FROM lakehouse.bronze.mentions), ' +
           '(SELECT count(*) FROM lakehouse.bronze.events WHERE NOT _parse_ok) + (SELECT count(*) FROM lakehouse.bronze.mentions WHERE NOT _parse_ok)'
    $out = docker exec gnip-spark-master /opt/spark/bin/spark-sql -S --conf spark.cores.max=1 -e $sql 2>$null
    $line = @($out | Where-Object { $_ -match '^\d+\s+\d+\s+\d+$' }) | Select-Object -Last 1
    if (-not $line) { return $null }
    $n = $line -split '\s+'
    return [pscustomobject]@{ events = [long]$n[0]; mentions = [long]$n[1]; unparsed = [long]$n[2] }
}

function Get-StartedCount {
    $logs = (docker logs gnip-spark-bronze 2>&1 | Out-String)
    return ([regex]::Matches($logs, 'started \d+ queries')).Count
}

function Wait-BronzeStarted([int]$previous, [int]$timeout) {
    $deadline = (Get-Date).AddSeconds($timeout)
    while ((Get-Date) -lt $deadline) {
        if ((Get-StartedCount) -gt $previous) { return $true }
        Start-Sleep -Seconds 3
    }
    return $false
}

# ---------------------------------------------------------------------------
Write-Step 'Pre-flight'
if (-not (Test-Path $python)) { Write-Host "ABORT: $python not found (create .venv, pip install -r requirements-dev.txt)" -ForegroundColor Red; exit 2 }
if (-not (Test-Path '.env')) { Write-Host 'ABORT: .env missing (Copy-Item .env.example .env)' -ForegroundColor Red; exit 2 }
$expected = & $python scripts\e2e_helpers.py expected | ConvertFrom-Json
Write-Host ("data/raw: {0} files -> expect events={1} mentions={2} dlq={3}" -f $expected.files, $expected.events, $expected.mentions, $expected.dlq)
if ($expected.files -eq 0) { Write-Host 'ABORT: no GDELT files in data/raw' -ForegroundColor Red; exit 2 }

if (-not $Yes) {
    $answer = Read-Host 'This deletes all Kafka, MinIO and Iceberg catalog data (docker compose down -v). Continue? [y/N]'
    if ($answer -notmatch '^(y|yes)$') { Write-Host 'Cancelled.'; exit 1 }
}

Write-Step '1. Reset (docker compose down -v, remove ledger)'
Invoke-Required 'compose down' { docker compose down -v }
Remove-Item 'state\ingestion_ledger.jsonl' -ErrorAction SilentlyContinue

Write-Step '2. Start infrastructure'
Invoke-Required 'compose up' { docker compose up -d --build --wait kafka minio minio-init iceberg-rest spark-master spark-worker }

Write-Step '3. Create topics'
Invoke-Required 'topic creation' { & $python -m ingestion.topics create }

Write-Step '4. Start Bronze streaming job'
Invoke-Required 'start spark-bronze' { docker compose up -d spark-bronze }
$started = Wait-BronzeStarted 0 180
Test-Check 'bronze job started' $started 'log shows "started N queries"'
if (-not $started) { docker logs --tail 40 gnip-spark-bronze; exit 1 }

Write-Step "5. Produce data/raw -> Kafka (--speed $Speed)"
Invoke-Required 'producer' { & $python -m ingestion.ingestion_scheduler --speed $Speed }

Write-Step '6. Kafka counts'
$kafka = & $python scripts\e2e_helpers.py kafka-counts | ConvertFrom-Json
Test-Check 'kafka events' ($kafka.events -eq $expected.events) "$($kafka.events) (expected $($expected.events))"
Test-Check 'kafka mentions' ($kafka.mentions -eq $expected.mentions) "$($kafka.mentions) (expected $($expected.mentions))"
Test-Check 'kafka dlq' ($kafka.dlq -eq $expected.dlq) "$($kafka.dlq) (expected $($expected.dlq))"

Write-Step "7. Wait for Bronze to catch up (timeout ${TimeoutSec}s)"
$deadline = (Get-Date).AddSeconds($TimeoutSec)
$bronze = $null
do {
    $bronze = Get-BronzeCounts
    if ($bronze) { Write-Host ("  bronze: events={0} mentions={1} unparsed={2}" -f $bronze.events, $bronze.mentions, $bronze.unparsed) }
    if ($bronze -and $bronze.events -ge $expected.events -and $bronze.mentions -ge $expected.mentions) { break }
    Start-Sleep -Seconds 5
} while ((Get-Date) -lt $deadline)
Test-Check 'bronze events' ($bronze -and $bronze.events -eq $expected.events) "$($bronze.events) (expected $($expected.events))"
Test-Check 'bronze mentions' ($bronze -and $bronze.mentions -eq $expected.mentions) "$($bronze.mentions) (expected $($expected.mentions))"
Test-Check 'bronze all parsed' ($bronze -and $bronze.unparsed -eq 0) "$($bronze.unparsed) rows with _parse_ok = false"

Write-Step '8. Catalog and MinIO'
try {
    $tables = Invoke-RestMethod -Uri 'http://127.0.0.1:8181/v1/namespaces/bronze/tables' -TimeoutSec 10
    $names = @($tables.identifiers | ForEach-Object { $_.name }) | Sort-Object
    Test-Check 'catalog tables' (($names -join ',') -eq 'events,mentions') ($names -join ', ')
} catch { Test-Check 'catalog tables' $false $_.Exception.Message }

$envVars = @{}
Get-Content '.env' | Where-Object { $_ -match '^\s*([A-Za-z_][A-Za-z0-9_]*)=(.*)$' } | ForEach-Object { $envVars[$Matches[1]] = $Matches[2].Trim() }
$listing = docker run --rm --network gnip_default -e "AK=$($envVars['LAKEHOUSE_S3_ACCESS_KEY'])" -e "SK=$($envVars['LAKEHOUSE_S3_SECRET_KEY'])" `
    --entrypoint bash pgsty/mc:RELEASE.2026-10-26T00-00-00Z -c 'mc alias set l http://minio:9000 $AK $SK >/dev/null && mc ls -r l/gnip-lakehouse/' 2>$null
$parquet = @($listing | Where-Object { $_ -match 'warehouse/bronze/(events|mentions)/data/.*\.parquet' })
$metadata = @($listing | Where-Object { $_ -match 'warehouse/bronze/.*/metadata/.*\.metadata\.json' })
$checkpoints = @($listing | Where-Object { $_ -match 'checkpoints/bronze_(events|mentions)/commits/' })
Test-Check 'minio parquet files' ($parquet.Count -gt 0) "$($parquet.Count) data files under warehouse/bronze/"
Test-Check 'minio iceberg metadata' ($metadata.Count -gt 0) "$($metadata.Count) metadata.json files"
Test-Check 'minio checkpoints' ($checkpoints.Count -gt 0) "$($checkpoints.Count) committed micro-batches"

Write-Step '9. Restart Bronze: counts must not change'
$before = Get-StartedCount
Invoke-Required 'restart spark-bronze' { docker compose restart spark-bronze }
$restarted = Wait-BronzeStarted $before 180
Test-Check 'bronze restarted' $restarted 'queries resumed from checkpoint'
Start-Sleep -Seconds 25   # let at least two triggers pass
$after = Get-BronzeCounts
Test-Check 'no duplicates after restart' ($after -and $after.events -eq $expected.events -and $after.mentions -eq $expected.mentions) `
    "events=$($after.events) mentions=$($after.mentions)"

Write-Step '10. Producer re-run: ledger skips every file'
Invoke-Required 'producer re-run' { & $python -m ingestion.ingestion_scheduler --speed $Speed }
$kafka2 = & $python scripts\e2e_helpers.py kafka-counts | ConvertFrom-Json
Test-Check 'ledger prevents re-send' ($kafka2.events -eq $expected.events -and $kafka2.mentions -eq $expected.mentions) `
    "kafka events=$($kafka2.events) mentions=$($kafka2.mentions)"

# ---------------------------------------------------------------------------
Write-Step 'Summary'
$results | Format-Table -AutoSize | Out-String | Write-Host
$failed = @($results | Where-Object { $_.Result -eq 'FAIL' }).Count
if ($failed -eq 0) {
    Write-Host "ALL $($results.Count) CHECKS PASSED. Stack left running: MinIO http://localhost:9001, Bronze UI http://localhost:4041" -ForegroundColor Green
    exit 0
}
Write-Host "$failed of $($results.Count) CHECKS FAILED" -ForegroundColor Red
exit 1
