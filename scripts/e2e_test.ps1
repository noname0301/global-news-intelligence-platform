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
$root = Split-Path -Parent $PSScriptRoot
Set-Location $root
$python = Join-Path $root '.venv\Scripts\python.exe'
$env:PYTHONIOENCODING = 'utf-8'
. (Join-Path $PSScriptRoot 'e2e_lib.ps1')   # checks shared with scripts/k8s_e2e_test.ps1


function Invoke-Required([string]$what, [scriptblock]$block) {
    & $block
    if ($LASTEXITCODE -ne 0) { Write-Host "ABORT: $what failed (exit $LASTEXITCODE)" -ForegroundColor Red; exit 2 }
}

function Invoke-SparkSql([string]$sql, [int]$columns) {
    # One spark-sql call (JVM start ~15 s). Returns the last line of $columns integers, as [long[]].
    $out = docker exec gnip-spark-master /opt/spark/bin/spark-sql -S --conf spark.cores.max=1 -e $sql 2>$null
    $pattern = '^' + ((1..$columns | ForEach-Object { '-?\d+' }) -join '\s+') + '$'
    $line = @($out | Where-Object { $_ -match $pattern }) | Select-Object -Last 1
    if (-not $line) { return $null }
    return [long[]]($line -split '\s+')
}

function Invoke-ClickHouse([string]$q) {
    docker exec gnip-clickhouse clickhouse client --user $envVars['CLICKHOUSE_ADMIN_USER'] --password $envVars['CLICKHOUSE_ADMIN_PASSWORD'] -q $q 2>$null
}

function Get-LoggedRows([string]$container, [string]$query) {
    # Input rows a streaming query has processed so far, summed from its ProgressLogger lines
    # ("<query> batch=N rows=R ..."). docker logs keep lines across restarts, so this is a running total.
    $logs = (docker logs $container 2>&1 | Out-String)
    $sum = [long]0
    foreach ($m in [regex]::Matches($logs, "(?m)\b$query batch=\d+ rows=(\d+)")) { $sum += [long]$m.Groups[1].Value }
    return $sum
}

function Wait-LoggedRows([string]$container, [string]$query, [long]$target, [int]$timeout) {
    $deadline = (Get-Date).AddSeconds($timeout)
    do {
        $n = Get-LoggedRows $container $query
        if ($n -ge $target) { Write-Host "  $query processed $n rows (target $target)"; return $true }
        Start-Sleep -Seconds 3
    } while ((Get-Date) -lt $deadline)
    Write-Host "  $query processed $n rows, target $target not reached in ${timeout}s" -ForegroundColor Yellow
    return $false
}

function Get-StartedCount([string]$container) {
    $logs = (docker logs $container 2>&1 | Out-String)
    return ([regex]::Matches($logs, 'started \d+ quer(y|ies)')).Count
}

function Wait-Started([string]$container, [int]$previous, [int]$timeout) {
    $deadline = (Get-Date).AddSeconds($timeout)
    while ((Get-Date) -lt $deadline) {
        if ((Get-StartedCount $container) -gt $previous) { return $true }
        Start-Sleep -Seconds 3
    }
    return $false
}

# ---------------------------------------------------------------------------
Write-Step 'Pre-flight'
if (-not (Test-Path $python)) { Write-Host "ABORT: $python not found (create .venv, pip install -r requirements-dev.txt)" -ForegroundColor Red; exit 2 }
if (-not (Test-Path '.env')) { Write-Host 'ABORT: .env missing (Copy-Item .env.example .env)' -ForegroundColor Red; exit 2 }
$expected = & $python scripts\e2e_helpers.py expected --source-dir $RawDir | ConvertFrom-Json
Write-Host ("${RawDir}: {0} files -> expect events={1} distinct_ids={2} dlq={3}" -f $expected.files, $expected.events, $expected.distinct_ids, $expected.dlq)
if ($expected.files -eq 0) { Write-Host "ABORT: no GDELT files in $RawDir" -ForegroundColor Red; exit 2 }

$envVars = @{}
Get-Content '.env' | Where-Object { $_ -match '^\s*([A-Za-z_][A-Za-z0-9_]*)=(.*)$' } | ForEach-Object { $envVars[$Matches[1]] = $Matches[2].Trim() }

if (-not $Yes) {
    $answer = Read-Host 'This deletes all Kafka, MinIO, Iceberg catalog, ClickHouse and Superset data (docker compose down -v). Continue? [y/N]'
    if ($answer -notmatch '^(y|yes)$') { Write-Host 'Cancelled.'; exit 1 }
}

Write-Step '1. Reset (docker compose down -v, remove ledger)'
Invoke-Required 'compose down' { docker compose down -v }
Remove-Item 'state\ingestion_ledger.jsonl' -ErrorAction SilentlyContinue

Write-Step '2. Start infrastructure'
Invoke-Required 'compose up' { docker compose up -d --build --wait kafka minio minio-init iceberg-rest spark-master spark-worker clickhouse }

Write-Step '3. Create topics'
Invoke-Required 'topic creation' { & $python -m ingestion.topics create }

Write-Step '4. Seed reference tables'
Invoke-Required 'reference seed' { docker compose run --rm spark-ref-seed }
$refSql = 'SELECT (SELECT count(*) FROM lakehouse.ref.cameo_event_codes), ' +
          '(SELECT count(*) - count(DISTINCT code) FROM lakehouse.ref.cameo_event_codes) + ' +
          '(SELECT count(*) - count(DISTINCT code) FROM lakehouse.ref.cameo_countries) + ' +
          '(SELECT count(*) - count(DISTINCT code) FROM lakehouse.ref.cameo_actor_types) + ' +
          '(SELECT count(*) - count(DISTINCT fips) FROM lakehouse.ref.fips_countries)'
$ref = Invoke-SparkSql $refSql 2
Test-Check 'ref tables seeded' ($ref -and $ref[0] -gt 0) "cameo_event_codes rows=$(if ($ref) { $ref[0] })"
Test-Check 'ref keys unique' ($ref -and $ref[1] -eq 0) "duplicate keys=$(if ($ref) { $ref[1] })"

Write-Step '5. Start Bronze, Silver and Gold streaming jobs, and Superset'
Invoke-Required 'start jobs' { docker compose up -d --build spark-bronze spark-silver spark-gold superset }
Test-Check 'bronze job started' (Wait-Started 'gnip-spark-bronze' 0 180) 'log shows "started 1 query"'
Test-Check 'silver job started' (Wait-Started 'gnip-spark-silver' 0 180) 'log shows "started N queries"'
Test-Check 'gold job started' (Wait-Started 'gnip-spark-gold' 0 240) 'log shows "started N queries"'

if ($Quick -and -not $PSBoundParameters.ContainsKey('Speed')) { $Speed = 0 }
$pace = @('--source-dir', $RawDir); if ($Speed -gt 0) { $pace += @('--speed', $Speed) }

Write-Step "6. Produce $RawDir -> Kafka ($(if ($Speed -gt 0) { "--speed $Speed" } else { 'unpaced' }))"
Invoke-Required 'producer' { & $python -m ingestion.ingestion_scheduler @pace }

Write-Step '7. Kafka counts'
$kafka = & $python scripts\e2e_helpers.py kafka-counts | ConvertFrom-Json
Test-Check 'kafka events' ($kafka.events -eq $expected.events) "$($kafka.events) (expected $($expected.events))"
Test-Check 'kafka dlq' ($kafka.dlq -eq $expected.dlq) "$($kafka.dlq) (expected $($expected.dlq))"

Write-Step "8-9. Wait for Bronze, Silver and Gold to catch up (timeout ${TimeoutSec}s per layer)"
# Each Silver query reads every Bronze row once, so both reach the Kafka event count.
$null = Wait-LoggedRows 'gnip-spark-bronze' 'bronze_events' $expected.events $TimeoutSec
$null = Wait-LoggedRows 'gnip-spark-silver' 'silver_events' $expected.events $TimeoutSec
$null = Wait-LoggedRows 'gnip-spark-silver' 'silver_events_quarantine' $expected.events $TimeoutSec
Wait-GoldSettled $TimeoutSec
$c = Wait-Counts { param($x) $x.bronze -ge $expected.events -and ($x.silver + $x.quarantine) -ge $expected.distinct_ids -and $x.closed -gt 0 -and $x.g1 -ge $x.silver -and $x.g1_final -ge $x.closed -and $x.g6_valid -ge $x.closed -and $x.g3 -ge $x.silver -and $x.closed_hours -gt 0 -and $x.g2_hours -ge $x.closed_hours -and $x.g5 -ge $x.g5_expected } $TimeoutSec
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
    $need = 'bronze.events', 'silver.events', 'silver.events_quarantine', 'gold.events_15m', 'gold.dyads_daily', 'gold.data_quality_15m', 'ref.cameo_event_codes', 'ref.fips_countries'
    $missing = @($need | Where-Object { $names -notcontains $_ })
    Test-Check 'catalog tables' ($missing.Count -eq 0) "$($names.Count) tables; missing: $($missing -join ', ')"
} catch { Test-Check 'catalog tables' $false $_.Exception.Message }

$listing = docker run --rm --network gnip_default -e "AK=$($envVars['LAKEHOUSE_S3_ACCESS_KEY'])" -e "SK=$($envVars['LAKEHOUSE_S3_SECRET_KEY'])" `
    --entrypoint bash pgsty/mc:RELEASE.2026-10-26T00-00-00Z -c 'mc alias set l http://minio:9000 $AK $SK >/dev/null && mc ls -r l/gnip-lakehouse/' 2>$null
$parquet = @($listing | Where-Object { $_ -match 'warehouse/(bronze|silver)/.*/data/.*\.parquet' })
$checkpoints = @($listing | Where-Object { $_ -match 'checkpoints/(bronze_events|silver_events|silver_events_quarantine)/commits/' })
$state = @($listing | Where-Object { $_ -match 'checkpoints/silver_events/state/' })
$goldState = @($listing | Where-Object { $_ -match 'checkpoints/gold_events_15m/state/' })
Test-Check 'minio parquet files' ($parquet.Count -gt 0) "$($parquet.Count) data files under warehouse/bronze and silver"
Test-Check 'minio checkpoints' ($checkpoints.Count -gt 0) "$($checkpoints.Count) committed micro-batches"
Test-Check 'silver state store' ($state.Count -gt 0) "$($state.Count) RocksDB state files for deduplication"
Test-Check 'gold state store' ($goldState.Count -gt 0) "$($goldState.Count) RocksDB state files for open windows"

if ($Quick) {
    Write-Step '11-13. Skipped (-Quick): restart, ledger re-run and re-send'
} else {
Write-Step '11. Restart Bronze, Silver and Gold: counts must not change'
$b0 = Get-StartedCount 'gnip-spark-bronze'; $s0 = Get-StartedCount 'gnip-spark-silver'; $g0 = Get-StartedCount 'gnip-spark-gold'
Invoke-Required 'restart jobs' { docker compose restart spark-bronze spark-silver spark-gold }
$ok = (Wait-Started 'gnip-spark-bronze' $b0 180) -and (Wait-Started 'gnip-spark-silver' $s0 180) -and (Wait-Started 'gnip-spark-gold' $g0 240)
Test-Check 'jobs restarted' $ok 'queries resumed from checkpoints'
Start-Sleep -Seconds 12   # one 10-s trigger after start-up: reprocessing would begin in the first batch
$after = Get-Counts
Test-Check 'no change after restart' ($after -and $after.bronze -eq $c.bronze -and $after.silver -eq $c.silver -and $after.g1 -eq $c.g1 -and $after.g6_valid -eq $c.g6_valid -and $after.g3 -eq $c.g3 -and $after.g3_key_diff -eq 0 -and $after.g2_hours -eq $c.g2_hours -and $after.g5 -eq $c.g5) `
    "bronze=$($after.bronze) silver=$($after.silver) gold_g1=$($after.g1) gold_g6=$($after.g6_valid) gold_g3=$($after.g3)"
$chAfter = Get-ClickHouse
Test-Check 'clickhouse unchanged after restart' ($chAfter -and $chAfter.g1_rows -eq $ch.g1_rows -and $chAfter.g1 -eq $ch.g1) "rows=$($chAfter.g1_rows) events=$($chAfter.g1)"

Write-Step '12. Producer re-run: ledger skips every file'
Invoke-Required 'producer re-run' { & $python -m ingestion.ingestion_scheduler @pace }
$kafka2 = & $python scripts\e2e_helpers.py kafka-counts | ConvertFrom-Json
Test-Check 'ledger prevents re-send' ($kafka2.events -eq $expected.events) "kafka events=$($kafka2.events)"

Write-Step '13. Re-send everything (--force): Silver must deduplicate'
Invoke-Required 'producer --force' { & $python -m ingestion.ingestion_scheduler @pace --force }
# Bronze and both Silver queries must have read the re-sent rows (Silver drops them as duplicates)
$null = Wait-LoggedRows 'gnip-spark-bronze' 'bronze_events' (2 * $expected.events) $TimeoutSec
$null = Wait-LoggedRows 'gnip-spark-silver' 'silver_events' (2 * $expected.events) $TimeoutSec
$null = Wait-LoggedRows 'gnip-spark-silver' 'silver_events_quarantine' (2 * $expected.events) $TimeoutSec
$d = Get-Counts
Test-Check 'bronze keeps duplicates' ($d -and $d.bronze -eq (2 * $expected.events)) "$($d.bronze) (expected $(2 * $expected.events))"
Test-Check 'silver unchanged by re-send' ($d -and $d.silver -eq $c.silver -and $d.silver_ids -eq $d.silver) `
    "silver=$($d.silver) (before $($c.silver)); distinct=$($d.silver_ids)"
Test-Check 'gold unchanged by re-send' ($d -and $d.g1 -eq $c.g1 -and $d.g6_valid -eq $c.g6_valid -and $d.g3 -eq $c.g3 -and $d.g3_key_diff -eq 0 -and $d.g4_dupes -eq 0 -and $d.g2_hours -eq $c.g2_hours -and $d.g2_dupes -eq 0 -and $d.g1_dupes -eq 0 -and $d.g5 -eq $c.g5 -and $d.g5_dupes -eq 0) `
    "gold_g1=$($d.g1) gold_g6=$($d.g6_valid) gold_g3=$($d.g3) (before $($c.g1), $($c.g6_valid), $($c.g3))"
$chD = Get-ClickHouse
Test-Check 'clickhouse unchanged by re-send' ($chD -and $chD.g1_rows -eq $ch.g1_rows -and $chD.g1 -eq $ch.g1 -and $chD.g6_valid -eq $ch.g6_valid -and $chD.g3 -eq $ch.g3) `
    "rows=$($chD.g1_rows) events=$($chD.g1) valid=$($chD.g6_valid)"
}

# ---------------------------------------------------------------------------
Write-Summary 'Stack left running: Superset http://127.0.0.1:8088, ClickHouse http://127.0.0.1:8123/play, MinIO http://localhost:9001, Spark UIs: Bronze :4041, Silver :4042, Gold :4043'
