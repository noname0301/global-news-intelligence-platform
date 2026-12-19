<#
Shared parts of the end-to-end tests (scripts/e2e_test.ps1 on Docker Compose, scripts/k8s_e2e_test.ps1
on Kubernetes): pre-flight, step timing, checks and summary, the Iceberg and ClickHouse count queries,
progress from the jobs' logs, and the Superset checks. Dot-source it; the caller defines only how to
reach the system:
  Invoke-SparkSqlRaw [string]$sql  -> spark-sql output lines (silent mode)
  Invoke-ClickHouse [string]$query -> clickhouse-client output lines
  Get-JobLog [string]$job          -> the whole log of a streaming job (spark-bronze | -silver | -gold)
The checks are therefore identical on both platforms.
#>

function Invoke-Required([string]$what, [scriptblock]$block) {
    & $block
    if ($LASTEXITCODE -ne 0) { Write-Host "ABORT: $what failed (exit $LASTEXITCODE)" -ForegroundColor Red; exit 2 }
}

function Initialize-E2E([string]$rawDir, [bool]$yes, [string]$deletes) {
    # Pre-flight: sets $python, $expected (counts computed from the files with the producer's parser) and
    # $envVars (.env) in the calling script, and asks before the reset unless -Yes.
    $script:python = Join-Path (Get-Location) '.venv\Scripts\python.exe'
    $env:PYTHONIOENCODING = 'utf-8'
    if (-not (Test-Path $python)) { Write-Host "ABORT: $python not found (create .venv, pip install -r requirements-dev.txt)" -ForegroundColor Red; exit 2 }
    if (-not (Test-Path '.env')) { Write-Host 'ABORT: .env missing (Copy-Item .env.example .env)' -ForegroundColor Red; exit 2 }
    $script:expected = & $python scripts\e2e_helpers.py expected --source-dir $rawDir | ConvertFrom-Json
    Write-Host ("${rawDir}: {0} files -> expect events={1} distinct_ids={2} dlq={3}" -f $expected.files, $expected.events, $expected.distinct_ids, $expected.dlq)
    if ($expected.files -eq 0) { Write-Host "ABORT: no GDELT files in $rawDir" -ForegroundColor Red; exit 2 }
    $script:envVars = @{}
    Get-Content '.env' | Where-Object { $_ -match '^\s*([A-Za-z_][A-Za-z0-9_]*)=(.*)$' } | ForEach-Object { $envVars[$Matches[1]] = $Matches[2].Trim() }
    if (-not $yes) {
        $answer = Read-Host "This deletes $deletes. Continue? [y/N]"
        if ($answer -notmatch '^(y|yes)$') { Write-Host 'Cancelled.'; exit 1 }
    }
}

function Invoke-SparkSql([string]$sql, [int]$columns) {
    # The last output line made of $columns integers, as [long[]]; $null if there is none.
    $pattern = '^' + ((1..$columns | ForEach-Object { '-?\d+' }) -join '\s+') + '$'
    $line = @(Invoke-SparkSqlRaw $sql | Where-Object { $_ -match $pattern }) | Select-Object -Last 1
    if (-not $line) { return $null }
    return [long[]]($line -split '\s+')
}

# ---- progress of the streaming jobs, from their log lines (cheap: no spark-sql) ------------------------
function Get-LoggedRows([string]$job, [string]$query) {
    # Input rows a query has processed, summed from its ProgressLogger lines ("<query> batch=N rows=R ...").
    $sum = [long]0
    foreach ($m in [regex]::Matches((Get-JobLog $job), "(?m)\b$query batch=\d+ rows=(\d+)")) { $sum += [long]$m.Groups[1].Value }
    return $sum
}

function Wait-LoggedRows([string]$job, [string]$query, [long]$target, [int]$timeout) {
    $deadline = (Get-Date).AddSeconds($timeout)
    do {
        $n = Get-LoggedRows $job $query
        if ($n -ge $target) { Write-Host "  $query processed $n rows (target $target)"; return }
        Start-Sleep -Seconds 3
    } while ((Get-Date) -lt $deadline)
    Write-Host "  $query processed $n rows, target $target not reached in ${timeout}s" -ForegroundColor Yellow
}

function Get-StartedCount([string]$job) { ([regex]::Matches((Get-JobLog $job), 'started \d+ quer(y|ies)')).Count }

function Wait-Started([string]$job, [int]$timeout, [int]$previous = 0) {
    # $true once the job's log shows more "started N queries" lines than $previous
    $deadline = (Get-Date).AddSeconds($timeout)
    while ((Get-Date) -lt $deadline) {
        if ((Get-StartedCount $job) -gt $previous) { return $true }
        Start-Sleep -Seconds 3
    }
    return $false
}

$results = New-Object System.Collections.Generic.List[object]
$runWatch = [Diagnostics.Stopwatch]::StartNew()
$timings = New-Object System.Collections.Generic.List[object]
$script:stepName = $null
$script:stepWatch = $null

function Close-Step {
    if (-not $script:stepWatch) { return }
    $s = [math]::Round($script:stepWatch.Elapsed.TotalSeconds)
    $timings.Add([pscustomobject]@{ Step = $script:stepName; Seconds = $s })
    Write-Host "    (step took $s s)" -ForegroundColor DarkGray
    $script:stepWatch = $null
}

function Write-Step([string]$text) {
    Close-Step
    $script:stepName = $text
    $script:stepWatch = [Diagnostics.Stopwatch]::StartNew()
    Write-Host ("`n=== {0}   [t+{1:hh\:mm\:ss}]" -f $text, $runWatch.Elapsed) -ForegroundColor Cyan
}

function Test-Check([string]$name, [bool]$ok, [string]$detail) {
    $results.Add([pscustomobject]@{ Check = $name; Result = $(if ($ok) { 'PASS' } else { 'FAIL' }); Detail = $detail })
    $color = if ($ok) { 'Green' } else { 'Red' }
    Write-Host ("[{0}] {1}: {2}" -f $(if ($ok) { 'PASS' } else { 'FAIL' }), $name, $detail) -ForegroundColor $color
}

function Get-Counts {
    # bronze, bronze_unparsed, silver, quarantine, unknown_flagged, silver_distinct_ids,
    # gold G1 events, G1 per-quad sum, G6 valid rows, silver events in windows that should be closed, G1 rows,
    # G3 events, G3 rows minus distinct silver keys, bad top-country positions, G4 duplicates,
    # G2 hour-aligned events, silver events in closed hours, G2 duplicates,
    # G1 events in final (closed) windows, G1 duplicate keys,
    # G5 events, silver cross-border events (both actor countries known, different), G5 duplicate keys
    $sql = 'SELECT (SELECT count(*) FROM lakehouse.bronze.events), ' +
           '(SELECT count(*) - count_if(_parse_ok) FROM lakehouse.bronze.events), ' +
           '(SELECT count(*) FROM lakehouse.silver.events), ' +
           '(SELECT count(*) FROM lakehouse.silver.events_quarantine), ' +
           "(SELECT count_if(exists(dq_flags, f -> f LIKE 'unknown%')) FROM lakehouse.silver.events), " +
           '(SELECT count(DISTINCT global_event_id) FROM lakehouse.silver.events), ' +
           '(SELECT coalesce(sum(events), 0) FROM lakehouse.gold.events_15m), ' +
           '(SELECT coalesce(sum(events_verbal_coop + events_material_coop + events_verbal_conflict + events_material_conflict), 0) FROM lakehouse.gold.events_15m), ' +
           "(SELECT coalesce(sum(rows), 0) FROM lakehouse.gold.data_quality_15m WHERE category = 'valid'), " +
           '(SELECT count_if(timestamp_seconds(floor(unix_timestamp(dateadded_ts) / 900) * 900 + 900) <= ' +
           '  (SELECT max(dateadded_ts) FROM lakehouse.silver.events) - INTERVAL 30 MINUTES) FROM lakehouse.silver.events), ' +
           '(SELECT count(*) FROM lakehouse.gold.events_15m), ' +
           '(SELECT coalesce(sum(events), 0) FROM lakehouse.gold.daily_by_event_date), ' +
           '(SELECT count(*) FROM lakehouse.gold.daily_by_event_date) - (SELECT count(*) FROM (SELECT DISTINCT event_date, action_geo_country_iso3, event_root_code FROM lakehouse.silver.events)), ' +
           '(SELECT count(*) - count(DISTINCT event_date, position) + count_if(position > 10) FROM lakehouse.gold.top_countries_daily), ' +
           '(SELECT count(*) - count(DISTINCT xxhash64(watermark_days, event_date, country_iso3)) FROM lakehouse.gold.daily_by_event_date_wm), ' +
           '(SELECT coalesce(sum(events), 0) FROM lakehouse.gold.events_hourly_sliding WHERE minute(window_start) = 0), ' +
           '(SELECT count_if(timestamp_seconds(floor(unix_timestamp(dateadded_ts) / 3600) * 3600 + 3600) <= ' +
           '  (SELECT max(dateadded_ts) FROM lakehouse.silver.events) - INTERVAL 30 MINUTES) FROM lakehouse.silver.events), ' +
           '(SELECT count(*) - count(DISTINCT xxhash64(window_start, country_iso3)) FROM lakehouse.gold.events_hourly_sliding), ' +
           '(SELECT coalesce(sum(events), 0) FROM lakehouse.gold.events_15m WHERE window_end <= ' +
           '  (SELECT max(dateadded_ts) FROM lakehouse.silver.events) - INTERVAL 30 MINUTES), ' +
           '(SELECT count(*) - count(DISTINCT xxhash64(window_start, country_iso3)) FROM lakehouse.gold.events_15m), ' +
           '(SELECT coalesce(sum(events), 0) FROM lakehouse.gold.dyads_daily), ' +
           '(SELECT count(*) FROM lakehouse.silver.events WHERE actor1_country_iso3 IS NOT NULL AND actor2_country_iso3 IS NOT NULL ' +
           '  AND actor1_country_iso3 <> actor2_country_iso3), ' +
           '(SELECT count(*) - count(DISTINCT xxhash64(window_start, actor1_iso3, actor2_iso3)) FROM lakehouse.gold.dyads_daily)'
    $n = Invoke-SparkSql $sql 23
    if (-not $n) { return $null }
    return [pscustomobject]@{ bronze = $n[0]; unparsed = $n[1]; silver = $n[2]; quarantine = $n[3];
                              unknown = $n[4]; silver_ids = $n[5];
                              g1 = $n[6]; g1_quads = $n[7]; g6_valid = $n[8]; closed = $n[9]; g1_rows = $n[10];
                              g3 = $n[11]; g3_key_diff = $n[12]; top_bad = $n[13]; g4_dupes = $n[14];
                              g2_hours = $n[15]; closed_hours = $n[16]; g2_dupes = $n[17];
                              g1_final = $n[18]; g1_dupes = $n[19];
                              g5 = $n[20]; g5_expected = $n[21]; g5_dupes = $n[22] }
}

function Get-ClickHouse {
    # Deduplicated (FINAL) serving copy: G1 rows, G1 events, G6 valid rows, dim_country rows, G3 events, G2 hour-aligned events, G5 events
    $q = "SELECT (SELECT count() FROM gnip.events_15m FINAL), (SELECT sum(events) FROM gnip.events_15m FINAL), " +
         "(SELECT sum(rows) FROM gnip.data_quality_15m FINAL WHERE category = 'valid'), (SELECT count() FROM gnip.dim_country FINAL), " +
         "(SELECT sum(events) FROM gnip.daily_by_event_date FINAL), " +
         "(SELECT sum(events) FROM gnip.events_hourly_sliding FINAL WHERE toMinute(window_start) = 0), " +
         "(SELECT sum(events) FROM gnip.dyads_daily FINAL)"
    $out = Invoke-ClickHouse $q
    $line = @($out | Where-Object { $_ -match '^\d+(\s+\d+){6}$' }) | Select-Object -Last 1
    if (-not $line) { return $null }
    $n = [long[]]($line -split '\s+')
    return [pscustomobject]@{ g1_rows = $n[0]; g1 = $n[1]; g6_valid = $n[2]; dim_country = $n[3]; g3 = $n[4]; g2_hours = $n[5]; g5 = $n[6] }
}

function Wait-ClickHouse([object]$gold, [int]$timeout) {
    $deadline = (Get-Date).AddSeconds($timeout)
    do {
        $ch = Get-ClickHouse
        if ($ch -and $ch.g1_rows -eq $gold.g1_rows -and $ch.g1 -eq $gold.g1 -and $ch.g6_valid -eq $gold.g6_valid -and $ch.g3 -eq $gold.g3 -and $ch.g2_hours -eq $gold.g2_hours -and $ch.g5 -eq $gold.g5) { return $ch }
        Start-Sleep -Seconds 3
    } while ((Get-Date) -lt $deadline)
    return $ch
}

function Wait-Counts([scriptblock]$done, [int]$timeout) {
    $deadline = (Get-Date).AddSeconds($timeout)
    $c = $null
    do {
        $c = Get-Counts
        if ($c) { Write-Host ("  bronze={0} silver={1} quarantine={2} gold_g1={3} (closed={4})" -f $c.bronze, $c.silver, $c.quarantine, $c.g1, $c.closed) }
        if ($c -and (& $done $c)) { break }
        Start-Sleep -Seconds 5
    } while ((Get-Date) -lt $deadline)
    return $c
}

function Wait-GoldSettled([int]$timeout, [int]$stablePolls = 3) {
    # Gold has caught up when its ClickHouse copy stops changing (polled every 5 s). A cheap
    # signal only: the spark-sql counts that follow confirm it, and keep polling if needed.
    $deadline = (Get-Date).AddSeconds($timeout)
    $last = $null; $same = 0
    do {
        $ch = Get-ClickHouse
        $sig = if ($ch) { "$($ch.g1_rows)/$($ch.g1)/$($ch.g6_valid)/$($ch.g3)/$($ch.g2_hours)/$($ch.g5)" } else { $null }
        if ($sig -and $ch.g1 -gt 0 -and $sig -eq $last) { $same++ } else { $same = 0 }
        if ($same -ge $stablePolls) { Write-Host "  gold settled in ClickHouse: $sig"; return }
        $last = $sig
        Start-Sleep -Seconds 5
    } while ((Get-Date) -lt $deadline)
    Write-Host "  gold not settled in ClickHouse after ${timeout}s; checking with spark-sql" -ForegroundColor Yellow
}

function Get-BrokenCharts([object[]]$charts, [hashtable]$headers, $session) {
    # Each chart's own query (columns, metrics, filters, ordering) through Superset's chart-data API.
    # Returns "<chart>: <error>" for every chart whose query fails; an empty result is not a failure.
    $broken = @()
    foreach ($ch_ in $charts) {
        $fd = $ch_.form_data
        $where = @($fd.adhoc_filters | Where-Object { $_.clause -eq 'WHERE' } | ForEach-Object { "($($_.sqlExpression))" }) -join ' AND '
        $having = @($fd.adhoc_filters | Where-Object { $_.clause -eq 'HAVING' } | ForEach-Object { "($($_.sqlExpression))" }) -join ' AND '
        $orderby = @()
        if ($fd.query_mode -eq 'raw') {
            $cols = @($fd.all_columns); $mets = @()
            # [column, ascending] pairs; built explicitly because PowerShell 5.1 wraps a parsed JSON array
            $orderby = @($fd.order_by_cols | ForEach-Object { $p = $_ | ConvertFrom-Json; ,@([string]$p[0], [bool]$p[1]) })
        } else {
            $cols = @($fd.x_axis, $fd.entity, $fd.source, $fd.target) + @($fd.groupby)   # source/target: graph chart
            $mets = @($fd.metrics) + @($fd.metric)
        }
        $q = @{ datasource = @{ id = [int](($fd.datasource -split '__')[0]); type = 'table' }
                result_format = 'json'; result_type = 'full'
                queries = @(@{ columns = @($cols | Where-Object { $_ }); metrics = @($mets | Where-Object { $_ })
                               row_limit = 10; orderby = $orderby; extras = @{ where = $where; having = $having } }) } | ConvertTo-Json -Depth 8
        try { $null = Invoke-RestMethod -Method Post -Uri 'http://127.0.0.1:8088/api/v1/chart/data' -Headers $headers -WebSession $session -ContentType 'application/json' -Body $q }
        catch { $broken += "$($ch_.slice_name): $($_.ErrorDetails.Message)" }
    }
    return $broken
}

function Test-PipelineCounts([object]$c, [object]$expected) {
    # Bronze, Silver and every Gold table against Silver (spark-sql counts from Get-Counts).
    Test-Check 'bronze events' ($c -and $c.bronze -eq $expected.events) "$($c.bronze) (expected $($expected.events))"
    Test-Check 'bronze all parsed' ($c -and $c.unparsed -eq 0) "$($c.unparsed) rows with _parse_ok = false"
    Test-Check 'silver + quarantine = distinct events' ($c -and ($c.silver + $c.quarantine) -eq $expected.distinct_ids) `
        "silver=$($c.silver) quarantine=$($c.quarantine) (expected $($expected.distinct_ids))"
    Test-Check 'silver ids unique' ($c -and $c.silver_ids -eq $c.silver) "$($c.silver_ids) distinct of $($c.silver)"
    Test-Check 'silver no unknown codes' ($c -and $c.unknown -eq 0) "$($c.unknown) rows flagged unknown_*"
    Test-Check 'gold G1 = all silver events (update mode)' ($c -and $c.g1 -eq $c.silver) `
        "$($c.g1) events in gold.events_15m incl. windows still open (silver $($c.silver))"
    Test-Check 'gold G1 final windows = silver in closed windows' ($c -and $c.closed -gt 0 -and $c.g1_final -eq $c.closed) `
        "$($c.g1_final) events in closed windows (expected $($c.closed))"
    Test-Check 'gold G1 one row per key (MERGE)' ($c -and $c.g1_dupes -eq 0) "duplicates: $($c.g1_dupes)"
    Test-Check 'gold G1 quad columns add up' ($c -and $c.g1_quads -eq $c.g1) "$($c.g1_quads) = $($c.g1)"
    Test-Check 'gold G6 valid rows' ($c -and $c.g6_valid -eq $c.closed) "$($c.g6_valid) (expected $($c.closed))"
    Test-Check 'gold G2 hour windows = silver' ($c -and $c.closed_hours -gt 0 -and $c.g2_hours -eq $c.closed_hours) `
        "$($c.g2_hours) events in hour-aligned sliding windows (expected $($c.closed_hours) in closed hours)"
    Test-Check 'gold G2 no duplicate rows' ($c -and $c.g2_dupes -eq 0) "duplicates: $($c.g2_dupes)"
    Test-Check 'gold G3 = all silver events' ($c -and $c.g3 -eq $c.silver) "$($c.g3) by event date (silver $($c.silver)); G3 drops nothing"
    Test-Check 'gold G3 one row per key (MERGE)' ($c -and $c.g3_key_diff -eq 0) "rows - distinct (date, country, root) in silver = $($c.g3_key_diff)"
    Test-Check 'gold top countries valid' ($c -and $c.top_bad -eq 0) "duplicate or > 10 positions: $($c.top_bad)"
    Test-Check 'gold G4 no duplicate rows' ($c -and $c.g4_dupes -eq 0) "duplicates: $($c.g4_dupes)"
    Test-Check 'gold G5 = silver cross-border events' ($c -and $c.g5_expected -gt 0 -and $c.g5 -eq $c.g5_expected) `
        "$($c.g5) events in country pairs (expected $($c.g5_expected))"
    Test-Check 'gold G5 one row per key (MERGE)' ($c -and $c.g5_dupes -eq 0) "duplicates: $($c.g5_dupes)"
}

function Test-ServingCopy([object]$c) {
    # ClickHouse (FINAL) = Gold Iceberg. Returns the ClickHouse counts for later comparisons.
    $ch = Wait-ClickHouse $c 60
    Test-Check 'clickhouse G1 = gold iceberg' ($ch -and $ch.g1_rows -eq $c.g1_rows -and $ch.g1 -eq $c.g1) `
        "rows=$($ch.g1_rows) events=$($ch.g1) (iceberg rows=$($c.g1_rows) events=$($c.g1))"
    Test-Check 'clickhouse G6 = gold iceberg' ($ch -and $ch.g6_valid -eq $c.g6_valid) "valid rows=$($ch.g6_valid) (iceberg $($c.g6_valid))"
    Test-Check 'clickhouse dim_country' ($ch -and $ch.dim_country -gt 200) "$($ch.dim_country) countries"
    Test-Check 'clickhouse G2 = gold iceberg' ($ch -and $ch.g2_hours -eq $c.g2_hours) "hour-aligned events=$($ch.g2_hours) (iceberg $($c.g2_hours))"
    Test-Check 'clickhouse G3 = gold iceberg' ($ch -and $ch.g3 -eq $c.g3) "events by event date=$($ch.g3) (iceberg $($c.g3))"
    Test-Check 'clickhouse G5 = gold iceberg' ($ch -and $ch.g5 -eq $c.g5) "events=$($ch.g5) (iceberg $($c.g5))"
    return $ch
}

function Test-Superset([object]$c) {
    # Through http://127.0.0.1:8088 (Compose port, or the Kubernetes port-forward).
    try {
        $deadline = (Get-Date).AddSeconds(180)
        while ((Get-Date) -lt $deadline) {
            try { if ((Invoke-WebRequest -Uri 'http://127.0.0.1:8088/health' -UseBasicParsing -TimeoutSec 5).Content -eq 'OK') { break } } catch { }
            Start-Sleep -Seconds 3
        }
        $login = @{ username = $envVars['SUPERSET_ADMIN_USER']; password = $envVars['SUPERSET_ADMIN_PASSWORD']; provider = 'db' } | ConvertTo-Json
        $token = (Invoke-RestMethod -Method Post -Uri 'http://127.0.0.1:8088/api/v1/security/login' -ContentType 'application/json' -Body $login).access_token
        $h = @{ Authorization = "Bearer $token" }
        $dash = Invoke-RestMethod -Uri 'http://127.0.0.1:8088/api/v1/dashboard/gnip-overview' -Headers $h
        $charts = Invoke-RestMethod -Uri 'http://127.0.0.1:8088/api/v1/dashboard/gnip-overview/charts' -Headers $h
        Test-Check 'superset dashboard imported' ($dash.result.slug -eq 'gnip-overview' -and @($charts.result).Count -eq 13) `
            "$($dash.result.dashboard_title): $(@($charts.result).Count) charts"
        $dbId = (Invoke-RestMethod -Uri 'http://127.0.0.1:8088/api/v1/database/' -Headers $h).result[0].id
        $sqlBody = @{ database_id = $dbId; sql = 'SELECT sum(events) AS n FROM gnip.v_events_15m'; schema = 'gnip'; runAsync = $false } | ConvertTo-Json
        $csrf = (Invoke-RestMethod -Uri 'http://127.0.0.1:8088/api/v1/security/csrf_token/' -Headers $h -SessionVariable ss).result
        $h2 = @{ Authorization = "Bearer $token"; 'X-CSRFToken' = $csrf; Referer = 'http://127.0.0.1:8088/' }
        $res = Invoke-RestMethod -Method Post -Uri 'http://127.0.0.1:8088/api/v1/sqllab/execute/' -Headers $h2 -WebSession $ss -ContentType 'application/json' -Body $sqlBody
        $n = [long]$res.data[0].n
        Test-Check 'superset reads clickhouse' ($n -eq $c.g1) "SQL Lab sum(events) via the read-only user = $n (gold $($c.g1))"
        # Run every dashboard chart's own query (its metrics, columns, filters, ordering) through the
        # chart-data API, as the dashboard would. Catches charts that reference a missing column or use SQL
        # that Superset rejects (e.g. a sub-query in a filter), which a chart count cannot see.
        $broken = @(Get-BrokenCharts @($charts.result) $h2 $ss)
        Test-Check 'superset charts return data' ($broken.Count -eq 0 -and @($charts.result).Count -gt 0) `
            "$(@($charts.result).Count - $broken.Count) of $(@($charts.result).Count) charts OK$(if ($broken) { '; failing: ' + ($broken -join ' | ') })"
        # Analytics dashboard (batch jobs A1, A2): the e2e test never runs them, so its tables are empty here.
        # Its charts must still load (empty result, no error): the "analytics haven't run yet" case.
        $aDash = Invoke-RestMethod -Uri 'http://127.0.0.1:8088/api/v1/dashboard/gnip-analytics' -Headers $h
        $aCharts = Invoke-RestMethod -Uri 'http://127.0.0.1:8088/api/v1/dashboard/gnip-analytics/charts' -Headers $h
        $aBroken = @(Get-BrokenCharts @($aCharts.result) $h2 $ss)
        Test-Check 'superset analytics dashboard loads (analytics not run)' ($aDash.result.slug -eq 'gnip-analytics' -and @($aCharts.result).Count -eq 3 -and $aBroken.Count -eq 0) `
            "$(@($aCharts.result).Count) charts, $(@($aCharts.result).Count - $aBroken.Count) load$(if ($aBroken) { '; failing: ' + ($aBroken -join ' | ') })"
    } catch { Test-Check 'superset' $false $_.Exception.Message }
}

function Test-RefTables {
    $sql = 'SELECT (SELECT count(*) FROM lakehouse.ref.cameo_event_codes), ' +
           '(SELECT count(*) - count(DISTINCT code) FROM lakehouse.ref.cameo_event_codes) + ' +
           '(SELECT count(*) - count(DISTINCT code) FROM lakehouse.ref.cameo_countries) + ' +
           '(SELECT count(*) - count(DISTINCT code) FROM lakehouse.ref.cameo_actor_types) + ' +
           '(SELECT count(*) - count(DISTINCT fips) FROM lakehouse.ref.fips_countries)'
    $ref = Invoke-SparkSql $sql 2
    Test-Check 'ref tables seeded' ($ref -and $ref[0] -gt 0) "cameo_event_codes rows=$(if ($ref) { $ref[0] })"
    Test-Check 'ref keys unique' ($ref -and $ref[1] -eq 0) "duplicate keys=$(if ($ref) { $ref[1] })"
}

function Test-JobsStarted {
    Test-Check 'bronze job started' (Wait-Started 'spark-bronze' 180) 'log shows "started 1 query"'
    Test-Check 'silver job started' (Wait-Started 'spark-silver' 180) 'log shows "started N queries"'
    Test-Check 'gold job started' (Wait-Started 'spark-gold' 240) 'log shows "started N queries"'
}

function Wait-PipelineCounts([object]$expected, [int]$timeout) {
    # Wait until every layer has caught up with the published files; returns the counts (Get-Counts).
    # Each Silver query reads every Bronze row once, so both reach the Kafka event count.
    Wait-LoggedRows 'spark-bronze' 'bronze_events' $expected.events $timeout
    Wait-LoggedRows 'spark-silver' 'silver_events' $expected.events $timeout
    Wait-LoggedRows 'spark-silver' 'silver_events_quarantine' $expected.events $timeout
    Wait-GoldSettled $timeout
    return Wait-Counts { param($x) $x.bronze -ge $expected.events -and ($x.silver + $x.quarantine) -ge $expected.distinct_ids -and $x.closed -gt 0 -and $x.g1 -ge $x.silver -and $x.g1_final -ge $x.closed -and $x.g6_valid -ge $x.closed -and $x.g3 -ge $x.silver -and $x.closed_hours -gt 0 -and $x.g2_hours -ge $x.closed_hours -and $x.g5 -ge $x.g5_expected } $timeout
}

function Test-CatalogTables([string[]]$names) {
    # $names: "<namespace>.<table>" as the catalog lists them
    $need = 'bronze.events', 'silver.events', 'silver.events_quarantine', 'gold.events_15m', 'gold.dyads_daily', 'gold.data_quality_15m', 'ref.cameo_event_codes', 'ref.fips_countries'
    $missing = @($need | Where-Object { $names -notcontains $_ })
    Test-Check 'catalog tables' ($missing.Count -eq 0) "$($names.Count) tables; missing: $($missing -join ', ')"
}

function Test-LakehouseFiles([string[]]$listing) {
    # $listing: one line per object in the gnip-lakehouse bucket, ending with the object's key
    $parquet = @($listing | Where-Object { $_ -match 'warehouse/(bronze|silver)/.*/data/.*\.parquet$' })
    $checkpoints = @($listing | Where-Object { $_ -match 'checkpoints/(bronze_events|silver_events|silver_events_quarantine)/commits/' })
    $state = @($listing | Where-Object { $_ -match 'checkpoints/silver_events/state/' })
    $goldState = @($listing | Where-Object { $_ -match 'checkpoints/gold_events_15m/state/' })
    Test-Check 'minio parquet files' ($parquet.Count -gt 0) "$($parquet.Count) data files under warehouse/bronze and silver"
    Test-Check 'minio checkpoints' ($checkpoints.Count -gt 0) "$($checkpoints.Count) committed micro-batches"
    Test-Check 'silver state store' ($state.Count -gt 0) "$($state.Count) RocksDB state files for deduplication"
    Test-Check 'gold state store' ($goldState.Count -gt 0) "$($goldState.Count) RocksDB state files for open windows"
}

function Test-Unchanged([string]$after, [object]$c, [object]$ch) {
    # After a restart or pod failures: resuming from the checkpoints must not reprocess anything.
    $k = Get-Counts
    Test-Check "no change after $after" ($k -and $k.bronze -eq $c.bronze -and $k.silver -eq $c.silver -and $k.g1 -eq $c.g1 -and $k.g6_valid -eq $c.g6_valid -and $k.g3 -eq $c.g3 -and $k.g3_key_diff -eq 0 -and $k.g2_hours -eq $c.g2_hours -and $k.g5 -eq $c.g5) `
        "bronze=$($k.bronze) silver=$($k.silver) gold_g1=$($k.g1) gold_g6=$($k.g6_valid) gold_g3=$($k.g3)"
    $chK = Get-ClickHouse
    Test-Check "clickhouse unchanged after $after" ($chK -and $chK.g1_rows -eq $ch.g1_rows -and $chK.g1 -eq $ch.g1) "rows=$($chK.g1_rows) events=$($chK.g1)"
}

function Test-Resend([object]$c, [object]$ch, [object]$expected) {
    # After every file was sent a second time: Bronze keeps both copies, everything downstream is unchanged.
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

function Write-Summary([string]$runningNote) {
    Write-Step 'Summary'
    $script:stepWatch = $null   # the summary itself is not timed
    $results | Format-Table -AutoSize | Out-String | Write-Host
    Write-Host 'Time per step:'
    $timings | Format-Table -AutoSize | Out-String | Write-Host
    Write-Host ("Total: {0:hh\:mm\:ss}" -f $runWatch.Elapsed)
    $failed = @($results | Where-Object { $_.Result -eq 'FAIL' }).Count
    if ($failed -eq 0) {
        Write-Host "ALL $($results.Count) CHECKS PASSED. $runningNote" -ForegroundColor Green
        exit 0
    }
    Write-Host "$failed of $($results.Count) CHECKS FAILED" -ForegroundColor Red
    exit 1
}
