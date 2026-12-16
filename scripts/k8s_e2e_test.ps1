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
$root = Split-Path -Parent $PSScriptRoot
Set-Location $root
$python = Join-Path $root '.venv\Scripts\python.exe'
$env:PYTHONIOENCODING = 'utf-8'
. (Join-Path $PSScriptRoot 'e2e_lib.ps1')   # checks shared with scripts/e2e_test.ps1
$kctx = @('--context', 'gnip', '-n', 'gnip')

function Invoke-Required([string]$what, [scriptblock]$block) {
    & $block
    if ($LASTEXITCODE -ne 0) { Write-Host "ABORT: $what failed (exit $LASTEXITCODE)" -ForegroundColor Red; exit 2 }
}

# ---- how this test reaches the system (the lib calls these) -------------------------------------
function Invoke-SparkSql([string]$sql, [int]$columns) {
    # spark-sql (local mode) in the e2e-sql client pod: its own memory, never a driver's container.
    $out = & kubectl @kctx exec e2e-sql -- /opt/spark/bin/spark-sql --master 'local[4]' --driver-memory 3g -S -e $sql 2>$null
    $pattern = '^' + ((1..$columns | ForEach-Object { '-?\d+' }) -join '\s+') + '$'
    $line = @($out | Where-Object { $_ -match $pattern }) | Select-Object -Last 1
    if (-not $line) { return $null }
    return [long[]]($line -split '\s+')
}

function Invoke-ClickHouse([string]$q) {
    & kubectl @kctx exec clickhouse-0 -- clickhouse-client --user $envVars['CLICKHOUSE_ADMIN_USER'] --password $envVars['CLICKHOUSE_ADMIN_PASSWORD'] -q $q 2>$null
}

# ---- Kubernetes-specific helpers ------------------------------------------------------------------
function Start-SqlClient {
    # An idle pod with the Spark app image, the cluster's spark-defaults.conf and the S3 credentials.
    $conf = & kubectl @kctx get deployment spark-silver -o 'jsonpath={.spec.template.spec.volumes[0].configMap.name}'
    $spec = @"
apiVersion: v1
kind: Pod
metadata: {name: e2e-sql, namespace: gnip, labels: {app: e2e-sql}}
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
    $file = Join-Path $env:TEMP 'gnip-e2e-sql.yaml'
    [IO.File]::WriteAllText($file, $spec, (New-Object Text.UTF8Encoding $false))
    & kubectl --context gnip apply -f $file | Out-Null
    & kubectl @kctx wait --for=condition=Ready pod/e2e-sql --timeout=120s | Out-Null
}

function Get-KafkaCount([string]$topic) {
    # Sum of the end offsets of all partitions (= messages ever written: the topic is never compacted).
    $out = & kubectl @kctx exec kafka-0 -- kafka-get-offsets --bootstrap-server localhost:29092 --topic $topic --time -1 2>$null
    $sum = [long]0
    foreach ($l in @($out)) { if ($l -match ':(\d+)$') { $sum += [long]$Matches[1] } }
    return $sum
}

function Get-DriverLog([string]$job) { (& kubectl @kctx logs "deploy/$job" -c driver 2>$null | Out-String) }

function Get-LoggedRows([string]$job, [string]$query) {
    # Rows a query has read since its driver pod started (ProgressLogger lines "<query> batch=N rows=R").
    $sum = [long]0
    foreach ($m in [regex]::Matches((Get-DriverLog $job), "(?m)\b$query batch=\d+ rows=(\d+)")) { $sum += [long]$m.Groups[1].Value }
    return $sum
}

function Wait-LoggedRows([string]$job, [string]$query, [long]$target, [int]$timeout) {
    $deadline = (Get-Date).AddSeconds($timeout)
    do {
        $n = Get-LoggedRows $job $query
        if ($n -ge $target) { Write-Host "  $query processed $n rows (target $target)"; return $true }
        Start-Sleep -Seconds 5
    } while ((Get-Date) -lt $deadline)
    Write-Host "  $query processed $n rows, target $target not reached in ${timeout}s" -ForegroundColor Yellow
    return $false
}

function Wait-Started([string]$job, [int]$timeout) {
    $deadline = (Get-Date).AddSeconds($timeout)
    while ((Get-Date) -lt $deadline) {
        if ((Get-DriverLog $job) -match 'started \d+ quer(y|ies)') { return $true }
        Start-Sleep -Seconds 5
    }
    return $false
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
if (-not (Test-Path $python)) { Write-Host "ABORT: $python not found" -ForegroundColor Red; exit 2 }
if (-not (Test-Path '.env')) { Write-Host 'ABORT: .env missing' -ForegroundColor Red; exit 2 }
$expected = & $python scripts\e2e_helpers.py expected --source-dir $RawDir | ConvertFrom-Json
Write-Host ("${RawDir}: {0} files -> expect events={1} distinct_ids={2} dlq={3}" -f $expected.files, $expected.events, $expected.distinct_ids, $expected.dlq)
if ($expected.files -eq 0) { Write-Host "ABORT: no GDELT files in $RawDir" -ForegroundColor Red; exit 2 }
$envVars = @{}
Get-Content '.env' | Where-Object { $_ -match '^\s*([A-Za-z_][A-Za-z0-9_]*)=(.*)$' } | ForEach-Object { $envVars[$Matches[1]] = $Matches[2].Trim() }
if (-not $Yes) {
    $answer = Read-Host 'This deletes the gnip namespace on Minikube (Kafka log, lakehouse, ClickHouse, Superset). Continue? [y/N]'
    if ($answer -notmatch '^(y|yes)$') { Write-Host 'Cancelled.'; exit 1 }
}
if ($Quick -and -not $PSBoundParameters.ContainsKey('Speed')) { $Speed = 0 }

Write-Step '1-5. Reset and deploy (scripts/k8s_up.ps1 -Reset): infrastructure, topics, reference tables, jobs'
$upArgs = @('-Reset'); if ($SkipBuild) { $upArgs += '-SkipBuild' }
Invoke-Required 'deploy' { powershell -ExecutionPolicy Bypass -File scripts\k8s_up.ps1 @upArgs }
Start-SqlClient
$refSql = 'SELECT (SELECT count(*) FROM lakehouse.ref.cameo_event_codes), ' +
          '(SELECT count(*) - count(DISTINCT code) FROM lakehouse.ref.cameo_event_codes) + ' +
          '(SELECT count(*) - count(DISTINCT code) FROM lakehouse.ref.cameo_countries) + ' +
          '(SELECT count(*) - count(DISTINCT code) FROM lakehouse.ref.cameo_actor_types) + ' +
          '(SELECT count(*) - count(DISTINCT fips) FROM lakehouse.ref.fips_countries)'
$ref = Invoke-SparkSql $refSql 2
Test-Check 'ref tables seeded' ($ref -and $ref[0] -gt 0) "cameo_event_codes rows=$(if ($ref) { $ref[0] })"
Test-Check 'ref keys unique' ($ref -and $ref[1] -eq 0) "duplicate keys=$(if ($ref) { $ref[1] })"
Test-Check 'bronze job started' (Wait-Started 'spark-bronze' 180) 'log shows "started 1 query"'
Test-Check 'silver job started' (Wait-Started 'spark-silver' 180) 'log shows "started N queries"'
Test-Check 'gold job started' (Wait-Started 'spark-gold' 240) 'log shows "started N queries"'

$pub = @('-SourceDir', $RawDir); if ($Speed -gt 0) { $pub += @('-Speed', $Speed) }
Write-Step "6. Publish $RawDir with the in-cluster producer ($(if ($Speed -gt 0) { "--speed $Speed" } else { 'unpaced' }))"
Invoke-Required 'publish' { powershell -ExecutionPolicy Bypass -File scripts\k8s_publish.ps1 @pub }

Write-Step '7. Kafka counts'
$kafkaEvents = Get-KafkaCount 'gdelt.events.raw'
Test-Check 'kafka events' ($kafkaEvents -eq $expected.events) "$kafkaEvents (expected $($expected.events))"
$kafkaDlq = Get-KafkaCount 'gdelt.dlq'
Test-Check 'kafka dlq' ($kafkaDlq -eq $expected.dlq) "$kafkaDlq (expected $($expected.dlq))"

Write-Step "8-9. Wait for Bronze, Silver and Gold to catch up (timeout ${TimeoutSec}s per layer)"
$null = Wait-LoggedRows 'spark-bronze' 'bronze_events' $expected.events $TimeoutSec
$null = Wait-LoggedRows 'spark-silver' 'silver_events' $expected.events $TimeoutSec
$null = Wait-LoggedRows 'spark-silver' 'silver_events_quarantine' $expected.events $TimeoutSec
Wait-GoldSettled $TimeoutSec
$c = Wait-Counts { param($x) $x.bronze -ge $expected.events -and ($x.silver + $x.quarantine) -ge $expected.distinct_ids -and $x.closed -gt 0 -and $x.g1 -ge $x.silver -and $x.g1_final -ge $x.closed -and $x.g6_valid -ge $x.closed -and $x.g3 -ge $x.silver -and $x.closed_hours -gt 0 -and $x.g2_hours -ge $x.closed_hours -and $x.g5 -ge $x.g5_expected } $TimeoutSec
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
    $out = & kubectl @kctx exec e2e-sql -- /opt/spark/bin/spark-sql --master 'local[1]' -S -e $show 2>$null
    $names = @(); $ns = $null
    foreach ($line in @($out)) {
        if ($line -match '^NS:(\w+)$') { $ns = $Matches[1] } elseif ($ns -and $line -match '^(\w+)$') { $names += "$ns.$($Matches[1])" }
    }
    $need = 'bronze.events', 'silver.events', 'silver.events_quarantine', 'gold.events_15m', 'gold.dyads_daily', 'gold.data_quality_15m', 'ref.cameo_event_codes', 'ref.fips_countries'
    $missing = @($need | Where-Object { $names -notcontains $_ })
    Test-Check 'catalog tables' ($missing.Count -eq 0) "$($names.Count) tables; missing: $($missing -join ', ')"
} catch { Test-Check 'catalog tables' $false $_.Exception.Message }
# MinIO stores each object as a directory named after its key (single-drive layout): `ls -R` prints one
# "<dir>:" header per object (the image has no find or grep, so the filtering happens here).
$listing = @(& kubectl @kctx exec minio-0 -- ls -R /data/gnip-lakehouse 2>$null | Where-Object { $_ -match ':$' })
$parquet = @($listing | Where-Object { $_ -match 'warehouse/(bronze|silver)/.*/data/.*\.parquet:$' })
$checkpoints = @($listing | Where-Object { $_ -match 'checkpoints/(bronze_events|silver_events|silver_events_quarantine)/commits/' })
$state = @($listing | Where-Object { $_ -match 'checkpoints/silver_events/state/' })
$goldState = @($listing | Where-Object { $_ -match 'checkpoints/gold_events_15m/state/' })
Test-Check 'minio parquet files' ($parquet.Count -gt 0) "$($parquet.Count) data files under warehouse/bronze and silver"
Test-Check 'minio checkpoints' ($checkpoints.Count -gt 0) "$($checkpoints.Count) committed micro-batches"
Test-Check 'silver state store' ($state.Count -gt 0) "$($state.Count) RocksDB state files for deduplication"
Test-Check 'gold state store' ($goldState.Count -gt 0) "$($goldState.Count) RocksDB state files for open windows"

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
$k = Get-Counts
Test-Check 'no change after pod failures' ($k -and $k.bronze -eq $c.bronze -and $k.silver -eq $c.silver -and $k.g1 -eq $c.g1 -and $k.g6_valid -eq $c.g6_valid -and $k.g3 -eq $c.g3 -and $k.g3_key_diff -eq 0 -and $k.g2_hours -eq $c.g2_hours -and $k.g5 -eq $c.g5) `
    "bronze=$($k.bronze) silver=$($k.silver) gold_g1=$($k.g1) gold_g6=$($k.g6_valid) gold_g3=$($k.g3)"
$chK = Get-ClickHouse
Test-Check 'clickhouse unchanged after pod failures' ($chK -and $chK.g1_rows -eq $ch.g1_rows -and $chK.g1 -eq $ch.g1) "rows=$($chK.g1_rows) events=$($chK.g1)"

Write-Step '12. Producer re-run: the ledger skips every file'
Invoke-Required 'publish re-run' { powershell -ExecutionPolicy Bypass -File scripts\k8s_publish.ps1 @pub }
$kafka2 = Get-KafkaCount 'gdelt.events.raw'
Test-Check 'ledger prevents re-send' ($kafka2 -eq $expected.events) "kafka events=$kafka2"

Write-Step '13. Re-send everything (--force) while pods are killed: Silver must deduplicate'
# Silver's driver keeps running (its log counts what it read); the Gold driver and the Bronze and
# Silver executors are killed while the re-send is processed.
$silverBase = Get-LoggedRows 'spark-silver' 'silver_events'
$job = Start-Job -ScriptBlock { param($dir, $p) Set-Location $dir; powershell -ExecutionPolicy Bypass -File scripts\k8s_publish.ps1 @p -Force 2>&1 } -ArgumentList $root, $pub
$deadline = (Get-Date).AddSeconds(300)
while ((Get-LoggedRows 'spark-silver' 'silver_events') -le $silverBase -and (Get-Date) -lt $deadline) { Start-Sleep -Seconds 3 }
Remove-Pods @((Get-PodName 'spark-role=executor,spark-app-name=gnip-silver'), (Get-PodName 'spark-role=executor,spark-app-name=gnip-bronze'))
Start-Sleep -Seconds 15
Remove-Pods @((Get-PodName 'app=spark-gold'))
$pubOut = Receive-Job $job -Wait -AutoRemoveJob
$pubOk = [bool]($pubOut | Select-String 'published in')
Test-Check 'producer re-sent everything' $pubOk (($pubOut | Select-String 'done:') -join ' ')
$null = Wait-LoggedRows 'spark-silver' 'silver_events' ($silverBase + $expected.events) $TimeoutSec
$null = Wait-Rollouts 300
Wait-GoldSettled $TimeoutSec
$d = Get-Counts
Test-Check 'bronze keeps duplicates' ($d -and $d.bronze -eq (2 * $expected.events)) "$($d.bronze) (expected $(2 * $expected.events))"
Test-Check 'silver unchanged by re-send' ($d -and $d.silver -eq $c.silver -and $d.silver_ids -eq $d.silver) `
    "silver=$($d.silver) (before $($c.silver)); distinct=$($d.silver_ids)"
Test-Check 'gold unchanged by re-send' ($d -and $d.g1 -eq $c.g1 -and $d.g6_valid -eq $c.g6_valid -and $d.g3 -eq $c.g3 -and $d.g3_key_diff -eq 0 -and $d.g4_dupes -eq 0 -and $d.g2_hours -eq $c.g2_hours -and $d.g2_dupes -eq 0 -and $d.g1_dupes -eq 0 -and $d.g5 -eq $c.g5 -and $d.g5_dupes -eq 0) `
    "gold_g1=$($d.g1) gold_g6=$($d.g6_valid) gold_g3=$($d.g3) (before $($c.g1), $($c.g6_valid), $($c.g3))"
$chD = Get-ClickHouse
Test-Check 'clickhouse unchanged by re-send' ($chD -and $chD.g1_rows -eq $ch.g1_rows -and $chD.g1 -eq $ch.g1 -and $chD.g6_valid -eq $ch.g6_valid -and $chD.g3 -eq $ch.g3) `
    "rows=$($chD.g1_rows) events=$($chD.g1) valid=$($chD.g6_valid)"
$restarts = & kubectl @kctx get pods --no-headers | ForEach-Object { $f = $_ -split '\s+'; if ($f[2] -notin 'Running', 'Completed') { "$($f[0])=$($f[2])" } }
Test-Check 'all pods healthy at the end' (-not $restarts) $(if ($restarts) { $restarts -join ', ' } else { 'every pod Running or Completed' })
}

& kubectl @kctx delete pod e2e-sql --wait=false | Out-Null
Write-Summary 'Cluster left running (Minikube profile gnip). UIs: powershell -ExecutionPolicy Bypass -File scripts\k8s_ports.ps1'
