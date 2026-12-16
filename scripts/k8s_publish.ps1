<#
Publish GDELT files to Kafka on Kubernetes (Minikube profile "gnip") with the producer running IN the
cluster, next to Kafka: no port-forward in the data path (a port-forward died twice under load).

  1. copy the folder onto the Minikube node (a tar stream into the node container; files already
     there are overwritten, so re-running is safe)
  2. run the producer as a Job (deployment/k8s/jobs/producer-job.yaml); its ledger is on the
     ingestion-state volume, so files already published are skipped, and an interrupted run resumes
  3. wait for it and print its summary

  powershell -ExecutionPolicy Bypass -File scripts\k8s_publish.ps1 -SourceDir data\raw -Speed 3600
  powershell -ExecutionPolicy Bypass -File scripts\k8s_publish.ps1 -SourceDir data\raw -Speed 3600 -Force   # re-send
  -LimitBatches N publishes only the first N 15-minute batches (as --limit-batches).
  -JobName X runs as Job X instead of "producer", so it does not replace a publish that is still running.
#>
param(
    [Parameter(Mandatory)][string]$SourceDir,
    [double]$Speed = 0,          # producer --speed (GDELT time multiplier); 0 = unpaced
    [int]$LimitBatches = 0,
    [switch]$Force,              # re-publish files already in the ledger (dedup test)
    [string]$JobName = 'producer',   # another name runs next to a running publish (e.g. a re-send during a live replay)
    [int]$TimeoutSec = 7200
)
$ErrorActionPreference = 'Stop'
Set-Location (Split-Path -Parent $PSScriptRoot)
$ctx = @('--context', 'gnip', '-n', 'gnip')
$source = (Resolve-Path $SourceDir).Path
$nodeDir = '/data/gnip/' + (Split-Path $source -Leaf)   # minikube keeps /data across restarts
$watch = [Diagnostics.Stopwatch]::StartNew()

Write-Host "copying $source -> node gnip:$nodeDir"
cmd /c "docker exec gnip mkdir -p $nodeDir"
if ($LASTEXITCODE -ne 0) { throw 'cannot reach the Minikube node container "gnip" (is the cluster running?)' }
# A tar stream through docker exec, not docker cp: /data is a disk minikube mounts inside the node
# container, which docker cp cannot see. Through cmd: Windows PowerShell 5.1 cannot pipe binary data.
cmd /c "tar -C ""$source"" -cf - . | docker exec -i gnip tar -C $nodeDir -xf -"
if ($LASTEXITCODE -ne 0) { throw 'copy to the node failed' }
$files = (cmd /c "docker exec gnip sh -c ""ls $nodeDir | wc -l""").Trim()
Write-Host "$files files on the node ($('{0:mm\:ss}' -f $watch.Elapsed))"

$args_ = @()
if ($Speed -gt 0) { $args_ += @('--speed', [string]$Speed) }
if ($LimitBatches -gt 0) { $args_ += @('--limit-batches', [string]$LimitBatches) }
if ($Force) { $args_ += '--force' }
$producerArgs = ($args_ | ForEach-Object { "            - `"$_`"" }) -join "`n"
$manifest = (Get-Content deployment/k8s/jobs/producer-job.yaml -Raw).
    Replace('__PRODUCER_ARGS__', $producerArgs).Replace('__NODE_DIR__', $nodeDir).Replace('__JOB_NAME__', $JobName)
$file = Join-Path $env:TEMP "gnip-$JobName.yaml"
[IO.File]::WriteAllText($file, $manifest, (New-Object Text.UTF8Encoding $false))   # no pipe: PS 5.1 re-encodes

& kubectl @ctx delete job $JobName --ignore-not-found | Out-Null
& kubectl --context gnip apply -f $file | Out-Null
if ($LASTEXITCODE -ne 0) { throw 'could not create the producer job' }
Write-Host "producer started ($(if ($Speed -gt 0) { "--speed $Speed" } else { 'unpaced' })$(if ($Force) { ', --force' }))"
$deadline = (Get-Date).AddSeconds($TimeoutSec)
do {
    Start-Sleep 10
    $s = & kubectl @ctx get job $JobName -o 'jsonpath={.status.succeeded}/{.status.failed}'
} while ($s -notmatch '^1/|/1$' -and (Get-Date) -lt $deadline)
& kubectl @ctx logs job/$JobName | Select-String 'done:|ERROR|Error|Traceback' | ForEach-Object { $_.Line }
if ($s -notmatch '^1/') { throw "producer did not succeed (succeeded/failed = '$s'); re-run to resume" }
Write-Host ("published in {0:mm\:ss}" -f $watch.Elapsed) -ForegroundColor Green
