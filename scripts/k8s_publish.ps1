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
  -Until 2026-01-10T00:00 publishes only the batches before that time (as --until; the demo's history).
  -JobName X runs as Job X instead of "producer", so it does not replace a publish that is still running.
#>
param(
    [Parameter(Mandatory)][string]$SourceDir,
    [double]$Speed = 0,          # producer --speed (GDELT time multiplier); 0 = unpaced
    [int]$LimitBatches = 0,
    [string]$Until = '',         # publish only batches before this time (UTC), e.g. 2026-01-10T00:00
    [switch]$Force,              # re-publish files already in the ledger (dedup test)
    [string]$JobName = 'producer',   # another name runs next to a running publish (e.g. a re-send during a live replay)
    [int]$TimeoutSec = 7200
)
$ErrorActionPreference = 'Stop'
Set-Location (Split-Path -Parent $PSScriptRoot)
. (Join-Path $PSScriptRoot 'k8s_lib.ps1')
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
Write-Host "$files files on the node ($('{0:hh\:mm\:ss}' -f $watch.Elapsed))"

$args_ = @()
if ($Speed -gt 0) { $args_ += @('--speed', [string]$Speed) }
if ($LimitBatches -gt 0) { $args_ += @('--limit-batches', [string]$LimitBatches) }
if ($Until) { $args_ += @('--until', $Until) }
if ($Force) { $args_ += '--force' }
$manifest = New-FromTemplate 'producer-job.yaml' @{
    PRODUCER_ARGS = ($args_ | ForEach-Object { "            - `"$_`"" }) -join "`n"
    NODE_DIR = $nodeDir; JOB_NAME = $JobName
}

& kubectl @kctx delete job $JobName --ignore-not-found | Out-Null
Submit-Manifest $manifest $JobName
Write-Host "producer started ($(if ($Speed -gt 0) { "--speed $Speed" } else { 'unpaced' })$(if ($Force) { ', --force' }))"
$ok = Wait-JobDone $JobName $TimeoutSec
& kubectl @kctx logs job/$JobName | Select-String 'done:|ERROR|Error|Traceback' | ForEach-Object { $_.Line }
if (-not $ok) { throw 'producer did not succeed; re-run to resume' }
Write-Host ("published in {0:hh\:mm\:ss}" -f $watch.Elapsed) -ForegroundColor Green
