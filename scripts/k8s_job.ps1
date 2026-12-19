<#
Run a Spark batch job on Kubernetes (Minikube profile "gnip") and wait for it: the Kubernetes
equivalent of `docker compose run --rm spark-analytics a1|a2` and `spark-serving-reload`.

  powershell -ExecutionPolicy Bypass -File scripts\k8s_job.ps1 a1               # A1 join / pivot / plan study
  powershell -ExecutionPolicy Bypass -File scripts\k8s_job.ps1 a2               # A2 MLlib conflict classifier
  powershell -ExecutionPolicy Bypass -File scripts\k8s_job.ps1 serving-reload   # copy Gold Iceberg -> ClickHouse
  powershell -ExecutionPolicy Bypass -File scripts\k8s_job.ps1 gold-replay      # reprocessing (Kappa rule 4)

gold-replay runs the Gold job again from the START of Silver, with its own checkpoints
(checkpoints-replay/), into NEW tables (lakehouse.gold_v2), without ClickHouse, and exits when it has
caught up (--available-now). The live Gold keeps running: compare the two, then switch.
scripts/k8s_replay.ps1 wraps it: removes the previous replay, runs it, compares.

A1 and A2 pause the streaming jobs while they run (scale to 0, then back to 1), as with Compose: clean
timings, and their memory is free for the analytics executors. Nothing is lost: Kafka keeps the data
and the streaming jobs resume from their checkpoints. -KeepStreaming leaves them running.
The Job is created from deployment/k8s/jobs/spark-batch-job.yaml; its driver log is printed.
#>
param(
    [Parameter(Mandatory)][ValidateSet('a1', 'a2', 'serving-reload', 'gold-replay')][string]$Job,
    [switch]$KeepStreaming,
    [int]$TimeoutSec = 3600
)
$ErrorActionPreference = 'Stop'
Set-Location (Split-Path -Parent $PSScriptRoot)
. (Join-Path $PSScriptRoot 'k8s_lib.ps1')
$streaming = @('deployment/spark-bronze', 'deployment/spark-silver', 'deployment/spark-gold')

# job -> program, executors, cores per executor, heap and overhead per executor, driver memory limit,
# pause streaming? (Gold needs more outside the heap and in its driver: report lesson 10)
$spec = @{
    'a1'             = @{ app = @('/opt/app/analytics/run.py', 'a1'); n = 2; cores = 2; mem = '2g'; overhead = '768m'; driver = '2560Mi'; pause = $true }
    'a2'             = @{ app = @('/opt/app/analytics/run.py', 'a2'); n = 2; cores = 2; mem = '2g'; overhead = '768m'; driver = '2560Mi'; pause = $true }
    'serving-reload' = @{ app = @('/opt/app/streaming/jobs/serving_reload.py'); n = 1; cores = 1; mem = '1g'; overhead = '768m'; driver = '2560Mi'; pause = $false }
    'gold-replay'    = @{ app = @('/opt/app/streaming/gold_pipeline.py', '--namespace', 'lakehouse.gold_v2', '--no-serving',
                                  '--available-now', '--checkpoint-root', 's3a://gnip-lakehouse/checkpoints-replay')
                          n = 1; cores = 2; mem = '1g'; overhead = '1536m'; driver = '3Gi'; pause = $false }
}[$Job]
$name = "spark-$Job"

$manifest = New-FromTemplate 'spark-batch-job.yaml' @{
    APP_ARGS = ($spec.app | ForEach-Object { "            - $_" }) -join "`n"
    NAME = $name; EXECUTORS = $spec.n; EXECUTOR_CORES = $spec.cores; EXECUTOR_MEMORY = $spec.mem
    EXECUTOR_OVERHEAD = $spec.overhead; DRIVER_LIMIT = $spec.driver
}

$pause = $spec.pause -and -not $KeepStreaming
if ($pause) {
    Write-Host 'pausing the streaming jobs (Kafka keeps the data; they resume from their checkpoints)'
    & kubectl @kctx scale @streaming --replicas=0 | Out-Null
    # wait until the drivers (and with them their executor pods) are gone; through cmd, because Windows
    # PowerShell 5.1 turns kubectl's stderr into a terminating error under ErrorActionPreference=Stop
    cmd /c "kubectl --context gnip -n gnip wait --for=delete pod -l ""app in (spark-bronze,spark-silver,spark-gold)"" --timeout=180s >nul 2>&1"
}
$watch = [Diagnostics.Stopwatch]::StartNew()
try {
    & kubectl @kctx delete job $name --ignore-not-found | Out-Null
    Submit-Manifest $manifest $name
    Write-Host "job $name started (executors: $($spec.n) x $($spec.cores) cores, $($spec.mem))"
    $ok = Wait-JobDone $name $TimeoutSec
    & kubectl @kctx logs "job/$name" -c driver | Select-String -Pattern ' INFO (a1|a2|gnip|serving)|ERROR|Traceback|Error:' |
        ForEach-Object { $_.Line }
    if (-not $ok) { throw "job $name did not succeed" }
    Write-Host ("job $name succeeded in {0:hh\:mm\:ss}" -f $watch.Elapsed) -ForegroundColor Green
} finally {
    if ($pause) {
        Write-Host 'resuming the streaming jobs'
        & kubectl @kctx scale @streaming --replicas=1 | Out-Null
    }
}
