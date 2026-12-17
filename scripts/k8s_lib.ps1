<#
Helpers shared by the scripts/k8s_*.ps1 scripts (dot-sourced: . (Join-Path $PSScriptRoot 'k8s_lib.ps1')).
They work around Windows PowerShell 5.1: piping a string to a native program re-encodes it, so manifests
go through a UTF-8 file; native stderr can become a terminating error, so exit codes are checked instead.
#>
$kctx = @('--context', 'gnip', '-n', 'gnip')

function Invoke-Native([string]$what, [scriptblock]$cmd) {
    & $cmd
    if ($LASTEXITCODE -ne 0) { throw "$what failed (exit $LASTEXITCODE)" }
}

function Submit-Manifest([string]$yaml, [string]$name) {
    # kubectl apply through a temporary UTF-8 file (no BOM)
    $file = Join-Path $env:TEMP "gnip-$name.yaml"
    [IO.File]::WriteAllText($file, $yaml, (New-Object Text.UTF8Encoding $false))
    & kubectl --context gnip apply -f $file | Out-Null
    $rc = $LASTEXITCODE
    Remove-Item $file -ErrorAction SilentlyContinue
    if ($rc -ne 0) { throw "could not apply $name" }
}

function New-FromTemplate([string]$template, [hashtable]$values) {
    # A template from deployment/k8s/jobs with its placeholders (__NAME__ ...) filled in.
    $text = Get-Content "deployment/k8s/jobs/$template" -Raw
    foreach ($k in $values.Keys) { $text = $text.Replace("__${k}__", [string]$values[$k]) }
    return $text
}

function Wait-JobDone([string]$job, [int]$timeoutSec) {
    # $true when the Job succeeded; $false when it failed or did not finish in time
    $deadline = (Get-Date).AddSeconds($timeoutSec)
    do {
        Start-Sleep 5
        $s = & kubectl @kctx get job $job -o 'jsonpath={.status.succeeded}/{.status.failed}'
    } while ($s -notmatch '^1/|/1$' -and (Get-Date) -lt $deadline)
    return ($s -match '^1/')
}

function Start-SqlPod([string]$name) {
    # A spark-sql client pod (deployment/k8s/jobs/sql-pod.yaml); remove it with kubectl delete pod.
    Submit-Manifest (New-FromTemplate 'sql-pod.yaml' @{ NAME = $name }) $name
    & kubectl @kctx wait --for=condition=Ready "pod/$name" --timeout=180s | Out-Null
}

function Read-EnvFile {
    # .env as a hashtable (KEY=value lines)
    $vars = @{}
    Get-Content '.env' | Where-Object { $_ -match '^\s*([A-Za-z_][A-Za-z0-9_]*)=(.*)$' } | ForEach-Object { $vars[$Matches[1]] = $Matches[2].Trim() }
    return $vars
}

function Invoke-ClickHouse([string]$q) {
    # clickhouse-client in the ClickHouse pod, as the admin user from $envVars (.env)
    & kubectl @kctx exec clickhouse-0 -- clickhouse-client --user $envVars['CLICKHOUSE_ADMIN_USER'] --password $envVars['CLICKHOUSE_ADMIN_PASSWORD'] -q $q 2>$null
}

function Get-JobLog([string]$job) { (& kubectl @kctx logs "deploy/$job" -c driver 2>$null | Out-String) }   # the current driver pod's log

function Invoke-SqlPod([string]$pod, [string]$sql) {
    # spark-sql in local mode inside the client pod; returns its output lines (silent mode: rows only)
    & kubectl @kctx exec $pod -- /opt/spark/bin/spark-sql --master 'local[4]' --driver-memory 3g -S -e $sql 2>$null
}
