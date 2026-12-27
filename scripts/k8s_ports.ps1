<#
Port-forwards from localhost to the GNIP web UIs on Kubernetes (Minikube profile "gnip"), on the same
ports as Docker Compose. Only for the browser: the data path and the e2e checks stay inside the cluster.

  Demo control panel http://127.0.0.1:8090   Superset http://127.0.0.1:8088
  ClickHouse http://127.0.0.1:8123/play       MinIO console http://127.0.0.1:9001
  Spark UIs: Bronze :4041, Silver :4042, Gold :4043
  Grafana http://127.0.0.1:3000, Prometheus http://127.0.0.1:9090 (when monitoring is installed)

Each forward runs as a hidden kubectl process; their PIDs are kept in state/k8s_port_forwards.json.
Re-running the script first stops the previous forwards (a forward dies when its pod restarts),
then checks that each web UI answers. After `minikube -p gnip start`, run it again.

  powershell -ExecutionPolicy Bypass -File scripts\k8s_ports.ps1          # (re)start all
  powershell -ExecutionPolicy Bypass -File scripts\k8s_ports.ps1 -Only superset
  powershell -ExecutionPolicy Bypass -File scripts\k8s_ports.ps1 -Stop
#>
param(
    [switch]$Stop,
    [string[]]$Only = @(),   # names from $forwards below, e.g. -Only superset
    [switch]$NoHealthCheck   # internal: skip the web-UI check (used when restarting one forward)
)
$ErrorActionPreference = 'Stop'
Set-Location (Split-Path -Parent $PSScriptRoot)
$stateFile = 'state/k8s_port_forwards.json'
$ns = 'gnip'

# name -> target and "local:remote" ports
$forwards = [ordered]@{
    panel        = @('svc/demo-panel', '8090:8080')   # demo control panel (deployment/k8s/demo)
    superset     = @('svc/superset', '8088:8088')
    clickhouse   = @('svc/clickhouse', '8123:8123')
    minio        = @('svc/minio', '9001:9001')
    'ui-bronze'  = @('deploy/spark-bronze', '4041:4040')
    'ui-silver'  = @('deploy/spark-silver', '4042:4040')
    'ui-gold'    = @('deploy/spark-gold', '4043:4040')
    # monitoring (scripts/k8s_monitoring.ps1); "namespace:target"
    grafana      = @('monitoring:svc/kps-grafana', '3000:80')
    prometheus   = @('monitoring:svc/kps-prometheus', '9090:9090')
}

function Stop-Forwards([string[]]$names) {
    # Find each forward by its command line, not by the saved PID: when kubectl is a shim (Chocolatey's
    # kubectl.exe), the saved PID is the shim's, which exits while the real kubectl keeps the port.
    # Only kubectl processes running exactly this forward are stopped.
    foreach ($name in $forwards.Keys) {
        if ($names.Count -and $names -notcontains $name) { continue }
        $target, $ports = $forwards[$name]
        $target = $target -replace '^[a-z0-9-]+:', ''
        $procs = @(Get-CimInstance Win32_Process -Filter "name='kubectl.exe'" -ErrorAction SilentlyContinue |
            Where-Object { $_.CommandLine -match 'port-forward' -and $_.CommandLine -match " $([regex]::Escape($target)) $([regex]::Escape($ports))(\s|`"|$)" })
        foreach ($p in $procs) { Stop-Process -Id $p.ProcessId -Force -ErrorAction SilentlyContinue }
        foreach ($p in $procs) { Wait-Process -Id $p.ProcessId -Timeout 10 -ErrorAction SilentlyContinue }   # free the port first
    }
    if (-not (Test-Path $stateFile)) { return }
    $state = Get-Content $stateFile -Raw | ConvertFrom-Json
    $keep = @{}
    foreach ($p in $state.PSObject.Properties) {
        if ($names.Count -eq 0 -or $names -contains $p.Name) {
            # Only a kubectl: Windows reuses process IDs, and an ID saved by an earlier run may now
            # belong to another program (a stopped run once killed the script that called this one).
            $proc = Get-Process -Id $p.Value -ErrorAction SilentlyContinue
            if ($proc -and $proc.ProcessName -eq 'kubectl') {
                Stop-Process -Id $p.Value -Force -ErrorAction SilentlyContinue
                Wait-Process -Id $p.Value -Timeout 10 -ErrorAction SilentlyContinue   # free the port first
            }
        } else { $keep[$p.Name] = $p.Value }
    }
    if ($keep.Count) { $keep | ConvertTo-Json | Set-Content $stateFile } else { Remove-Item $stateFile }
}

Stop-Forwards $Only
if ($Stop) { Write-Host 'port-forwards stopped'; return }

New-Item -ItemType Directory -Force state | Out-Null
$state = @{}
if (Test-Path $stateFile) { (Get-Content $stateFile -Raw | ConvertFrom-Json).PSObject.Properties | ForEach-Object { $state[$_.Name] = $_.Value } }
foreach ($name in $forwards.Keys) {
    if ($Only.Count -and $Only -notcontains $name) { continue }
    $target, $ports = $forwards[$name]
    $targetNs = $ns
    if ($target -match '^([a-z0-9-]+):(.+)$') { $targetNs, $target = $Matches[1], $Matches[2] }
    if ($targetNs -ne $ns -and -not (& kubectl --context gnip get namespace $targetNs --ignore-not-found -o name)) { continue }   # not installed
    $p = Start-Process kubectl -ArgumentList @('--context', 'gnip', '-n', $targetNs, 'port-forward', '--address', '127.0.0.1', $target, $ports) `
        -WindowStyle Hidden -PassThru
    $state[$name] = $p.Id
    Write-Host ("{0,-11} 127.0.0.1:{1}  -> {2}" -f $name, ($ports -split ':')[0], $target)
}
$state | ConvertTo-Json | Set-Content $stateFile

# A forward exits at once if its port is still taken or its pod is not running: check each one listens.
foreach ($name in $forwards.Keys) {
    if ($Only.Count -and $Only -notcontains $name) { continue }
    $port = [int](($forwards[$name][1] -split ':')[0])
    $deadline = (Get-Date).AddSeconds(15)
    while (-not (Get-NetTCPConnection -LocalPort $port -State Listen -ErrorAction SilentlyContinue)) {
        if ((Get-Date) -gt $deadline) { Write-Warning "$name is not listening on 127.0.0.1:$port (pod not running?)"; break }
        Start-Sleep -Milliseconds 300
    }
}

# A new forward can drop its first connection and then exit ("refused to connect" in the browser):
# request each web UI once, and restart a forward that does not answer (twice at most).
$health = @{ panel = 'http://127.0.0.1:8090/healthz'; superset = 'http://127.0.0.1:8088/health'; grafana = 'http://127.0.0.1:3000/api/health'
             prometheus = 'http://127.0.0.1:9090/-/ready'; clickhouse = 'http://127.0.0.1:8123/ping'
             minio = 'http://127.0.0.1:9001/'
             'ui-bronze' = 'http://127.0.0.1:4041/'; 'ui-silver' = 'http://127.0.0.1:4042/'; 'ui-gold' = 'http://127.0.0.1:4043/' }
if (-not $NoHealthCheck) {
    foreach ($name in @($health.Keys)) {
        if (-not $state.ContainsKey($name) -or ($Only.Count -and $Only -notcontains $name)) { continue }
        foreach ($attempt in 1..3) {
            try { $null = Invoke-WebRequest -UseBasicParsing $health[$name] -TimeoutSec 10; break } catch { }
            if ($attempt -eq 3) { Write-Warning "$name does not answer at $($health[$name])"; break }
            & $PSCommandPath -Only $name -NoHealthCheck | Out-Null
        }
    }
}
