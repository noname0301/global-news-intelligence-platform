<#
Install or update monitoring on the GNIP Kubernetes cluster (Minikube profile "gnip"), idempotently:

  1. helm (tools/helm/helm.exe, downloaded and checksum-verified on first use)
  2. namespace "monitoring" and two Secrets: Grafana's admin login (GRAFANA_ADMIN_USER/_PASSWORD from
     .env) and the read-only ClickHouse password Grafana uses for the data-quality panel
  3. kube-prometheus-stack: Prometheus (collects) and Grafana (visualises), with kube-state-metrics and node-exporter;
     values in deployment/k8s/monitoring/values.yaml
  4. GNIP's scrape targets and Grafana dashboard (deployment/k8s/monitoring, Kustomize)
  5. port-forwards: Grafana http://127.0.0.1:3000, Prometheus http://127.0.0.1:9090

Deploy GNIP first (scripts/k8s_up.ps1): its drivers and ClickHouse expose the metrics scraped here.
  powershell -ExecutionPolicy Bypass -File scripts\k8s_monitoring.ps1
#>
param([int]$TimeoutMin = 15)
$ErrorActionPreference = 'Stop'
Set-Location (Split-Path -Parent $PSScriptRoot)
$helmVersion = 'v3.16.4'
$chartVersion = '96.3.0'   # kube-prometheus-stack
$helm = 'tools\helm\helm.exe'
function Invoke-Native([string]$what, [scriptblock]$cmd) {
    & $cmd
    if ($LASTEXITCODE -ne 0) { throw "$what failed (exit $LASTEXITCODE)" }
}

Write-Host '=== 1. helm'
if (-not (Test-Path $helm)) {
    New-Item -ItemType Directory -Force tools\helm | Out-Null
    $zip = "tools\helm\helm.zip"; $url = "https://get.helm.sh/helm-$helmVersion-windows-amd64.zip"
    Invoke-WebRequest -UseBasicParsing $url -OutFile $zip
    $want = ((Invoke-WebRequest -UseBasicParsing "$url.sha256sum").Content -split '\s+')[0]
    if ((Get-FileHash $zip -Algorithm SHA256).Hash -ne $want.ToUpper()) { throw 'helm download: checksum mismatch' }
    Expand-Archive $zip -DestinationPath tools\helm\x -Force
    Move-Item tools\helm\x\windows-amd64\helm.exe $helm -Force
    Remove-Item tools\helm\x, $zip -Recurse -Force
}
& $helm version --short

Write-Host '=== 2. Namespace and secrets'
$envVars = @{}
Get-Content .env | Where-Object { $_ -match '^\s*([A-Za-z_][A-Za-z0-9_]*)=(.*)$' } | ForEach-Object { $envVars[$Matches[1]] = $Matches[2].Trim() }
if (-not $envVars['GRAFANA_ADMIN_PASSWORD']) {
    # first install: generate a password and keep it in .env (gitignored), like the other secrets
    $pw = -join ((48..57) + (65..90) + (97..122) | Get-Random -Count 24 | ForEach-Object { [char]$_ })
    Add-Content .env "`n# --- Grafana (monitoring on Kubernetes), added by scripts/k8s_monitoring.ps1`nGRAFANA_ADMIN_USER=admin`nGRAFANA_ADMIN_PASSWORD=$pw"
    $envVars['GRAFANA_ADMIN_USER'] = 'admin'; $envVars['GRAFANA_ADMIN_PASSWORD'] = $pw
    Write-Host 'GRAFANA_ADMIN_USER / GRAFANA_ADMIN_PASSWORD added to .env'
}
& kubectl --context gnip create namespace monitoring --dry-run=client -o yaml | & kubectl --context gnip apply -f - | Out-Null
foreach ($s in @(@{ name = 'grafana-admin'; data = @{ 'admin-user' = $envVars['GRAFANA_ADMIN_USER']; 'admin-password' = $envVars['GRAFANA_ADMIN_PASSWORD'] } },
                 @{ name = 'clickhouse-reader'; data = @{ password = $envVars['CLICKHOUSE_SUPERSET_PASSWORD'] } })) {
    # through a temporary env file: no secret on a command line
    $file = Join-Path $env:TEMP "gnip-$($s.name).env"
    [IO.File]::WriteAllText($file, (($s.data.GetEnumerator() | ForEach-Object { "$($_.Key)=$($_.Value)" }) -join "`n"), (New-Object Text.UTF8Encoding $false))
    try {
        & kubectl --context gnip -n monitoring create secret generic $s.name --from-env-file=$file --dry-run=client -o yaml |
            & kubectl --context gnip apply -f - | Out-Null
    } finally { Remove-Item $file -ErrorAction SilentlyContinue }
}

Write-Host "=== 3. kube-prometheus-stack $chartVersion"
Invoke-Native 'helm repo add' { & $helm repo add prometheus-community https://prometheus-community.github.io/helm-charts --force-update | Out-Null }
Invoke-Native 'helm repo update' { & $helm repo update prometheus-community | Out-Null }
Invoke-Native 'helm install' {
    & $helm upgrade --install kps prometheus-community/kube-prometheus-stack --version $chartVersion `
        --kube-context gnip --namespace monitoring -f deployment/k8s/monitoring/values.yaml --wait --timeout "${TimeoutMin}m"
}

Write-Host '=== 4. GNIP scrape targets and dashboard'
Invoke-Native 'build dashboard' { python deployment/k8s/monitoring/build_dashboard.py }
$rendered = & kubectl kustomize deployment/k8s/monitoring
$rendered | & kubectl --context gnip apply -f -
if ($LASTEXITCODE -ne 0) { throw 'kubectl apply (monitoring) failed' }

Write-Host '=== 5. Port-forwards'
& scripts\k8s_ports.ps1 -Only grafana, prometheus
Write-Host "Grafana http://127.0.0.1:3000 (user $($envVars['GRAFANA_ADMIN_USER']), password GRAFANA_ADMIN_PASSWORD in .env), dashboard 'GNIP pipeline (Kubernetes)'. Prometheus http://127.0.0.1:9090" -ForegroundColor Green
