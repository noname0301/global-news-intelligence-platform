<#
Deploy GNIP to Kubernetes (Minikube profile "gnip") from the repository, idempotently:

  1. Minikube profile "gnip" running (created on first use: 14 CPUs, 18 GB, Docker runtime; Docker
     Desktop needs ~24 GB, see README)
  2. Images in the cluster: third-party and base images copied from Docker Desktop if missing
     (build them first with `docker compose build`); the Spark app and ingestion images (code baked
     in) always rebuilt
  3. Render deployment/k8s with Kustomize and apply it; the init Jobs are deleted first so they run
     again (they are idempotent, like the Compose init services on every `up`)
  4. Wait in order: storage and catalog -> init Jobs (bucket, ClickHouse schema, Kafka topics)
     -> reference tables -> streaming jobs -> Superset
  5. Port-forwards to localhost (scripts/k8s_ports.ps1)

  powershell -ExecutionPolicy Bypass -File scripts\k8s_up.ps1
  powershell -ExecutionPolicy Bypass -File scripts\k8s_up.ps1 -Reset      # delete all GNIP data first
  powershell -ExecutionPolicy Bypass -File scripts\k8s_up.ps1 -SkipBuild  # manifests only

Then publish data with the producer running in the cluster (scripts/k8s_publish.ps1):
  powershell -ExecutionPolicy Bypass -File scripts\k8s_publish.ps1 -SourceDir data\raw -Speed 3600
#>
param(
    [switch]$Reset,       # delete the gnip namespace (all data: Kafka log, lakehouse, ClickHouse, Superset)
    [switch]$SkipBuild,   # do not rebuild the app images (Spark app, ingestion)
    [int]$TimeoutSec = 900
)
$ErrorActionPreference = 'Stop'
Set-Location (Split-Path -Parent $PSScriptRoot)
$profileName = 'gnip'
$ns = 'gnip'
$watch = [Diagnostics.Stopwatch]::StartNew()

function Write-Step([string]$text) { Write-Host ("`n=== {0}   [t+{1:hh\:mm\:ss}]" -f $text, $watch.Elapsed) -ForegroundColor Cyan }
. (Join-Path $PSScriptRoot 'k8s_lib.ps1')
function kc { & kubectl @kctx @args }
# Windows PowerShell 5.1 turns a native command's stderr into a terminating error under
# ErrorActionPreference=Stop, even with 2>$null: run probes that may fail through cmd instead.
function Test-Native([string]$cmdline) { cmd /c "$cmdline >nul 2>&1"; return ($LASTEXITCODE -eq 0) }

Write-Step '1. Minikube'
$status = cmd /c "minikube -p $profileName status --format {{.Host}} 2>nul"
if ($status -ne 'Running') {
    Invoke-Native 'minikube start' { minikube start -p $profileName --driver=docker --container-runtime=docker --cpus=14 --memory=18g --disk-size=60g }
}
Invoke-Native 'kubectl context' { kubectl config use-context $profileName | Out-Null }

if ($Reset) {
    Write-Step '1b. Reset: delete the gnip namespace and all its data'
    & scripts\k8s_ports.ps1 -Stop
    & kubectl --context $profileName delete namespace $ns --ignore-not-found --wait=true
    # Minikube's storage provisioner keeps each volume in a folder named after its claim
    # (/tmp/hostpath-provisioner/<namespace>/<claim>) and does not reliably delete it: a re-created
    # claim then gets the OLD data back (a "reset" Kafka still held earlier runs' messages). Remove the
    # released volumes and the folder explicitly. The monitoring namespace has its own folder.
    $old = & kubectl --context $profileName get pv -o "jsonpath={range .items[?(@.spec.claimRef.namespace=='$ns')]}{.metadata.name}{' '}{end}"
    if ($old) { & kubectl --context $profileName delete pv @($old.Trim() -split ' ') --wait=false | Out-Null }
    Invoke-Native 'remove old volume data' { minikube -p $profileName ssh -- "sudo rm -rf /tmp/hostpath-provisioner/$ns" }
}

Write-Step '2. Images'
$inCluster = & minikube -p $profileName image ls
$images = @('gnip/spark:3.5.9-iceberg1.10.1', 'gnip/superset:6.1.0', 'confluentinc/cp-kafka:8.4.1',
            'pgsty/silo:RELEASE.2026-10-26T00-00-00Z', 'pgsty/mc:RELEASE.2026-10-26T00-00-00Z',
            'apache/polaris:1.9.1', 'apache/polaris-admin-tool:1.9.1', 'clickhouse/clickhouse-server:26.8.55.16',
            'postgres:17.12-alpine', 'busybox:1.37', 'python:3.12.12-slim')
foreach ($img in $images) {
    if ($inCluster -match [regex]::Escape($img)) {
        # Our own base images are rebuilt under the same tag (docker compose build): reload them when
        # Docker Desktop holds a different build than the cluster. Third-party tags never change.
        # Compared by build time: the two Docker stores report different IDs for the same image.
        if ($img -notlike 'gnip/*') { continue }
        $hostId = cmd /c "docker image inspect --format {{.Created}} $img 2>nul"
        $nodeId = cmd /c "minikube -p $profileName ssh -- docker image inspect --format {{.Created}} $img 2>nul"
        if (-not $hostId -or "$hostId".Trim() -eq "$nodeId".Trim()) { continue }
        Write-Host "reloading $img (rebuilt on Docker Desktop)"
        Invoke-Native "image load $img" { minikube -p $profileName image load --overwrite=true $img }
        continue
    }
    if (Test-Native "docker image inspect $img") {
        Write-Host "loading $img from Docker Desktop"
        Invoke-Native "image load $img" { minikube -p $profileName image load $img }
    } else {
        Write-Host "pulling $img inside the cluster"
        Invoke-Native "image pull $img" { minikube -p $profileName ssh -- docker pull $img }
    }
}
if (-not $SkipBuild) {
    # Build straight into the cluster's Docker daemon (the context honours Dockerfile.dockerignore).
    & minikube -p $profileName docker-env --shell powershell | Invoke-Expression
    try {
        Invoke-Native 'build gnip/spark-app' { docker build -q -f deployment/docker/spark-app/Dockerfile -t gnip/spark-app:dev . }
        Invoke-Native 'build gnip/ingestion' { docker build -q -f deployment/docker/ingestion/Dockerfile -t gnip/ingestion:dev . }
    } finally {
        Remove-Item Env:DOCKER_TLS_VERIFY, Env:DOCKER_HOST, Env:DOCKER_CERT_PATH, Env:MINIKUBE_ACTIVE_DOCKERD -ErrorAction SilentlyContinue
    }
}

Write-Step '3. Apply deployment/k8s (Kustomize)'
Invoke-Native 'namespace' { kubectl --context $profileName apply -f deployment/k8s/namespace.yaml | Out-Null }
kc delete job minio-init clickhouse-init kafka-topics polaris-bootstrap polaris-setup spark-ref-seed --ignore-not-found | Out-Null
$rendered = & kubectl kustomize --load-restrictor LoadRestrictionsNone deployment/k8s
if ($LASTEXITCODE -ne 0) { throw 'kustomize render failed' }
$applied = $rendered | & kubectl --context $profileName apply -f -
if ($LASTEXITCODE -ne 0) { throw 'kubectl apply failed' }
$applied | Where-Object { $_ -notmatch ' unchanged$' }
# Restart the Spark drivers when what they run changed without a change to their pod spec: the image
# (same tag, new content) or the spark-init ConfigMap (fixed name, see kustomization.yaml).
if (-not $SkipBuild -or ($applied -match '^configmap/spark-init configured')) {
    kc rollout restart deployment/spark-bronze deployment/spark-silver deployment/spark-gold | Out-Null
}

Write-Step '4. Wait: storage, the Polaris catalog, ClickHouse and their init jobs'
foreach ($r in 'statefulset/kafka', 'statefulset/minio', 'statefulset/clickhouse', 'statefulset/superset-db', 'statefulset/polaris-db', 'deployment/polaris') {
    Invoke-Native "rollout $r" { kc rollout status $r --timeout "${TimeoutSec}s" }
}
foreach ($j in 'minio-init', 'clickhouse-init', 'polaris-bootstrap', 'polaris-setup') {
    Invoke-Native "job $j" { kc wait --for=condition=complete "job/$j" --timeout "${TimeoutSec}s" }
}

Write-Step '5. Kafka topics (Job in the cluster)'
Invoke-Native 'job kafka-topics' { kc wait --for=condition=complete job/kafka-topics --timeout "${TimeoutSec}s" }
kc logs job/kafka-topics -c topics

Write-Step '6. Reference tables, streaming jobs, Superset'
Invoke-Native 'job spark-ref-seed' { kc wait --for=condition=complete job/spark-ref-seed --timeout "${TimeoutSec}s" }
foreach ($r in 'deployment/spark-bronze', 'deployment/spark-silver', 'deployment/spark-gold', 'deployment/superset', 'deployment/demo-panel') {
    Invoke-Native "rollout $r" { kc rollout status $r --timeout "${TimeoutSec}s" }
}

Write-Step '7. Port-forwards'
& scripts\k8s_ports.ps1
kc get pods -o wide
Write-Host ("`nGNIP is running on Kubernetes ({0:hh\:mm\:ss}). Superset http://127.0.0.1:8088" -f $watch.Elapsed) -ForegroundColor Green
