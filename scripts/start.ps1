# Starts every project service and waits until they answer.
# Usage: powershell -ExecutionPolicy Bypass -File scripts\start.ps1 [-ScaleWorkers] [-WithLLM]
param([switch]$ScaleWorkers, [switch]$WithLLM)
. (Join-Path $PSScriptRoot "_common.ps1")

Write-Step "Docker"
Ensure-DockerEngine
if (-not (Test-Path -LiteralPath (Join-Path $ProjectRoot ".env"))) { throw "Run scripts\setup.ps1 first (.env missing)" }

Write-Step "Starting containers (project: feedback-pipeline)"
$profiles = @()
if ($ScaleWorkers) { $profiles += @("--profile", "scale") }
if ($WithLLM) { $profiles += @("--profile", "llm") }
Invoke-Compose @profiles up -d

Write-Step "Waiting for services"
$checks = [ordered]@{
    "Mock API"        = "http://localhost:$(Get-EnvValue 'API_PORT' '8000')/health"
    "Spark Master UI" = "http://localhost:$(Get-EnvValue 'SPARK_MASTER_UI_PORT' '8081')"
    "Spark Worker UI" = "http://localhost:$(Get-EnvValue 'SPARK_WORKER_UI_PORT' '8082')"
    "Airflow"         = "http://localhost:$(Get-EnvValue 'AIRFLOW_PORT' '8080')/health"
    "Dashboard"       = "http://localhost:$(Get-EnvValue 'DASHBOARD_PORT' '8501')/_stcore/health"
}
$allOk = $true
foreach ($k in $checks.Keys) {
    if (Wait-Http $checks[$k] 300) { Write-Ok "$k  $($checks[$k])" } else { Write-Bad "$k did not answer: $($checks[$k])"; $allOk = $false }
}
$pg = & docker exec feedback-pipeline-postgres-1 pg_isready -U (Get-EnvValue "POSTGRES_USER" "airflow") 2>$null
if ($LASTEXITCODE -eq 0) { Write-Ok "PostgreSQL localhost:$(Get-EnvValue 'PG_HOST_PORT' '5432')" } else { Write-Bad "PostgreSQL not ready"; $allOk = $false }

# make sure the DAG is visible and active
$old = $ErrorActionPreference; $ErrorActionPreference = "Continue"
for ($i = 0; $i -lt 20; $i++) {
    $list = & docker compose exec -T airflow-scheduler airflow dags list -o plain 2>$null
    if ($list -match "feedback_etl") { break }
    Start-Sleep 5
}
& docker compose exec -T airflow-scheduler airflow dags unpause feedback_etl 2>$null | Out-Null
$ErrorActionPreference = $old
if ($list -match "feedback_etl") { Write-Ok "DAG feedback_etl loaded and unpaused" } else { Write-Bad "DAG feedback_etl not found"; $allOk = $false }

Write-Step "Local URLs"
$urls = Get-ProjectUrls
foreach ($k in $urls.Keys) { Write-Host ("  {0,-26} {1}" -f $k, $urls[$k]) }
Write-Host ("  {0,-26} {1}" -f "PostgreSQL (Power BI)", "localhost:$(Get-EnvValue 'PG_HOST_PORT' '5432')  db=feedback  user=$(Get-EnvValue 'POSTGRES_USER' 'airflow')")
if (-not $allOk) { Write-Host "`nSome services are not ready yet - run scripts\status.ps1 in a minute." -ForegroundColor Yellow; exit 1 }
Write-Host "`nAll services are up. Run the pipeline with scripts\run-pipeline.ps1" -ForegroundColor Green
