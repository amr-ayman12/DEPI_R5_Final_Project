# One-time (and re-runnable) project setup:
#   .env, folders, Docker images, database schema, sentiment model, source database load.
# Usage:  powershell -ExecutionPolicy Bypass -File scripts\setup.ps1 [-DataProfile sample|full] [-SkipBuild]
param(
    [ValidateSet("sample", "full")] [string]$DataProfile = "",
    [switch]$SkipBuild
)
. (Join-Path $PSScriptRoot "_common.ps1")

Write-Step "Docker"
Ensure-DockerEngine

Write-Step "Configuration"
if (-not (Test-Path -LiteralPath (Join-Path $ProjectRoot ".env"))) {
    Copy-Item (Join-Path $ProjectRoot ".env.example") (Join-Path $ProjectRoot ".env")
    Write-Ok "created .env from .env.example"
} else { Write-Ok ".env exists (kept)" }
if (-not $DataProfile) { $DataProfile = Get-EnvValue "DATA_PROFILE" "sample" }
foreach ($d in "data\bronze", "data\silver", "data\gold", "models", "logs", "reports\screenshots", "reports\tests") {
    New-Item -ItemType Directory -Force (Join-Path $ProjectRoot $d) | Out-Null
}

if (-not $SkipBuild) {
    Write-Step "Building Docker images (first time: 10-20 minutes)"
    Invoke-Compose build
}

Write-Step "PostgreSQL + schema"
Invoke-Compose up -d postgres
$t0 = Get-Date
while ((& docker inspect -f "{{.State.Health.Status}}" feedback-pipeline-postgres-1 2>$null) -ne "healthy") {
    if (((Get-Date) - $t0).TotalSeconds -gt 120) { throw "postgres did not become healthy" }
    Start-Sleep 3
}
Invoke-Compose exec -T postgres bash /docker-entrypoint-initdb.d/02_apply_schema.sh
Write-Ok "schema applied (source_db + feedback)"
Invoke-Compose up init-volumes
Write-Ok "shared volumes (lake, models) prepared"

Write-Step "Sentiment model (cardiffnlp/twitter-roberta-base-sentiment-latest)"
# The model lives in the Docker volume "models" (/models/roberta-sentiment), shared by all Spark/Airflow containers.
$old = $ErrorActionPreference; $ErrorActionPreference = "Continue"
& docker compose run --rm --no-deps spark-master test -f /models/roberta-sentiment/config.json 2>$null
$haveModel = ($LASTEXITCODE -eq 0); $ErrorActionPreference = $old
if (-not $haveModel) {
    Write-Host "  downloading the model from huggingface.co (~500 MB, once)..."
    Invoke-Compose run --rm --no-deps -e HF_HUB_OFFLINE=0 spark-master python3 /opt/project/jobs/download_model.py
}
Invoke-Compose run --rm --no-deps spark-master python3 /opt/project/jobs/check_model.py
Write-Ok "model available in Docker volume feedback-pipeline_models (/models/roberta-sentiment)"

Write-Step "Data profile: $DataProfile"
if ($DataProfile -eq "full") {
    Invoke-Compose run --rm --no-deps spark-master python3 /opt/project/data_prep/build_sources.py --limit 0 --out /opt/project/data/sources/full --csv-rows 5000
    Set-EnvValue "CSV_DIR" "/opt/project/data/sources/full/csv"
    Set-EnvValue "API_DATA_FILE" "/opt/project/data/sources/full/api_source.jsonl"
    Set-EnvValue "DB_SOURCE_FILE" "/opt/project/data/sources/full/db_source.jsonl"
} else {
    Set-EnvValue "CSV_DIR" "/opt/project/sample/data/csv"
    Set-EnvValue "API_DATA_FILE" "/opt/project/source_data/api_source.jsonl"
    Set-EnvValue "DB_SOURCE_FILE" "/opt/project/source_data/db_source.jsonl"
}
Set-EnvValue "DATA_PROFILE" $DataProfile
$dbFile = Get-EnvValue "DB_SOURCE_FILE" "/opt/project/source_data/db_source.jsonl"
Invoke-Compose run --rm --no-deps airflow-scheduler python /opt/project/jobs/load_source_db.py --db-file $dbFile --replace
Write-Ok "source_db.source.reviews loaded from $dbFile"

Write-Host ""
Write-Host "Setup finished. Next: scripts\start.ps1" -ForegroundColor Green
