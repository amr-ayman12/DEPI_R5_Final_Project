# Runs the automated tests inside the containers and saves the output under reports\tests\
#   unit + Spark tests ...... spark-master container (PySpark 3.5.3, PyTorch, Transformers)
#   DAG + live integration .. airflow-scheduler container (Airflow 2.10.4, psycopg2)
# Usage: powershell -ExecutionPolicy Bypass -File scripts\test.ps1 [-UnitOnly]
param([switch]$UnitOnly)
. (Join-Path $PSScriptRoot "_common.ps1")
$ErrorActionPreference = "Continue"
Ensure-DockerEngine
New-Item -ItemType Directory -Force (Join-Path $ProjectRoot "reports\tests") | Out-Null
$failed = 0

Write-Step "Unit / Spark tests (spark-master)"
$cmd = 'cd /opt/project && export PYTHONPATH=/opt/project:/opt/project/jobs:/opt/spark/python:$(echo /opt/spark/python/lib/py4j-*.zip) && python3 -m pytest tests --ignore=tests/integration -p no:cacheprovider -q -rs --junitxml=reports/tests/unit-junit.xml'
& docker compose exec -T spark-master bash -c $cmd 2>&1 | Tee-Object -FilePath (Join-Path $ProjectRoot "reports\tests\unit-tests.txt")
if ($LASTEXITCODE -ne 0) { $failed++ }

if (-not $UnitOnly) {
    Write-Step "DAG + live integration tests (airflow-scheduler)"
    $cmd = 'cd /opt/project && python -m pytest tests/test_dag.py tests/integration -p no:cacheprovider -q -rs --junitxml=reports/tests/integration-junit.xml'
    & docker compose exec -T airflow-scheduler bash -c $cmd 2>&1 | Tee-Object -FilePath (Join-Path $ProjectRoot "reports\tests\integration-tests.txt")
    if ($LASTEXITCODE -ne 0) { $failed++ }
}

if ($failed) { Write-Host "`nSome test suites FAILED - see reports\tests\" -ForegroundColor Red; exit 1 }
Write-Host "`nAll test suites passed - outputs in reports\tests\" -ForegroundColor Green
