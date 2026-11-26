# Shows the project containers, URL health and the warehouse row counts.
. (Join-Path $PSScriptRoot "_common.ps1")
$ErrorActionPreference = "Continue"
if (-not (Test-DockerEngine)) { Write-Bad "Docker engine is not running (open Docker Desktop or run scripts\start.ps1)"; exit 1 }

Write-Step "Containers"
& docker compose ps --format "table {{.Service}}\t{{.State}}\t{{.Status}}\t{{.Ports}}"

Write-Step "URLs"
$urls = Get-ProjectUrls
foreach ($k in $urls.Keys) {
    try { $code = (Invoke-WebRequest -Uri $urls[$k] -UseBasicParsing -TimeoutSec 5).StatusCode } catch { $code = "down" }
    Write-Host ("  {0,-26} {1,-55} {2}" -f $k, $urls[$k], $code)
}

Write-Step "Warehouse (PostgreSQL feedback db)"
$sql = @"
SELECT 'dw.fact_customer_feedback' t, count(*) FROM dw.fact_customer_feedback UNION ALL
SELECT 'dw.dim_product', count(*) FROM dw.dim_product UNION ALL
SELECT 'dw.dim_category', count(*) FROM dw.dim_category UNION ALL
SELECT 'dw.dim_date', count(*) FROM dw.dim_date UNION ALL
SELECT 'dq.check_results', count(*) FROM dq.check_results UNION ALL
SELECT 'dq.pipeline_runs', count(*) FROM dq.pipeline_runs;
"@
& docker compose exec -T postgres psql -U (Get-EnvValue "POSTGRES_USER" "airflow") -d feedback -c $sql
& docker compose exec -T postgres psql -U (Get-EnvValue "POSTGRES_USER" "airflow") -d feedback -c "SELECT job_name, run_date, status, rows_in, rows_out, round(duration_sec::numeric,1) sec, finished_at FROM dq.pipeline_runs ORDER BY finished_at DESC LIMIT 12;"
