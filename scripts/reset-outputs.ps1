# DELETES pipeline OUTPUTS only (Bronze/Silver/Gold Parquet in the lake volume, warehouse
# facts/marts, watermarks, DQ results). Sources, model, Airflow metadata are kept.
# Usage: powershell -ExecutionPolicy Bypass -File scripts\reset-outputs.ps1 -Force
param([switch]$Force)
. (Join-Path $PSScriptRoot "_common.ps1")
if (-not $Force) { Write-Host "This deletes all pipeline outputs. Re-run with -Force to confirm." -ForegroundColor Yellow; exit 1 }
Ensure-DockerEngine
Invoke-Compose exec -T spark-master bash -c "rm -rf /opt/lake/bronze /opt/lake/silver /opt/lake/gold"
$sql = "TRUNCATE dw.fact_customer_feedback, dw.dim_product, dw.dim_date, dw.dim_category, ingest.watermark, dq.check_results, dq.pipeline_runs, mart.summary_product, mart.summary_category, mart.summary_store, mart.summary_date, mart.summary_sentiment, mart.product_kpis, mart.category_kpis, mart.summary_processing, mart.kpi_overview, mart.llm_extraction;"
Invoke-Compose exec -T postgres psql -U (Get-EnvValue "POSTGRES_USER" "airflow") -d feedback -c $sql
Write-Ok "pipeline outputs cleared"
