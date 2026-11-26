# Stops ONLY this project's containers. Data (PostgreSQL volume, Parquet files, model) is kept.
. (Join-Path $PSScriptRoot "_common.ps1")
if (-not (Test-DockerEngine)) { Write-Ok "Docker engine is not running - nothing to stop"; exit 0 }
Write-Step "Stopping feedback-pipeline containers (data is kept)"
Invoke-Compose --profile scale --profile llm stop
Write-Ok "stopped. Start again with scripts\start.ps1"
