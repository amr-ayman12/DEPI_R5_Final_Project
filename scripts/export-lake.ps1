# Copies the Parquet lake (Bronze/Silver/Gold) from the Docker volume to data\lake_export\ on Windows.
. (Join-Path $PSScriptRoot "_common.ps1")
Ensure-DockerEngine
$dest = Join-Path $ProjectRoot "data\lake_export"
if (Test-Path -LiteralPath $dest) { Remove-Item -Recurse -Force -LiteralPath $dest }
New-Item -ItemType Directory -Force $dest | Out-Null
& docker cp "feedback-pipeline-spark-master-1:/opt/lake/." $dest
Write-Ok "exported to $dest"
Invoke-Item $dest
