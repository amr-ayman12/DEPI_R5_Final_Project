# Prints row counts and sample rows of Bronze / Silver / Gold (Spark in the spark-master container).
. (Join-Path $PSScriptRoot "_common.ps1")
$ErrorActionPreference = "Continue"
Ensure-DockerEngine
& docker compose exec -T spark-master bash -c "/opt/spark/bin/spark-submit --master local[2] /opt/project/scripts/lake_peek.py 2>/dev/null"
