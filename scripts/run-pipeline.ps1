# Triggers the Airflow DAG feedback_etl for one processing date and follows it to the end.
# Usage: powershell -ExecutionPolicy Bypass -File scripts\run-pipeline.ps1 [-Date 2026-11-07] [-WithLLM] [-NoWait]
param(
    [string]$Date = "2026-11-07",
    [switch]$WithLLM,
    [switch]$NoWait,
    [int]$TimeoutMinutes = 240
)
. (Join-Path $PSScriptRoot "_common.ps1")
$ErrorActionPreference = "Continue"
Ensure-DockerEngine

[void][datetime]::ParseExact($Date, "yyyy-MM-dd", $null)
# A unique logical timestamp on the requested day: {{ ds }} stays $Date, and the same date can be re-run.
$logical = "{0}T{1}+00:00" -f $Date, (Get-Date).ToUniversalTime().ToString("HH:mm:ss")
$runId = "manual__{0}__{1}" -f $Date, (Get-Date).ToUniversalTime().ToString("yyyyMMddHHmmss")
$conf = if ($WithLLM) { '{"run_llm": true}' } else { '{"run_llm": false}' }

Write-Step "Triggering feedback_etl (date $Date, run_id $runId)"
& docker compose exec -T airflow-scheduler airflow dags unpause feedback_etl | Out-Null
& docker compose exec -T airflow-scheduler airflow dags trigger feedback_etl -e $logical -r $runId -c $conf
if ($LASTEXITCODE -ne 0) { Write-Bad "trigger failed"; exit 1 }
Write-Host "  Follow it in the Airflow UI: http://localhost:$(Get-EnvValue 'AIRFLOW_PORT' '8080')/dags/feedback_etl/grid"
if ($NoWait) { exit 0 }

$t0 = Get-Date; $last = ""
while ($true) {
    Start-Sleep -Seconds 15
    $states = & docker compose exec -T airflow-scheduler airflow tasks states-for-dag-run feedback_etl $runId -o plain 2>$null
    $summary = ($states | Where-Object { $_ -match "feedback_etl" } | ForEach-Object {
        $c = ($_ -split "\s+") | Where-Object { $_ }
        "{0}={1}" -f $c[2], $c[5]
    }) -join "  "
    if ($summary -ne $last) { Write-Host ("[{0:HH:mm:ss}] {1}" -f (Get-Date), $summary); $last = $summary }
    $runState = (& docker compose exec -T airflow-scheduler airflow dags list-runs -d feedback_etl -o plain 2>$null |
                 Where-Object { $_ -match [regex]::Escape($runId) }) -split "\s+" | Where-Object { $_ } | Select-Object -Index 2
    if ($runState -in @("success", "failed")) { break }
    if (((Get-Date) - $t0).TotalMinutes -gt $TimeoutMinutes) { Write-Bad "timeout"; exit 1 }
}
$mins = [math]::Round(((Get-Date) - $t0).TotalMinutes, 1)
if ($runState -eq "success") { Write-Host "`nDAG run $runId finished: SUCCESS in ~$mins min" -ForegroundColor Green; exit 0 }
Write-Host "`nDAG run $runId finished: FAILED after ~$mins min - open the Airflow UI to read the task log." -ForegroundColor Red
exit 1
