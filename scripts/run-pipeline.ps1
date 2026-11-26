# Triggers the Airflow DAG feedback_etl for one processing date (Airflow REST API) and follows it.
# Usage: powershell -ExecutionPolicy Bypass -File scripts\run-pipeline.ps1 [-Date 2026-11-07] [-WithLLM] [-NoWait]
param(
    [string]$Date = "2026-11-07",
    [switch]$WithLLM,
    [switch]$NoWait,
    [int]$TimeoutMinutes = 240
)
. (Join-Path $PSScriptRoot "_common.ps1")
Ensure-DockerEngine

[void][datetime]::ParseExact($Date, "yyyy-MM-dd", $null)
$base = "http://localhost:$(Get-EnvValue 'AIRFLOW_PORT' '8080')/api/v1"
$user = Get-EnvValue "AIRFLOW_ADMIN_USER" "admin"; $pass = Get-EnvValue "AIRFLOW_ADMIN_PASSWORD" "admin"
$headers = @{ Authorization = "Basic " + [Convert]::ToBase64String([Text.Encoding]::ASCII.GetBytes("${user}:${pass}")) }
if (-not (Wait-Http "$base/health" 120)) { throw "Airflow is not reachable - run scripts\start.ps1" }

# A unique logical timestamp on the requested day: {{ ds }} stays $Date, so the same date can be re-run.
$now = (Get-Date).ToUniversalTime()
$logical = "{0}T{1}+00:00" -f $Date, $now.ToString("HH:mm:ss")
$runId = "manual__{0}__{1}" -f $Date, $now.ToString("yyyyMMddHHmmss")
$body = @{ dag_run_id = $runId; logical_date = $logical; conf = @{ run_llm = [bool]$WithLLM } } | ConvertTo-Json

Write-Step "Triggering feedback_etl (date $Date, run_id $runId)"
Invoke-RestMethod -Method Patch -Headers $headers -ContentType "application/json" -Uri "$base/dags/feedback_etl" -Body '{"is_paused": false}' | Out-Null
Invoke-RestMethod -Method Post -Headers $headers -ContentType "application/json" -Uri "$base/dags/feedback_etl/dagRuns" -Body $body | Out-Null
Write-Host "  Airflow UI: http://localhost:$(Get-EnvValue 'AIRFLOW_PORT' '8080')/dags/feedback_etl/grid?dag_run_id=$([uri]::EscapeDataString($runId))"
if ($NoWait) { exit 0 }

$t0 = Get-Date; $last = ""; $state = ""
$enc = [uri]::EscapeDataString($runId)
while ($true) {
    Start-Sleep -Seconds 10
    try {
        $tis = (Invoke-RestMethod -Headers $headers -Uri "$base/dags/feedback_etl/dagRuns/$enc/taskInstances?limit=50").task_instances
        $summary = ($tis | Sort-Object { if ($_.start_date) { $_.start_date } else { "9999" } } |
                    ForEach-Object { "{0}={1}" -f $_.task_id, $(if ($_.state) { $_.state } else { "-" }) }) -join "  "
        if ($summary -ne $last) { Write-Host ("[{0:HH:mm:ss}] {1}" -f (Get-Date), $summary); $last = $summary }
        $state = (Invoke-RestMethod -Headers $headers -Uri "$base/dags/feedback_etl/dagRuns/$enc").state
    } catch { Write-Warn2 "Airflow API not answering ($($_.Exception.Message)), retrying" }
    if ($state -in @("success", "failed")) { break }
    if (((Get-Date) - $t0).TotalMinutes -gt $TimeoutMinutes) { Write-Bad "timeout"; exit 1 }
}
$mins = [math]::Round(((Get-Date) - $t0).TotalMinutes, 1)
if ($state -eq "success") { Write-Host "`nDAG run $runId finished: SUCCESS in ~$mins min" -ForegroundColor Green; exit 0 }
$bad = ($tis | Where-Object { $_.state -in @("failed", "upstream_failed") } | ForEach-Object { "$($_.task_id)=$($_.state)" }) -join ", "
Write-Host "`nDAG run $runId finished: FAILED after ~$mins min ($bad) - open the Airflow UI to read the task log." -ForegroundColor Red
exit 1
