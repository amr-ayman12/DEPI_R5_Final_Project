# Shared helpers for the project scripts (dot-sourced). Windows PowerShell 5.1 compatible.
$ErrorActionPreference = "Stop"
$Global:ProjectRoot = (Resolve-Path (Join-Path $PSScriptRoot "..")).Path
Set-Location -LiteralPath $ProjectRoot

function Write-Step($msg) { Write-Host ""; Write-Host "==> $msg" -ForegroundColor Cyan }
function Write-Ok($msg)   { Write-Host "  [OK]   $msg" -ForegroundColor Green }
function Write-Warn2($msg){ Write-Host "  [WARN] $msg" -ForegroundColor Yellow }
function Write-Bad($msg)  { Write-Host "  [FAIL] $msg" -ForegroundColor Red }

function Get-EnvValue([string]$name, [string]$default) {
    $envFile = Join-Path $ProjectRoot ".env"
    if (Test-Path -LiteralPath $envFile) {
        foreach ($line in Get-Content -LiteralPath $envFile) {
            if ($line -match "^\s*$name\s*=\s*(.*)\s*$") { return $Matches[1].Trim() }
        }
    }
    return $default
}

function Set-EnvValue([string]$name, [string]$value) {
    $envFile = Join-Path $ProjectRoot ".env"
    $lines = @(); if (Test-Path -LiteralPath $envFile) { $lines = @(Get-Content -LiteralPath $envFile) }
    $found = $false
    $lines = $lines | ForEach-Object { if ($_ -match "^\s*$name\s*=") { $found = $true; "$name=$value" } else { $_ } }
    if (-not $found) { $lines += "$name=$value" }
    [IO.File]::WriteAllLines($envFile, [string[]]$lines)
}

function Find-DockerDesktop {
    foreach ($p in @("$env:LOCALAPPDATA\Programs\DockerDesktop\Docker Desktop.exe",
                     "$env:ProgramFiles\Docker\Docker\Docker Desktop.exe")) { if (Test-Path -LiteralPath $p) { return $p } }
    return $null
}

function Test-DockerEngine {
    # PowerShell 5.1 turns native stderr into a terminating error under "Stop"; probe with "Continue".
    $old = $ErrorActionPreference; $ErrorActionPreference = "Continue"
    try { $null = & docker info --format "{{.ServerVersion}}" 2>$null; $ok = ($LASTEXITCODE -eq 0) }
    catch { $ok = $false }
    finally { $ErrorActionPreference = $old }
    return $ok
}

function Ensure-DockerEngine([int]$timeoutSec = 180) {
    if (Test-DockerEngine) { Write-Ok "Docker engine is running"; return }
    $dd = Find-DockerDesktop
    if (-not $dd) { throw "Docker Desktop is not installed (https://www.docker.com/products/docker-desktop/)" }
    Write-Host "  Starting Docker Desktop..."
    Start-Process -FilePath $dd | Out-Null
    $t0 = Get-Date
    while (-not (Test-DockerEngine)) {
        if (((Get-Date) - $t0).TotalSeconds -gt $timeoutSec) { throw "Docker engine did not start within $timeoutSec s" }
        Start-Sleep -Seconds 5
    }
    Write-Ok "Docker engine is running"
}

function Invoke-Compose {
    # docker compose writes progress to stderr; do not treat that as an error
    $old = $ErrorActionPreference; $ErrorActionPreference = "Continue"
    & docker compose @args
    $code = $LASTEXITCODE; $ErrorActionPreference = $old
    if ($code -ne 0) { throw "docker compose $($args -join ' ') failed (exit $code)" }
}

function Wait-Http([string]$url, [int]$timeoutSec = 240) {
    $t0 = Get-Date
    while ($true) {
        try {
            $r = Invoke-WebRequest -Uri $url -UseBasicParsing -TimeoutSec 5
            if ($r.StatusCode -lt 500) { return $true }
        } catch { }
        if (((Get-Date) - $t0).TotalSeconds -gt $timeoutSec) { return $false }
        Start-Sleep -Seconds 3
    }
}

function Get-ProjectUrls {
    [ordered]@{
        "Airflow UI (admin/admin)" = "http://localhost:$(Get-EnvValue 'AIRFLOW_PORT' '8080')"
        "Spark Master UI"          = "http://localhost:$(Get-EnvValue 'SPARK_MASTER_UI_PORT' '8081')"
        "Spark Worker UI"          = "http://localhost:$(Get-EnvValue 'SPARK_WORKER_UI_PORT' '8082')"
        "Mock API Swagger"         = "http://localhost:$(Get-EnvValue 'API_PORT' '8000')/docs"
        "Mock API reviews"         = "http://localhost:$(Get-EnvValue 'API_PORT' '8000')/reviews?page=1&page_size=5"
        "Streamlit dashboard"      = "http://localhost:$(Get-EnvValue 'DASHBOARD_PORT' '8501')"
    }
}
