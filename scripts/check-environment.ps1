# Checks the Windows tools the project needs and writes reports/environment_check.txt
. (Join-Path $PSScriptRoot "_common.ps1")
$ErrorActionPreference = "Continue"
$out = New-Object System.Collections.Generic.List[string]
function Add-Line($s) { $out.Add($s); Write-Host $s }

Add-Line "Environment check - $(Get-Date -Format s)"
$os = Get-CimInstance Win32_OperatingSystem; $cs = Get-CimInstance Win32_ComputerSystem; $cpu = Get-CimInstance Win32_Processor | Select-Object -First 1
Add-Line ("OS: {0} {1}" -f $os.Caption, $os.Version)
Add-Line ("CPU: {0} ({1} cores / {2} threads)" -f $cpu.Name.Trim(), $cpu.NumberOfCores, $cpu.NumberOfLogicalProcessors)
Add-Line ("RAM: {0:N1} GB total, {1:N1} GB free" -f ($cs.TotalPhysicalMemory/1GB), ($os.FreePhysicalMemory/1MB))
$drive = Get-PSDrive -Name ($ProjectRoot.Substring(0,1))
Add-Line ("Disk {0}: {1:N1} GB free" -f $drive.Name, ($drive.Free/1GB))

function Check($name, [scriptblock]$probe, $required) {
    try { $v = & $probe } catch { $v = $null }
    $state = if ($v) { "OK  " } elseif ($required) { "MISSING" } else { "absent (optional)" }
    Add-Line ("[{0}] {1}: {2}" -f $state, $name, $(if ($v) { $v } else { "-" }))
}

Check "Docker CLI" { (& docker --version 2>$null) } $true
Check "Docker Compose" { (& docker compose version 2>$null) } $true
Check "Docker engine" { $v = (& docker info --format "{{.ServerVersion}} | {{.NCPU}} CPUs | {{.MemTotal}} bytes RAM for containers" 2>$null); if ($LASTEXITCODE -eq 0) { $v } } $true
Check "WSL" { ((& wsl --status 2>$null) -join " ") -replace "`0", "" } $true
Check "Git" { (& git --version 2>$null) } $false
Check "Python (host, optional)" { (& python --version 2>&1) } $false
Check "Java (host, optional; Spark runs in Docker)" { ((& java -version 2>&1) | Select-Object -First 1) } $false
Check "Power BI Desktop" { $p = @("${env:ProgramFiles(x86)}\Microsoft Power BI Desktop\bin\PBIDesktop.exe", "$env:ProgramFiles\Microsoft Power BI Desktop\bin\PBIDesktop.exe") | Where-Object { Test-Path $_ } | Select-Object -First 1; if ($p) { "$p ($((Get-Item $p).VersionInfo.ProductVersion))" } } $true
Check "DBeaver Community" { $p = @("$env:ProgramFiles\DBeaver\dbeaver.exe", "$env:LOCALAPPDATA\DBeaver\dbeaver.exe", "$env:LOCALAPPDATA\Programs\DBeaver\dbeaver.exe") | Where-Object { Test-Path $_ } | Select-Object -First 1; $p } $false
Check "VS Code" { $p = "$env:LOCALAPPDATA\Programs\Microsoft VS Code\Code.exe"; if (Test-Path $p) { $p } } $false

Add-Line ""
Add-Line "Port usage (project defaults):"
foreach ($port in 5432, 7077, 8000, 8080, 8081, 8082, 8501) {
    $c = Get-NetTCPConnection -State Listen -LocalPort $port -ErrorAction SilentlyContinue | Select-Object -First 1
    if ($c) {
        $proc = (Get-Process -Id $c.OwningProcess -ErrorAction SilentlyContinue).ProcessName
        Add-Line ("  {0}: in use by {1}" -f $port, $proc)
    } else { Add-Line ("  {0}: free" -f $port) }
}
Add-Line ""
Add-Line "Everything else (Spark 3.5.3, Java 17, Python 3.10, Airflow 2.10.4, PostgreSQL 16, PyTorch, Transformers, FastAPI, Streamlit, JDBC driver) runs inside Docker."
New-Item -ItemType Directory -Force (Join-Path $ProjectRoot "reports") | Out-Null
$out | Set-Content -Encoding utf8 (Join-Path $ProjectRoot "reports\environment_check.txt")
Write-Host "`nSaved reports\environment_check.txt"
