# Creates the Desktop folder "Customer Feedback Pipeline" with app, control and web shortcuts.
. (Join-Path $PSScriptRoot "_common.ps1")
$desk = [Environment]::GetFolderPath("Desktop")
$dir = Join-Path $desk "Customer Feedback Pipeline"
New-Item -ItemType Directory -Force $dir | Out-Null
$sh = New-Object -ComObject WScript.Shell
$ps = "$env:WINDIR\System32\WindowsPowerShell\v1.0\powershell.exe"
$made = @()

function New-Lnk($name, $target, $arguments = "", $icon = "", $workdir = $ProjectRoot) {
    $l = $sh.CreateShortcut((Join-Path $dir "$name.lnk"))
    $l.TargetPath = $target; $l.Arguments = $arguments; $l.WorkingDirectory = $workdir
    if ($icon) { $l.IconLocation = $icon }
    $l.Save(); $script:made += $name
}
function New-Url($name, $url, $icon = "") {
    $lines = @("[InternetShortcut]", "URL=$url")
    if ($icon) { $lines += @("IconFile=$icon", "IconIndex=0") }
    Set-Content -LiteralPath (Join-Path $dir "$name.url") -Value $lines -Encoding ascii; $script:made += $name
}
function First-Existing([string[]]$paths) { $paths | Where-Object { $_ -and (Test-Path -LiteralPath $_) } | Select-Object -First 1 }

# --- applications (only if installed)
$apps = [ordered]@{
    "Power BI Desktop"  = First-Existing @("${env:ProgramFiles(x86)}\Microsoft Power BI Desktop\bin\PBIDesktop.exe", "$env:ProgramFiles\Microsoft Power BI Desktop\bin\PBIDesktop.exe")
    "Docker Desktop"    = Find-DockerDesktop
    "DBeaver Community" = First-Existing @("$env:ProgramFiles\DBeaver\dbeaver.exe", "$env:LOCALAPPDATA\DBeaver\dbeaver.exe", "$env:LOCALAPPDATA\Programs\DBeaver\dbeaver.exe")
    "Visual Studio Code" = First-Existing @("$env:LOCALAPPDATA\Programs\Microsoft VS Code\Code.exe", "$env:ProgramFiles\Microsoft VS Code\Code.exe")
}
foreach ($k in $apps.Keys) {
    if ($apps[$k]) { $a = if ($k -eq "Visual Studio Code") { "`"$ProjectRoot`"" } else { "" }; New-Lnk $k $apps[$k] $a "$($apps[$k]),0" }
    else { Write-Warn2 "$k not installed - no shortcut" }
}
$exp = "$env:WINDIR\explorer.exe"
New-Lnk "Project Folder" $exp "`"$ProjectRoot`"" "$env:WINDIR\System32\shell32.dll,3"
New-Lnk "Open Project Files" $exp "`"$ProjectRoot`"" "$env:WINDIR\System32\shell32.dll,4"

# --- project controls
$controls = [ordered]@{
    "Start Project" = @("start.ps1", 137); "Stop Project" = @("stop.ps1", 131); "Run ETL Pipeline" = @("run-pipeline.ps1", 176)
    "Project Status" = @("status.ps1", 23); "Run All Tests" = @("test.ps1", 166); "Check Environment" = @("check-environment.ps1", 22)
}
foreach ($k in $controls.Keys) {
    $script = Join-Path $ProjectRoot "scripts\$($controls[$k][0])"
    New-Lnk $k $ps "-NoExit -ExecutionPolicy Bypass -File `"$script`"" "$env:WINDIR\System32\shell32.dll,$($controls[$k][1])"
}
$np = "$env:WINDIR\System32\notepad.exe"
New-Lnk "Open Final Report" $np "`"$(Join-Path $ProjectRoot 'reports\FINAL_REPORT.md')`"" "$env:WINDIR\System32\shell32.dll,70"
New-Lnk "Open README" $np "`"$(Join-Path $ProjectRoot 'README.md')`"" "$env:WINDIR\System32\shell32.dll,70"
$pbi = $apps["Power BI Desktop"]
if ($pbi) {
    $report = Join-Path $ProjectRoot "powerbi\CustomerFeedback.pbix"
    if (-not (Test-Path -LiteralPath $report)) { $report = Join-Path $ProjectRoot "powerbi\CustomerFeedback.pbip" }
    New-Lnk "Open Power BI Report" $pbi "`"$report`"" "$pbi,0"
}

# --- web interfaces (actual ports from .env)
$edge = First-Existing @("${env:ProgramFiles(x86)}\Microsoft\Edge\Application\msedge.exe")
$urls = [ordered]@{
    "Apache Airflow Dashboard"     = "http://localhost:$(Get-EnvValue 'AIRFLOW_PORT' '8080')"
    "Apache Spark Master UI"       = "http://localhost:$(Get-EnvValue 'SPARK_MASTER_UI_PORT' '8081')"
    "Apache Spark Worker UI"       = "http://localhost:$(Get-EnvValue 'SPARK_WORKER_UI_PORT' '8082')"
    "FastAPI Swagger Docs"         = "http://localhost:$(Get-EnvValue 'API_PORT' '8000')/docs"
    "Mock Customer Feedback API"   = "http://localhost:$(Get-EnvValue 'API_PORT' '8000')/reviews?page=1&page_size=5"
    "Streamlit Analytics Dashboard" = "http://localhost:$(Get-EnvValue 'DASHBOARD_PORT' '8501')"
}
foreach ($k in $urls.Keys) { New-Url $k $urls[$k] $(if ($edge) { $edge } else { "" }) }

Write-Ok ("{0} shortcuts in {1}" -f $made.Count, $dir)
$made | ForEach-Object { "  - $_" }
