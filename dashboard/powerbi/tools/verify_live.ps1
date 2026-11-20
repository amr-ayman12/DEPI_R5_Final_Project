param([string]$OutputFolder = (Join-Path $PSScriptRoot '..\validation'))
$ErrorActionPreference = 'Stop'
$null = [System.Reflection.Assembly]::LoadFrom('C:\Program Files\Microsoft Power BI Desktop\bin\Microsoft.PowerBI.AdomdClient.dll')
$biLocalAppData = Join-Path ([Environment]::GetFolderPath('UserProfile')) 'AppData\Local'
$biPortFiles = @(Get-ChildItem -LiteralPath "$biLocalAppData\Microsoft\Power BI Desktop\AnalysisServicesWorkspaces" -Filter msmdsrv.port.txt -Recurse)
if ($biPortFiles.Count -ne 1) { throw 'Expected exactly one running Power BI model for verification.' }
$biPort = [System.IO.File]::ReadAllText($biPortFiles[0].FullName, [System.Text.Encoding]::Unicode).Trim([char]0).Trim()
$biConnection = [Microsoft.AnalysisServices.AdomdClient.AdomdConnection]::new("Data Source=localhost:$biPort")
$biConnection.Open()
try {
    $biCatalogs = $biConnection.GetSchemaDataSet('DBSCHEMA_CATALOGS', $null)
    $biCatalog = [string]$biCatalogs.Tables[0].Rows[0]['CATALOG_NAME']
    $biConnection.ChangeDatabase($biCatalog)
    function Invoke-BIQuery([string]$Dax) {
        $biCommand = $biConnection.CreateCommand()
        $biCommand.CommandText = $Dax
        $biReader = $biCommand.ExecuteReader()
        try {
            $biRows = [System.Collections.Generic.List[object]]::new()
            while ($biReader.Read()) {
                $biRecord = [ordered]@{}
                for ($i=0; $i -lt $biReader.FieldCount; $i++) {
                    $biRecord[$biReader.GetName($i)] = if ($biReader.IsDBNull($i)) { $null } else { $biReader.GetValue($i) }
                }
                $biRows.Add([pscustomobject]$biRecord)
            }
            return $biRows.ToArray()
        } finally { $biReader.Close(); $biCommand.Dispose() }
    }
    $biMetrics = @(Invoke-BIQuery 'EVALUATE ROW("Reviews", [Reviews], "AverageRating", [Average Rating], "Products", [Reviewed Products], "VerifiedShare", [Verified Share], "FavorableShare", [Favorable Share], "Scored", [Scored Reviews], "Pending", [Pending Reviews], "Failed", [Failed Reviews], "Coverage", [Model Coverage], "PositiveShare", [Positive Share], "Confidence", [Average Confidence], "Raw", [Raw Records], "Accepted", [Accepted Records], "Rejected", [Rejected Records], "Duplicates", [Duplicate Records], "Delta", [Reconciliation Delta], "PassedChecks", [Passed Checks], "FailedChecks", [Failed Checks], "Mode", [Dataset Mode])')
    $biMetrics | ConvertTo-Json -Depth 5 | Set-Content -LiteralPath (Join-Path $OutputFolder 'live_metrics.json') -Encoding utf8
    @(Invoke-BIQuery 'EVALUATE SUMMARIZECOLUMNS(Dates[Year], "Reviews", [Reviews], "AverageRating", [Average Rating]) ORDER BY Dates[Year]') | ConvertTo-Json -Depth 5 | Set-Content -LiteralPath (Join-Path $OutputFolder 'live_years.json') -Encoding utf8
    @(Invoke-BIQuery 'EVALUATE SUMMARIZECOLUMNS(Products[Publisher], "Reviews", [Reviews], "AverageRating", [Average Rating]) ORDER BY Products[Publisher]') | ConvertTo-Json -Depth 5 | Set-Content -LiteralPath (Join-Path $OutputFolder 'live_publishers.json') -Encoding utf8
    @(Invoke-BIQuery 'EVALUATE SUMMARIZECOLUMNS(Dates[Year], Products[Publisher], "Reviews", [Reviews], "AverageRating", [Average Rating])') | ConvertTo-Json -Depth 5 | Set-Content -LiteralPath (Join-Path $OutputFolder 'live_year_publishers.json') -Encoding utf8
    $biMetrics | ConvertTo-Json -Depth 5
} finally { $biConnection.Close(); $biConnection.Dispose() }
