# Refresh docs/data_dictionary.md from the latest passing pipeline run.
# Needs the Databricks CLI with a profile for the workspace and a SQL warehouse id.
#   ./scripts/pull_data_dictionary.ps1 -Profile retail -WarehouseId <id>
param([string]$Profile = "retail", [Parameter(Mandatory)][string]$WarehouseId, [string]$Catalog = "retail")
$body = @{ warehouse_id = $WarehouseId; statement = "SELECT markdown FROM $Catalog.ops.docs_snapshot";
           wait_timeout = "50s"; format = "JSON_ARRAY"; disposition = "INLINE" } | ConvertTo-Json
$tmp = New-TemporaryFile
[IO.File]::WriteAllText($tmp, $body)
$r = databricks api post /api/2.0/sql/statements --json "@$tmp" -p $Profile -o json | ConvertFrom-Json
Remove-Item $tmp
if ($r.status.state -ne "SUCCEEDED") { throw "Query failed: $($r.status.error.message)" }
$md = $r.result.data_array[0][0]
[IO.File]::WriteAllText((Join-Path $PSScriptRoot "..\docs\data_dictionary.md"), $md + "`n")
"docs/data_dictionary.md updated"
