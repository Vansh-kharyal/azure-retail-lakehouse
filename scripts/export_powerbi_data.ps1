# Exports the Gold tables the Power BI report uses to CSV files in powerbi/data.
# Run from the repo root after a pipeline run:  pwsh scripts/export_powerbi_data.ps1
# Needs the Databricks CLI signed in (profile "retail" by default) and a SQL warehouse id.
param(
    [string]$Profile = "retail",
    [string]$WarehouseId = "ed177bcd711b0377",
    [string]$Catalog = "retail",
    [string]$OutDir = "powerbi/data"
)
$ErrorActionPreference = "Stop"
$db = (Get-Command databricks -ErrorAction SilentlyContinue).Source
if (-not $db) { throw "Databricks CLI not found on PATH." }
New-Item -ItemType Directory -Force $OutDir | Out-Null

$exports = [ordered]@{
    "monthly_revenue"     = "SELECT * FROM $Catalog.gold.mart_monthly_revenue ORDER BY month"
    "revenue_forecast"    = "SELECT * FROM $Catalog.gold.mart_revenue_forecast ORDER BY month"
    "cohort_retention"    = "SELECT * FROM $Catalog.gold.mart_cohort_retention ORDER BY cohort_month, months_since_first"
    "customer_rfm"        = "SELECT r.*, c.country, c.cohort_month FROM $Catalog.gold.mart_customer_rfm r JOIN $Catalog.gold.dim_customer c USING (customer_id)"
    "product_performance" = "SELECT * FROM $Catalog.gold.mart_product_performance ORDER BY revenue_rank"
    "sales_daily"         = @"
SELECT CAST(invoice_ts AS DATE) AS sale_date, country, line_type,
       COUNT(DISTINCT invoice) AS invoices,
       COUNT(DISTINCT customer_id) AS customers,
       SUM(quantity) AS units,
       CAST(SUM(line_amount_cad) AS DECIMAL(18,2)) AS amount_cad
FROM $Catalog.gold.fact_sales
GROUP BY 1, 2, 3
ORDER BY 1, 2, 3
"@
    "quality_checks"      = @"
SELECT run_id, ``check`` AS check_name, ``table`` AS table_name, severity, passed, description, observed, expected, date_format(checked_at, "yyyy-MM-dd HH:mm:ss") AS checked_at
FROM $Catalog.ops.dq_results
WHERE run_id = (SELECT max_by(run_id, checked_at) FROM $Catalog.ops.dq_results)
ORDER BY severity, check_name
"@
}

function Invoke-Sql([string]$sql) {
    $body = Join-Path ([IO.Path]::GetTempPath()) "pbi_export_body.json"
    @{ warehouse_id = $WarehouseId; statement = $sql; wait_timeout = "50s"; on_wait_timeout = "CONTINUE";
       format = "JSON_ARRAY"; disposition = "INLINE" } | ConvertTo-Json | Set-Content $body -Encoding utf8
    $r = & $db api post /api/2.0/sql/statements --json "@$body" -p $Profile -o json | ConvertFrom-Json
    while ($r.status.state -in "PENDING", "RUNNING") {
        Start-Sleep 3
        $r = & $db api get "/api/2.0/sql/statements/$($r.statement_id)" -p $Profile -o json | ConvertFrom-Json
    }
    if ($r.status.state -ne "SUCCEEDED") { throw "$($r.status.state): $($r.status.error.message)" }
    $cols = @($r.manifest.schema.columns | ForEach-Object { $_.name })
    $rows = [System.Collections.Generic.List[object]]::new()
    $chunk = $r.result
    while ($true) {
        foreach ($row in @($chunk.data_array)) { if ($null -ne $row) { $rows.Add($row) } }
        if (-not $chunk.next_chunk_internal_link) { break }
        $chunk = & $db api get $chunk.next_chunk_internal_link -p $Profile -o json | ConvertFrom-Json
    }
    return @{ cols = $cols; rows = $rows; total = $r.manifest.total_row_count }
}

function ConvertTo-CsvField($v) {
    if ($null -eq $v) { return "" }
    $s = [string]$v
    if ($s -match '[",\r\n]') { return '"' + $s.Replace('"', '""') + '"' }
    return $s
}

foreach ($name in $exports.Keys) {
    $res = Invoke-Sql $exports[$name]
    $path = Join-Path $OutDir "$name.csv"
    $sb = [System.Text.StringBuilder]::new()
    [void]$sb.AppendLine(($res.cols -join ","))
    foreach ($row in $res.rows) { [void]$sb.AppendLine((($row | ForEach-Object { ConvertTo-CsvField $_ }) -join ",")) }
    [IO.File]::WriteAllText((Resolve-Path -LiteralPath $OutDir).Path + "\$name.csv", $sb.ToString(), [Text.UTF8Encoding]::new($false))
    if ($res.rows.Count -ne [int]$res.total) { throw "$name : got $($res.rows.Count) rows, expected $($res.total)" }
    "{0,-20} {1,7} rows" -f $name, $res.rows.Count
}

