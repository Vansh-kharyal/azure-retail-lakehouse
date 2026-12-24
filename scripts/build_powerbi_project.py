"""Write the Power BI project (PBIP) for the retail lakehouse report.

By default the report reads the Gold tables and reporting views live from the
Databricks SQL warehouse (Power BI asks for a Microsoft sign-in once), so Refresh
always shows the latest pipeline run. With --source csv it reads the files that
scripts/export_powerbi_data.ps1 writes to powerbi/data instead, for use without
Databricks access.

    python scripts/build_powerbi_project.py
    python scripts/build_powerbi_project.py --source csv [--data-folder C:\\path\\to\\powerbi\\data]

Output: powerbi/RetailLakehouse.pbip plus its .SemanticModel and .Report folders.
Everything is generated, so change this script, not the files it writes.
"""

from __future__ import annotations

import argparse
import hashlib
import json
import shutil
from pathlib import Path

ROOT = Path(__file__).resolve().parents[1]
OUT = ROOT / "powerbi"
NAME = "RetailLakehouse"
THEME = "CY24SU10"
THEME_VERSION = {"visual": "1.8.95", "report": "2.0.95", "page": "1.3.95"}
SCHEMA = "https://developer.microsoft.com/json-schemas/fabric/item/report/definition"
PAGE_W, PAGE_H = 1280, 720
CAD = r"\C\A\D \$#,0"
CADM = r"\C\A\D \$#,0.0"  # big money: cards and charts add the M themselves (auto display units), e.g. CAD $30.2M
PCT = "0.0%"
CUSTOM_THEME = "RetailLakehouseTheme.json"
# Live source: the workspace and SQL warehouse the pipeline publishes to.
DATABRICKS_HOST = "adb-7405610733977217.17.azuredatabricks.net"
DATABRICKS_HTTP_PATH = "/sql/1.0/warehouses/ed177bcd711b0377"
DATABRICKS_CATALOG = "retail"
# Lakehouse object behind each CSV export (same names in both modes).
SOURCE_OBJECTS = {
    "sales_daily.csv": ("gold", "bi_sales_daily"),
    "monthly_revenue.csv": ("gold", "mart_monthly_revenue"),
    "revenue_forecast.csv": ("gold", "mart_revenue_forecast"),
    "customer_rfm.csv": ("gold", "bi_customer_rfm"),
    "cohort_retention.csv": ("gold", "mart_cohort_retention"),
    "product_performance.csv": ("gold", "mart_product_performance"),
    "quality_checks.csv": ("ops", "bi_quality_latest"),
}
SOURCE = "databricks"  # set from --source in main()
CUSTOM_THEME_VERSION = {"visual": "2.1.0", "report": "2.1.0", "page": "2.0.0"}

# Palette: navy for actuals, teal for the second series, greys for context.
NAVY, TEAL, GREY, LIGHT_GREY, ORANGE = "#1B3A5C", "#14A39A", "#8A96A3", "#C5CDD6", "#E07A3F"
INK, MUTED, LINE, CANVAS = "#1F2933", "#52606D", "#E4E7EB", "#F3F5F8"
FOOTER = ("Source: UCI Online Retail II (CC BY 4.0), processed by the Azure Databricks lakehouse. "
          "Amounts in Canadian dollars at Bank of Canada monthly average rates.")


def hex_id(*parts: str) -> str:
    """Stable 20-character id, so regenerating does not churn the diff."""
    return hashlib.sha1("|".join(parts).encode()).hexdigest()[:20]


def write(path: Path, text: str) -> None:
    path.parent.mkdir(parents=True, exist_ok=True)
    path.write_text(text, encoding="utf-8", newline="\n")


def write_json(path: Path, obj: dict) -> None:
    write(path, json.dumps(obj, indent=2, ensure_ascii=False) + "\n")


# --------------------------------------------------------------------------
# Semantic model (TMDL)
# --------------------------------------------------------------------------

# Each table: display name, csv file, columns (display, source, tmdl type, m type, format), measures.
TABLES = [
    {
        "name": "Daily Sales",
        "csv": "sales_daily.csv",
        "description": "Sales lines summed by day, country and line type. Built from gold.fact_sales.",
        "columns": [
            ("Sale Date", "sale_date", "dateTime", "type date", "yyyy-mm-dd"),
            ("Country", "country", "string", "type text", None),
            ("Line Type", "line_type", "string", "type text", None),
            ("Invoices", "invoices", "int64", "Int64.Type", "#,0"),
            ("Customers", "customers", "int64", "Int64.Type", "#,0"),
            ("Units", "units", "int64", "Int64.Type", "#,0"),
            ("Amount CAD", "amount_cad", "decimal", "Currency.Type", CAD),
        ],
        "measures": [
            ("Gross Sales", "CALCULATE ( SUM ( 'Daily Sales'[Amount CAD] ), 'Daily Sales'[Line Type] = \"sale\" )",
             CADM, "Product sales before cancellations, in Canadian dollars."),
            ("Cancellations", "CALCULATE ( SUM ( 'Daily Sales'[Amount CAD] ), 'Daily Sales'[Line Type] = \"cancellation\" )",
             CADM, "Cancelled product sales (negative), in Canadian dollars."),
            ("Net Revenue", "[Gross Sales] + [Cancellations]",
             CADM, "Net product revenue: sales minus cancellations. Fees, postage and manual adjustments are left out."),
            ("Orders", "CALCULATE ( SUM ( 'Daily Sales'[Invoices] ), 'Daily Sales'[Line Type] = \"sale\" )",
             "#,0", "Number of sale invoices."),
            ("Avg Order Value", "DIVIDE ( [Gross Sales], [Orders] )",
             r"\C\A\D \$#,0.00", "Gross sales per sale invoice."),
            ("Cancellation Rate", "DIVIDE ( - [Cancellations], [Gross Sales] )",
             PCT, "Cancelled value as a share of gross sales."),
        ],
    },
    {
        "name": "Monthly Revenue",
        "csv": "monthly_revenue.csv",
        "description": "gold.mart_monthly_revenue: the reconciled monthly totals.",
        "columns": [
            ("Month", "month", "dateTime", "type date", "mmm yyyy"),
            ("Gross Sales CAD", "gross_sales_cad", "decimal", "Currency.Type", CAD),
            ("Cancellations CAD", "cancellations_cad", "decimal", "Currency.Type", CAD),
            ("Other Charges CAD", "other_charges_cad", "decimal", "Currency.Type", CAD),
            ("Net Product Revenue CAD", "net_product_revenue_cad", "decimal", "Currency.Type", CAD),
            ("Monthly Orders", "orders", "int64", "Int64.Type", "#,0"),
            ("Monthly Customers", "customers", "int64", "Int64.Type", "#,0"),
            ("GBP to CAD", "fx_gbp_to_cad", "double", "type number", "0.0000"),
            ("Partial Month", "is_partial_month", "boolean", "type logical", None),
        ],
        "measures": [],
    },
    {
        "name": "Forecast",
        "csv": "revenue_forecast.csv",
        "description": "gold.mart_revenue_forecast: seasonal naive forecast (same month last year) with its backtest.",
        "columns": [
            ("Month", "month", "dateTime", "type date", "mmm yyyy"),
            ("Row Type", "row_type", "string", "type text", None),
            ("Actual CAD", "actual_cad", "double", "type number", CAD),
            ("Forecast CAD", "forecast_cad", "double", "type number", CAD),
            ("Low CAD", "low_cad", "double", "type number", CAD),
            ("High CAD", "high_cad", "double", "type number", CAD),
            ("Error Pct", "error_pct", "double", "type number", PCT),
            ("Model", "model", "string", "type text", None),
            ("Backtest MAPE", "backtest_mape", "double", "type number", PCT),
        ],
        "measures": [
            ("Actual", "SUM ( Forecast[Actual CAD] )", CAD, "Actual net product revenue for backtest months."),
            ("Forecast Value", "SUM ( Forecast[Forecast CAD] )", CAD, "Forecast net product revenue."),
            ("Forecast Low", "SUM ( Forecast[Low CAD] )", CAD, "Forecast minus the backtest error."),
            ("Forecast High", "SUM ( Forecast[High CAD] )", CAD, "Forecast plus the backtest error."),
            ("Next 12 Months Forecast", "CALCULATE ( SUM ( Forecast[Forecast CAD] ), Forecast[Row Type] = \"forecast\" )",
             CADM, "Total forecast for the 12 months after the data ends."),
            ("Backtest Error", "MAX ( Forecast[Backtest MAPE] )", PCT,
             "Mean absolute percentage error when the model predicted months we already had."),
        ],
    },
    {
        "name": "Customers",
        "csv": "customer_rfm.csv",
        "description": "gold.mart_customer_rfm with country and first-purchase month. Guests are not included.",
        "columns": [
            ("Customer ID", "customer_id", "string", "type text", None),
            ("Last Purchase", "last_purchase", "dateTime", "type date", "yyyy-mm-dd"),
            ("Frequency", "frequency", "int64", "Int64.Type", "#,0"),
            ("Monetary CAD", "monetary_cad", "decimal", "Currency.Type", CAD),
            ("Recency Days", "recency_days", "int64", "Int64.Type", "#,0"),
            ("R Score", "r_score", "int64", "Int64.Type", "0"),
            ("F Score", "f_score", "int64", "Int64.Type", "0"),
            ("M Score", "m_score", "int64", "Int64.Type", "0"),
            ("Segment", "segment", "string", "type text", None),
            ("Country", "country", "string", "type text", None),
            ("Cohort Month", "cohort_month", "dateTime", "type date", "mmm yyyy"),
        ],
        "measures": [
            ("Customer Count", "COUNTROWS ( Customers )", "#,0", "Number of registered customers."),
            ("Customer Revenue", "SUM ( Customers[Monetary CAD] )", CADM, "Net spend of these customers."),
            ("Share of Customer Revenue",
             "DIVIDE ( [Customer Revenue], CALCULATE ( [Customer Revenue], ALL ( Customers ) ) )",
             PCT, "Share of all registered-customer revenue."),
        ],
    },
    {
        "name": "Cohort Retention",
        "csv": "cohort_retention.csv",
        "description": "gold.mart_cohort_retention: share of each first-purchase cohort that bought again N months later.",
        "columns": [
            ("Cohort Month", "cohort_month", "dateTime", "type date", "mmm yyyy"),
            ("Months Since First", "months_since_first", "int64", "Int64.Type", "0"),
            ("Returning Customers", "customers", "int64", "Int64.Type", "#,0"),
            ("Cohort Size", "cohort_size", "int64", "Int64.Type", "#,0"),
            ("Retention Rate", "retention_rate", "double", "type number", PCT),
        ],
        "measures": [
            ("Avg Retention", "AVERAGE ( 'Cohort Retention'[Retention Rate] )", PCT,
             "Simple average of the cohorts' retention rates. Use per month since first purchase, as in the line chart."),
            ("Month 1 Retention", "CALCULATE ( [Avg Retention], 'Cohort Retention'[Months Since First] = 1 )", PCT,
             "Share of a new cohort that buys again the month after its first purchase (simple average across cohorts)."),
        ],
    },
    {
        "name": "Products",
        "csv": "product_performance.csv",
        "description": "gold.mart_product_performance: one row per product, ranked by gross sales.",
        "columns": [
            ("Stock Code", "stock_code", "string", "type text", None),
            ("Description", "description", "string", "type text", None),
            ("Units Sold", "units_sold", "int64", "Int64.Type", "#,0"),
            ("Units Cancelled", "units_cancelled", "int64", "Int64.Type", "#,0"),
            ("Gross Sales CAD", "gross_sales_cad", "decimal", "Currency.Type", CAD),
            ("Product Customers", "customers", "int64", "Int64.Type", "#,0"),
            ("Cancel Rate", "cancel_rate", "double", "type number", PCT),
            ("Revenue Rank", "revenue_rank", "int64", "Int64.Type", "0"),
        ],
        "measures": [
            ("Product Count", "COUNTROWS ( Products )", "#,0", "Number of products sold."),
            ("Top 20% Share",
             "VAR CutoffRank = ROUNDUP ( COUNTROWS ( ALL ( Products ) ) * 0.2, 0 )\n"
             "RETURN DIVIDE ( CALCULATE ( SUM ( Products[Gross Sales CAD] ), Products[Revenue Rank] <= CutoffRank, ALL ( Products ) ),"
             " CALCULATE ( SUM ( Products[Gross Sales CAD] ), ALL ( Products ) ) )",
             PCT, "Share of gross sales from the top 20% of products."),
        ],
    },
    {
        "name": "Quality Checks",
        "labels": "CHECK_LABELS",
        "csv": "quality_checks.csv",
        "description": "ops.dq_results for the latest pipeline run.",
        "columns": [
            ("Run ID", "run_id", "string", "type text", None),
            ("Check", "check_name", "string", "type text", None),
            ("Table", "table_name", "string", "type text", None),
            ("Severity", "severity", "string", "type text", None),
            ("Passed", "passed", "boolean", "type logical", None),
            ("Description", "description", "string", "type text", None),
            ("Observed", "observed", "string", "type text", None),
            ("Expected", "expected", "string", "type text", None),
            ("Checked At", "checked_at", "dateTime", "type datetime", "yyyy-mm-dd hh:nn"),
        ],
        # Columns added in Power Query from CHECK_LABELS: (name, TMDL type, format, sort-by column, hidden)
        "derived": [
            ("Area", "string", None, "Area Order", False),
            ("Area Order", "int64", "0", None, True),
            ("What We Checked", "string", None, None, False),
            ("Result", "string", None, None, False),
            ("Status", "string", None, "Status Order", False),
            ("Status Order", "int64", "0", None, True),
        ],
        "measures": [
            ("Checks Run", "COUNTROWS ( 'Quality Checks' ) + 0", "#,0", "Quality checks in the latest run."),
            ("Checks Passed", "CALCULATE ( COUNTROWS ( 'Quality Checks' ), 'Quality Checks'[Passed] = TRUE () ) + 0",
             "#,0", "Checks that passed."),
            ("Warnings", "CALCULATE ( COUNTROWS ( 'Quality Checks' ), 'Quality Checks'[Passed] = FALSE (), 'Quality Checks'[Severity] = \"warn\" ) + 0",
             "#,0", "Failed checks that warn but do not block publishing."),
            ("Blocking Failures", "CALCULATE ( COUNTROWS ( 'Quality Checks' ), 'Quality Checks'[Passed] = FALSE (), 'Quality Checks'[Severity] = \"error\" ) + 0",
             "#,0", "Failed checks that stop publishing. Should always be 0 on a published run."),
            ("Data Status", "IF ( [Blocking Failures] = 0, \"Ready to use\", \"On hold\" )", None,
             "Plain verdict: the pipeline only publishes when every critical check passes."),
            ("Critical Checks Passed",
             "CALCULATE ( COUNTROWS ( 'Quality Checks' ), 'Quality Checks'[Severity] = \"error\", 'Quality Checks'[Passed] = TRUE () ) + 0 & \" of \" & CALCULATE ( COUNTROWS ( 'Quality Checks' ), 'Quality Checks'[Severity] = \"error\" ) + 0",
             None, "Critical (publish-blocking) checks passed, as text such as 20 of 20."),
            ("Items To Review", "[Warnings] + [Blocking Failures]", "#,0", "Checks that did not pass and need a person to look."),
            ("Source Rows Accounted For",
             "VAR RowsSeen = CALCULATE ( MAX ( 'Quality Checks'[Observed] ), 'Quality Checks'[Check] = \"migration:bronze_accounted_for\" )\n"
             "VAR RowsExpected = CALCULATE ( MAX ( 'Quality Checks'[Expected] ), 'Quality Checks'[Check] = \"migration:bronze_accounted_for\" )\n"
             "RETURN DIVIDE ( VALUE ( SUBSTITUTE ( RowsSeen, \",\", \"\" ) ), VALUE ( SUBSTITUTE ( RowsExpected, \",\", \"\" ) ) )",
             "0%", "Share of source rows that ended up in a known place (clean, set aside or duplicate)."),
            ("Passed Checks", "CALCULATE ( COUNTROWS ( 'Quality Checks' ), 'Quality Checks'[Passed] = TRUE () )", "#,0",
             "Passed checks, blank when none (for charts)."),
            ("Checks To Review", "CALCULATE ( COUNTROWS ( 'Quality Checks' ), 'Quality Checks'[Passed] = FALSE () )", "#,0",
             "Checks that did not pass, blank when none (for charts)."),
        ],
    },
]

# Helper measures for top-10 charts, and chart titles written by DAX so they stay
# true when the data refreshes or a slicer changes. Fifth item: display folder.
# Plain-English wording for each check in ops.dq_results, for a non-technical reader.
# check name: (area, area order, what we checked, result when passed, result when not passed)
# {observed} and {expected} are filled in from the run. A check missing here still shows, under "Other checks".
CHECK_LABELS = {
    "migration:source_to_bronze": ("Every row arrived", 1, "All rows in the source files were loaded",
                                   "{observed} of {expected} rows loaded", "Only {observed} of {expected} rows loaded"),
    "migration:bronze_accounted_for": ("Every row arrived", 1, "Every loaded row is accounted for: clean, set aside or duplicate",
                                       "{observed} of {expected} rows accounted for", "{observed} of {expected} rows accounted for"),
    "share:quarantined": ("Every row arrived", 1, "Rows set aside as unreadable stay under 2%",
                          "{observed} set aside", "{observed} set aside, over the 2% limit"),
    "reconcile:row_count": ("Totals add up", 2, "The report has one row per clean sales line",
                            "{observed} rows on both sides", "{observed} rows, expected {expected}"),
    "reconcile:total_amount": ("Totals add up", 2, "Sales total matches the cleaned data to the cent",
                               "£{observed} on both sides", "£{observed}, expected £{expected}"),
    "reconcile:monthly_revenue": ("Totals add up", 2, "Monthly totals add up to the sales total (pounds)",
                                  "£{observed} on both sides", "£{observed}, expected £{expected}"),
    "reconcile:monthly_revenue_cad": ("Totals add up", 2, "Monthly totals add up in Canadian dollars",
                                      "CAD ${observed} on both sides", "CAD ${observed}, expected CAD ${expected}"),
    "not_null:invoice": ("No missing values", 3, "Every sale has an invoice number", "None missing", "{observed} missing"),
    "not_null:invoice_ts": ("No missing values", 3, "Every sale has a date and time", "None missing", "{observed} missing"),
    "not_null:stock_code": ("No missing values", 3, "Every sale has a product code", "None missing", "{observed} missing"),
    "not_null:quantity": ("No missing values", 3, "Every sale has a quantity", "None missing", "{observed} missing"),
    "not_null:unit_price": ("No missing values", 3, "Every sale has a price", "None missing", "{observed} missing"),
    "not_null:country": ("No missing values", 3, "Every sale has a country", "None missing", "{observed} missing"),
    "share:no_customer_id": ("No missing values", 3, "Guest checkouts (no customer ID) stay under 30%",
                             "{observed}", "{observed}, over the 30% limit"),
    "foreign_key:customer_id": ("Links and duplicates", 4, "Every sale links to a known customer", "No broken links", "{observed}"),
    "foreign_key:stock_code": ("Links and duplicates", 4, "Every sale links to a known product", "No broken links", "{observed}"),
    "foreign_key:date_key": ("Links and duplicates", 4, "Every sale links to a known date", "No broken links", "{observed}"),
    "unique:customer_id": ("Links and duplicates", 4, "No customer is listed twice", "No duplicates", "{observed}"),
    "unique:stock_code": ("Links and duplicates", 4, "No product is listed twice", "No duplicates", "{observed}"),
    "unique:date_key": ("Links and duplicates", 4, "No date is listed twice", "No duplicates", "{observed}"),
    "accepted_values:line_type": ("Valid values", 5, "Every line is a sale, cancellation, adjustment or other charge",
                                  "No unknown types", "{observed}"),
    "schema:no_rescued_data": ("Valid values", 5, "Source files still have the agreed columns",
                               "No changes found", "{observed} with unexpected columns"),
    "fx:every_line_has_cad": ("Currency conversion", 6, "Every sale has a pound-to-dollar rate for its month",
                              "All lines converted", "{observed} not converted"),
    "forecast:backtest_error": ("Forecast accuracy", 7, "Forecast error on past months stays under 20%",
                                "{observed} average error", "{observed} average error, over the 20% limit"),
    "outlier:sale_line_over_25k": ("Unusual orders", 8, "Very large single orders (over £25K) are either cancelled or reviewed",
                                   "{observed}", "{observed}. Check the open ones before month-end"),
}


def m_text(v: str) -> str:
    return '"' + v.replace('"', '""') + '"'


def labels_m() -> list[str]:
    rows = ", ".join("{" + ", ".join([m_text(k), m_text(a), str(o), m_text(w), m_text(ok), m_text(bad)]) + "}"
                     for k, (a, o, w, ok, bad) in CHECK_LABELS.items())
    return [
        "    Labels = #table(type table [Key = text, Area = text, #\"Area Order\" = Int64.Type, #\"What We Checked\" = text, "
        "PassText = text, FailText = text], {" + rows + "}),",
        '    Joined = Table.NestedJoin(Typed, {"Check"}, Labels, {"Key"}, "L", JoinKind.LeftOuter),',
        '    Expanded = Table.ExpandTableColumn(Joined, "L", {"Area", "Area Order", "What We Checked", "PassText", "FailText"}),',
        '    Filled = Table.ReplaceValue(Table.ReplaceValue(Expanded, null, "Other checks", Replacer.ReplaceValue, {"Area"}), null, 99, Replacer.ReplaceValue, {"Area Order"}),',
        '    Described = Table.AddColumn(Filled, "What We Checked 2", each if [What We Checked] = null then [Description] else [What We Checked], type text),',
        '    Swapped = Table.RenameColumns(Table.RemoveColumns(Described, {"What We Checked"}), {{"What We Checked 2", "What We Checked"}}),',
        '    WithResult = Table.AddColumn(Swapped, "Result", each Text.Replace(Text.Replace(if [Passed] then (if [PassText] = null then "Passed" else [PassText]) else (if [FailText] = null then [Observed] else [FailText]), "{observed}", [Observed] ?? ""), "{expected}", [Expected] ?? ""), type text),',
        '    WithStatus = Table.AddColumn(WithResult, "Status", each if [Passed] then "✓ Passed" else if [Severity] = "warn" then "⚠ Review" else "✕ Failed", type text),',
        '    WithOrder = Table.AddColumn(WithStatus, "Status Order", each if [Passed] then 3 else if [Severity] = "warn" then 2 else 1, Int64.Type),',
        '    Final = Table.RemoveColumns(WithOrder, {"PassText", "FailText"})',
    ]


EXTRA_MEASURES = {
    "Daily Sales": [
        ("Net Revenue Top 10 Countries",
         r"""IF ( RANKX ( ALLSELECTED ( 'Daily Sales'[Country] ), [Net Revenue] ) <= 10, [Net Revenue] )""",
         CADM, "Net revenue for the 10 biggest countries in the current selection, blank for the rest.", "Helpers"),
        ("Title Peak Month",
         r"""VAR Peak = TOPN ( 1, VALUES ( 'Date'[Month Start] ), [Net Revenue] )
RETURN "Peak month: " & FORMAT ( MAXX ( Peak, 'Date'[Month Start] ), "mmmm yyyy" ) & " at CAD $" & FORMAT ( CALCULATE ( [Net Revenue], Peak ) / 1000000, "0.00" ) & "M" """,
         None, "Chart title naming the best month in the current selection.", "Titles"),
        ("Title Top Country",
         r"""VAR TopOne = TOPN ( 1, ALLSELECTED ( 'Daily Sales'[Country] ), [Net Revenue] )
VAR Share = DIVIDE ( CALCULATE ( [Net Revenue], TopOne ), CALCULATE ( [Net Revenue], ALLSELECTED ( 'Daily Sales'[Country] ) ) )
RETURN MAXX ( TopOne, 'Daily Sales'[Country] ) & " brings " & FORMAT ( Share, "0%" ) & " of net revenue (top 10 countries)" """,
         None, "Chart title with the biggest country's share of net revenue.", "Titles"),
    ],
    "Customers": [
        ("Title Champions",
         r"""VAR Champs = CALCULATE ( [Customer Count], Customers[Segment] = "Champions" )
VAR AllCustomers = CALCULATE ( [Customer Count], ALL ( Customers ) )
VAR RevShare = CALCULATE ( [Share of Customer Revenue], Customers[Segment] = "Champions" )
RETURN "Champions are " & FORMAT ( DIVIDE ( Champs, AllCustomers ), "0%" ) & " of customers but " & FORMAT ( RevShare, "0%" ) & " of revenue" """,
         None, "Chart title comparing Champions' share of customers and revenue.", "Titles"),
        ("Title At Risk",
         r"""FORMAT ( CALCULATE ( [Customer Count], Customers[Segment] = "Lost" ), "#,0" ) & " customers are Lost and " & FORMAT ( CALCULATE ( [Customer Count], Customers[Segment] = "At risk" ), "#,0" ) & " are At risk" """,
         None, "Chart title counting customers who stopped buying.", "Titles"),
    ],
    "Cohort Retention": [
        ("Title Retention",
         r"""FORMAT ( [Month 1 Retention], "0%" ) & " of new customers buy again the next month" """,
         None, "Chart title with month-1 retention.", "Titles"),
    ],
    "Forecast": [
        ("Title Forecast",
         r""""Next 12 months: CAD $" & FORMAT ( [Next 12 Months Forecast] / 1000000, "0.0" ) & "M forecast, with a " & FORMAT ( [Backtest Error], "0.0%" ) & " backtest error band" """,
         None, "Chart title with the forecast total and its error band.", "Titles"),
    ],
    "Products": [
        ("Gross Sales Top 10 Products",
         r"""IF ( MAX ( Products[Revenue Rank] ) <= 10, SUM ( Products[Gross Sales CAD] ) )""",
         CADM, "Gross sales for the 10 best-selling products, blank for the rest.", "Helpers"),
        ("Title Products",
         r""""The top 20% of products make " & FORMAT ( [Top 20% Share], "0%" ) & " of gross sales" """,
         None, "Chart title with the top-20% share.", "Titles"),
    ],
    "Quality Checks": [
        ("Title Quality",
         r"""VAR Items = [Items To Review]
VAR Failed = [Blocking Failures]
RETURN IF ( Failed = 0, "Every critical check passed. ", Failed & IF ( Failed = 1, " critical check failed. ", " critical checks failed. " ) ) & IF ( Items = 0, "Nothing needs review.", Items & IF ( Items = 1, " item needs", " items need" ) & " a look." )""",
         None, "Chart title summarising the latest quality gate in plain words.", "Titles"),
        ("Title Quality Detail",
         r""""What we checked on " & FORMAT ( MAX ( 'Quality Checks'[Checked At] ), "d mmm yyyy, h:mm AM/PM" ) & " UTC" """,
         None, "Table title with the time of the latest run.", "Titles"),
    ],
}
for _t in TABLES:
    _t["measures"] = [m + (None,) if len(m) == 4 else m for m in _t["measures"]] + EXTRA_MEASURES.get(_t["name"], [])


def q(name: str) -> str:
    """Quote a TMDL object name when it needs it."""
    return name if name.replace("_", "").isalnum() else "'" + name.replace("'", "''") + "'"


def m_query(t: dict) -> str:
    renames = ", ".join(f'{{"{src}", "{disp}"}}' for disp, src, *_ in t["columns"])
    types = ", ".join(f'{{"{disp}", {mt}}}' for disp, _src, _tt, mt, _f in t["columns"])
    keep = ", ".join(f'"{src}"' for _disp, src, *_ in t["columns"])
    if SOURCE == "databricks":
        schema, obj = SOURCE_OBJECTS[t["csv"]]
        # Dates and timestamps can arrive with a time zone; keep them in UTC, as the pipeline writes them.
        when = [src for _d, src, _t, mt, _f in t["columns"] if mt in ("type date", "type datetime")]
        utc = ", ".join(f'{{"{src}", each if _ is datetimezone then DateTimeZone.RemoveZone(DateTimeZone.ToUtc(_)) else _}}'
                        for src in when)
        lines = [
            "let",
            "    Source = Databricks.Catalogs(DatabricksHost, DatabricksHttpPath, [Catalog = null, Database = null, EnableAutomaticProxyDiscovery = null]),",
            '    Lakehouse = Source{[Name = CatalogName, Kind = "Database"]}[Data],',
            f'    Data = Lakehouse{{[Name = "{schema}", Kind = "Schema"]}}[Data]{{[Name = "{obj}"]}}[Data],',
            f"    Kept = Table.SelectColumns(Data, {{{keep}}}),",
            f"    Utc = Table.TransformColumns(Kept, {{{utc}}}),",
            f"    Renamed = Table.RenameColumns(Utc, {{{renames}}}),",
        ]
    else:
        lines = [
            "let",
            f'    Source = Csv.Document(File.Contents(DataFolder & "\\{t["csv"]}"), [Delimiter = ",", Encoding = 65001, QuoteStyle = QuoteStyle.Csv]),',
            "    Promoted = Table.PromoteHeaders(Source, [PromoteAllScalars = true]),",
            # Keep only the declared columns, so an extra column in the CSV never loads as untyped text.
            f"    Kept = Table.SelectColumns(Promoted, {{{keep}}}),",
            '    Blanks = Table.TransformColumns(Kept, {}, each if _ = "" then null else _),',
            f"    Renamed = Table.RenameColumns(Blanks, {{{renames}}}),",
        ]
    lines += [
        f'    Typed = Table.TransformColumnTypes(Renamed, {{{types}}}, "en-US")',
        "in",
        "    Typed",
    ]
    if t.get("labels"):
        lines[-3] += ","
        lines[-2:-1] = labels_m() + ["in"]
        lines[-1] = "    Final"
    return "\n".join(lines)


def table_tmdl(t: dict) -> str:
    out = [f"/// {t['description']}", f"table {q(t['name'])}", ""]
    for name, expr, fmt, desc, folder in t["measures"]:
        expr = expr.strip()
        out.append(f"\t/// {desc}")
        if "\n" in expr or expr.startswith('"'):
            out.append(f"\tmeasure {q(name)} = ```")
            out += ["\t\t\t" + line for line in expr.split("\n")]
            out.append("\t\t\t```")
        else:
            out.append(f"\tmeasure {q(name)} = {expr}")
        if fmt:
            out.append(f"\t\tformatString: {fmt}")
        if folder:
            out.append(f"\t\tdisplayFolder: {folder}")
        out.append("")
    for disp, _src, tt, _mt, fmt in t["columns"]:
        out.append(f"\tcolumn {q(disp)}")
        out.append(f"\t\tdataType: {tt}")
        if fmt:
            out.append(f"\t\tformatString: {fmt}")
        out.append("\t\tsummarizeBy: none")
        out.append(f"\t\tsourceColumn: {disp}")
        out.append("")
    for disp, tt, fmt, sort_col, hidden in t.get("derived", []):
        out.append(f"\tcolumn {q(disp)}")
        out.append(f"\t\tdataType: {tt}")
        if hidden:
            out.append("\t\tisHidden")
        if fmt:
            out.append(f"\t\tformatString: {fmt}")
        out.append("\t\tsummarizeBy: none")
        out.append(f"\t\tsourceColumn: {disp}")
        if sort_col:
            out.append(f"\t\tsortByColumn: {q(sort_col)}")
        out.append("")
    out.append(f"\tpartition {q(t['name'])} = m")
    out.append("\t\tmode: import")
    out.append("\t\tsource =")
    out += ["\t\t\t\t" + line for line in m_query(t).split("\n")]
    out.append("")
    return "\n".join(out)


DATE_TABLE = r"""/// Calendar covering the sales history, used to slice Daily Sales by month and year.
table Date
	dataCategory: Time

	column Date
		dataType: dateTime
		isKey
		formatString: yyyy-mm-dd
		summarizeBy: none
		sourceColumn: Date

	column Year
		dataType: int64
		formatString: 0
		summarizeBy: none
		sourceColumn: Year

	column 'Year Label'
		dataType: string
		summarizeBy: none
		sourceColumn: Year Label

	column 'Month Number'
		dataType: int64
		isHidden
		formatString: 0
		summarizeBy: none
		sourceColumn: Month Number

	column 'Month Name'
		dataType: string
		summarizeBy: none
		sortByColumn: 'Month Number'
		sourceColumn: Month Name

	column 'Month Start'
		dataType: dateTime
		formatString: mmm yyyy
		summarizeBy: none
		sourceColumn: Month Start

	partition Date = m
		mode: import
		source =
				let
				    StartDate = #date(2009, 12, 1),
				    EndDate = #date(2011, 12, 31),
				    Dates = List.Dates(StartDate, Duration.Days(EndDate - StartDate) + 1, #duration(1, 0, 0, 0)),
				    Base = Table.FromList(Dates, Splitter.SplitByNothing(), {"Date"}),
				    Typed = Table.TransformColumnTypes(Base, {{"Date", type date}}),
				    WithYear = Table.AddColumn(Typed, "Year", each Date.Year([Date]), Int64.Type),
				    WithLabel = Table.AddColumn(WithYear, "Year Label", each Text.From([Year]), type text),
				    WithMonth = Table.AddColumn(WithLabel, "Month Number", each Date.Month([Date]), Int64.Type),
				    WithName = Table.AddColumn(WithMonth, "Month Name", each Date.ToText([Date], "MMM", "en-US"), type text),
				    WithStart = Table.AddColumn(WithName, "Month Start", each Date.StartOfMonth([Date]), type date)
				in
				    WithStart
"""


def parameters(data_folder: str) -> list[tuple[str, str, str]]:
    """Power Query parameters (name, value, description); change them under Transform data > Edit parameters."""
    if SOURCE == "databricks":
        return [
            ("DatabricksHost", DATABRICKS_HOST, "Azure Databricks workspace host name."),
            ("DatabricksHttpPath", DATABRICKS_HTTP_PATH, "HTTP path of the SQL warehouse that serves the Gold tables."),
            ("CatalogName", DATABRICKS_CATALOG, "Unity Catalog catalog the pipeline writes to."),
        ]
    return [("DataFolder", data_folder, "Folder that holds the CSV exports (powerbi/data in the repo).")]


def build_model(data_folder: str) -> None:
    sm = OUT / f"{NAME}.SemanticModel"
    write_json(sm / "definition.pbism", {
        "$schema": "https://developer.microsoft.com/json-schemas/fabric/item/semanticModel/definitionProperties/1.0.0/schema.json",
        "version": "4.2",
        "settings": {},
    })
    d = sm / "definition"
    write(d / "database.tmdl", f"database {NAME}\n\tcompatibilityLevel: 1600\n")
    refs = "\n".join(f"ref table {q(t['name'])}" for t in TABLES) + "\nref table Date\n"
    write(d / "model.tmdl",
          "model Model\n\tculture: en-US\n\tdefaultPowerBIDataSourceVersion: powerBI_V3\n"
          "\tdiscourageImplicitMeasures\n\n"
          # Auto date/time off: the model has its own Date table, so the hidden per-column date tables are clutter.
          "\tannotation __PBI_TimeIntelligenceEnabled = 0\n\n" + refs + "\n"
          + "".join(f"ref expression {n}\n" for n, *_ in parameters(data_folder)))
    write(d / "expressions.tmdl", "\n".join(
        f"/// {doc}\n"
        f'expression {n} = "{v.replace(chr(34), chr(34) * 2)}" meta [IsParameterQuery = true, Type = "Text", IsParameterQueryRequired = true]\n'
        for n, v, doc in parameters(data_folder)))
    write(d / "relationships.tmdl",
          f"relationship {hex_id('rel', 'daily-date')}\n"
          "\tfromColumn: 'Daily Sales'.'Sale Date'\n\ttoColumn: Date.Date\n")
    for t in TABLES:
        write(d / "tables" / f"{t['name']}.tmdl", table_tmdl(t))
    write(d / "tables" / "Date.tmdl", DATE_TABLE)


# --------------------------------------------------------------------------
# Report (PBIR)
# --------------------------------------------------------------------------

def lit(value) -> dict:
    if isinstance(value, bool):
        v = "true" if value else "false"
    elif isinstance(value, (int, float)):
        v = f"{value}D"
    else:
        v = "'" + str(value).replace("'", "''") + "'"
    return {"expr": {"Literal": {"Value": v}}}


def color(hex_code: str) -> dict:
    return {"solid": {"color": lit(hex_code)}}


def col(entity: str, prop: str) -> dict:
    return {"Column": {"Expression": {"SourceRef": {"Entity": entity}}, "Property": prop}}


def meas(entity: str, prop: str) -> dict:
    return {"Measure": {"Expression": {"SourceRef": {"Entity": entity}}, "Property": prop}}


def proj(field: dict, active: bool = False) -> dict:
    kind = "Column" if "Column" in field else "Measure"
    entity = field[kind]["Expression"]["SourceRef"]["Entity"]
    prop = field[kind]["Property"]
    p = {"field": field, "queryRef": f"{entity}.{prop}", "nativeQueryRef": prop}
    if active:
        p["active"] = True
    return p


def container(page: str, key: str, x, y, w, h, z, visual: dict, title=None, chrome: bool = True) -> dict:
    """title: plain text, or a measure field whose value becomes the title."""
    vco = visual.setdefault("visualContainerObjects", {})
    if title is not None:
        text = {"expr": title} if isinstance(title, dict) else lit(title)
        vco["title"] = [{"properties": {"show": lit(True), "text": text, "fontSize": lit(12),
                                        "fontColor": color(INK), "bold": lit(True)}}]
    if not chrome:
        vco.setdefault("background", [{"properties": {"show": lit(False)}}])
        vco.setdefault("border", [{"properties": {"show": lit(False)}}])
        vco.setdefault("visualHeader", [{"properties": {"show": lit(False)}}])
    visual.setdefault("drillFilterOtherVisuals", True)
    return {
        "$schema": f"{SCHEMA}/visualContainer/2.7.0/schema.json",
        "name": hex_id(page, key),
        "position": {"x": x, "y": y, "z": z, "width": w, "height": h, "tabOrder": z},
        "visual": visual,
    }


def run(text: str, size: int, bold: bool = False, fg: str = INK) -> dict:
    return {"value": text, "textStyle": {"fontSize": f"{size}pt", "fontWeight": "bold" if bold else "normal",
                                         "color": fg, "fontFamily": "Segoe UI"}}


def textbox(*paragraphs: list[dict]) -> dict:
    return {"visualType": "textbox",
            "objects": {"general": [{"properties": {"paragraphs": [{"textRuns": p} for p in paragraphs]}}]}}


def header(page_title: str) -> dict:
    # Header style chosen by Vansh in Power BI Desktop (Dec 24): large cream brand name, small separator.
    v = textbox([run("RETAIL LAKEHOUSE", 20, True, "#FAE6B8"), run("   |   ", 10, False, "#9FB3C8"),
                 run(page_title, 16, True, "#FFFFFF")])
    v["visualContainerObjects"] = {
        "background": [{"properties": {"show": lit(True), "color": color(NAVY), "transparency": lit(0)}}],
        "border": [{"properties": {"show": lit(False)}}],
        "padding": [{"properties": {"top": lit(14), "left": lit(24)}}],
        "visualHeader": [{"properties": {"show": lit(False)}}],
    }
    return v


def navigator() -> dict:
    return {"visualType": "pageNavigator", "objects": {}}


def cards(*measures: dict) -> dict:
    return {"visualType": "cardVisual", "query": {"queryState": {"Data": {"projections": [proj(m) for m in measures]}}}}


def chart(kind: str, category: dict, values: list[dict], sort_by: dict | None = None, descending: bool = True,
          labels: bool = False) -> dict:
    v = {
        "visualType": kind,
        "query": {"queryState": {
            "Category": {"projections": [proj(category, active=True)]},
            "Y": {"projections": [proj(m) for m in values]},
        }},
        "objects": {
            "categoryAxis": [{"properties": {"showAxisTitle": lit(False)}}],
            "valueAxis": [{"properties": {"showAxisTitle": lit(False)}}],
        },
    }
    if labels:
        v["objects"]["labels"] = [{"properties": {"show": lit(True)}}]
    if len(values) > 1:
        v["objects"]["legend"] = [{"properties": {"show": lit(True), "position": lit("Top")}}]
    if sort_by is not None:
        v["query"]["sortDefinition"] = {
            "sort": [{"field": sort_by, "direction": "Descending" if descending else "Ascending"}],
            "isDefaultSort": True,
        }
    return v


def table(fields: list[dict], sort_by: dict | None = None, descending: bool = True) -> dict:
    v = {"visualType": "tableEx", "query": {"queryState": {"Values": {"projections": [proj(f) for f in fields]}}}}
    if sort_by is not None:
        v["query"]["sortDefinition"] = {
            "sort": [{"field": sort_by, "direction": "Descending" if descending else "Ascending"}],
            "isDefaultSort": True,
        }
    return v


def bar(category: dict, values: list[dict], sort_by: dict | None = None, descending: bool = True,
        labels: bool = False) -> dict:
    """Horizontal bar chart in the bar colour Vansh picked in Power BI Desktop (theme colour 3, 20% lighter)."""
    v = chart("clusteredBarChart", category, values, sort_by, descending, labels)
    v["objects"]["dataPoint"] = [{"properties": {"fill": {"solid": {"color": {"expr": {
        "ThemeDataColor": {"ColorId": 3, "Percent": 0.2}}}}}}}]
    return v


def wrapped(v: dict) -> dict:
    """Let long cell text wrap onto a second line instead of being cut off."""
    v.setdefault("objects", {})["values"] = [{"properties": {"wordWrap": lit(True)}}]
    return v


def dropdown(field: dict) -> dict:
    return {"visualType": "slicer",
            "query": {"queryState": {"Values": {"projections": [proj(field, active=True)]}}},
            "objects": {"data": [{"properties": {"mode": lit("Dropdown")}}],
                        "header": [{"properties": {"show": lit(False)}}]}}


DS, MR, FC, CU, CR, PR, QC, DT = ("Daily Sales", "Monthly Revenue", "Forecast", "Customers",
                                  "Cohort Retention", "Products", "Quality Checks", "Date")

# Layout grid on a 1280 x 720 page: header 0-60, navigation 72-108, KPI cards 120-230,
# charts 246-680, footer 688-712. 24 px margins and 16 px gutters.
M, G = 24, 16
KPI_Y, KPI_H = 120, 110
BODY_Y, BODY_H = 246, 434
FULL_W = PAGE_W - 2 * M


def cols(n: int) -> list[tuple[int, int]]:
    """x and width for n equal columns."""
    w = (FULL_W - G * (n - 1)) // n
    return [(M + i * (w + G), w) for i in range(n)]


def overview() -> list:
    (x1, w1), (x2, w2) = (M, 780), (M + 780 + G, FULL_W - 780 - G)
    return [
        ("year", PAGE_W - M - 200, 72, 200, 36, dropdown(col(DT, "Year Label")), None, False),
        ("kpis", M, KPI_Y, FULL_W, KPI_H, cards(meas(DS, "Net Revenue"), meas(DS, "Orders"),
                                                 meas(DS, "Avg Order Value"), meas(DS, "Cancellation Rate")), None, True),
        ("trend", x1, BODY_Y, w1, BODY_H, chart("areaChart", col(DT, "Month Start"), [meas(DS, "Net Revenue")]),
         meas(DS, "Title Peak Month"), True),
        ("country", x2, BODY_Y, w2, BODY_H,
         bar( col(DS, "Country"), [meas(DS, "Net Revenue Top 10 Countries")],
               meas(DS, "Net Revenue Top 10 Countries"), labels=True),
         meas(DS, "Title Top Country"), True),
    ]


def customers() -> list:
    c = cols(3)
    return [
        ("kpis", M, KPI_Y, FULL_W, KPI_H, cards(meas(CU, "Customer Count"), meas(CU, "Customer Revenue"),
                                                 meas(CR, "Month 1 Retention")), None, True),
        ("segrev", c[0][0], BODY_Y, c[0][1], BODY_H,
         bar( col(CU, "Segment"), [meas(CU, "Share of Customer Revenue")],
               meas(CU, "Share of Customer Revenue"), labels=True), meas(CU, "Title Champions"), True),
        ("segcount", c[1][0], BODY_Y, c[1][1], BODY_H,
         bar( col(CU, "Segment"), [meas(CU, "Customer Count")],
               meas(CU, "Customer Count"), labels=True), meas(CU, "Title At Risk"), True),
        ("retention", c[2][0], BODY_Y, c[2][1], BODY_H,
         chart("lineChart", col(CR, "Months Since First"), [meas(CR, "Avg Retention")]),
         meas(CR, "Title Retention"), True),
    ]


def forecast() -> list:
    return [
        ("kpis", M, KPI_Y, FULL_W, KPI_H, cards(meas(FC, "Next 12 Months Forecast"), meas(FC, "Backtest Error")), None, True),
        ("chart", M, BODY_Y, FULL_W, BODY_H,
         chart("lineChart", col(FC, "Month"), [meas(FC, "Actual"), meas(FC, "Forecast Value"),
                                               meas(FC, "Forecast Low"), meas(FC, "Forecast High")]),
         meas(FC, "Title Forecast"), True),
    ]


def products() -> list:
    (x1, w1), (x2, w2) = (M, 520), (M + 520 + G, FULL_W - 520 - G)
    return [
        ("kpis", M, KPI_Y, FULL_W, KPI_H, cards(meas(PR, "Product Count"), meas(PR, "Top 20% Share")), None, True),
        ("top10", x1, BODY_Y, w1, BODY_H,
         bar( col(PR, "Description"), [meas(PR, "Gross Sales Top 10 Products")],
               meas(PR, "Gross Sales Top 10 Products"), labels=True), meas(PR, "Title Products"), True),
        ("table", x2, BODY_Y, w2, BODY_H,
         table([col(PR, "Revenue Rank"), col(PR, "Description"), col(PR, "Gross Sales CAD"), col(PR, "Units Sold"),
                col(PR, "Cancel Rate")], col(PR, "Revenue Rank"), descending=False),
         "Every product, ranked by gross sales", True),
    ]


def health() -> list:
    left_w = (FULL_W - G) * 2 // 5
    right_x, right_w = M + left_w + G, FULL_W - left_w - G
    areas = chart("barChart", col(QC, "Area"), [meas(QC, "Passed Checks"), meas(QC, "Checks To Review")],
                  sort_by=col(QC, "Area"), descending=False, labels=True)
    areas["objects"]["dataPoint"] = [
        {"properties": {"fill": color(TEAL)}, "selector": {"metadata": "Quality Checks.Passed Checks"}},
        {"properties": {"fill": color(ORANGE)}, "selector": {"metadata": "Quality Checks.Checks To Review"}},
    ]
    areas["objects"]["valueAxis"] = [{"properties": {"show": lit(False)}}]
    checks = wrapped(table([col(QC, "Status"), col(QC, "What We Checked"), col(QC, "Result")], col(QC, "Status"),
                           descending=False))
    # Within the same status, keep checks of the same area together, in the chart's order.
    checks["query"]["sortDefinition"]["sort"].append({"field": col(QC, "Area"), "direction": "Ascending"})
    return [
        ("kpis", M, KPI_Y, FULL_W, KPI_H,
         cards(meas(QC, "Data Status"), meas(QC, "Critical Checks Passed"), meas(QC, "Items To Review"),
               meas(QC, "Source Rows Accounted For")), None, True),
        ("areas", M, BODY_Y, left_w, BODY_H, areas, meas(QC, "Title Quality"), True),
        ("table", right_x, BODY_Y, right_w, BODY_H, checks, meas(QC, "Title Quality Detail"), True),
    ]


PAGES = [
    ("Overview", "Sales overview", overview),
    ("Customers", "Customers", customers),
    ("Forecast", "Revenue forecast", forecast),
    ("Products", "Products", products),
    ("DataHealth", "Data health", health),
]


def theme() -> dict:
    container_style = {
        "background": [{"show": True, "color": {"solid": {"color": "#FFFFFF"}}, "transparency": 0}],
        "border": [{"show": True, "color": {"solid": {"color": LINE}}, "radius": 8}],
        "dropShadow": [{"show": False}],
        "padding": [{"top": 12, "bottom": 12, "left": 16, "right": 16}],
        "title": [{"show": True, "fontColor": {"solid": {"color": INK}}, "fontSize": 12, "bold": True,
                   "fontFamily": "Segoe UI Semibold"}],
        "visualHeader": [{"show": True}],
    }
    return {
        "name": "Retail Lakehouse",
        "dataColors": [NAVY, TEAL, GREY, LIGHT_GREY, ORANGE, "#6C8EBF", "#F2C14E", "#8E6C8A"],
        "background": "#FFFFFF",
        "foreground": INK,
        "tableAccent": TEAL,
        "good": TEAL, "neutral": "#F2C14E", "bad": ORANGE,
        "textClasses": {
            "callout": {"fontSize": 26, "fontFace": "Segoe UI Semibold", "color": NAVY},
            "title": {"fontSize": 12, "fontFace": "Segoe UI Semibold", "color": INK},
            "header": {"fontSize": 12, "fontFace": "Segoe UI Semibold", "color": INK},
            "label": {"fontSize": 10, "fontFace": "Segoe UI", "color": MUTED},
        },
        "visualStyles": {
            "*": {"*": {
                **container_style,
                "categoryAxis": [{"gridlineShow": False, "labelColor": {"solid": {"color": MUTED}}}],
                "valueAxis": [{"gridlineShow": True, "gridlineColor": {"solid": {"color": LINE}},
                               "gridlineStyle": "dotted", "labelColor": {"solid": {"color": MUTED}}}],
                "legend": [{"labelColor": {"solid": {"color": MUTED}}}],
            }},
            "page": {"*": {
                "background": [{"color": {"solid": {"color": CANVAS}}, "transparency": 0}],
                "outspace": [{"color": {"solid": {"color": CANVAS}}, "transparency": 0}],
            }},
            "textbox": {"*": {"background": [{"show": False}], "border": [{"show": False}],
                              "visualHeader": [{"show": False}]}},
            "pageNavigator": {"*": {"background": [{"show": False}], "border": [{"show": False}],
                                    "visualHeader": [{"show": False}], "padding": [{"top": 0, "bottom": 0}]}},
            "slicer": {"*": {"border": [{"show": True, "color": {"solid": {"color": LINE}}, "radius": 6}],
                             "padding": [{"top": 4, "bottom": 4, "left": 8, "right": 8}]}},
            "tableEx": {"*": {"grid": [{"gridHorizontal": True, "gridHorizontalColor": {"solid": {"color": LINE}},
                                        "gridVertical": False, "rowPadding": 4}],
                              "columnHeaders": [{"fontColor": {"solid": {"color": INK}}, "bold": True,
                                                 "backColor": {"solid": {"color": "#FFFFFF"}}}]}},
        },
    }


def build_report() -> None:
    rp = OUT / f"{NAME}.Report"
    write_json(rp / "definition.pbir", {
        "$schema": "https://developer.microsoft.com/json-schemas/fabric/item/report/definitionProperties/2.0.0/schema.json",
        "version": "4.0",
        "datasetReference": {"byPath": {"path": f"../{NAME}.SemanticModel"}},
    })
    theme_src = Path(r"C:\Program Files\Microsoft Power BI Desktop\bin\WebView2Resources\minerva\sharedresources\BaseThemes") / f"{THEME}.json"
    theme_dst = rp / "StaticResources" / "SharedResources" / "BaseThemes" / f"{THEME}.json"
    if theme_src.exists():
        theme_dst.parent.mkdir(parents=True, exist_ok=True)
        shutil.copyfile(theme_src, theme_dst)
    elif not theme_dst.exists():
        raise SystemExit(f"Base theme {THEME}.json not found. Install Power BI Desktop or copy it to {theme_dst}.")
    write_json(rp / "StaticResources" / "RegisteredResources" / CUSTOM_THEME, theme())
    d = rp / "definition"
    write_json(d / "version.json", {"$schema": f"{SCHEMA}/versionMetadata/1.0.0/schema.json", "version": "2.0.0"})
    write_json(d / "report.json", {
        "$schema": f"{SCHEMA}/report/3.0.0/schema.json",
        "themeCollection": {
            "baseTheme": {"name": THEME, "reportVersionAtImport": THEME_VERSION, "type": "SharedResources"},
            "customTheme": {"name": CUSTOM_THEME, "reportVersionAtImport": CUSTOM_THEME_VERSION, "type": "RegisteredResources"},
        },
        "resourcePackages": [
            {"name": "SharedResources", "type": "SharedResources",
             "items": [{"name": THEME, "path": f"BaseThemes/{THEME}.json", "type": "BaseTheme"}]},
            {"name": "RegisteredResources", "type": "RegisteredResources",
             "items": [{"name": CUSTOM_THEME, "path": CUSTOM_THEME, "type": "CustomTheme"}]},
        ],
        "settings": {"useStylableVisualContainerHeader": True, "exportDataMode": "AllowSummarized",
                     "defaultDrillFilterOtherVisuals": True, "allowChangeFilterTypes": True,
                     "useEnhancedTooltips": True, "useDefaultAggregateDisplayName": True},
    })
    order = []
    for key, display, layout in PAGES:
        pid = hex_id("page", key)
        order.append(pid)
        pdir = d / "pages" / pid
        write_json(pdir / "page.json", {
            "$schema": f"{SCHEMA}/page/2.0.0/schema.json",
            "name": pid, "displayName": display, "displayOption": "FitToPage",
            "height": PAGE_H, "width": PAGE_W,
        })
        fixed = [
            container(key, "header", 0, 0, PAGE_W, 60, 0, header(display), chrome=False),
            container(key, "nav", M, 72, 700, 36, 100, navigator(), chrome=False),
            container(key, "footer", M, 688, FULL_W, 26, 200,
                      textbox([run(FOOTER, 8, False, MUTED)]), chrome=False),
        ]
        body = [container(key, vkey, x, y, w, h, (i + 1) * 1000, visual, title, chrome)
                for i, (vkey, x, y, w, h, visual, title, chrome) in enumerate(layout())]
        for vc in fixed + body:
            write_json(pdir / "visuals" / vc["name"] / "visual.json", vc)
    write_json(d / "pages" / "pages.json", {
        "$schema": f"{SCHEMA}/pagesMetadata/1.0.0/schema.json",
        "pageOrder": order, "activePageName": order[0],
    })


def main() -> None:
    ap = argparse.ArgumentParser(description=__doc__.splitlines()[0])
    ap.add_argument("--source", choices=["databricks", "csv"], default="databricks",
                    help="databricks: live from the SQL warehouse (default); csv: the exported files")
    ap.add_argument("--data-folder", default=str(OUT / "data"),
                    help="With --source csv: absolute path of the CSV folder (default: powerbi/data in this repo)")
    args = ap.parse_args()
    global SOURCE
    SOURCE = args.source
    for sub in (f"{NAME}.SemanticModel", f"{NAME}.Report"):
        target = OUT / sub
        if target.exists():
            # keep Desktop's local cache folder out of the regenerated tree
            for item in target.iterdir():
                if item.name != ".pbi":
                    shutil.rmtree(item) if item.is_dir() else item.unlink()
    build_model(str(Path(args.data_folder).resolve()))
    build_report()
    write_json(OUT / f"{NAME}.pbip", {
        "$schema": "https://developer.microsoft.com/json-schemas/fabric/pbip/pbipProperties/1.0.0/schema.json",
        "version": "1.0",
        "artifacts": [{"report": {"path": f"{NAME}.Report"}}],
        "settings": {"enableAutoRecovery": True},
    })
    # The last line is the context file Power BI Desktop writes when it opens the project in VS Code.
    write(OUT / ".gitignore", "**/.pbi/localSettings.json\n**/.pbi/cache.abf\n/.github/instructions/pbicontext.instructions.md\n")
    print(f"Wrote {OUT / (NAME + '.pbip')}")


if __name__ == "__main__":
    main()
