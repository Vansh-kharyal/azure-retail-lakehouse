"""Build the data dictionary from the tables themselves.

Column names, types and row counts are read from Spark after each run, so
the documentation cannot drift from the data. Descriptions written by people
live in TABLE_DOCS and COLUMN_DOCS below. The same content is rendered two
ways: Confluence storage format (published by confluence.py) and Markdown
(saved in the repo as docs/data_dictionary.md).
"""
from __future__ import annotations

import html
from dataclasses import dataclass, field
from datetime import datetime

from .quality import CheckResult

TABLE_DOCS = {
    "bronze.sales_raw": "Legacy sales export exactly as received, all text, plus source file and load time.",
    "silver.sales_lines": "Clean, typed sales lines. One row per unique line that passed every rule.",
    "silver.quarantine": "Rows that broke a rule, kept with the reason so they can be fixed at the source.",
    "silver.duplicates": "Exact repeats that were removed, split into overlap between extracts and repeats inside a file.",
    "gold.fact_sales": "Star schema fact table: one row per clean sales line, linked to date, customer and product.",
    "gold.dim_date": "Calendar table covering every day in the data.",
    "gold.dim_customer": "One row per customer, with home country and first purchase month. GUEST holds lines with no customer ID.",
    "gold.dim_product": "One row per stock code, with its most common description and whether it is a real product.",
    "gold.ref_fx_gbp_cad": ("Monthly average GBP to CAD rate (Bank of Canada, via Statistics Canada table 10-10-0009-01). "
                            "Used to report in Canadian dollars."),
    "gold.mart_monthly_revenue": "Finance view: gross sales, cancellations, net revenue and other charges by month.",
    "gold.mart_customer_rfm": "Customer view: recency, frequency and spend scores (1 to 5) and a segment name.",
    "gold.mart_cohort_retention": "Customer view: share of each month's new customers who buy again in later months.",
    "gold.mart_product_performance": "Merchandising view: units, sales, cancellation rate and rank by product.",
    "gold.mart_revenue_forecast": ("Finance view: next 12 months of net revenue (CAD) from last year's same month, "
                                   "plus a backtest of that model on past months."),
    "ops.dq_results": "Every data quality check from every run: what was checked, what was found, pass or fail.",
}

COLUMN_DOCS = {
    "invoice": "Invoice number. Starts with C for a cancellation, A for a bad-debt adjustment.",
    "stock_code": "Product code. Codes like POST or BANK CHARGES are not products.",
    "description": "Product name as typed in the legacy system.",
    "quantity": "Units on the line. Negative on cancellations.",
    "invoice_date": "Invoice date and time as text, in the legacy format MM/dd/yyyy HH:mm.",
    "invoice_ts": "Invoice date and time.",
    "unit_price": "Price per unit in GBP.",
    "customer_id": "Customer number. Null (Silver) or GUEST (Gold) when the legacy system did not record one.",
    "country": "Country the customer is in.",
    "line_type": "sale, cancellation, adjustment or non_product (postage, fees and similar).",
    "line_amount": "quantity x unit_price, in GBP.",
    "line_amount_cad": "line_amount in Canadian dollars, at the average GBP to CAD rate for the line's month.",
    "fx_gbp_to_cad": "Canadian dollars per 1 GBP: the Bank of Canada monthly average noon rate.",
    "month": "First day of the month.",
    "gbp_to_cad": "Canadian dollars per 1 GBP: the Bank of Canada monthly average noon rate.",
    "quarantine_reason": "The first rule the row broke.",
    "duplicate_type": "overlap_between_extracts or repeated_in_same_file.",
    "line_key": "SHA-256 of all business columns. Same key = same line; used to dedupe and MERGE.",
    "_rescued_data": "Values from columns the legacy export was not expected to have (schema drift). Normally null.",
    "_source_file": "Legacy file the row was loaded from.",
    "_ingested_at": "When the row was loaded into Bronze.",
    "date_key": "Date as a number, yyyyMMdd. Links the fact table to dim_date.",
    "is_product": "False for postage, fees, manual entries, tests and gift vouchers.",
    "first_purchase_date": "Date of the customer's first sale.",
    "cohort_month": "Month of the customer's first sale.",
    "is_guest": "True only for the GUEST row.",
    "gross_sales": "Sales before cancellations, GBP.",
    "cancellations": "Value of cancelled lines, GBP (negative).",
    "net_product_revenue": "gross_sales + cancellations, GBP.",
    "other_charges": "Postage, fees and other non-product lines, GBP.",
    "gross_sales_cad": "gross_sales in CAD.",
    "cancellations_cad": "cancellations in CAD (negative).",
    "net_product_revenue_cad": "net_product_revenue in CAD.",
    "other_charges_cad": "other_charges in CAD.",
    "avg_order_value_cad": "avg_order_value in CAD.",
    "monetary_cad": "monetary in CAD.",
    "row_type": "backtest (a past month, with the forecast the model would have made) or forecast (a future month).",
    "actual_cad": "Actual net product revenue in CAD (backtest rows only).",
    "forecast_cad": "Forecast net product revenue in CAD.",
    "low_cad": "Low end of the forecast range: forecast x (1 - backtest_mape).",
    "high_cad": "High end of the forecast range: forecast x (1 + backtest_mape).",
    "error_pct": "(forecast - actual) / actual for a backtest month.",
    "model": "Forecast method used.",
    "backtest_mape": "Average absolute % error of the model across all backtest months.",
    "orders": "Distinct sale invoices.",
    "customers": "Distinct known customers.",
    "avg_order_value": "gross_sales / orders, GBP.",
    "cancellation_rate": "Cancelled value as a share of gross sales.",
    "is_partial_month": "True when the data stops before the month ends.",
    "recency_days": "Days from the customer's last purchase to the day after the data ends.",
    "frequency": "Number of separate orders.",
    "monetary": "Net spend after cancellations, GBP.",
    "r_score": "Recency score, 5 = bought most recently.",
    "f_score": "Frequency score, 5 = orders most often.",
    "m_score": "Spend score, 5 = spends the most.",
    "segment": "Champions, Loyal, New or occasional, At risk, Lost or Needs attention.",
    "months_since_first": "Months after the customer's first purchase month.",
    "cohort_size": "New customers in that cohort month.",
    "retention_rate": "customers / cohort_size.",
    "units_sold": "Units on sale lines.",
    "units_cancelled": "Units on cancellation lines.",
    "cancel_rate": "units_cancelled / units_sold.",
    "revenue_rank": "1 = highest gross sales.",
}


@dataclass
class TableDoc:
    name: str
    rows: int
    columns: list[tuple[str, str]]  # (name, type)
    description: str = ""


@dataclass
class RunSummary:
    run_id: str
    finished_at: datetime
    environment: str
    tables: list[TableDoc]
    checks: list[CheckResult]
    notes: list[str] = field(default_factory=list)

    @property
    def passed(self) -> int:
        return sum(r.passed for r in self.checks)


def describe_tables(spark, settings, names: list[str]) -> list[TableDoc]:
    docs = []
    for short in names:
        layer, table = short.split(".")
        df = spark.table(settings.table(layer, table))
        cols = [(f.name, f.dataType.simpleString()) for f in df.schema.fields]
        docs.append(TableDoc(short, df.count(), cols, TABLE_DOCS.get(short, "")))
    return docs


# ---------------------------------------------------------------- Confluence storage format

def _e(s) -> str:
    return html.escape(str(s), quote=True)


def _status(ok: bool, warn: bool = False) -> str:
    colour, title = ("Green", "PASS") if ok else (("Yellow", "WARN") if warn else ("Red", "FAIL"))
    return (f'<ac:structured-macro ac:name="status"><ac:parameter ac:name="colour">{colour}</ac:parameter>'
            f'<ac:parameter ac:name="title">{title}</ac:parameter></ac:structured-macro>')


def _panel(kind: str, body: str) -> str:
    return f'<ac:structured-macro ac:name="{kind}"><ac:rich-text-body>{body}</ac:rich-text-body></ac:structured-macro>'


def to_confluence(s: RunSummary) -> str:
    failed_errors = [c for c in s.checks if not c.passed and c.severity == "error"]
    verdict = "All blocking checks passed." if not failed_errors else f"{len(failed_errors)} blocking check(s) failed."
    out = [_panel("info" if not failed_errors else "warning",
                  f"<p>This page is written by the pipeline after every run. Do not edit it by hand: "
                  f"changes are overwritten. Last run <strong>{_e(s.run_id)}</strong> finished "
                  f"{_e(s.finished_at.strftime('%Y-%m-%d %H:%M UTC'))} on {_e(s.environment)}. "
                  f"{s.passed} of {len(s.checks)} checks passed. {_e(verdict)}</p>")]
    for n in s.notes:
        out.append(f"<p>{_e(n)}</p>")

    out.append("<h2>Data quality results</h2><table><tbody>"
               "<tr><th>Result</th><th>Check</th><th>Table</th><th>Found</th><th>Expected</th><th>What it means</th></tr>")
    for c in s.checks:
        out.append(f"<tr><td>{_status(c.passed, c.severity == 'warn')}</td><td><code>{_e(c.check)}</code></td>"
                   f"<td>{_e(c.table)}</td><td>{_e(c.observed)}</td><td>{_e(c.expected)}</td><td>{_e(c.description)}</td></tr>")
    out.append("</tbody></table>")

    out.append("<h2>Tables</h2><table><tbody><tr><th>Table</th><th>Rows</th><th>What it holds</th></tr>")
    for t in s.tables:
        out.append(f"<tr><td><code>{_e(t.name)}</code></td><td>{t.rows:,}</td><td>{_e(t.description)}</td></tr>")
    out.append("</tbody></table>")

    out.append("<h2>Columns</h2>")
    for t in s.tables:
        out.append(f"<h3>{_e(t.name)}</h3><table><tbody><tr><th>Column</th><th>Type</th><th>Description</th></tr>")
        for name, typ in t.columns:
            out.append(f"<tr><td><code>{_e(name)}</code></td><td>{_e(typ)}</td><td>{_e(COLUMN_DOCS.get(name, ''))}</td></tr>")
        out.append("</tbody></table>")
    return "".join(out)


# ---------------------------------------------------------------- Markdown

def _gate_line(s: RunSummary) -> str:
    failed = [c for c in s.checks if not c.passed and c.severity == "error"]
    warned = [c for c in s.checks if not c.passed and c.severity != "error"]
    line = "All blocking checks passed." if not failed else f"{len(failed)} blocking check(s) failed."
    if warned:
        line += f" {len(warned)} warning(s) to review: " + ", ".join(f"`{c.check}`" for c in warned) + "."
    return line


def to_markdown(s: RunSummary) -> str:
    def cell(v) -> str:
        return str(v).replace("|", "\\|")

    out = [
        "# Data dictionary",
        "",
        f"Generated by the pipeline. Run `{s.run_id}` finished {s.finished_at.strftime('%Y-%m-%d %H:%M UTC')} "
        f"on {s.environment}. {s.passed} of {len(s.checks)} checks passed. {_gate_line(s)}",
        "",
    ]
    out += [f"{n}" for n in s.notes] + ([""] if s.notes else [])
    out += ["## Data quality results", "", "| Result | Check | Table | Found | Expected |", "|---|---|---|---|---|"]
    for c in s.checks:
        res = "PASS" if c.passed else ("WARN" if c.severity == "warn" else "FAIL")
        out.append(f"| {res} | `{c.check}` | {c.table} | {cell(c.observed)} | {cell(c.expected)} |")
    out += ["", "## Tables", "", "| Table | Rows | What it holds |", "|---|---:|---|"]
    for t in s.tables:
        out.append(f"| `{t.name}` | {t.rows:,} | {cell(t.description)} |")
    out += ["", "## Columns", ""]
    for t in s.tables:
        out += [f"### {t.name}", "", "| Column | Type | Description |", "|---|---|---|"]
        out += [f"| `{n}` | {typ} | {cell(COLUMN_DOCS.get(n, ''))} |" for n, typ in t.columns]
        out.append("")
    return "\n".join(out)
