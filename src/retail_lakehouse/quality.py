"""Data quality checks.

Each check returns a CheckResult. Checks marked "error" stop the pipeline
before anything is published; checks marked "warn" are reported but let the
run continue. The results are saved to ops.dq_results and shown on the
Confluence page after every run.
"""
from __future__ import annotations

from dataclasses import asdict, dataclass
from datetime import datetime, timezone
from decimal import Decimal

from pyspark.sql import DataFrame
from pyspark.sql import functions as F

from .transforms import GUEST, SilverResult

# A single sale line above this is unusual enough for a person to check (warning only).
BIG_SALE_LINE_GBP = 25000
# A big line cancelled by the same customer for the exact amount within this window is an
# order-entry mistake that was already corrected, so it is counted but not flagged.
REVERSAL_WINDOW_HOURS = 24
# Above this average monthly backtest error the forecast needs a rethink (warning only).
MAX_FORECAST_MAPE = 0.20


@dataclass
class CheckResult:
    check: str
    table: str
    severity: str      # "error" stops the run, "warn" is reported only
    passed: bool
    observed: str
    expected: str
    description: str


class DataQualityError(Exception):
    pass


def big_sale_lines(fact: DataFrame) -> CheckResult:
    """Flag single sale lines over BIG_SALE_LINE_GBP that are still on the books.

    A big line counts as reversed when the same (known) customer has a negative line for
    the exact opposite amount within REVERSAL_WINDOW_HOURS after it. In this data all three
    big lines were reversed 3 to 16 minutes later, one of them by a manual credit note.
    """
    big = (fact.filter((F.col("line_type") == "sale") & (F.col("line_amount") > BIG_SALE_LINE_GBP))
           .select("invoice", "stock_code", "customer_id", "invoice_ts", "line_amount"))
    credits = fact.filter(F.col("line_amount") < 0).select(
        F.col("customer_id").alias("_cust"), F.col("line_amount").alias("_amt"), F.col("invoice_ts").alias("_ts"))
    matched = big.join(
        credits,
        (F.col("customer_id") == F.col("_cust")) & (F.col("customer_id") != GUEST)
        & (F.abs(F.col("_amt") + F.col("line_amount")) < 0.01)
        & (F.col("_ts") >= F.col("invoice_ts"))
        & (F.col("_ts") <= F.col("invoice_ts") + F.expr(f"INTERVAL {REVERSAL_WINDOW_HOURS} HOURS")),
        "left",
    )
    per_line = matched.groupBy("invoice", "stock_code", "invoice_ts", "line_amount").agg(
        F.min((F.unix_timestamp("_ts") - F.unix_timestamp("invoice_ts")) / 60).alias("minutes"))
    stats = per_line.agg(F.count("*").alias("n"), F.count("minutes").alias("reversed"),
                         F.max("minutes").alias("slowest")).first()
    n, reversed_, slowest = stats["n"], stats["reversed"], stats["slowest"]
    still_open = n - reversed_
    observed = f"{_fmt(still_open)} open"
    if reversed_:
        observed += f" ({_fmt(reversed_)} reversed within {slowest:.0f} minutes)"
    return CheckResult("outlier:sale_line_over_25k", "gold.fact_sales", "warn", still_open == 0, observed, "0 open",
                       f"Single sale lines over £{BIG_SALE_LINE_GBP:,} are rare and worth a human look before "
                       f"month-end. Lines the same customer reversed for the exact amount within "
                       f"{REVERSAL_WINDOW_HOURS} hours were order-entry mistakes already corrected, so they are "
                       f"counted but not flagged.")


def _fmt(n) -> str:
    if isinstance(n, (int,)):
        return f"{n:,}"
    if isinstance(n, (float, Decimal)):
        return f"{n:,.2f}"
    return str(n)


# ---------------------------------------------------------------- check builders

def not_null(df: DataFrame, table: str, column: str, severity: str = "error") -> CheckResult:
    nulls = df.filter(F.col(column).isNull()).count()
    return CheckResult(f"not_null:{column}", table, severity, nulls == 0, _fmt(nulls) + " nulls", "0 nulls",
                       f"Every row has a value in {column}.")


def unique(df: DataFrame, table: str, columns: list[str], severity: str = "error") -> CheckResult:
    dupes = df.groupBy(*columns).count().filter("count > 1").count()
    name = "+".join(columns)
    return CheckResult(f"unique:{name}", table, severity, dupes == 0, _fmt(dupes) + " repeated keys", "0",
                       f"{name} identifies one row.")


def accepted_values(df: DataFrame, table: str, column: str, allowed: list[str], severity: str = "error") -> CheckResult:
    bad = df.filter(~F.col(column).isin(allowed) | F.col(column).isNull()).count()
    return CheckResult(f"accepted_values:{column}", table, severity, bad == 0, _fmt(bad) + " other values",
                       "only " + ", ".join(allowed), f"{column} is one of the known values.")


def foreign_key(child: DataFrame, table: str, column: str, parent: DataFrame, parent_column: str,
                severity: str = "error") -> CheckResult:
    orphans = child.select(column).distinct().join(
        parent.select(F.col(parent_column).alias(column)), column, "left_anti"
    ).count()
    return CheckResult(f"foreign_key:{column}", table, severity, orphans == 0, _fmt(orphans) + " missing",
                       "0", f"Every {column} exists in the dimension table.")


def max_share(part: int, whole: int, table: str, name: str, limit: float, description: str,
              severity: str = "warn") -> CheckResult:
    share = part / whole if whole else 0.0
    return CheckResult(name, table, severity, share <= limit, f"{share:.2%} ({_fmt(part)} of {_fmt(whole)})",
                       f"at most {limit:.0%}", description)


def equals(name: str, table: str, observed, expected, description: str, severity: str = "error",
           tolerance: float = 0.0) -> CheckResult:
    ok = abs(float(observed) - float(expected)) <= tolerance
    return CheckResult(name, table, severity, ok, _fmt(observed), _fmt(expected), description)


# ---------------------------------------------------------------- the suite

def run_checks(bronze: DataFrame, silver: SilverResult, gold: dict[str, DataFrame], source_rows: int | None = None) -> list[CheckResult]:
    """All checks for one run. `source_rows` is the row count in the legacy
    files themselves; when given, Bronze must match it exactly."""
    results: list[CheckResult] = []
    n_bronze = bronze.count()
    n_lines = silver.lines.count()
    n_quar = silver.quarantine.count()
    n_dup = silver.duplicates.count()

    # 1. Migration completeness: nothing lost, nothing invented.
    if source_rows is not None:
        results.append(equals("migration:source_to_bronze", "bronze.sales_raw", n_bronze, source_rows,
                              "Every row in the legacy files landed in Bronze."))
    results.append(equals("migration:bronze_accounted_for", "silver.*", n_lines + n_quar + n_dup, n_bronze,
                          "Every Bronze row ends up in exactly one place: clean lines, quarantine or removed duplicates."))

    # Schema drift: the legacy export changed shape (new, renamed or extra columns).
    if "_rescued_data" in bronze.columns:
        drift = bronze.filter(F.col("_rescued_data").isNotNull()).count()
        results.append(CheckResult("schema:no_rescued_data", "bronze.sales_raw", "warn", drift == 0,
                                   _fmt(drift) + " rows", "0 rows",
                                   "Legacy files still have the agreed columns. Rows here mean the export changed shape."))

    # 2. Silver is clean.
    lines = silver.lines
    for c in ["invoice", "stock_code", "invoice_ts", "quantity", "unit_price", "country"]:
        results.append(not_null(lines, "silver.sales_lines", c))
    results.append(accepted_values(lines, "silver.sales_lines", "line_type",
                                   ["sale", "cancellation", "adjustment", "non_product"]))
    results.append(max_share(n_quar, n_bronze, "silver.quarantine", "share:quarantined", 0.02,
                             "Quarantined rows stay a small share of the load."))
    guests = lines.filter(F.col("customer_id").isNull()).count()
    results.append(max_share(guests, n_lines, "silver.sales_lines", "share:no_customer_id", 0.30,
                             "Rows with no customer ID (guest checkouts) stay below the agreed limit."))

    # 3. Gold is consistent with Silver and with itself.
    fact, dcust, dprod, ddate = gold["fact_sales"], gold["dim_customer"], gold["dim_product"], gold["dim_date"]
    results.append(equals("reconcile:row_count", "gold.fact_sales", fact.count(), n_lines,
                          "Gold fact table has one row per clean Silver line."))
    s_amt = lines.agg(F.sum("line_amount")).first()[0] or 0
    g_amt = fact.agg(F.sum("line_amount")).first()[0] or 0
    results.append(equals("reconcile:total_amount", "gold.fact_sales", g_amt, s_amt,
                          "Total sales amount in Gold matches Silver to the cent.", tolerance=0.005))
    m = gold["mart_monthly_revenue"].agg(F.sum(F.col("gross_sales") + F.col("cancellations"))).first()[0] or 0
    f_net = fact.filter(F.col("line_type").isin("sale", "cancellation")).agg(F.sum("line_amount")).first()[0] or 0
    results.append(equals("reconcile:monthly_revenue", "gold.mart_monthly_revenue", m, f_net,
                          "Monthly revenue mart adds up to the fact table.", tolerance=0.005))
    results.append(big_sale_lines(fact))
    if "mart_revenue_forecast" in gold:
        mape = gold["mart_revenue_forecast"].agg(F.max("backtest_mape")).first()[0]
        ok = mape is not None and mape <= MAX_FORECAST_MAPE
        results.append(CheckResult("forecast:backtest_error", "gold.mart_revenue_forecast", "warn", ok,
                                   "n/a" if mape is None else f"{mape:.1%}", f"at most {MAX_FORECAST_MAPE:.0%}",
                                   "The forecast model's average monthly error on past months is still acceptable."))
    no_rate = fact.filter(F.col("line_amount_cad").isNull()).count()
    results.append(CheckResult("fx:every_line_has_cad", "gold.fact_sales", "error", no_rate == 0,
                               _fmt(no_rate) + " lines", "0 lines",
                               "Every line has a GBP to CAD rate for its month, so CAD totals are complete."))
    m_cad = gold["mart_monthly_revenue"].agg(F.sum(F.col("gross_sales_cad") + F.col("cancellations_cad"))).first()[0] or 0
    f_cad = fact.filter(F.col("line_type").isin("sale", "cancellation")).agg(F.sum("line_amount_cad")).first()[0] or 0
    results.append(equals("reconcile:monthly_revenue_cad", "gold.mart_monthly_revenue", m_cad, f_cad,
                          "Monthly revenue in CAD adds up to the fact table.", tolerance=0.005))
    results.append(unique(dcust, "gold.dim_customer", ["customer_id"]))
    results.append(unique(dprod, "gold.dim_product", ["stock_code"]))
    results.append(unique(ddate, "gold.dim_date", ["date_key"]))
    results.append(foreign_key(fact, "gold.fact_sales", "customer_id", dcust, "customer_id"))
    results.append(foreign_key(fact, "gold.fact_sales", "stock_code", dprod, "stock_code"))
    results.append(foreign_key(fact, "gold.fact_sales", "date_key", ddate, "date_key"))
    return results


def to_dataframe(spark, results: list[CheckResult], run_id: str) -> DataFrame:
    ts = datetime.now(timezone.utc)
    rows = [{**asdict(r), "run_id": run_id, "checked_at": ts} for r in results]
    return spark.createDataFrame(rows)


def raise_on_failure(results: list[CheckResult]) -> None:
    failed = [r for r in results if r.severity == "error" and not r.passed]
    if failed:
        lines = "\n".join(f"- {r.check} on {r.table}: observed {r.observed}, expected {r.expected}" for r in failed)
        raise DataQualityError(f"{len(failed)} blocking data quality check(s) failed:\n{lines}")
