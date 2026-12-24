"""Bronze, Silver and Gold transformations.

Every function takes DataFrames and returns DataFrames. Nothing here reads or
writes storage (the only file read is the small exchange rate table shipped
with the code), so the same logic is unit tested on a laptop and run on
Databricks.
"""
from __future__ import annotations

import csv
from dataclasses import dataclass
from datetime import date
from decimal import Decimal
from pathlib import Path

from pyspark.sql import DataFrame, Window
from pyspark.sql import functions as F

# Column names in the legacy export -> names in the lakehouse.
RAW_TO_BRONZE = {
    "Invoice": "invoice",
    "StockCode": "stock_code",
    "Description": "description",
    "Quantity": "quantity",
    "InvoiceDate": "invoice_date",
    "Price": "unit_price",
    "Customer ID": "customer_id",
    "Country": "country",
}
BUSINESS_COLUMNS = list(RAW_TO_BRONZE.values())

# Stock codes that are not products: postage, fees, manual entries, tests, gift vouchers.
NON_PRODUCT_CODES = r"^(POST|DOT|M|C2|D|S|B|BANK CHARGES|AMAZONFEE|CRUK|PADS|ADJUST\d*|TEST\d+|GIFT_.*)$"

LEGACY_TS_FORMAT = "MM/dd/yyyy HH:mm"
GUEST = "GUEST"

# Monthly average GBP -> CAD rates (Bank of Canada noon rate, monthly average,
# Statistics Canada table 10-10-0009-01). Reports are in Canadian dollars; each
# line is translated at the average rate for its month, as IAS 21 allows for
# income items. The original GBP amounts are kept next to the CAD ones.
FX_FILE = Path(__file__).parent / "reference" / "fx_gbp_cad_monthly.csv"


def fx_rates(spark) -> DataFrame:
    """The reference rate table as a DataFrame: month (date), gbp_to_cad."""
    with FX_FILE.open(newline="", encoding="utf-8") as f:
        rows = [(date.fromisoformat(r["month"]), Decimal(r["gbp_to_cad"])) for r in csv.DictReader(f)]
    return spark.createDataFrame(rows, "month date, gbp_to_cad decimal(12,8)")


# ---------------------------------------------------------------- Bronze

def to_bronze(raw: DataFrame) -> DataFrame:
    """Keep the legacy data exactly as it arrived (all text), rename columns,
    and record which file each row came from and when it was loaded."""
    cols = [F.col(f"`{src}`").cast("string").alias(dst) for src, dst in RAW_TO_BRONZE.items()]
    # Auto Loader puts values from unexpected or renamed columns in _rescued_data
    # (schema drift). A plain batch read has no such column, so it is null there.
    rescued = F.col("_rescued_data") if "_rescued_data" in raw.columns else F.lit(None).cast("string")
    return raw.select(
        *cols,
        rescued.alias("_rescued_data"),
        F.col("_metadata.file_path").alias("_source_file"),
        F.current_timestamp().alias("_ingested_at"),
    )


# ---------------------------------------------------------------- Silver

@dataclass
class SilverResult:
    lines: DataFrame        # clean, typed rows the business can use
    quarantine: DataFrame   # rows that failed a rule, with the reason
    duplicates: DataFrame   # exact repeats that were removed, with the type of repeat


def _blank_to_null(c: str):
    return F.when(F.trim(F.col(c)) == "", None).otherwise(F.trim(F.col(c)))


def standardize(bronze: DataFrame) -> DataFrame:
    """Trim text and convert types. A value that cannot be converted becomes
    null here and is caught by the quarantine rules, so nothing fails silently."""
    return bronze.select(
        F.trim("invoice").alias("invoice"),
        F.upper(F.trim("stock_code")).alias("stock_code"),
        _blank_to_null("description").alias("description"),
        F.expr("try_cast(trim(quantity) AS INT)").alias("quantity"),
        F.expr(f"try_to_timestamp(trim(invoice_date), '{LEGACY_TS_FORMAT}')").alias("invoice_ts"),
        F.expr("try_cast(trim(unit_price) AS DECIMAL(18,3))").alias("unit_price"),
        _blank_to_null("customer_id").alias("customer_id"),
        _blank_to_null("country").alias("country"),
        "_source_file",
        "_ingested_at",
    )


def add_line_type(df: DataFrame) -> DataFrame:
    """Non-product codes are checked before the C prefix: a reversed Amazon fee
    or bank charge is a fee correction, not a cancelled product sale."""
    return df.withColumn(
        "line_type",
        F.when(F.col("invoice").startswith("A"), "adjustment")
        .when(F.col("stock_code").rlike(NON_PRODUCT_CODES), "non_product")
        .when(F.col("invoice").startswith("C"), "cancellation")
        .otherwise("sale"),
    )


def quarantine_reason(df: DataFrame) -> DataFrame:
    """First rule a row breaks, or null if it passes them all."""
    is_sale = F.col("line_type") == "sale"
    return df.withColumn(
        "quarantine_reason",
        F.when(F.col("invoice_ts").isNull(), "unreadable_date")
        .when(F.col("quantity").isNull(), "unreadable_quantity")
        .when(F.col("unit_price").isNull(), "unreadable_price")
        .when((F.col("unit_price") < 0) & (F.col("line_type") != "adjustment"), "negative_price")
        .when(F.col("quantity") == 0, "zero_quantity")
        .when(is_sale & (F.col("unit_price") == 0), "zero_price_sale")
        .when(is_sale & (F.col("quantity") < 0), "negative_quantity_not_cancelled"),
    )


KEY_COLUMNS = ["invoice", "stock_code", "description", "quantity", "invoice_ts", "unit_price", "customer_id", "country"]


def add_line_key(df: DataFrame) -> DataFrame:
    """One hash per distinct line. Two rows with the same value in every
    business column get the same key; nulls are made explicit so they compare."""
    parts = [F.coalesce(F.col(c).cast("string"), F.lit("<null>")) for c in KEY_COLUMNS]
    return df.withColumn("line_key", F.sha2(F.concat_ws("||", *parts), 256))


def build_silver(bronze: DataFrame, existing: DataFrame | None = None) -> SilverResult:
    """Split Bronze rows into clean lines, quarantine and duplicates.

    `existing` holds (line_key, _source_file) for every line already in Silver
    (clean or quarantined). Rows matching it are duplicates of earlier loads,
    which is how the overlap between the two legacy extracts is caught even
    when the extracts arrive in different runs. Leave it out for a full load.
    """
    typed = add_line_key(add_line_type(standardize(bronze)))

    def dup_type(this_file, kept_file):
        return F.when(this_file == kept_file, "repeated_in_same_file").otherwise("overlap_between_extracts")

    # The first copy of a line ever loaded is kept. A later copy is labelled by
    # where that kept copy came from: the same file, or another extract. Copies
    # of lines from earlier runs are compared with the earlier file, so the label
    # is the same whether the extracts arrive together or in separate runs.
    w = Window.partitionBy("line_key").orderBy("_source_file", "_ingested_at")
    ranked = typed.withColumn("_rn", F.row_number().over(w)).withColumn("_kept_from", F.first("_source_file").over(w))
    if existing is not None:
        prior = existing.select("line_key", F.col("_source_file").alias("_prior_file")).dropDuplicates(["line_key"])
        ranked = (
            ranked.join(prior, "line_key", "left")
            .withColumn("_seen", F.col("_prior_file").isNotNull())
            .withColumn("_kept_from", F.coalesce("_prior_file", "_kept_from"))
            .drop("_prior_file")
        )
    else:
        ranked = ranked.withColumn("_seen", F.lit(False))

    is_dup = (F.col("_rn") > 1) | F.col("_seen")
    duplicates = (
        ranked.filter(is_dup)
        .withColumn("duplicate_type", dup_type(F.col("_source_file"), F.col("_kept_from")))
        .drop("_rn", "_kept_from", "_seen")
    )
    unique = ranked.filter(~is_dup).drop("_rn", "_kept_from", "_seen")

    checked = quarantine_reason(unique)
    quarantine = checked.filter(F.col("quarantine_reason").isNotNull())
    lines = (
        checked.filter(F.col("quarantine_reason").isNull())
        .drop("quarantine_reason")
        .withColumn("line_amount", (F.col("quantity") * F.col("unit_price")).cast("decimal(18,3)"))
    )
    return SilverResult(lines=lines, quarantine=quarantine, duplicates=duplicates)


# ---------------------------------------------------------------- Gold: star schema

def dim_date(lines: DataFrame) -> DataFrame:
    bounds = lines.agg(F.min(F.to_date("invoice_ts")).alias("lo"), F.max(F.to_date("invoice_ts")).alias("hi"))
    d = bounds.select(F.explode(F.sequence("lo", "hi")).alias("date"))
    return d.select(
        F.date_format("date", "yyyyMMdd").cast("int").alias("date_key"),
        "date",
        F.year("date").alias("year"),
        F.quarter("date").alias("quarter"),
        F.month("date").alias("month"),
        F.date_format("date", "MMMM").alias("month_name"),
        F.trunc("date", "month").alias("month_start"),
        F.weekofyear("date").alias("week_of_year"),
        F.date_format("date", "EEEE").alias("day_name"),
        F.dayofweek("date").isin(1, 7).alias("is_weekend"),
    )


def _most_common(df: DataFrame, key: str, value: str, alias: str) -> DataFrame:
    counts = df.filter(F.col(value).isNotNull()).groupBy(key, value).count()
    w = Window.partitionBy(key).orderBy(F.desc("count"), value)
    return counts.withColumn("_rn", F.row_number().over(w)).filter("_rn = 1").select(key, F.col(value).alias(alias))


def dim_product(lines: DataFrame) -> DataFrame:
    stats = lines.groupBy("stock_code").agg(
        F.min(F.to_date("invoice_ts")).alias("first_sold"),
        F.max(F.to_date("invoice_ts")).alias("last_sold"),
    )
    return (
        stats.join(_most_common(lines, "stock_code", "description", "description"), "stock_code", "left")
        .withColumn("is_product", ~F.col("stock_code").rlike(NON_PRODUCT_CODES))
        .select("stock_code", "description", "is_product", "first_sold", "last_sold")
    )


def dim_customer(lines: DataFrame) -> DataFrame:
    known = lines.filter(F.col("customer_id").isNotNull())
    first = known.filter(F.col("line_type") == "sale").groupBy("customer_id").agg(
        F.min(F.to_date("invoice_ts")).alias("first_purchase_date")
    )
    customers = (
        known.select("customer_id").distinct()
        .join(_most_common(known, "customer_id", "country", "country"), "customer_id", "left")
        .join(first, "customer_id", "left")
        .withColumn("cohort_month", F.trunc("first_purchase_date", "month"))
        .withColumn("is_guest", F.lit(False))
    )
    spark = lines.sparkSession
    guest = spark.createDataFrame(
        [(GUEST, None, None, None, True)],
        "customer_id string, country string, first_purchase_date date, cohort_month date, is_guest boolean",
    )
    return customers.select(guest.columns).unionByName(guest)


def fact_sales(lines: DataFrame, fx: DataFrame | None = None) -> DataFrame:
    """One row per clean line, in GBP and in CAD. A month with no rate gives a
    null CAD amount, which the quality gate blocks."""
    fx = fx if fx is not None else fx_rates(lines.sparkSession)
    rates = F.broadcast(fx.select(F.col("month").alias("_fx_month"), F.col("gbp_to_cad").alias("fx_gbp_to_cad")))
    return (
        lines.withColumn("_fx_month", F.trunc("invoice_ts", "month"))
        .join(rates, "_fx_month", "left")
        .select(
            "invoice",
            "stock_code",
            F.coalesce("customer_id", F.lit(GUEST)).alias("customer_id"),
            "country",
            F.date_format("invoice_ts", "yyyyMMdd").cast("int").alias("date_key"),
            "invoice_ts",
            "quantity",
            "unit_price",
            "line_amount",
            "fx_gbp_to_cad",
            F.round(F.col("line_amount") * F.col("fx_gbp_to_cad"), 2).cast("decimal(18,2)").alias("line_amount_cad"),
            "line_type",
        )
    )


# ---------------------------------------------------------------- Gold: business marts

def _amount_where(line_type: str, col: str = "line_amount"):
    return F.sum(F.when(F.col("line_type") == line_type, F.col(col)).otherwise(0))


def mart_monthly_revenue(fact: DataFrame) -> DataFrame:
    """Monthly revenue for finance: product sales, cancellations, net revenue
    and other charges (postage, fees) kept apart."""
    sales = F.col("line_type") == "sale"
    m = (
        fact.withColumn("month", F.trunc("invoice_ts", "month"))
        .groupBy("month")
        .agg(
            _amount_where("sale").alias("gross_sales"),
            _amount_where("cancellation").alias("cancellations"),
            _amount_where("non_product").alias("other_charges"),
            _amount_where("sale", "line_amount_cad").alias("gross_sales_cad"),
            _amount_where("cancellation", "line_amount_cad").alias("cancellations_cad"),
            _amount_where("non_product", "line_amount_cad").alias("other_charges_cad"),
            F.max("fx_gbp_to_cad").alias("fx_gbp_to_cad"),
            F.countDistinct(F.when(sales, F.col("invoice"))).alias("orders"),
            F.countDistinct(F.when(sales & (F.col("customer_id") != GUEST), F.col("customer_id"))).alias("customers"),
            F.max("invoice_ts").alias("_last_ts"),
        )
    )
    # Only the last month in the data can be cut short. Earlier months that end
    # early (the shop closes over Christmas) are complete.
    final_month = m.agg(F.max("month").alias("_final")).first()["_final"]
    last_day = F.last_day("month")
    return (
        m.withColumn("net_product_revenue", F.col("gross_sales") + F.col("cancellations"))
        .withColumn("net_product_revenue_cad", F.col("gross_sales_cad") + F.col("cancellations_cad"))
        .withColumn("avg_order_value", F.round(F.try_divide(F.col("gross_sales"), F.col("orders")), 2))
        .withColumn("avg_order_value_cad", F.round(F.try_divide(F.col("gross_sales_cad"), F.col("orders")), 2))
        .withColumn("cancellation_rate", F.round(F.try_divide(-F.col("cancellations"), F.col("gross_sales")), 4))
        .withColumn("is_partial_month", (F.col("month") == F.lit(final_month)) & (F.to_date("_last_ts") < F.date_sub(last_day, 2)))
        .drop("_last_ts")
        .orderBy("month")
    )


def mart_customer_rfm(fact: DataFrame) -> DataFrame:
    """Recency, frequency and monetary scores (1 to 5) and a plain-English
    segment for every known customer."""
    known = fact.filter((F.col("customer_id") != GUEST) & F.col("line_type").isin("sale", "cancellation"))
    snapshot = known.agg(F.date_add(F.max(F.to_date("invoice_ts")), 1).alias("snap"))
    base = (
        known.groupBy("customer_id")
        .agg(
            F.max(F.when(F.col("line_type") == "sale", F.to_date("invoice_ts"))).alias("last_purchase"),
            F.countDistinct(F.when(F.col("line_type") == "sale", F.col("invoice"))).alias("frequency"),
            F.sum("line_amount").alias("monetary"),
            F.sum("line_amount_cad").alias("monetary_cad"),
        )
        .filter(F.col("frequency") > 0)
        .crossJoin(snapshot)
        .withColumn("recency_days", F.datediff("snap", "last_purchase"))
        .drop("snap")
    )
    w = Window.orderBy
    scored = (
        base.withColumn("r_score", F.ntile(5).over(w(F.desc("recency_days"))))
        .withColumn("f_score", F.ntile(5).over(w("frequency")))
        .withColumn("m_score", F.ntile(5).over(w("monetary")))
    )
    r, f = F.col("r_score"), F.col("f_score")
    return scored.withColumn(
        "segment",
        F.when((r >= 4) & (f >= 4), "Champions")
        .when(f >= 4, "Loyal")
        .when((r >= 4) & (f <= 2), "New or occasional")
        .when((r <= 2) & (f >= 3), "At risk")
        .when((r <= 2) & (f <= 2), "Lost")
        .otherwise("Needs attention"),
    )


def mart_cohort_retention(fact: DataFrame) -> DataFrame:
    """Share of each month's new customers who buy again 1, 2, 3... months later."""
    active = (
        fact.filter((F.col("customer_id") != GUEST) & (F.col("line_type") == "sale"))
        .select("customer_id", F.trunc("invoice_ts", "month").alias("month"))
        .distinct()
    )
    cohorts = active.groupBy("customer_id").agg(F.min("month").alias("cohort_month"))
    joined = active.join(cohorts, "customer_id").withColumn(
        "months_since_first", F.months_between("month", "cohort_month").cast("int")
    )
    counts = joined.groupBy("cohort_month", "months_since_first").agg(F.countDistinct("customer_id").alias("customers"))
    size = counts.filter("months_since_first = 0").select("cohort_month", F.col("customers").alias("cohort_size"))
    return (
        counts.join(size, "cohort_month")
        .withColumn("retention_rate", F.round(F.try_divide(F.col("customers"), F.col("cohort_size")), 4))
        .orderBy("cohort_month", "months_since_first")
    )


def mart_product_performance(fact: DataFrame, products: DataFrame) -> DataFrame:
    p = fact.join(products.filter("is_product").select("stock_code", "description"), "stock_code")
    agg = p.groupBy("stock_code", "description").agg(
        F.sum(F.when(F.col("line_type") == "sale", F.col("quantity")).otherwise(0)).alias("units_sold"),
        F.sum(F.when(F.col("line_type") == "cancellation", -F.col("quantity")).otherwise(0)).alias("units_cancelled"),
        _amount_where("sale").alias("gross_sales"),
        _amount_where("sale", "line_amount_cad").alias("gross_sales_cad"),
        F.countDistinct(F.when((F.col("line_type") == "sale") & (F.col("customer_id") != GUEST), F.col("customer_id"))).alias("customers"),
    )
    return (
        agg.withColumn("cancel_rate", F.round(F.try_divide(F.col("units_cancelled"), F.col("units_sold")), 4))
        .withColumn("revenue_rank", F.dense_rank().over(Window.orderBy(F.desc("gross_sales"))))
    )


# ---------------------------------------------------------------- Gold: forecast

FORECAST_MODEL = "seasonal_naive"


def mart_revenue_forecast(monthly: DataFrame, horizon: int = 12) -> DataFrame:
    """Monthly net revenue forecast (CAD) using last year's value for the same month.

    With two years of history this simple model beat SARIMA and a growth-adjusted
    version in backtests (scripts/forecast_backtest.py, decision 15). Output rows:
    - backtest: each past month that has a value 12 months earlier, with the
      forecast that model would have made and its error;
    - forecast: the next `horizon` months, with a range of +/- the backtest
      mean absolute percentage error (MAPE).
    The partial final month is left out of both.
    """
    rows = (
        monthly.filter(~F.col("is_partial_month"))
        .select("month", F.col("net_product_revenue_cad").cast("double").alias("v"))
        .orderBy("month")
        .collect()
    )
    actual = {r["month"]: r["v"] for r in rows}

    def shift(d: date, months: int) -> date:
        m = d.month - 1 + months
        return date(d.year + m // 12, m % 12 + 1, 1)

    out, errors = [], []
    for m, v in actual.items():
        base = actual.get(shift(m, -12))
        if base is None:
            continue
        err = (base - v) / v
        errors.append(abs(err))
        out.append((m, "backtest", v, base, None, None, round(err, 4)))
    mape = sum(errors) / len(errors) if errors else None
    last = max(actual) if actual else None
    for i in range(1, horizon + 1 if last else 1):
        m = shift(last, i)
        f = actual.get(shift(m, -12))
        if f is None:
            break
        low, high = (f * (1 - mape), f * (1 + mape)) if mape is not None else (None, None)
        out.append((m, "forecast", None, f, low, high, None))
    schema = ("month date, row_type string, actual_cad double, forecast_cad double, "
              "low_cad double, high_cad double, error_pct double")
    df = monthly.sparkSession.createDataFrame(out, schema)
    return (
        df.withColumn("model", F.lit(FORECAST_MODEL))
        .withColumn("backtest_mape", F.lit(round(mape, 4) if mape is not None else None).cast("double"))
        .orderBy("month")
    )
