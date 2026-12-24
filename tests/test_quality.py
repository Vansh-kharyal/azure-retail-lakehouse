import pytest

from retail_lakehouse import transforms as T
from retail_lakehouse.quality import DataQualityError, raise_on_failure, run_checks


def gold_tables(lines):
    fact = T.fact_sales(lines)
    prod = T.dim_product(lines)
    return {
        "fact_sales": fact,
        "dim_date": T.dim_date(lines),
        "dim_customer": T.dim_customer(lines),
        "dim_product": prod,
        "mart_monthly_revenue": T.mart_monthly_revenue(fact),
    }


def test_clean_run_passes_blocking_checks(bronze):
    silver = T.build_silver(bronze)
    results = run_checks(bronze, silver, gold_tables(silver.lines), source_rows=bronze.count())
    failed = [r.check for r in results if r.severity == "error" and not r.passed]
    assert failed == []
    raise_on_failure(results)  # does not raise


def test_lost_rows_are_caught(bronze):
    silver = T.build_silver(bronze)
    results = run_checks(bronze, silver, gold_tables(silver.lines), source_rows=bronze.count() + 5)
    with pytest.raises(DataQualityError, match="migration:source_to_bronze"):
        raise_on_failure(results)


def test_gold_that_drifts_from_silver_is_caught(bronze):
    silver = T.build_silver(bronze)
    gold = gold_tables(silver.lines)
    gold["fact_sales"] = gold["fact_sales"].limit(3)
    failed = {r.check for r in run_checks(bronze, silver, gold) if not r.passed}
    assert {"reconcile:row_count", "reconcile:total_amount"} <= failed


def test_schema_drift_is_reported(bronze):
    from pyspark.sql import functions as F

    drifted = bronze.withColumn(
        "_rescued_data", F.when(F.col("invoice") == "1001", F.lit('{"Discount":"5%"}'))
    )
    silver = T.build_silver(drifted)
    results = {r.check: r for r in run_checks(drifted, silver, gold_tables(silver.lines))}
    drift = results["schema:no_rescued_data"]
    assert not drift.passed and drift.severity == "warn" and drift.observed.startswith("2 ")


def test_month_without_exchange_rate_is_caught(bronze, spark):
    silver = T.build_silver(bronze)
    gold = gold_tables(silver.lines)
    only_dec = T.fx_rates(spark).filter("month = DATE'2010-12-01'")
    fact = T.fact_sales(silver.lines, only_dec)
    gold["fact_sales"], gold["mart_monthly_revenue"] = fact, T.mart_monthly_revenue(fact)
    failed = {r.check for r in run_checks(bronze, silver, gold) if not r.passed}
    assert "fx:every_line_has_cad" in failed


def test_very_large_sale_line_is_flagged_but_does_not_block(bronze, spark):
    from pyspark.sql import functions as F
    silver = T.build_silver(bronze)
    gold = gold_tables(silver.lines)
    clean = {r.check: r for r in run_checks(bronze, silver, gold)}
    assert clean["outlier:sale_line_over_25k"].passed
    big = gold["fact_sales"].withColumn(
        "line_amount", F.when(F.col("invoice") == "1002", F.lit(30000).cast("decimal(18,3)")).otherwise(F.col("line_amount")))
    gold["fact_sales"] = big
    flagged = {r.check: r for r in run_checks(bronze, silver, gold)}["outlier:sale_line_over_25k"]
    assert not flagged.passed and flagged.severity == "warn"
    assert flagged.observed == "1 open"


def test_big_sale_line_reversed_soon_after_is_not_flagged(bronze):
    from pyspark.sql import functions as F

    from retail_lakehouse.quality import big_sale_lines
    silver = T.build_silver(bronze)
    fact = T.fact_sales(silver.lines)
    is_sale = (F.col("invoice") == "1002") & (F.col("stock_code") == "85123A")
    sale_ts = fact.filter(is_sale).first()["invoice_ts"]
    big = fact.withColumn("line_amount", F.when(is_sale, F.lit(30000).cast("decimal(18,3)")).otherwise(F.col("line_amount")))
    # Same customer credits the exact amount 10 minutes later: an entry mistake already corrected.
    reversed_ = big.withColumn("line_amount", F.when(F.col("invoice") == "C1005", F.lit(-30000).cast("decimal(18,3)"))
                               .otherwise(F.col("line_amount"))) \
                   .withColumn("invoice_ts", F.when(F.col("invoice") == "C1005", F.lit(sale_ts) + F.expr("INTERVAL 10 MINUTES"))
                               .otherwise(F.col("invoice_ts")))
    result = big_sale_lines(reversed_)
    assert result.passed and result.observed == "0 open (1 reversed within 10 minutes)"
    # The real credit came five days later, outside the window, so the line stays open.
    late = big.withColumn("line_amount", F.when(F.col("invoice") == "C1005", F.lit(-30000).cast("decimal(18,3)"))
                          .otherwise(F.col("line_amount")))
    assert not big_sale_lines(late).passed
