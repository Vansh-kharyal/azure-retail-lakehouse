"""Integration test on real Delta tables: two deliveries in separate runs,
then a rerun. This is the scenario that broke on serverless when the
watermark was a timestamp; it must give the same answer as one full load."""
from conftest import A, B
from pyspark.sql import functions as F

from retail_lakehouse import pipeline as P
from retail_lakehouse.config import Settings


def counts(spark, s):
    t = lambda n: spark.table(s.table("silver", n))  # noqa: E731
    dup = {r["duplicate_type"]: r["count"] for r in t("duplicates").groupBy("duplicate_type").count().collect()}
    return t("sales_lines").count(), t("quarantine").count(), dup


def test_two_deliveries_then_rerun(spark, bronze, tmp_path):
    s = Settings(landing_path=str(tmp_path), checkpoint_path=str(tmp_path / "_cp"))
    for layer in ("bronze", "silver"):
        spark.sql(f"DROP SCHEMA IF EXISTS {layer} CASCADE")
    P.ensure_schemas(spark, s)

    # Delivery 1: first extract only -> full load.
    P.write_table(bronze.filter(F.col("_source_file") == A), s, "bronze.sales_raw")
    assert P.build_silver_tables(spark, s)["mode"] == "full"

    # Delivery 2: second extract appended to Bronze -> incremental MERGE.
    P.write_table(bronze.filter(F.col("_source_file") == B), s, "bronze.sales_raw", mode="append")
    stats = P.build_silver_tables(spark, s)
    assert stats["mode"] == "incremental"
    assert stats["bronze_rows"] == bronze.filter(F.col("_source_file") == B).count()

    lines, quarantined, dup = counts(spark, s)
    assert lines + quarantined + sum(dup.values()) == bronze.count()
    assert dup == {"overlap_between_extracts": 3, "repeated_in_same_file": 1}
    assert lines == 9

    # Rerun with nothing new: no rows processed, nothing changes (idempotent).
    assert P.build_silver_tables(spark, s)["bronze_rows"] == 0
    assert counts(spark, s) == (lines, quarantined, dup)


def test_reporting_views_match_the_tables(spark, bronze, tmp_path):
    from retail_lakehouse import transforms as T
    from retail_lakehouse.quality import run_checks, to_dataframe

    s = Settings(landing_path=str(tmp_path), checkpoint_path=str(tmp_path / "_cp"))
    for layer in ("gold", "ops"):
        spark.sql(f"DROP SCHEMA IF EXISTS {layer} CASCADE")
    P.ensure_schemas(spark, s)
    silver = T.build_silver(bronze)
    fact = T.fact_sales(silver.lines)
    P.write_table(fact, s, "gold.fact_sales")
    P.write_table(T.dim_customer(silver.lines), s, "gold.dim_customer")
    P.write_table(T.mart_customer_rfm(fact), s, "gold.mart_customer_rfm")
    gold = {"fact_sales": fact, "dim_date": T.dim_date(silver.lines), "dim_customer": T.dim_customer(silver.lines),
            "dim_product": T.dim_product(silver.lines), "mart_monthly_revenue": T.mart_monthly_revenue(fact)}
    results = run_checks(bronze, silver, gold)
    at = lambda ts: F.lit(ts).cast("timestamp")  # noqa: E731
    P.write_table(to_dataframe(spark, results, "run_old").withColumn("checked_at", at("2026-01-01 08:00:00")),
                  s, "ops.dq_results")
    P.write_table(to_dataframe(spark, results, "run_new").withColumn("checked_at", at("2026-01-02 08:00:00")),
                  s, "ops.dq_results", mode="append")
    P.create_reporting_views(spark, s)

    daily = spark.table(s.table("gold", "bi_sales_daily"))
    assert daily.agg(F.sum("amount_cad")).first()[0] == fact.agg(F.sum("line_amount_cad")).first()[0]
    assert spark.table(s.table("gold", "bi_customer_rfm")).count() == spark.table(s.table("gold", "mart_customer_rfm")).count()
    latest = spark.table(s.table("ops", "bi_quality_latest"))
    assert latest.count() == len(results)
    assert {r["run_id"] for r in latest.select("run_id").distinct().collect()} == {"run_new"}
