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
