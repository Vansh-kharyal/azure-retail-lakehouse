"""Pipeline steps. The Databricks notebooks and the local runner both call
these, so there is one copy of the logic.

Bronze is loaded incrementally (each legacy file is read once). Silver and
Gold are rebuilt in full on every run: at about one million rows that takes
a few minutes and keeps every run repeatable. See docs/decisions.md.
"""
from __future__ import annotations

from datetime import datetime, timezone

from pyspark.sql import DataFrame, SparkSession

from . import transforms as T
from .catalog_docs import RunSummary, describe_tables
from .config import LAYERS, Settings
from .quality import CheckResult, raise_on_failure, run_checks, to_dataframe

GOLD_TABLES = [
    "fact_sales", "dim_date", "dim_customer", "dim_product",
    "mart_monthly_revenue", "mart_customer_rfm", "mart_cohort_retention", "mart_product_performance",
]
DOC_TABLES = (["bronze.sales_raw", "silver.sales_lines", "silver.quarantine", "silver.duplicates"]
              + [f"gold.{t}" for t in GOLD_TABLES] + ["ops.dq_results"])


def new_run_id() -> str:
    return datetime.now(timezone.utc).strftime("run_%Y%m%d_%H%M%S")


def ensure_schemas(spark: SparkSession, s: Settings) -> None:
    for layer in LAYERS:
        spark.sql(f"CREATE SCHEMA IF NOT EXISTS {s.schema(layer)}")


def write_table(df: DataFrame, s: Settings, name: str, mode: str = "overwrite") -> None:
    layer, table = name.split(".")
    (df.write.format("delta").mode(mode).option("overwriteSchema", "true").saveAsTable(s.table(layer, table)))


# ---------------------------------------------------------------- Bronze

def load_bronze_autoloader(spark: SparkSession, s: Settings) -> None:
    """Databricks: Auto Loader picks up only files it has not seen before.
    availableNow processes everything new, then stops, so the job cluster
    can shut down."""
    raw = (
        spark.readStream.format("cloudFiles")
        .option("cloudFiles.format", "csv")
        .option("header", "true")
        .option("cloudFiles.schemaLocation", f"{s.checkpoint_path}/bronze_schema")
        .load(s.landing_path)
    )
    (
        T.to_bronze(raw).writeStream
        .option("checkpointLocation", f"{s.checkpoint_path}/bronze")
        .trigger(availableNow=True)
        .toTable(s.table("bronze", "sales_raw"))
        .awaitTermination()
    )


def load_bronze_batch(spark: SparkSession, s: Settings) -> None:
    """Laptop: read every legacy file in one batch (Auto Loader is Databricks only)."""
    raw = (
        spark.read.option("header", "true").option("recursiveFileLookup", "true")
        .option("pathGlobFilter", "*.csv").csv(s.landing_path)
    )
    write_table(T.to_bronze(raw), s, "bronze.sales_raw")


# ---------------------------------------------------------------- Silver and Gold

def build_silver_tables(spark: SparkSession, s: Settings) -> None:
    res = T.build_silver(spark.table(s.table("bronze", "sales_raw")))
    write_table(res.lines, s, "silver.sales_lines")
    write_table(res.quarantine, s, "silver.quarantine")
    write_table(res.duplicates, s, "silver.duplicates")


def build_gold_tables(spark: SparkSession, s: Settings) -> None:
    lines = spark.table(s.table("silver", "sales_lines"))
    write_table(T.fact_sales(lines), s, "gold.fact_sales")
    write_table(T.dim_date(lines), s, "gold.dim_date")
    write_table(T.dim_customer(lines), s, "gold.dim_customer")
    write_table(T.dim_product(lines), s, "gold.dim_product")
    fact = spark.table(s.table("gold", "fact_sales"))
    write_table(T.mart_monthly_revenue(fact), s, "gold.mart_monthly_revenue")
    write_table(T.mart_customer_rfm(fact), s, "gold.mart_customer_rfm")
    write_table(T.mart_cohort_retention(fact), s, "gold.mart_cohort_retention")
    write_table(T.mart_product_performance(fact, spark.table(s.table("gold", "dim_product"))), s,
                "gold.mart_product_performance")


# ---------------------------------------------------------------- Quality and docs

def check_quality(spark: SparkSession, s: Settings, run_id: str, source_rows: int | None = None) -> list[CheckResult]:
    t = spark.table
    silver = T.SilverResult(
        lines=t(s.table("silver", "sales_lines")),
        quarantine=t(s.table("silver", "quarantine")),
        duplicates=t(s.table("silver", "duplicates")),
    )
    gold = {name: t(s.table("gold", name)) for name in GOLD_TABLES}
    results = run_checks(t(s.table("bronze", "sales_raw")), silver, gold, source_rows)
    write_table(to_dataframe(spark, results, run_id), s, "ops.dq_results", mode="append")
    return results


def summarize(spark: SparkSession, s: Settings, run_id: str, results: list[CheckResult], environment: str) -> RunSummary:
    tables = describe_tables(spark, s, DOC_TABLES)
    dup = spark.table(s.table("silver", "duplicates")).groupBy("duplicate_type").count().collect()
    quar = spark.table(s.table("silver", "quarantine")).groupBy("quarantine_reason").count().orderBy("count", ascending=False).collect()
    notes = []
    if dup:
        notes.append("Duplicates removed: " + ", ".join(f"{r['duplicate_type']} {r['count']:,}" for r in dup) + ".")
    if quar:
        notes.append("Quarantined: " + ", ".join(f"{r['quarantine_reason']} {r['count']:,}" for r in quar) + ".")
    return RunSummary(run_id, datetime.now(timezone.utc), environment, tables, results, notes)


def gate(results: list[CheckResult]) -> None:
    raise_on_failure(results)
