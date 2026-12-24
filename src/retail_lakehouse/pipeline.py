"""Pipeline steps. The Databricks notebooks and the local runner both call
these, so there is one copy of the logic.

Bronze and Silver load incrementally: Auto Loader reads each legacy file once,
and Silver processes only Bronze rows newer than what it already holds, then
MERGEs them in. Gold is rebuilt from Silver on every run, which takes seconds
and keeps the star schema and marts exactly in step with Silver.
See docs/decisions.md, section 2.
"""
from __future__ import annotations

from datetime import datetime, timezone

from pyspark.sql import DataFrame, SparkSession

from . import transforms as T
from .catalog_docs import RunSummary, describe_tables
from .config import LAYERS, Settings
from .quality import CheckResult, raise_on_failure, run_checks, to_dataframe

GOLD_TABLES = [
    "fact_sales", "dim_date", "dim_customer", "dim_product", "ref_fx_gbp_cad",
    "mart_monthly_revenue", "mart_customer_rfm", "mart_cohort_retention", "mart_product_performance",
    "mart_revenue_forecast",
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
        # Schema drift: never stop or silently drop. Unexpected columns go to _rescued_data,
        # and the quality check schema:no_rescued_data reports them.
        .option("cloudFiles.schemaEvolutionMode", "rescue")
        .option("cloudFiles.inferColumnTypes", "false")
        .load(s.landing_path)
    )
    (
        T.to_bronze(raw).writeStream
        .option("checkpointLocation", f"{s.checkpoint_path}/bronze")
        .option("mergeSchema", "true")  # lets Bronze gain audit columns such as _rescued_data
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

SILVER_TABLES = ("sales_lines", "quarantine", "duplicates")


def build_silver_tables(spark: SparkSession, s: Settings, full_refresh: bool = False) -> dict:
    """Load new Bronze rows into Silver. Returns row counts for this run.

    "New" means rows from source files Silver has not processed yet. Every
    Bronze row lands in exactly one Silver table with its _source_file, so the
    set of files already in Silver is an exact, clock-free watermark. (An
    earlier version compared _ingested_at timestamps; on serverless compute the
    timestamp shifted by the session time zone on its way through Python and
    old rows were reprocessed. The quality gate caught it. See decisions.md.)
    """
    from delta.tables import DeltaTable

    bronze = spark.table(s.table("bronze", "sales_raw"))
    names = {t: s.table("silver", t) for t in SILVER_TABLES}
    first_load = full_refresh or not all(spark.catalog.tableExists(n) for n in names.values())

    if first_load:
        res = T.build_silver(bronze)
        write_table(res.lines, s, "silver.sales_lines")
        write_table(res.quarantine, s, "silver.quarantine")
        write_table(res.duplicates, s, "silver.duplicates")
        return {"mode": "full", "bronze_rows": bronze.count()}

    # Pin each Silver table to its version at the start of this run. Spark is
    # lazy: without the pin, the appends below would re-read Silver after the
    # MERGE and see this batch's own rows as "already loaded".
    versions = {t: DeltaTable.forName(spark, n).history(1).select("version").first()[0] for t, n in names.items()}
    silver = {t: spark.read.option("versionAsOf", versions[t]).table(n) for t, n in names.items()}
    processed = (
        silver["sales_lines"].select("_source_file")
        .unionByName(silver["quarantine"].select("_source_file"))
        .unionByName(silver["duplicates"].select("_source_file"))
        .distinct()
    )
    batch = bronze.join(processed, "_source_file", "left_anti")
    n_new = batch.count()
    if n_new == 0:
        return {"mode": "incremental", "bronze_rows": 0}

    existing = silver["sales_lines"].select("line_key", "_source_file").unionByName(
        silver["quarantine"].select("line_key", "_source_file")
    )
    res = T.build_silver(batch, existing)
    (
        DeltaTable.forName(spark, names["sales_lines"]).alias("t")
        .merge(res.lines.alias("s"), "t.line_key = s.line_key")
        .whenNotMatchedInsertAll()
        .execute()
    )
    write_table(res.quarantine, s, "silver.quarantine", mode="append")
    write_table(res.duplicates, s, "silver.duplicates", mode="append")
    return {"mode": "incremental", "bronze_rows": n_new, "silver_versions": versions}


def build_gold_tables(spark: SparkSession, s: Settings) -> None:
    lines = spark.table(s.table("silver", "sales_lines"))
    write_table(T.fx_rates(spark), s, "gold.ref_fx_gbp_cad")
    write_table(T.fact_sales(lines, spark.table(s.table("gold", "ref_fx_gbp_cad"))), s, "gold.fact_sales")
    write_table(T.dim_date(lines), s, "gold.dim_date")
    write_table(T.dim_customer(lines), s, "gold.dim_customer")
    write_table(T.dim_product(lines), s, "gold.dim_product")
    fact = spark.table(s.table("gold", "fact_sales"))
    write_table(T.mart_monthly_revenue(fact), s, "gold.mart_monthly_revenue")
    write_table(T.mart_revenue_forecast(spark.table(s.table("gold", "mart_monthly_revenue"))), s, "gold.mart_revenue_forecast")
    write_table(T.mart_customer_rfm(fact), s, "gold.mart_customer_rfm")
    write_table(T.mart_cohort_retention(fact), s, "gold.mart_cohort_retention")
    write_table(T.mart_product_performance(fact, spark.table(s.table("gold", "dim_product"))), s,
                "gold.mart_product_performance")


# ---------------------------------------------------------------- Quality and docs

def count_source_rows(spark: SparkSession, s: Settings) -> int:
    """Rows in the legacy files themselves: all lines minus one header per file.
    Descriptions in this data never contain line breaks, so a line is a row."""
    from pyspark.sql import functions as F

    text = (
        spark.read.option("recursiveFileLookup", "true").option("pathGlobFilter", "*.csv")
        .text(s.landing_path).select(F.col("_metadata.file_path").alias("f"))
    )
    agg = text.agg(F.count("*").alias("lines"), F.countDistinct("f").alias("files")).first()
    return agg["lines"] - agg["files"]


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
    create_reporting_views(spark, s)
    return results


# ---------------------------------------------------------------- Reporting views

# Views that BI tools (Power BI, the CSV export) read as they are, so the shaping logic lives
# in the lakehouse once instead of being copied into each report. {gold} and {ops} are schemas.
REPORTING_VIEWS = {
    "gold.bi_sales_daily": """
        SELECT CAST(invoice_ts AS DATE) AS sale_date, country, line_type,
               COUNT(DISTINCT invoice) AS invoices,
               COUNT(DISTINCT customer_id) AS customers,
               SUM(quantity) AS units,
               CAST(SUM(line_amount_cad) AS DECIMAL(18,2)) AS amount_cad
        FROM {gold}.fact_sales
        GROUP BY CAST(invoice_ts AS DATE), country, line_type""",
    "gold.bi_customer_rfm": """
        SELECT r.*, c.country, c.cohort_month
        FROM {gold}.mart_customer_rfm r JOIN {gold}.dim_customer c USING (customer_id)""",
    "ops.bi_quality_latest": """
        SELECT run_id, `check` AS check_name, `table` AS table_name, severity, passed,
               description, observed, expected, checked_at
        FROM {ops}.dq_results
        WHERE run_id = (SELECT max_by(run_id, checked_at) FROM {ops}.dq_results)""",
}


def create_reporting_views(spark: SparkSession, s: Settings) -> None:
    for name, sql in REPORTING_VIEWS.items():
        layer, view = name.split(".")
        body = sql.format(gold=s.schema("gold"), ops=s.schema("ops"))
        spark.sql(f"CREATE OR REPLACE VIEW {s.table(layer, view)} AS {body}")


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


def apply_catalog_docs(spark: SparkSession, s: Settings) -> int:
    """Write table and column descriptions, and a layer tag, into Unity Catalog so
    they show in Catalog Explorer and search. Gold is rewritten every run, so this
    runs every run. Returns the number of statements applied."""
    from .catalog_docs import COLUMN_DOCS, TABLE_DOCS

    def q(text: str) -> str:
        return text.replace("\\", "\\\\").replace("'", "\\'")

    n = 0
    for short in DOC_TABLES:
        layer, table = short.split(".")
        full = s.table(layer, table)
        spark.sql(f"COMMENT ON TABLE {full} IS '{q(TABLE_DOCS.get(short, ''))}'")
        n += 1
        for col in spark.table(full).columns:
            if col in COLUMN_DOCS:
                spark.sql(f"ALTER TABLE {full} ALTER COLUMN `{col}` COMMENT '{q(COLUMN_DOCS[col])}'")
                n += 1
        if s.catalog:  # tags are a Unity Catalog feature
            spark.sql(f"ALTER TABLE {full} SET TAGS ('layer' = '{layer}', 'project' = 'retail-lakehouse')")
            n += 1
    return n


def gate(results: list[CheckResult]) -> None:
    raise_on_failure(results)
