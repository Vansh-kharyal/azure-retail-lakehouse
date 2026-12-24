"""Run the whole pipeline on a laptop with local Spark and Delta Lake.

    python scripts/run_local.py                 # build tables, check, write docs/data_dictionary.md
    python scripts/run_local.py --publish       # also publish to Confluence (needs the env vars below)

Confluence settings come from environment variables:
    CONFLUENCE_URL    https://your-site.atlassian.net/wiki
    CONFLUENCE_EMAIL  the account's email
    CONFLUENCE_TOKEN  an API token from id.atlassian.com
    CONFLUENCE_SPACE  space key, e.g. RL
"""
from __future__ import annotations

import argparse
import os
import sys
import time
from pathlib import Path

ROOT = Path(__file__).resolve().parents[1]
sys.path.insert(0, str(ROOT / "src"))

from delta import configure_spark_with_delta_pip  # noqa: E402
from pyspark.sql import SparkSession  # noqa: E402

from retail_lakehouse import pipeline as P  # noqa: E402
from retail_lakehouse.catalog_docs import to_confluence, to_markdown  # noqa: E402
from retail_lakehouse.config import local_settings  # noqa: E402
from retail_lakehouse.confluence import ConfluenceClient  # noqa: E402

PAGE_TITLE = "Retail Lakehouse: Data Dictionary and Quality Report"


def spark_session() -> SparkSession:
    wh = (ROOT / "data" / "_warehouse").as_posix()
    b = (
        SparkSession.builder.appName("retail-lakehouse-local")
        .master("local[*]")
        .config("spark.sql.extensions", "io.delta.sql.DeltaSparkSessionExtension")
        .config("spark.sql.catalog.spark_catalog", "org.apache.spark.sql.delta.catalog.DeltaCatalog")
        .config("spark.sql.warehouse.dir", wh)
        .config("spark.driver.extraJavaOptions", f"-Dderby.system.home={wh}")
        .config("spark.driver.memory", "6g")
        .config("spark.sql.shuffle.partitions", "16")
        .config("spark.sql.session.timeZone", "UTC")
        .enableHiveSupport()
    )
    return configure_spark_with_delta_pip(b).getOrCreate()


def count_source_rows(folder: Path) -> int:
    n = 0
    for f in folder.rglob("*.csv"):
        with f.open(encoding="utf-8") as fh:
            # Descriptions never contain line breaks in this data, so lines minus header = rows.
            n += sum(1 for _ in fh) - 1
    return n


def main() -> None:
    ap = argparse.ArgumentParser()
    ap.add_argument("--publish", action="store_true")
    args = ap.parse_args()

    s = local_settings(str(ROOT / "data"))
    spark = spark_session()
    spark.sparkContext.setLogLevel("ERROR")
    run_id = P.new_run_id()
    t0 = time.time()

    def step(label, fn):
        t = time.time()
        fn()
        print(f"{label:<10} done in {time.time() - t:5.1f}s")

    P.ensure_schemas(spark, s)
    step("bronze", lambda: P.load_bronze_batch(spark, s))
    step("silver", lambda: P.build_silver_tables(spark, s))
    step("gold", lambda: P.build_gold_tables(spark, s))
    source_rows = count_source_rows(Path(s.landing_path))
    results = P.check_quality(spark, s, run_id, source_rows)
    for r in results:
        print(f"  {'PASS' if r.passed else ('WARN' if r.severity == 'warn' else 'FAIL')}  {r.check:<36} {r.observed}")

    summary = P.summarize(spark, s, run_id, results, environment="local Spark")
    (ROOT / "docs" / "data_dictionary.md").write_text(to_markdown(summary), encoding="utf-8")
    print("wrote docs/data_dictionary.md")

    P.gate(results)  # stop here if a blocking check failed: nothing is published

    if args.publish:
        client = ConfluenceClient(os.environ["CONFLUENCE_URL"], os.environ["CONFLUENCE_EMAIL"], os.environ["CONFLUENCE_TOKEN"])
        page = client.upsert_page(os.environ["CONFLUENCE_SPACE"], PAGE_TITLE, to_confluence(summary), message=run_id)
        print(f"published to Confluence, page id {page.get('id')}")
    print(f"total {time.time() - t0:.1f}s")


if __name__ == "__main__":
    main()
