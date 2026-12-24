# Databricks notebook source
# MAGIC %md
# MAGIC ## 04 Quality gate and Confluence publish
# MAGIC Runs every data quality check and saves the results to `ops.dq_results`.
# MAGIC If a blocking check fails, the task fails and nothing is published. Otherwise the
# MAGIC Confluence data dictionary page is updated with this run's schemas, row counts and results.
# MAGIC
# MAGIC Credentials live in the Databricks secret scope `confluence`
# MAGIC (keys: url, email, token, space), never in code.

# COMMAND ----------

# MAGIC %run ./_common

# COMMAND ----------

from retail_lakehouse.catalog_docs import to_confluence, to_markdown
from retail_lakehouse.confluence import ConfluenceClient

PAGE_TITLE = "Retail Lakehouse: Data Dictionary and Quality Report"

source_rows = P.count_source_rows(spark, settings)
print(f"rows in legacy files: {source_rows:,}")
results = P.check_quality(spark, settings, run_id, source_rows)
display(spark.table(settings.table("ops", "dq_results")).filter(f"run_id = '{run_id}'"))

# COMMAND ----------

print(f"Unity Catalog descriptions and tags applied: {P.apply_catalog_docs(spark, settings)} statements")
summary = P.summarize(spark, settings, run_id, results, environment="Azure Databricks")
P.gate(results)  # raises DataQualityError if any blocking check failed

# The same content as Markdown, kept in a table so docs/data_dictionary.md in the repo can be
# refreshed from the latest passing run (scripts/pull_data_dictionary.ps1).
P.write_table(spark.createDataFrame([(run_id, to_markdown(summary))], "run_id string, markdown string"),
              settings, "ops.docs_snapshot")

# COMMAND ----------

dbutils.widgets.text("publish_confluence", "true")
if dbutils.widgets.get("publish_confluence").lower() != "true":
    print(f"Confluence publish switched off for this run. {summary.passed}/{len(results)} checks passed.")
    dbutils.notebook.exit("not published")

secret = lambda k: dbutils.secrets.get("confluence", k)  # noqa: E731
client = ConfluenceClient(secret("url"), secret("email"), secret("token"))
page = client.upsert_page(secret("space"), PAGE_TITLE, to_confluence(summary), message=run_id)
print(f"Confluence page updated: id {page.get('id')}, {summary.passed}/{len(results)} checks passed")
