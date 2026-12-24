# Databricks notebook source
# MAGIC %md
# MAGIC ## 02 Silver: clean, type, dedupe, quarantine (incremental)
# MAGIC Only Bronze rows newer than what Silver already holds are processed, then MERGEd in.
# MAGIC Every Bronze row ends up in exactly one of three tables: `sales_lines` (clean),
# MAGIC `quarantine` (broke a rule, with the reason) or `duplicates` (exact repeat, with the type).
# MAGIC Set the job parameter `full_refresh` to true to rebuild Silver from all of Bronze.

# COMMAND ----------

# MAGIC %run ./_common

# COMMAND ----------

dbutils.widgets.text("full_refresh", "false")
stats = P.build_silver_tables(spark, settings, full_refresh=dbutils.widgets.get("full_refresh").lower() == "true")
print(stats)
for t in ["sales_lines", "quarantine", "duplicates"]:
    print(f"silver.{t}: {spark.table(settings.table('silver', t)).count():,}")
