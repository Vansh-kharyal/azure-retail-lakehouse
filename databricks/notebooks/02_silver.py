# Databricks notebook source
# MAGIC %md
# MAGIC ## 02 Silver: clean, type, dedupe, quarantine
# MAGIC Every Bronze row ends up in exactly one of three tables: `sales_lines` (clean),
# MAGIC `quarantine` (broke a rule, with the reason) or `duplicates` (exact repeat, with the type).

# COMMAND ----------

# MAGIC %run ./_common

# COMMAND ----------

P.build_silver_tables(spark, settings)
for t in ["sales_lines", "quarantine", "duplicates"]:
    print(f"silver.{t}: {spark.table(settings.table('silver', t)).count():,}")
