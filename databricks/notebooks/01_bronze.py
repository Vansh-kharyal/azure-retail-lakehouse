# Databricks notebook source
# MAGIC %md
# MAGIC ## 01 Bronze: load new legacy files
# MAGIC Auto Loader reads only the files Data Factory has dropped since the last run and appends
# MAGIC them to `bronze.sales_raw` as text, with the source file and load time on every row.

# COMMAND ----------

# MAGIC %run ./_common

# COMMAND ----------

P.ensure_schemas(spark, settings)
P.load_bronze_autoloader(spark, settings)
print(f"bronze rows: {spark.table(settings.table('bronze', 'sales_raw')).count():,}")
