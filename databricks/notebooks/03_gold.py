# Databricks notebook source
# MAGIC %md
# MAGIC ## 03 Gold: star schema and business marts
# MAGIC `fact_sales` with date, customer and product dimensions, plus four marts that answer
# MAGIC finance, customer and merchandising questions directly.

# COMMAND ----------

# MAGIC %run ./_common

# COMMAND ----------

P.build_gold_tables(spark, settings)
display(spark.table(settings.table("gold", "mart_monthly_revenue")))
