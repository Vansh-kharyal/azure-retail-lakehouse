# Databricks notebook source
# MAGIC %md
# MAGIC ## 00 Setup (run once)
# MAGIC Connects Unity Catalog to the Azure Data Lake and creates the catalog and schemas.
# MAGIC The storage credential uses the Databricks Access Connector (a managed identity) that
# MAGIC `infra/main.bicep` created, so no storage keys are stored anywhere.

# COMMAND ----------

dbutils.widgets.text("storage_account", "")
dbutils.widgets.text("access_connector_id", "")
dbutils.widgets.text("catalog", "retail")
sa = dbutils.widgets.get("storage_account")
connector = dbutils.widgets.get("access_connector_id")
catalog = dbutils.widgets.get("catalog")
assert sa and connector, "storage_account and access_connector_id are required"

# COMMAND ----------

# MAGIC %md
# MAGIC The storage credential is created once in Catalog Explorer
# MAGIC (Catalog > External data > Credentials > Create credential > Azure Managed Identity),
# MAGIC named `retail_lake_cred`, using the access connector ID printed below.
# MAGIC The SQL API cannot create Azure managed identity credentials, so this one step is manual.

# COMMAND ----------

print("Access connector ID:", connector)

# COMMAND ----------

for name, container in [("retail_landing", "landing"), ("retail_lake", "lake")]:
    spark.sql(f"""
        CREATE EXTERNAL LOCATION IF NOT EXISTS {name}
        URL 'abfss://{container}@{sa}.dfs.core.windows.net/'
        WITH (STORAGE CREDENTIAL retail_lake_cred)
        COMMENT 'Retail lakehouse {container} container'
    """)

spark.sql(f"CREATE CATALOG IF NOT EXISTS {catalog} MANAGED LOCATION 'abfss://lake@{sa}.dfs.core.windows.net/catalog'")
for layer in ["bronze", "silver", "gold", "ops"]:
    spark.sql(f"CREATE SCHEMA IF NOT EXISTS {catalog}.{layer}")
display(spark.sql(f"SHOW SCHEMAS IN {catalog}"))
