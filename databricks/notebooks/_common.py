# Databricks notebook source
# Shared setup for every task: read job parameters, put src/ on the path,
# and build Settings for this workspace. Each notebook runs this with %run.

import os
import sys

dbutils.widgets.text("storage_account", "")
dbutils.widgets.text("catalog", "retail")
dbutils.widgets.text("run_id", "")

# On Databricks Runtime 13+ a notebook's working directory is its own folder.
repo_src = os.path.abspath(os.path.join(os.getcwd(), "..", "..", "src"))
if repo_src not in sys.path:
    sys.path.insert(0, repo_src)

from retail_lakehouse import pipeline as P  # noqa: E402
from retail_lakehouse.config import databricks_settings  # noqa: E402

storage_account = dbutils.widgets.get("storage_account")
assert storage_account, "Job parameter storage_account is required."
settings = databricks_settings(storage_account, dbutils.widgets.get("catalog"))
run_id = dbutils.widgets.get("run_id") or P.new_run_id()
print(f"run {run_id} | catalog {settings.catalog} | landing {settings.landing_path}")
