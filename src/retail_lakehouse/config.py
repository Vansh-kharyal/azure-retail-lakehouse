"""Where things live. The same code runs on a laptop and on Azure Databricks;
only these settings change."""
from __future__ import annotations

import os
from dataclasses import dataclass


@dataclass(frozen=True)
class Settings:
    landing_path: str          # where Data Factory drops the legacy CSV files
    checkpoint_path: str       # Auto Loader bookkeeping (which files it has already read)
    catalog: str | None = None  # Unity Catalog name on Databricks; None on a laptop

    def table(self, layer: str, name: str) -> str:
        """Full table name, e.g. retail.silver.sales_lines (Databricks) or silver.sales_lines (local)."""
        return f"{self.catalog}.{layer}.{name}" if self.catalog else f"{layer}.{name}"

    def schema(self, layer: str) -> str:
        return f"{self.catalog}.{layer}" if self.catalog else layer


LAYERS = ("bronze", "silver", "gold", "ops")


def local_settings(root: str = "data") -> Settings:
    root = os.path.abspath(root).replace("\\", "/")
    return Settings(
        landing_path=f"{root}/legacy_exports",
        checkpoint_path=f"{root}/_checkpoints",
    )


def databricks_settings(storage_account: str, catalog: str = "retail") -> Settings:
    lake = f"abfss://lake@{storage_account}.dfs.core.windows.net"
    return Settings(
        landing_path=f"abfss://landing@{storage_account}.dfs.core.windows.net/sales",
        checkpoint_path=f"{lake}/_checkpoints",
        catalog=catalog,
    )
