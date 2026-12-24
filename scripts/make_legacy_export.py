"""Turn the UCI Online Retail II workbook into monthly CSV files.

The files play the part of the old system's nightly exports: one file per
month, US-style dates, and the same column names the old system used. The
data is not changed. The real problems in it (duplicates, missing customer
IDs, cancellations, and the two extracts overlapping in December 2010) are
the problems the pipeline has to catch.

Usage:
    python scripts/make_legacy_export.py --xlsx path/to/online_retail_II.xlsx --out data/legacy_exports
"""
from __future__ import annotations

import argparse
from pathlib import Path

import pandas as pd

SHEETS = {
    "Year 2009-2010": "extract_2009_2010",
    "Year 2010-2011": "extract_2010_2011",
}


def export(xlsx: Path, out: Path) -> None:
    sheets = pd.read_excel(xlsx, sheet_name=list(SHEETS), dtype={"Invoice": str, "StockCode": str})
    total = 0
    for sheet, folder in SHEETS.items():
        df = sheets[sheet]
        # Customer ID comes in as a float (13085.0); the old system wrote it as text.
        df["Customer ID"] = df["Customer ID"].map(lambda v: "" if pd.isna(v) else str(int(v)))
        month = df["InvoiceDate"].dt.strftime("%Y_%m")
        df["InvoiceDate"] = df["InvoiceDate"].dt.strftime("%m/%d/%Y %H:%M")
        target = out / folder
        target.mkdir(parents=True, exist_ok=True)
        for m, part in df.groupby(month, sort=True):
            part.to_csv(target / f"sales_{m}.csv", index=False)
        total += len(df)
        print(f"{folder}: {len(df):,} rows in {month.nunique()} files")
    print(f"total: {total:,} rows")


if __name__ == "__main__":
    p = argparse.ArgumentParser()
    p.add_argument("--xlsx", type=Path, required=True)
    p.add_argument("--out", type=Path, default=Path("data/legacy_exports"))
    a = p.parse_args()
    export(a.xlsx, a.out)
