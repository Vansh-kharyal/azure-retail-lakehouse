import sys
from datetime import datetime
from pathlib import Path

import pytest

sys.path.insert(0, str(Path(__file__).resolve().parents[1] / "src"))


@pytest.fixture(scope="session")
def spark():
    import tempfile

    from delta import configure_spark_with_delta_pip
    from pyspark.sql import SparkSession

    warehouse = tempfile.mkdtemp(prefix="lakehouse-tests-")
    builder = (
        SparkSession.builder.master("local[2]")
        .appName("retail-lakehouse-tests")
        .config("spark.sql.extensions", "io.delta.sql.DeltaSparkSessionExtension")
        .config("spark.sql.catalog.spark_catalog", "org.apache.spark.sql.delta.catalog.DeltaCatalog")
        .config("spark.sql.warehouse.dir", warehouse)
        .config("spark.sql.shuffle.partitions", "2")
        .config("spark.sql.session.timeZone", "UTC")
        .config("spark.ui.enabled", "false")
    )
    s = configure_spark_with_delta_pip(builder).getOrCreate()
    yield s
    s.stop()


BRONZE_COLS = ["invoice", "stock_code", "description", "quantity", "invoice_date",
               "unit_price", "customer_id", "country", "_source_file", "_ingested_at"]
A = "landing/sales/extract_2009_2010/sales_2010_12.csv"
B = "landing/sales/extract_2010_2011/sales_2010_12.csv"
T0 = datetime(2026, 1, 1)


@pytest.fixture
def bronze(spark):
    """Small legacy load where every row's correct outcome is known."""
    rows = [
        # clean sales
        ("1001", "85123A", "WHITE HEART", "6", "12/01/2010 08:26", "2.55", "17850", "United Kingdom", A, T0),
        ("1001", "71053", "LANTERN", "2", "12/01/2010 08:26", "3.39", "17850", "United Kingdom", A, T0),
        ("1002", "85123A", "WHITE HEART", "10", "01/15/2011 10:00", "2.55", "13047", "France", B, T0),
        # same row in both extracts -> overlap duplicate
        ("1003", "22423", "CAKESTAND", "1", "12/05/2010 09:00", "12.75", "13047", "France", A, T0),
        ("1003", "22423", "CAKESTAND", "1", "12/05/2010 09:00", "12.75", "13047", "France", B, T0),
        # in the first extract, then twice in the second -> both later copies are overlap
        ("1011", "71053", "LANTERN", "2", "12/06/2010 10:00", "3.39", "17850", "United Kingdom", A, T0),
        ("1011", "71053", "LANTERN", "2", "12/06/2010 10:00", "3.39", "17850", "United Kingdom", B, T0),
        ("1011", "71053", "LANTERN", "2", "12/06/2010 10:00", "3.39", "17850", "United Kingdom", B, T0),
        # repeated inside one file -> same-file duplicate
        ("1004", "71053", "LANTERN", "1", "02/01/2011 11:00", "3.39", "", "Germany", B, T0),
        ("1004", "71053", "LANTERN", "1", "02/01/2011 11:00", "3.39", "", "Germany", B, T0),
        # cancellation of part of 1002
        ("C1005", "85123A", "WHITE HEART", "-4", "01/20/2011 12:00", "2.55", "13047", "France", B, T0),
        # postage line -> non_product
        ("1002", "POST", "POSTAGE", "1", "01/15/2011 10:00", "18.00", "13047", "France", B, T0),
        # bad-debt adjustment with negative price -> allowed
        ("A1006", "B", "Adjust bad debt", "1", "02/10/2011 14:00", "-50.00", "", "United Kingdom", B, T0),
        # quarantine cases
        ("1007", "71053", "LANTERN", "1", "not a date", "3.39", "17850", "United Kingdom", B, T0),
        ("1008", "71053", "LANTERN", "abc", "02/02/2011 10:00", "3.39", "17850", "United Kingdom", B, T0),
        ("1009", "71053", "LANTERN", "3", "02/02/2011 10:00", "0", "17850", "United Kingdom", B, T0),
        ("1010", "71053", "damaged", "-12", "02/03/2011 10:00", "0.50", "", "United Kingdom", B, T0),
    ]
    return spark.createDataFrame(rows, BRONZE_COLS)
