from decimal import Decimal

from pyspark.sql import functions as F

from retail_lakehouse import transforms as T


def as_dict(df, key, value):
    return {r[key]: r[value] for r in df.collect()}


def test_every_bronze_row_lands_in_exactly_one_place(bronze):
    res = T.build_silver(bronze)
    assert res.lines.count() + res.quarantine.count() + res.duplicates.count() == bronze.count()


def test_duplicates_are_split_by_type(bronze):
    dup = T.build_silver(bronze).duplicates
    assert as_dict(dup.groupBy("duplicate_type").count(), "duplicate_type", "count") == {
        "overlap_between_extracts": 3,
        "repeated_in_same_file": 1,
    }


def test_quarantine_reasons(bronze):
    q = T.build_silver(bronze).quarantine
    assert as_dict(q, "invoice", "quarantine_reason") == {
        "1007": "unreadable_date",
        "1008": "unreadable_quantity",
        "1009": "zero_price_sale",
        "1010": "negative_quantity_not_cancelled",
    }


def test_line_types_and_amounts(bronze):
    lines = T.build_silver(bronze).lines
    types = {(r.invoice, r.stock_code): r.line_type for r in lines.collect()}
    assert types[("C1005", "85123A")] == "cancellation"
    assert types[("1002", "POST")] == "non_product"
    assert types[("A1006", "B")] == "adjustment"
    assert types[("1001", "71053")] == "sale"
    amt = {(r.invoice, r.stock_code): r.line_amount for r in lines.collect()}
    assert amt[("1001", "85123A")] == Decimal("15.300")
    assert amt[("C1005", "85123A")] == Decimal("-10.200")


def test_monthly_revenue(bronze):
    fact = T.fact_sales(T.build_silver(bronze).lines)
    m = {str(r.month): r for r in T.mart_monthly_revenue(fact).collect()}
    jan = m["2011-01-01"]
    assert jan.gross_sales == Decimal("25.500")          # 10 x 2.55
    assert jan.cancellations == Decimal("-10.200")       # -4 x 2.55
    assert jan.net_product_revenue == Decimal("15.300")
    assert jan.other_charges == Decimal("18.000")        # postage kept out of product revenue
    assert jan.orders == 1
    dec = m["2010-12-01"]
    assert dec.gross_sales == Decimal("41.610")          # 15.30 + 6.78 + 12.75 + 6.78, overlaps counted once


def test_dimensions(bronze):
    lines = T.build_silver(bronze).lines
    cust = T.dim_customer(lines)
    ids = {r.customer_id for r in cust.collect()}
    assert ids == {"17850", "13047", T.GUEST}
    assert cust.filter("customer_id = '13047'").first().cohort_month.isoformat() == "2010-12-01"
    prod = {r.stock_code: r.is_product for r in T.dim_product(lines).collect()}
    assert prod["POST"] is False and prod["85123A"] is True
    fact = T.fact_sales(lines)
    assert fact.filter("customer_id IS NULL").count() == 0


def test_cohort_retention(bronze):
    fact = T.fact_sales(T.build_silver(bronze).lines)
    rows = {(str(r.cohort_month), r.months_since_first): r.retention_rate for r in T.mart_cohort_retention(fact).collect()}
    # 13047 first bought in Dec 2010 and again in Jan 2011; 17850 only in Dec 2010.
    assert rows[("2010-12-01", 0)] == 1.0
    assert rows[("2010-12-01", 1)] == 0.5


def test_incremental_load_matches_full_load(bronze):
    """Loading the two extracts in separate runs gives the same result as one
    full load, and the overlap is still caught across runs."""
    from conftest import A, B

    full = T.build_silver(bronze)
    run1 = T.build_silver(bronze.filter(F.col("_source_file") == A))
    existing = run1.lines.select("line_key", "_source_file").unionByName(run1.quarantine.select("line_key", "_source_file"))
    run2 = T.build_silver(bronze.filter(F.col("_source_file") == B), existing)

    assert run1.lines.count() + run2.lines.count() == full.lines.count()
    assert run1.quarantine.count() + run2.quarantine.count() == full.quarantine.count()
    dups = run1.duplicates.unionByName(run2.duplicates)
    assert as_dict(dups.groupBy("duplicate_type").count(), "duplicate_type", "count") == {
        "overlap_between_extracts": 3,
        "repeated_in_same_file": 1,
    }
    keys = run1.lines.unionByName(run2.lines).select("line_key")
    assert keys.distinct().count() == keys.count()


def test_partial_month_is_only_the_last_month(bronze):
    fact = T.fact_sales(T.build_silver(bronze).lines)
    flags = {str(r.month): r.is_partial_month for r in T.mart_monthly_revenue(fact).collect()}
    assert flags["2010-12-01"] is False      # ends early but is not the last month
    assert flags["2011-02-01"] is True       # last month, data stops on the 10th


def test_amounts_are_translated_to_cad_at_the_month_rate(bronze):
    fact = T.fact_sales(T.build_silver(bronze).lines)
    m = {str(r.month): r for r in T.mart_monthly_revenue(fact).collect()}
    jan, dec = m["2011-01-01"], m["2010-12-01"]
    assert jan.fx_gbp_to_cad == Decimal("1.57044000")    # Bank of Canada, Jan 2011 average
    assert jan.gross_sales_cad == Decimal("40.05")       # 25.50 x 1.57044
    assert jan.cancellations_cad == Decimal("-16.02")    # -10.20 x 1.57044
    assert jan.net_product_revenue_cad == Decimal("24.03")
    assert dec.gross_sales_cad == Decimal("65.44")       # each line rounded to the cent at 1.57293333
    assert fact.filter("line_amount_cad IS NULL").count() == 0


def test_reversed_fees_are_not_product_cancellations(spark):
    df = spark.createDataFrame(
        [("C2001", "AMAZONFEE"), ("C2002", "M"), ("C2003", "85123A"), ("A2004", "B"), ("2005", "POST")],
        "invoice string, stock_code string",
    )
    types = {r.invoice: r.line_type for r in T.add_line_type(df).collect()}
    assert types == {"C2001": "non_product", "C2002": "non_product", "C2003": "cancellation",
                     "A2004": "adjustment", "2005": "non_product"}


def test_revenue_forecast_uses_same_month_last_year(spark):
    from datetime import date
    months = [date(2009 + (11 + i) // 12, (11 + i) % 12 + 1, 1) for i in range(25)]  # Dec 2009 .. Dec 2011
    vals = [100.0 + (i % 12) * 10 + (5 if i >= 12 else 0) for i in range(25)]
    monthly = spark.createDataFrame(
        [(m, v, i == 24) for i, (m, v) in enumerate(zip(months, vals))],
        "month date, net_product_revenue_cad double, is_partial_month boolean",
    )
    rows = T.mart_revenue_forecast(monthly).collect()
    back = [r for r in rows if r.row_type == "backtest"]
    fut = [r for r in rows if r.row_type == "forecast"]
    assert len(back) == 12                                  # Dec 2010 .. Nov 2011 (partial Dec 2011 left out)
    assert back[0].forecast_cad == 100.0 and back[0].actual_cad == 105.0
    assert len(fut) == 12 and fut[0].month == date(2011, 12, 1)
    assert fut[0].forecast_cad == 105.0                     # Dec 2010 actual
    mape = back[0].backtest_mape
    assert abs(fut[0].low_cad - 105.0 * (1 - mape)) < 1e-9
