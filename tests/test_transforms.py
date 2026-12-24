from decimal import Decimal

from retail_lakehouse import transforms as T


def as_dict(df, key, value):
    return {r[key]: r[value] for r in df.collect()}


def test_every_bronze_row_lands_in_exactly_one_place(bronze):
    res = T.build_silver(bronze)
    assert res.lines.count() + res.quarantine.count() + res.duplicates.count() == bronze.count()


def test_duplicates_are_split_by_type(bronze):
    dup = T.build_silver(bronze).duplicates
    assert as_dict(dup.groupBy("duplicate_type").count(), "duplicate_type", "count") == {
        "overlap_between_extracts": 1,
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
    assert dec.gross_sales == Decimal("34.830")          # 15.30 + 6.78 + 12.75, the overlap counted once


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
