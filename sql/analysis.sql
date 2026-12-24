-- Analysis queries on the Gold layer. Run in a Databricks SQL warehouse or notebook.
-- Table names assume the catalog is `retail`.

-- 1. Month-over-month net revenue growth (finance)
SELECT
  month,
  net_product_revenue,
  ROUND(net_product_revenue / LAG(net_product_revenue) OVER (ORDER BY month) - 1, 4) AS mom_growth,
  cancellation_rate,
  is_partial_month
FROM retail.gold.mart_monthly_revenue
ORDER BY month;

-- 2. Revenue and customers by segment: where is the money? (customer / marketing)
SELECT
  segment,
  COUNT(*)                                        AS customers,
  ROUND(SUM(monetary), 2)                         AS revenue,
  ROUND(SUM(monetary) / SUM(SUM(monetary)) OVER (), 4) AS revenue_share,
  ROUND(AVG(recency_days), 0)                     AS avg_days_since_last_order
FROM retail.gold.mart_customer_rfm
GROUP BY segment
ORDER BY revenue DESC;

-- 3. Average retention 1, 3 and 6 months after first purchase (customer)
SELECT
  months_since_first,
  ROUND(AVG(retention_rate), 4) AS avg_retention
FROM retail.gold.mart_cohort_retention
WHERE months_since_first IN (1, 3, 6)
GROUP BY months_since_first
ORDER BY months_since_first;

-- 4. Top 10 products by sales, with cancellation rate (merchandising)
SELECT revenue_rank, stock_code, description, units_sold, gross_sales, cancel_rate
FROM retail.gold.mart_product_performance
WHERE revenue_rank <= 10
ORDER BY revenue_rank;

-- 5. Revenue by country outside the UK, using the star schema (BI)
SELECT
  c.country,
  COUNT(DISTINCT f.customer_id) AS customers,
  ROUND(SUM(f.line_amount), 2)  AS net_revenue
FROM retail.gold.fact_sales f
JOIN retail.gold.dim_customer c ON f.customer_id = c.customer_id
WHERE f.line_type IN ('sale', 'cancellation')
  AND c.country <> 'United Kingdom'
GROUP BY c.country
ORDER BY net_revenue DESC
LIMIT 10;

-- 6. Weekend vs weekday order value (BI)
SELECT
  d.is_weekend,
  COUNT(DISTINCT f.invoice)                                 AS orders,
  ROUND(SUM(f.line_amount) / COUNT(DISTINCT f.invoice), 2)  AS avg_order_value
FROM retail.gold.fact_sales f
JOIN retail.gold.dim_date d ON f.date_key = d.date_key
WHERE f.line_type = 'sale'
GROUP BY d.is_weekend;

-- 7. Data quality trend across runs (operations)
SELECT run_id, checked_at,
       SUM(CASE WHEN passed THEN 1 ELSE 0 END) AS passed,
       COUNT(*)                                AS checks
FROM retail.ops.dq_results
GROUP BY run_id, checked_at
ORDER BY checked_at DESC;
