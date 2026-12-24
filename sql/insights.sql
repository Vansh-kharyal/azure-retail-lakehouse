-- Queries behind docs/insights.md. Run on the Gold layer (catalog `retail`).
-- All money is Canadian dollars (see decision 13).

-- 1. Revenue concentration: how much of customer spend comes from each segment.
SELECT segment,
       COUNT(*)                                                  AS customers,
       ROUND(COUNT(*) / SUM(COUNT(*)) OVER (), 4)                AS customer_share,
       ROUND(SUM(monetary_cad))                                  AS spend_cad,
       ROUND(SUM(monetary_cad) / SUM(SUM(monetary_cad)) OVER (), 4) AS spend_share,
       ROUND(AVG(recency_days))                                  AS avg_days_since_last_order
FROM retail.gold.mart_customer_rfm
GROUP BY segment
ORDER BY spend_cad DESC;

-- 2. Top 10% and 20% of customers by spend.
WITH ranked AS (
  SELECT monetary_cad,
         ROW_NUMBER() OVER (ORDER BY monetary_cad DESC) AS rk,
         COUNT(*) OVER ()                               AS n,
         SUM(monetary_cad) OVER ()                      AS total
  FROM retail.gold.mart_customer_rfm
)
SELECT ROUND(SUM(CASE WHEN rk <= n * 0.1 THEN monetary_cad END) / MAX(total), 4) AS top10_share,
       ROUND(SUM(CASE WHEN rk <= n * 0.2 THEN monetary_cad END) / MAX(total), 4) AS top20_share
FROM ranked;

-- 3. Retention: average share of a month's new customers still buying N months later.
SELECT months_since_first, ROUND(AVG(retention_rate), 4) AS avg_retention, COUNT(*) AS cohorts
FROM retail.gold.mart_cohort_retention
WHERE months_since_first IN (1, 3, 6, 12)
GROUP BY months_since_first
ORDER BY months_since_first;

-- 4. First-year spend of customers who came back the next month vs those who did not
--    (cohorts up to Dec 2010, so every customer has a full 12 months of data).
WITH f AS (
  SELECT customer_id, TRUNC(invoice_ts, 'MM') AS m, line_amount_cad AS amt
  FROM retail.gold.fact_sales
  WHERE customer_id <> 'GUEST' AND line_type IN ('sale', 'cancellation')
),
c AS (SELECT customer_id, MIN(m) AS cohort FROM f GROUP BY customer_id),
y AS (
  SELECT c.customer_id,
         SUM(CASE WHEN f.m < ADD_MONTHS(c.cohort, 12) THEN f.amt END)        AS spend_12m,
         MAX(CASE WHEN f.m = ADD_MONTHS(c.cohort, 1) THEN 1 ELSE 0 END)       AS came_back
  FROM c JOIN f USING (customer_id)
  WHERE c.cohort <= DATE'2010-12-01'
  GROUP BY c.customer_id
)
SELECT came_back, COUNT(*) AS customers, ROUND(AVG(spend_12m)) AS avg_first_year_spend_cad
FROM y GROUP BY came_back;

-- 5. Seasonality: share of 2010 net revenue earned in September to November.
SELECT ROUND(SUM(CASE WHEN MONTH(month) IN (9, 10, 11) THEN net_product_revenue_cad END)
             / SUM(net_product_revenue_cad), 4)                                AS sep_nov_share,
       ROUND(MAX(net_product_revenue_cad) / MIN(net_product_revenue_cad), 2)   AS peak_to_slowest
FROM retail.gold.mart_monthly_revenue
WHERE YEAR(month) = 2010;

-- 6. Product concentration: share of gross sales from the top 20% of products.
WITH p AS (
  SELECT gross_sales_cad,
         ROW_NUMBER() OVER (ORDER BY gross_sales_cad DESC) AS rk,
         COUNT(*) OVER ()                                  AS n,
         SUM(gross_sales_cad) OVER ()                      AS total
  FROM retail.gold.mart_product_performance
)
SELECT MAX(n) AS products,
       ROUND(SUM(CASE WHEN rk <= n * 0.2 THEN gross_sales_cad END) / MAX(total), 4) AS top20_share
FROM p;

-- 7. Cancellations by year, with and without the two order-entry mistakes
--    (orders 581483 and 541431, each reversed within 16 minutes).
SELECT YEAR(invoice_ts) AS yr,
       ROUND(-SUM(CASE WHEN line_type = 'cancellation' THEN line_amount_cad END)
             / SUM(CASE WHEN line_type = 'sale' THEN line_amount_cad END), 4)   AS cancel_rate,
       ROUND(-SUM(CASE WHEN line_type = 'cancellation' AND invoice NOT IN ('C581484', 'C541433') THEN line_amount_cad END)
             / SUM(CASE WHEN line_type = 'sale' AND invoice NOT IN ('581483', '541431') THEN line_amount_cad END), 4)
                                                                                AS cancel_rate_without_mistakes
FROM retail.gold.fact_sales
WHERE YEAR(invoice_ts) IN (2010, 2011)
GROUP BY YEAR(invoice_ts)
ORDER BY yr;

-- 8. Revenue with no customer ID (guest checkouts), which marketing cannot target.
SELECT ROUND(SUM(CASE WHEN customer_id = 'GUEST' THEN line_amount_cad END))                       AS guest_cad,
       ROUND(SUM(CASE WHEN customer_id = 'GUEST' THEN line_amount_cad END) / SUM(line_amount_cad), 4) AS guest_share
FROM retail.gold.fact_sales
WHERE line_type IN ('sale', 'cancellation');
