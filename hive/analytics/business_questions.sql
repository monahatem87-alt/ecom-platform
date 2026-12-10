-- =====================================================================
-- business_questions.sql   (HIV-4)
-- Five business questions answered in HiveQL over the gold tables.
-- Uses: CTEs (Q1, Q2, Q5), JOINs (Q2, Q3), window functions:
--       LAG + running SUM (Q1), RANK (Q2), SUM() OVER for shares (Q4).
-- Revenue rule: canceled / unavailable orders are not counted.
-- =====================================================================

-- Q1. How does revenue change from one day to the next,
--     and what is the running total for the period?
WITH daily AS (
  SELECT order_date,
         SUM(line_amount) AS revenue_brl
  FROM ecom_gold.fact_sales
  WHERE order_status NOT IN ('canceled', 'unavailable')
  GROUP BY order_date
)
SELECT order_date,
       revenue_brl,
       LAG(revenue_brl) OVER (ORDER BY order_date)                        AS prev_day_brl,
       ROUND(100 * (revenue_brl - LAG(revenue_brl) OVER (ORDER BY order_date))
                 / LAG(revenue_brl) OVER (ORDER BY order_date), 1)         AS change_pct,
       SUM(revenue_brl) OVER (ORDER BY order_date
                              ROWS BETWEEN UNBOUNDED PRECEDING AND CURRENT ROW) AS running_total_brl
FROM daily
ORDER BY order_date;

-- Q2. Which 5 product categories bring the most revenue (in USD)?
WITH cat AS (
  SELECT p.category,
         COUNT(DISTINCT f.order_id)  AS orders,
         SUM(f.line_amount_usd)      AS revenue_usd
  FROM ecom_gold.fact_sales f
  JOIN ecom_gold.dim_product p ON f.product_id = p.product_id
  WHERE f.order_status NOT IN ('canceled', 'unavailable')
  GROUP BY p.category
)
SELECT * FROM (
  SELECT category, orders, revenue_usd,
         RANK() OVER (ORDER BY revenue_usd DESC) AS revenue_rank
  FROM cat
) ranked
WHERE revenue_rank <= 5
ORDER BY revenue_rank;

-- Q3. In which states do customers spend the most per order?
--     (states with at least 10 orders)
SELECT c.state,
       COUNT(DISTINCT f.order_id)                                         AS orders,
       ROUND(SUM(f.line_amount) / COUNT(DISTINCT f.order_id), 2)          AS avg_order_value_brl
FROM ecom_gold.fact_sales f
JOIN ecom_gold.dim_customer c ON f.customer_id = c.customer_id
WHERE f.order_status NOT IN ('canceled', 'unavailable')
GROUP BY c.state
HAVING COUNT(DISTINCT f.order_id) >= 10
ORDER BY avg_order_value_brl DESC
LIMIT 5;

-- Q4. What share of orders ends in each status (delivered, canceled, ...)?
SELECT order_status,
       COUNT(DISTINCT order_id)                                                   AS orders,
       ROUND(100 * COUNT(DISTINCT order_id) / SUM(COUNT(DISTINCT order_id)) OVER (), 2) AS share_pct
FROM ecom_gold.fact_sales
GROUP BY order_status
ORDER BY orders DESC;

-- Q5. At what hour of the day do customers buy the most?
WITH by_hour AS (
  SELECT HOUR(order_ts)              AS order_hour,
         COUNT(DISTINCT order_id)    AS orders,
         SUM(line_amount)            AS revenue_brl
  FROM ecom_gold.fact_sales
  WHERE order_status NOT IN ('canceled', 'unavailable')
  GROUP BY HOUR(order_ts)
)
SELECT order_hour, orders, revenue_brl
FROM by_hour
ORDER BY orders DESC
LIMIT 5;
