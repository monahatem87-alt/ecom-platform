-- =====================================================================
-- build_kpis.sql   (HIV-3)
-- Rebuilds the 3 KPI tables from the gold tables with INSERT OVERWRITE,
-- so running it again gives the same result (no duplicates).
-- Revenue rule: canceled and unavailable orders are not counted.
-- =====================================================================

-- KPI 1: daily sales
INSERT OVERWRITE TABLE ecom_gold.kpi_daily_sales
SELECT
  order_date,
  COUNT(DISTINCT order_id)                                        AS orders,
  SUM(quantity)                                                   AS items_sold,
  CAST(SUM(line_amount)     AS DECIMAL(14,2))                     AS revenue_brl,
  CAST(SUM(line_amount_usd) AS DECIMAL(14,2))                     AS revenue_usd,
  CAST(SUM(line_amount)     / COUNT(DISTINCT order_id) AS DECIMAL(14,2)) AS avg_order_value_brl,
  CAST(SUM(line_amount_usd) / COUNT(DISTINCT order_id) AS DECIMAL(14,2)) AS avg_order_value_usd
FROM ecom_gold.fact_sales
WHERE order_status NOT IN ('canceled', 'unavailable')
GROUP BY order_date;

-- KPI 2: top products, ranked inside each category (window function)
INSERT OVERWRITE TABLE ecom_gold.kpi_top_products
SELECT
  category, product_id, product_name, items_sold, revenue_brl, revenue_usd,
  RANK() OVER (PARTITION BY category ORDER BY revenue_brl DESC) AS rank_in_category
FROM (
  SELECT
    p.category,
    f.product_id,
    p.product_name,
    SUM(f.quantity)                                   AS items_sold,
    CAST(SUM(f.line_amount)     AS DECIMAL(14,2))     AS revenue_brl,
    CAST(SUM(f.line_amount_usd) AS DECIMAL(14,2))     AS revenue_usd
  FROM ecom_gold.fact_sales f
  JOIN ecom_gold.dim_product p ON f.product_id = p.product_id
  WHERE f.order_status NOT IN ('canceled', 'unavailable')
  GROUP BY p.category, f.product_id, p.product_name
) t;

-- KPI 3: sales by state, with each state's share of total revenue
INSERT OVERWRITE TABLE ecom_gold.kpi_sales_by_state
SELECT
  state, customers, orders, revenue_brl, revenue_usd,
  CAST(100 * revenue_brl / SUM(revenue_brl) OVER () AS DECIMAL(5,2)) AS revenue_share_pct
FROM (
  SELECT
    c.state,
    COUNT(DISTINCT f.customer_id)                     AS customers,
    COUNT(DISTINCT f.order_id)                        AS orders,
    CAST(SUM(f.line_amount)     AS DECIMAL(14,2))     AS revenue_brl,
    CAST(SUM(f.line_amount_usd) AS DECIMAL(14,2))     AS revenue_usd
  FROM ecom_gold.fact_sales f
  JOIN ecom_gold.dim_customer c ON f.customer_id = c.customer_id
  WHERE f.order_status NOT IN ('canceled', 'unavailable')
  GROUP BY c.state
) t;
