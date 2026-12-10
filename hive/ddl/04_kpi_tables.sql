-- =====================================================================
-- 04_kpi_tables.sql   (HIV-1, HIV-3)
-- KPI marts in ecom_gold (ORC). Safe to run again (IF NOT EXISTS).
-- They are filled by hive/kpis/build_kpis.sql with INSERT OVERWRITE.
-- =====================================================================
USE ecom_gold;

-- KPI 1: orders, revenue and average order value per day
CREATE EXTERNAL TABLE IF NOT EXISTS kpi_daily_sales (
  order_date           STRING,
  orders               BIGINT,
  items_sold           BIGINT,
  revenue_brl          DECIMAL(14,2),
  revenue_usd          DECIMAL(14,2),
  avg_order_value_brl  DECIMAL(14,2),
  avg_order_value_usd  DECIMAL(14,2)
)
STORED AS ORC
LOCATION '/data/ecom/gold/kpi_daily_sales';

-- KPI 2: revenue per product and its rank inside its category
CREATE EXTERNAL TABLE IF NOT EXISTS kpi_top_products (
  category          STRING,
  product_id        STRING,
  product_name      STRING,
  items_sold        BIGINT,
  revenue_brl       DECIMAL(14,2),
  revenue_usd       DECIMAL(14,2),
  rank_in_category  INT
)
STORED AS ORC
LOCATION '/data/ecom/gold/kpi_top_products';

-- KPI 3 (my choice): sales by Brazilian state
CREATE EXTERNAL TABLE IF NOT EXISTS kpi_sales_by_state (
  state            STRING,
  customers        BIGINT,
  orders           BIGINT,
  revenue_brl      DECIMAL(14,2),
  revenue_usd      DECIMAL(14,2),
  revenue_share_pct DECIMAL(5,2)
)
STORED AS ORC
LOCATION '/data/ecom/gold/kpi_sales_by_state';

SHOW TABLES;
