-- =====================================================================
-- 03_gold_tables.sql
-- Gold warehouse tables (ORC). Safe to run again (IF NOT EXISTS).
--   fact_sales         : external ORC, partitioned by order_date (Spark writes it)
--   dim_product        : external ORC, includes the API enrichment (USD price)
--   dim_customer_stage : external ORC written by Spark
--   dim_customer       : ORC, bucketed by customer_id, loaded by Hive from the stage
-- =====================================================================
CREATE DATABASE IF NOT EXISTS ecom_gold;
USE ecom_gold;

CREATE EXTERNAL TABLE IF NOT EXISTS fact_sales (
  order_id         STRING,
  order_item_id    INT,
  product_id       STRING,
  customer_id      STRING,
  seller_id        STRING,
  order_ts         TIMESTAMP,
  order_status     STRING,
  quantity         INT,
  unit_price       DECIMAL(12,2),
  line_amount      DECIMAL(12,2),
  freight_value    DECIMAL(12,2),
  usd_rate         DOUBLE,
  line_amount_usd  DECIMAL(12,2)
)
PARTITIONED BY (order_date STRING)
STORED AS ORC
LOCATION '/data/ecom/gold/fact_sales';

CREATE EXTERNAL TABLE IF NOT EXISTS dim_product (
  product_id      STRING,
  product_name    STRING,
  category        STRING,
  weight_g        INT,
  photos_qty      INT,
  last_price_brl  DECIMAL(12,2),
  last_price_usd  DECIMAL(12,2),
  usd_rate        DOUBLE,
  last_sold_date  STRING
)
STORED AS ORC
LOCATION '/data/ecom/gold/dim_product';

CREATE EXTERNAL TABLE IF NOT EXISTS dim_customer_stage (
  customer_id         STRING,
  customer_unique_id  STRING,
  country             STRING,
  city                STRING,
  state               STRING,
  zip_code_prefix     STRING,
  last_order_date     STRING
)
STORED AS ORC
LOCATION '/data/ecom/gold/dim_customer_stage';

CREATE EXTERNAL TABLE IF NOT EXISTS dim_customer (
  customer_id         STRING,
  customer_unique_id  STRING,
  country             STRING,
  city                STRING,
  state               STRING,
  zip_code_prefix     STRING,
  last_order_date     STRING
)
CLUSTERED BY (customer_id) INTO 4 BUCKETS
STORED AS ORC
LOCATION '/data/ecom/gold/dim_customer';

SHOW TABLES;
