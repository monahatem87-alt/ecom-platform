-- =====================================================================
-- 02_silver_tables.sql
-- Hive external tables over the silver Parquet written by raw_to_silver.py
-- Safe to run again (IF NOT EXISTS). Partitions added with MSCK REPAIR.
-- =====================================================================
CREATE DATABASE IF NOT EXISTS ecom_silver;
USE ecom_silver;

CREATE EXTERNAL TABLE IF NOT EXISTS orders (
  order_id      STRING,
  customer_id   STRING,
  order_ts      TIMESTAMP,
  order_status  STRING,
  approved_ts   TIMESTAMP,
  delivered_ts  TIMESTAMP
)
PARTITIONED BY (order_date STRING)
STORED AS PARQUET
LOCATION '/data/ecom/silver/orders';

CREATE EXTERNAL TABLE IF NOT EXISTS order_lines (
  order_id       STRING,
  order_item_id  INT,
  product_id     STRING,
  seller_id      STRING,
  quantity       INT,
  unit_price     DECIMAL(12,2),
  line_amount    DECIMAL(12,2),
  freight_value  DECIMAL(12,2)
)
PARTITIONED BY (order_date STRING)
STORED AS PARQUET
LOCATION '/data/ecom/silver/order_lines';

CREATE EXTERNAL TABLE IF NOT EXISTS customers (
  customer_id         STRING,
  customer_unique_id  STRING,
  country             STRING,
  city                STRING,
  state               STRING,
  zip_code_prefix     STRING
)
PARTITIONED BY (order_date STRING)
STORED AS PARQUET
LOCATION '/data/ecom/silver/customers';

CREATE EXTERNAL TABLE IF NOT EXISTS products (
  product_id    STRING,
  product_name  STRING,
  category      STRING,
  weight_g      INT,
  photos_qty    INT
)
PARTITIONED BY (order_date STRING)
STORED AS PARQUET
LOCATION '/data/ecom/silver/products';

SHOW TABLES;
