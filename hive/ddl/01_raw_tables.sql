-- =====================================================================
-- 01_raw_tables.sql
-- ING-3: Hive external tables over the raw Olist files (schema-on-read)
-- Safe to run again: everything uses IF NOT EXISTS (HIV-1)
-- Raw files are never modified: tables are EXTERNAL, so DROP TABLE
-- removes only the table definition, not the files on HDFS.
-- All columns are STRING at this layer; Spark casts types in silver.
-- =====================================================================

CREATE DATABASE IF NOT EXISTS ecom_raw;
USE ecom_raw;

-- ---------------------------------------------------------------------
-- customers  ->  /data/ecom/raw/files/customers/
-- ---------------------------------------------------------------------
CREATE EXTERNAL TABLE IF NOT EXISTS customers (
  customer_id               STRING,
  customer_unique_id        STRING,
  customer_zip_code_prefix  STRING,
  customer_city             STRING,
  customer_state            STRING
)
ROW FORMAT SERDE 'org.apache.hadoop.hive.serde2.OpenCSVSerde'
WITH SERDEPROPERTIES ("separatorChar" = ",", "quoteChar" = "\"")
STORED AS TEXTFILE
LOCATION '/data/ecom/raw/files/customers'
TBLPROPERTIES ("skip.header.line.count" = "1");

-- ---------------------------------------------------------------------
-- products  ->  /data/ecom/raw/files/products/
-- (column names "lenght" are spelled this way in the source file)
-- ---------------------------------------------------------------------
CREATE EXTERNAL TABLE IF NOT EXISTS products (
  product_id                  STRING,
  product_category_name       STRING,
  product_name_lenght         STRING,
  product_description_lenght  STRING,
  product_photos_qty          STRING,
  product_weight_g            STRING,
  product_length_cm           STRING,
  product_height_cm           STRING,
  product_width_cm            STRING
)
ROW FORMAT SERDE 'org.apache.hadoop.hive.serde2.OpenCSVSerde'
WITH SERDEPROPERTIES ("separatorChar" = ",", "quoteChar" = "\"")
STORED AS TEXTFILE
LOCATION '/data/ecom/raw/files/products'
TBLPROPERTIES ("skip.header.line.count" = "1");

-- ---------------------------------------------------------------------
-- orders  ->  /data/ecom/raw/files/orders/
-- ---------------------------------------------------------------------
CREATE EXTERNAL TABLE IF NOT EXISTS orders (
  order_id                       STRING,
  customer_id                    STRING,
  order_status                   STRING,
  order_purchase_timestamp       STRING,
  order_approved_at              STRING,
  order_delivered_carrier_date   STRING,
  order_delivered_customer_date  STRING,
  order_estimated_delivery_date  STRING
)
ROW FORMAT SERDE 'org.apache.hadoop.hive.serde2.OpenCSVSerde'
WITH SERDEPROPERTIES ("separatorChar" = ",", "quoteChar" = "\"")
STORED AS TEXTFILE
LOCATION '/data/ecom/raw/files/orders'
TBLPROPERTIES ("skip.header.line.count" = "1");

-- ---------------------------------------------------------------------
-- order_items  ->  /data/ecom/raw/files/order_items/
-- ---------------------------------------------------------------------
CREATE EXTERNAL TABLE IF NOT EXISTS order_items (
  order_id             STRING,
  order_item_id        STRING,
  product_id           STRING,
  seller_id            STRING,
  shipping_limit_date  STRING,
  price                STRING,
  freight_value        STRING
)
ROW FORMAT SERDE 'org.apache.hadoop.hive.serde2.OpenCSVSerde'
WITH SERDEPROPERTIES ("separatorChar" = ",", "quoteChar" = "\"")
STORED AS TEXTFILE
LOCATION '/data/ecom/raw/files/order_items'
TBLPROPERTIES ("skip.header.line.count" = "1");

-- ---------------------------------------------------------------------
-- category_translation  ->  /data/ecom/raw/files/category_translation/
-- ---------------------------------------------------------------------
CREATE EXTERNAL TABLE IF NOT EXISTS category_translation (
  product_category_name          STRING,
  product_category_name_english  STRING
)
ROW FORMAT SERDE 'org.apache.hadoop.hive.serde2.OpenCSVSerde'
WITH SERDEPROPERTIES ("separatorChar" = ",", "quoteChar" = "\"")
STORED AS TEXTFILE
LOCATION '/data/ecom/raw/files/category_translation'
TBLPROPERTIES ("skip.header.line.count" = "1");

SHOW TABLES;
