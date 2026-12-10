-- =====================================================================
-- repair_hive_partitions.sql   (HIV-2)
-- Run by the pipeline after silver_to_gold: registers new partitions
-- and reloads the bucketed dim_customer from the Spark stage.
-- =====================================================================
MSCK REPAIR TABLE ecom_silver.orders;
MSCK REPAIR TABLE ecom_silver.order_lines;
MSCK REPAIR TABLE ecom_silver.customers;
MSCK REPAIR TABLE ecom_silver.products;
MSCK REPAIR TABLE ecom_gold.fact_sales;

INSERT OVERWRITE TABLE ecom_gold.dim_customer
SELECT customer_id, customer_unique_id, country, city, state,
       zip_code_prefix, last_order_date
FROM ecom_gold.dim_customer_stage;
