-- =====================================================================
-- 05_stream_table.sql   (KFK-4)
-- Hive external table over the Parquet files written by stream_orders.py.
-- New event_date partitions are registered with MSCK REPAIR (DAG 2).
-- =====================================================================
CREATE DATABASE IF NOT EXISTS ecom_gold;

CREATE EXTERNAL TABLE IF NOT EXISTS ecom_gold.stream_orders (
  kafka_key        STRING,
  kafka_partition  INT,
  kafka_offset     BIGINT,
  order_id         STRING,
  customer_id      STRING,
  order_status     STRING,
  order_ts         TIMESTAMP,
  item_count       INT,
  order_amount     DOUBLE,
  sent_at          STRING
)
PARTITIONED BY (event_date STRING)
STORED AS PARQUET
LOCATION '/data/ecom/stream/orders';
