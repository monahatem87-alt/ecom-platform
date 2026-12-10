# Data sources, mapping and cleaning rules

## 1. Sources (DATA-1, DATA-5, DATA-6)

| Source | Link | License | What we use |
|---|---|---|---|
| Brazilian E-Commerce Public Dataset by Olist (Kaggle) | https://www.kaggle.com/datasets/olistbr/brazilian-ecommerce | CC BY-NC-SA 4.0 (non-commercial, share-alike) | 5 of the 9 CSV files: customers, products, orders, order_items, product_category_name_translation |
| Frankfurter API (exchange rates, no API key) | https://api.frankfurter.dev/v1/ | Free and open source; rates published by the European Central Bank | Daily BRL -> USD rate for each business date |

The instructor approved this dataset and API before the work started (DATA-1).

**Size (DATA-3, DATA-4):** about 120 MB in total. order_items has **112,650 rows**; orders cover
**2016-09 to 2018-10**, which is far more than 30 business dates. No sampling was needed.

**Files not loaded:** geolocation, payments, reviews and sellers. They are not needed by the data contract.

## 2. Column mapping (data contract, Section 6)

| Contract table | Contract column | Source file | Source column / rule |
|---|---|---|---|
| customers | customer_id | olist_customers_dataset.csv | customer_id |
| customers | country | (derived) | always `BR`: Olist is a Brazilian store |
| customers | city | olist_customers_dataset.csv | customer_city (trimmed, Title Case) |
| customers | *extra:* state, zip_code_prefix, customer_unique_id | olist_customers_dataset.csv | customer_state (upper case), customer_zip_code_prefix, customer_unique_id |
| products | product_id | olist_products_dataset.csv | product_id |
| products | category | olist_products_dataset.csv + product_category_name_translation.csv | English category name; if missing, the Portuguese name; if missing, `unknown` |
| products | product_name | (derived) | Olist has no product name, so `<category>_<first 8 characters of product_id>` |
| products | *extra:* weight_g, photos_qty | olist_products_dataset.csv | product_weight_g, product_photos_qty |
| orders | order_id | olist_orders_dataset.csv | order_id |
| orders | customer_id | olist_orders_dataset.csv | customer_id |
| orders | order_ts | olist_orders_dataset.csv | order_purchase_timestamp |
| orders | order_status | olist_orders_dataset.csv | order_status (lower case) |
| order_lines | order_id | olist_order_items_dataset.csv | order_id |
| order_lines | product_id | olist_order_items_dataset.csv | product_id |
| order_lines | quantity | (derived) | always 1: Olist stores one row per unit sold (order_item_id = 1, 2, 3 ...) |
| order_lines | unit_price | olist_order_items_dataset.csv | price (BRL) |
| order_lines | line_amount | (derived) | unit_price x quantity |
| order_lines | *extra:* order_item_id, seller_id, freight_value | olist_order_items_dataset.csv | same names |
| gold only | usd_rate, line_amount_usd, last_price_usd | Frankfurter API | rate of the business date, joined with `broadcast()` |

The business date of every entity is `order_date = date(order_purchase_timestamp)`.
order_lines, customers and products get the date of the order they belong to.

## 3. Cleaning rules (raw -> silver, `spark/raw_to_silver.py`)

| Problem | Rule |
|---|---|
| Spaces / empty strings | trimmed; an empty string becomes NULL |
| Types | read as strings with an explicit `StructType`, then cast: timestamps (`yyyy-MM-dd HH:mm:ss`), prices `DECIMAL(12,2)`, counts `INT`. A value that cannot be cast becomes NULL |
| NULL keys | orders without order_id, customer_id or a valid timestamp are dropped; order lines without order_id, product_id or order_item_id are dropped |
| Negative or missing price | order lines with `unit_price` NULL or < 0 are dropped |
| Duplicates | orders: one row per order_id; order lines: one row per (order_id, order_item_id); customers and products: one row per id |
| Cancellations | kept in silver and gold with their status. KPI revenue **excludes** `canceled` and `unavailable` orders |
| Rerun of a date | dynamic partition overwrite: only that `order_date` folder is replaced |

**Quality check (DQ-1, `spark/quality_check.py`)** on the silver order lines of the date:
row count > 0, no NULL order_id / product_id, no duplicate (order_id, order_item_id).
If one check fails, the DAG takes the `quality_failed` branch and gold is not touched.

## 4. Cutoff between batch and live dates

**Cutoff: `2018-08-01`.**

- **Batch dates:** every business date **before** 2018-08-01. The daily DAG `ecom_batch_pipeline`
  processes one date per run (date from the trigger form, or from the Variable `ecom_business_date`).
- **Live dates:** orders with a purchase timestamp **on or after** 2018-08-01: **6,453 orders**.
  `streaming/replay_producer.py` replays them to Kafka in time order.

Dates processed for the demo: 2017-03-01 to 2017-03-08 (batch), and the first 150 live orders (streaming).
