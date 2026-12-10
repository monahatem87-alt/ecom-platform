#!/usr/bin/env python3
"""
raw_to_silver.py  (SPK-2, SPK-3, SPK-5, SPK-6)

For ONE business date:
  1. reads the raw Olist CSV files with explicit StructType schemas (no inferSchema)
  2. maps them to the data contract (customers, products, orders, order_lines)
  3. casts types, removes duplicates and invalid rows
  4. writes Parquet to  silver/<entity>/order_date=<date>/

Only the partition of that date is replaced (dynamic partition overwrite),
so running the job again for the same date does not create duplicates.

Run on master:
  /opt/spark/bin/spark-submit --master yarn \
      --executor-memory 1g --executor-cores 1 --num-executors 2 \
      /opt/ecom-platform/spark/raw_to_silver.py --date 2017-03-01
"""

import argparse
from datetime import datetime

from pyspark.sql import SparkSession
from pyspark.sql import functions as F
from pyspark.sql.types import StructType, StructField, StringType

DEFAULT_HDFS_ROOT = "hdfs:///data/ecom"

# ---------------------------------------------------------------------------
# Raw schemas: exactly the columns of the downloaded files (SPK-2).
# Read as strings, then cast explicitly below, so a bad value becomes NULL
# and is filtered out instead of crashing the job.
# ---------------------------------------------------------------------------
CUSTOMERS_SCHEMA = StructType([
    StructField("customer_id", StringType()),
    StructField("customer_unique_id", StringType()),
    StructField("customer_zip_code_prefix", StringType()),
    StructField("customer_city", StringType()),
    StructField("customer_state", StringType()),
])

PRODUCTS_SCHEMA = StructType([
    StructField("product_id", StringType()),
    StructField("product_category_name", StringType()),
    StructField("product_name_lenght", StringType()),
    StructField("product_description_lenght", StringType()),
    StructField("product_photos_qty", StringType()),
    StructField("product_weight_g", StringType()),
    StructField("product_length_cm", StringType()),
    StructField("product_height_cm", StringType()),
    StructField("product_width_cm", StringType()),
])

ORDERS_SCHEMA = StructType([
    StructField("order_id", StringType()),
    StructField("customer_id", StringType()),
    StructField("order_status", StringType()),
    StructField("order_purchase_timestamp", StringType()),
    StructField("order_approved_at", StringType()),
    StructField("order_delivered_carrier_date", StringType()),
    StructField("order_delivered_customer_date", StringType()),
    StructField("order_estimated_delivery_date", StringType()),
])

ORDER_ITEMS_SCHEMA = StructType([
    StructField("order_id", StringType()),
    StructField("order_item_id", StringType()),
    StructField("product_id", StringType()),
    StructField("seller_id", StringType()),
    StructField("shipping_limit_date", StringType()),
    StructField("price", StringType()),
    StructField("freight_value", StringType()),
])

CATEGORY_SCHEMA = StructType([
    StructField("product_category_name", StringType()),
    StructField("product_category_name_english", StringType()),
])

TS_FORMAT = "yyyy-MM-dd HH:mm:ss"


def read_csv(spark, path, schema):
    return (spark.read
            .option("header", "true")
            .option("quote", '"')
            .option("escape", '"')
            .option("mode", "PERMISSIVE")
            .schema(schema)
            .csv(path))


def trim_all(df):
    """Trim spaces and turn empty strings into NULL for every string column."""
    for c in df.columns:
        df = df.withColumn(c, F.when(F.trim(F.col(c)) == "", None).otherwise(F.trim(F.col(c))))
    return df


def write_partition(df, path, n_files=1):
    """Write only this date's partition (dynamic overwrite), with few files (SPK-6)."""
    (df.coalesce(n_files)
       .write
       .mode("overwrite")
       .partitionBy("order_date")
       .parquet(path))


def main():
    parser = argparse.ArgumentParser()
    parser.add_argument("--date", required=True, help="business date YYYY-MM-DD")
    parser.add_argument("--hdfs-root", default=DEFAULT_HDFS_ROOT)
    args = parser.parse_args()

    run_date = args.date
    datetime.strptime(run_date, "%Y-%m-%d")  # fail fast on a bad date
    raw = args.hdfs_root + "/raw/files"
    silver = args.hdfs_root + "/silver"

    spark = (SparkSession.builder
             .appName("raw_to_silver_{}".format(run_date))
             .config("spark.sql.sources.partitionOverwriteMode", "dynamic")  # SPK-5
             .config("spark.sql.session.timeZone", "UTC")
             .config("spark.sql.shuffle.partitions", "8")
             .getOrCreate())
    spark.sparkContext.setLogLevel("WARN")

    # ------------------------------------------------------------------ orders
    orders_raw = trim_all(read_csv(spark, raw + "/orders", ORDERS_SCHEMA))

    orders = (orders_raw
              .withColumn("order_ts", F.to_timestamp("order_purchase_timestamp", TS_FORMAT))
              .withColumn("order_status", F.lower("order_status"))
              .withColumn("order_date", F.to_date("order_ts"))
              .filter(F.col("order_date") == F.lit(run_date).cast("date"))
              # invalid rows: missing keys or unreadable timestamp
              .filter(F.col("order_id").isNotNull()
                      & F.col("customer_id").isNotNull()
                      & F.col("order_ts").isNotNull())
              .dropDuplicates(["order_id"])
              .select("order_id", "customer_id", "order_ts", "order_status",
                      F.to_timestamp("order_approved_at", TS_FORMAT).alias("approved_ts"),
                      F.to_timestamp("order_delivered_customer_date", TS_FORMAT).alias("delivered_ts"),
                      "order_date")
              .cache())

    day_order_ids = orders.select("order_id", "order_date")

    # ------------------------------------------------------------- order_lines
    # Olist stores one row per unit sold (order_item_id = 1, 2, 3 ...),
    # so quantity = 1 and line_amount = unit_price * quantity.
    items_raw = trim_all(read_csv(spark, raw + "/order_items", ORDER_ITEMS_SCHEMA))

    order_lines = (items_raw
                   .join(day_order_ids, "order_id", "inner")   # only orders of this date
                   .withColumn("order_item_id", F.col("order_item_id").cast("int"))
                   .withColumn("quantity", F.lit(1))
                   .withColumn("unit_price", F.col("price").cast("decimal(12,2)"))
                   .withColumn("freight_value", F.col("freight_value").cast("decimal(12,2)"))
                   .withColumn("line_amount", (F.col("unit_price") * F.col("quantity")).cast("decimal(12,2)"))
                   # invalid rows: missing keys, missing or negative price
                   .filter(F.col("order_id").isNotNull()
                           & F.col("product_id").isNotNull()
                           & F.col("order_item_id").isNotNull()
                           & F.col("unit_price").isNotNull()
                           & (F.col("unit_price") >= 0))
                   .dropDuplicates(["order_id", "order_item_id"])
                   .select("order_id", "order_item_id", "product_id", "seller_id",
                           "quantity", "unit_price", "line_amount", "freight_value",
                           "order_date")
                   .cache())

    # --------------------------------------------------------------- customers
    # Customers who ordered on this date. Olist is a Brazilian store -> country = BR.
    customers_raw = trim_all(read_csv(spark, raw + "/customers", CUSTOMERS_SCHEMA))

    customers = (customers_raw
                 .join(orders.select("customer_id", "order_date").distinct(), "customer_id", "inner")
                 .filter(F.col("customer_id").isNotNull())
                 .withColumn("country", F.lit("BR"))
                 .withColumn("city", F.initcap("customer_city"))
                 .withColumn("state", F.upper("customer_state"))
                 .dropDuplicates(["customer_id"])
                 .select("customer_id", "customer_unique_id", "country", "city", "state",
                         F.col("customer_zip_code_prefix").alias("zip_code_prefix"),
                         "order_date"))

    # ---------------------------------------------------------------- products
    # Products sold on this date. Olist has no product name, so:
    #   category     = English category name (fallback: Portuguese name, then 'unknown')
    #   product_name = <category>_<first 8 chars of product_id>
    products_raw = trim_all(read_csv(spark, raw + "/products", PRODUCTS_SCHEMA))
    categories = trim_all(read_csv(spark, raw + "/category_translation", CATEGORY_SCHEMA))

    products = (products_raw
                .join(order_lines.select("product_id", "order_date").distinct(), "product_id", "inner")
                .join(F.broadcast(categories), "product_category_name", "left")
                .withColumn("category", F.coalesce("product_category_name_english",
                                                   "product_category_name", F.lit("unknown")))
                .withColumn("product_name", F.concat_ws("_", "category", F.substring("product_id", 1, 8)))
                .withColumn("weight_g", F.col("product_weight_g").cast("int"))
                .withColumn("photos_qty", F.col("product_photos_qty").cast("int"))
                .dropDuplicates(["product_id"])
                .select("product_id", "product_name", "category", "weight_g", "photos_qty",
                        "order_date"))

    # ------------------------------------------------------------------ write
    write_partition(orders, silver + "/orders")
    write_partition(order_lines, silver + "/order_lines")
    write_partition(customers, silver + "/customers")
    write_partition(products, silver + "/products")

    counts = {
        "orders": orders.count(),
        "order_lines": order_lines.count(),
        "customers": customers.count(),
        "products": products.count(),
    }
    print("[raw_to_silver] date={} counts={}".format(run_date, counts), flush=True)

    spark.stop()


if __name__ == "__main__":
    main()
