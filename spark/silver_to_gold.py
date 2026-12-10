#!/usr/bin/env python3
"""
silver_to_gold.py  (SPK-1, SPK-2, SPK-4, SPK-5, SPK-6)

For ONE business date, builds the gold layer (ORC) from silver + the API data:

  gold/fact_sales/order_date=<date>/   one row per order line, with USD amounts
                                       (only this date's partition is replaced)
  gold/dim_product/                    all products seen so far, with last price
                                       in BRL and USD  (API enrichment)
  gold/dim_customer_stage/             all customers seen so far. Hive then loads
                                       it into the bucketed table ecom_gold.dim_customer

The exchange rate (Frankfurter API, saved in raw by api_extract.py) is joined
with broadcast(); the physical plan printed below shows BroadcastHashJoin.

Run on master:
  /opt/spark/bin/spark-submit --master yarn \
      --executor-memory 1g --executor-cores 1 --num-executors 2 \
      /opt/ecom-platform/spark/silver_to_gold.py --date 2017-03-01
"""

import argparse
from datetime import datetime

from pyspark.sql import SparkSession, Window
from pyspark.sql import functions as F
from pyspark.sql.types import (StructType, StructField, StringType, DoubleType)

DEFAULT_HDFS_ROOT = "hdfs:///data/ecom"

# Schema of the JSON lines written by api_extract.py (SPK-2: no inferSchema)
RATES_SCHEMA = StructType([
    StructField("requested_date", StringType()),
    StructField("rate_date", StringType()),
    StructField("base", StringType()),
    StructField("target", StringType()),
    StructField("rate", DoubleType()),
    StructField("ingest_ts", StringType()),
    StructField("source", StringType()),
])


def main():
    parser = argparse.ArgumentParser()
    parser.add_argument("--date", required=True, help="business date YYYY-MM-DD")
    parser.add_argument("--hdfs-root", default=DEFAULT_HDFS_ROOT)
    args = parser.parse_args()

    run_date = args.date
    datetime.strptime(run_date, "%Y-%m-%d")
    root = args.hdfs_root
    silver = root + "/silver"
    gold = root + "/gold"

    spark = (SparkSession.builder
             .appName("silver_to_gold_{}".format(run_date))
             .config("spark.sql.sources.partitionOverwriteMode", "dynamic")  # SPK-5
             .config("spark.sql.session.timeZone", "UTC")
             .config("spark.sql.shuffle.partitions", "8")
             .getOrCreate())
    spark.sparkContext.setLogLevel("WARN")

    # ------------------------------------------------------------ API rates
    # All rates extracted so far (one small JSON line per date).
    rates = (spark.read.schema(RATES_SCHEMA)
             .json(root + "/raw/api/frankfurter/*/*.jsonl")
             .filter(F.col("rate").isNotNull())
             .dropDuplicates(["requested_date"])
             .select(F.col("requested_date").alias("rate_for_date"),
                     F.col("rate").alias("usd_rate"),
                     "rate_date"))

    if rates.filter(F.col("rate_for_date") == run_date).count() == 0:
        raise RuntimeError("No API rate for {} - run api_extract.py first".format(run_date))

    # --------------------------------------------------------- silver input
    # basePath keeps the order_date column when reading one partition
    def read_silver(entity, only_this_date):
        path = silver + "/" + entity
        if only_this_date:
            return (spark.read.option("basePath", path)
                    .parquet(path + "/order_date=" + run_date))
        return spark.read.parquet(path)

    lines = read_silver("order_lines", True)
    orders = read_silver("orders", True).select("order_id", "customer_id", "order_ts", "order_status")

    # ------------------------------------------------------------ fact_sales
    fact = (lines
            .join(orders, "order_id", "inner")
            .withColumn("order_date", F.col("order_date").cast("string"))
            # SPK-4: small rates table is broadcast to every executor
            .join(F.broadcast(rates), F.col("order_date") == F.col("rate_for_date"), "left")
            .withColumn("line_amount_usd", F.round(F.col("line_amount") * F.col("usd_rate"), 2)
                        .cast("decimal(12,2)"))
            .select("order_id", "order_item_id", "product_id", "customer_id", "seller_id",
                    "order_ts", "order_status", "quantity", "unit_price", "line_amount",
                    "freight_value", "usd_rate", "line_amount_usd", "order_date"))

    print("=" * 30 + " fact_sales physical plan (look for BroadcastHashJoin) " + "=" * 30)
    fact.explain()

    (fact.coalesce(1)                                   # SPK-6: one file per date
         .write.mode("overwrite")
         .partitionBy("order_date")
         .orc(gold + "/fact_sales"))

    # ----------------------------------------------------------- dim_product
    # All products in silver; keep the latest row per product.
    # Enrichment: last unit price in BRL and in USD (rate of that sale date).
    latest = Window.partitionBy("product_id").orderBy(F.col("order_date").desc())

    products = (read_silver("products", False)
                .withColumn("rn", F.row_number().over(latest))
                .filter("rn = 1").drop("rn", "order_date"))

    last_price = (read_silver("order_lines", False)
                  .withColumn("rn", F.row_number().over(
                      Window.partitionBy("product_id").orderBy(F.col("order_date").desc(),
                                                               F.col("unit_price").desc())))
                  .filter("rn = 1")
                  .select("product_id",
                          F.col("unit_price").alias("last_price_brl"),
                          F.col("order_date").cast("string").alias("last_sold_date")))

    dim_product = (products
                   .join(last_price, "product_id", "left")
                   .join(F.broadcast(rates), F.col("last_sold_date") == F.col("rate_for_date"), "left")
                   .withColumn("last_price_usd", F.round(F.col("last_price_brl") * F.col("usd_rate"), 2)
                               .cast("decimal(12,2)"))
                   .select("product_id", "product_name", "category", "weight_g", "photos_qty",
                           "last_price_brl", "last_price_usd", "usd_rate", "last_sold_date"))

    dim_product.coalesce(1).write.mode("overwrite").orc(gold + "/dim_product")

    # ---------------------------------------------------- dim_customer (stage)
    latest_c = Window.partitionBy("customer_id").orderBy(F.col("order_date").desc())
    dim_customer = (read_silver("customers", False)
                    .withColumn("rn", F.row_number().over(latest_c))
                    .filter("rn = 1")
                    .select("customer_id", "customer_unique_id", "country", "city", "state",
                            "zip_code_prefix",
                            F.col("order_date").cast("string").alias("last_order_date")))

    dim_customer.coalesce(1).write.mode("overwrite").orc(gold + "/dim_customer_stage")

    # ----------------------------------------------------------------- report
    written = spark.read.orc(gold + "/fact_sales/order_date=" + run_date)
    print("[silver_to_gold] date={} fact_sales_rows={} dim_product={} dim_customer={}".format(
        run_date, written.count(), dim_product.count(), dim_customer.count()), flush=True)

    spark.stop()


if __name__ == "__main__":
    main()
