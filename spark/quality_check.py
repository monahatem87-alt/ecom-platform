#!/usr/bin/env python3
"""
quality_check.py  (DQ-1)

Checks the silver order lines of ONE business date:
  1. row count > 0
  2. no NULL order_id or product_id
  3. no duplicate order lines (same order_id + order_item_id)

Always exits 0 and prints one line that Airflow reads:
  QC_RESULT {"date": "...", "row_count": 113, "null_keys": 0, "duplicates": 0, "passed": true}
The Airflow branch decides what to do with it.
"""
import argparse
import json

from pyspark.sql import SparkSession
from pyspark.sql import functions as F

DEFAULT_HDFS_ROOT = "hdfs:///data/ecom"


def main():
    parser = argparse.ArgumentParser()
    parser.add_argument("--date", required=True)
    parser.add_argument("--hdfs-root", default=DEFAULT_HDFS_ROOT)
    args = parser.parse_args()

    spark = (SparkSession.builder
             .appName("quality_check_{}".format(args.date))
             .getOrCreate())
    spark.sparkContext.setLogLevel("WARN")

    path = "{}/silver/order_lines/order_date={}".format(args.hdfs_root, args.date)
    result = {"date": args.date, "row_count": 0, "null_keys": 0, "duplicates": 0}

    try:
        lines = spark.read.parquet(path)
        row = lines.agg(
            F.count(F.lit(1)).alias("row_count"),
            F.sum(F.when(F.col("order_id").isNull() | F.col("product_id").isNull(), 1)
                  .otherwise(0)).alias("null_keys"),
            F.countDistinct("order_id", "order_item_id").alias("distinct_lines"),
        ).collect()[0]
        result["row_count"] = int(row["row_count"])
        result["null_keys"] = int(row["null_keys"] or 0)
        result["duplicates"] = int(row["row_count"] - row["distinct_lines"])
    except Exception as e:  # missing folder = nothing to load for this date
        result["error"] = str(e).splitlines()[0][:200]

    result["passed"] = (result["row_count"] > 0
                        and result["null_keys"] == 0
                        and result["duplicates"] == 0)

    print("QC_RESULT " + json.dumps(result), flush=True)
    spark.stop()


if __name__ == "__main__":
    main()
