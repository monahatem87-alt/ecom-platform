#!/usr/bin/env python3
"""
stream_orders.py  (KFK-3, KFK-4, KFK-6)

Spark Structured Streaming on YARN:
  Kafka topic ecom.orders  ->  parse JSON with an explicit schema  ->  drop invalid records
    Sink 1: Parquet files in  stream/orders/event_date=YYYY-MM-DD/   (checkpoint: checkpoints/orders)
            Hive external table ecom_gold.stream_orders reads this folder
    Sink 2: console, revenue per 5-minute window of order time      (checkpoint: checkpoints/orders_console)

Stop it and start it again: it continues from its checkpoint, without losing
or duplicating data (the checkpoint stores the Kafka offsets already written).

Run on master (the Kafka package is needed for Spark 3.2.1):
  nohup /opt/spark/bin/spark-submit --master yarn \
      --packages org.apache.spark:spark-sql-kafka-0-10_2.12:3.2.1 \
      --executor-memory 1g --executor-cores 1 --num-executors 1 \
      /opt/ecom-platform/spark/stream_orders.py > /tmp/stream_orders.log 2>&1 &
Stop it:
  pkill -f stream_orders.py
"""
import argparse

from pyspark.sql import SparkSession
from pyspark.sql import functions as F
from pyspark.sql.types import (StructType, StructField, StringType,
                               IntegerType, DoubleType)

DEFAULT_BOOTSTRAP = "kafka-broker-1:9092,kafka-broker-2:9092,kafka-broker-3:9092"

ORDER_SCHEMA = StructType([
    StructField("order_id", StringType()),
    StructField("customer_id", StringType()),
    StructField("order_status", StringType()),
    StructField("order_ts", StringType()),
    StructField("item_count", IntegerType()),
    StructField("order_amount", DoubleType()),
    StructField("sent_at", StringType()),
])


def main():
    p = argparse.ArgumentParser()
    p.add_argument("--bootstrap", default=DEFAULT_BOOTSTRAP)
    p.add_argument("--topic", default="ecom.orders")
    # full address with host: the streaming file sink refuses "hdfs:///" (no authority)
    p.add_argument("--hdfs-root", default="hdfs://master:9000/data/ecom")
    p.add_argument("--trigger", default="10 seconds")
    a = p.parse_args()

    spark = (SparkSession.builder
             .appName("stream_orders")
             .config("spark.sql.session.timeZone", "UTC")
             .config("spark.sql.shuffle.partitions", "3")
             .getOrCreate())
    spark.sparkContext.setLogLevel("WARN")

    raw = (spark.readStream
           .format("kafka")
           .option("kafka.bootstrap.servers", a.bootstrap)
           .option("subscribe", a.topic)
           .option("startingOffsets", "earliest")   # only used on the very first start
           .option("failOnDataLoss", "false")
           .load())

    parsed = (raw
              .select(F.col("key").cast("string").alias("kafka_key"),
                      F.col("partition").alias("kafka_partition"),
                      F.col("offset").alias("kafka_offset"),
                      F.from_json(F.col("value").cast("string"), ORDER_SCHEMA).alias("o"))
              .select("kafka_key", "kafka_partition", "kafka_offset", "o.*")
              .withColumn("order_ts", F.to_timestamp("order_ts", "yyyy-MM-dd HH:mm:ss")))

    # drop invalid records: bad JSON gives NULLs, so check the required fields
    valid = (parsed
             .filter(F.col("order_id").isNotNull()
                     & F.col("customer_id").isNotNull()
                     & F.col("order_ts").isNotNull()
                     & F.col("order_amount").isNotNull()
                     & (F.col("order_amount") >= 0))
             .withColumn("event_date", F.date_format("order_ts", "yyyy-MM-dd")))

    # ---- Sink 1: Parquet on HDFS, partitioned by event_date --------------------
    to_hdfs = (valid.writeStream
               .queryName("orders_to_hdfs")
               .format("parquet")
               .option("path", a.hdfs_root + "/stream/orders")
               .option("checkpointLocation", a.hdfs_root + "/checkpoints/orders")
               .partitionBy("event_date")
               .outputMode("append")
               .trigger(processingTime=a.trigger)
               .start())

    # ---- Sink 2: console, revenue per 5-minute window --------------------------
    revenue_5min = (valid
                    .withWatermark("order_ts", "1 hour")
                    .groupBy(F.window("order_ts", "5 minutes"))
                    .agg(F.count("*").alias("orders"),
                         F.round(F.sum("order_amount"), 2).alias("revenue_brl"))
                    .select(F.col("window.start").alias("window_start"),
                            F.col("window.end").alias("window_end"),
                            "orders", "revenue_brl"))

    to_console = (revenue_5min.writeStream
                  .queryName("revenue_5min_console")
                  .format("console")
                  .option("truncate", "false")
                  .option("numRows", 20)
                  .option("checkpointLocation", a.hdfs_root + "/checkpoints/orders_console")
                  .outputMode("update")
                  .trigger(processingTime=a.trigger)
                  .start())

    print("[stream_orders] started: {} and {}".format(to_hdfs.name, to_console.name), flush=True)
    spark.streams.awaitAnyTermination()


if __name__ == "__main__":
    main()
