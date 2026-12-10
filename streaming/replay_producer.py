#!/usr/bin/env python3
"""
replay_producer.py  (KFK-2)

Replays the Olist orders AFTER the cutoff date ("live dates") to Kafka,
in time order, as if they were happening now.

- one JSON message per order (with its item count and amount from order_items)
- key = customer_id, acks=all, a delivery callback, flush() before exit
- configurable rate (--rate messages per second) and count (--max-messages)
- remembers where it stopped (state file), so the next run sends the NEXT orders
  (use --reset to start again from the first live order)

Run on master:
  python3 /opt/ecom-platform/streaming/replay_producer.py --max-messages 100 --rate 2
"""
import argparse
import csv
import io
import json
import os
import subprocess
import sys
import time
from datetime import datetime, timezone

from confluent_kafka import Producer

DEFAULT_BOOTSTRAP = "kafka-broker-1:9092,kafka-broker-2:9092,kafka-broker-3:9092"
DEFAULT_RAW = "/data/ecom/raw/files"
DEFAULT_STATE = "/opt/ecom-platform/streaming/.producer_state.json"


def read_hdfs_csv(path):
    """Read a CSV file from HDFS with 'hdfs dfs -cat' and return a list of dicts."""
    out = subprocess.run(["hdfs", "dfs", "-cat", path], check=True,
                         stdout=subprocess.PIPE).stdout.decode("utf-8")
    return list(csv.DictReader(io.StringIO(out)))


def load_live_orders(raw_root, cutoff):
    """All orders with purchase timestamp >= cutoff, sorted by time, with amounts."""
    orders = read_hdfs_csv(raw_root + "/orders/olist_orders_dataset.csv")
    items = read_hdfs_csv(raw_root + "/order_items/olist_order_items_dataset.csv")

    amount, count = {}, {}
    for it in items:
        oid = it["order_id"]
        try:
            price = float(it["price"])
        except (TypeError, ValueError):
            continue
        amount[oid] = amount.get(oid, 0.0) + price
        count[oid] = count.get(oid, 0) + 1

    live = [o for o in orders
            if o.get("order_purchase_timestamp", "") >= cutoff and o["order_id"] in amount]
    live.sort(key=lambda o: o["order_purchase_timestamp"])

    return [{
        "order_id": o["order_id"],
        "customer_id": o["customer_id"],
        "order_status": o["order_status"],
        "order_ts": o["order_purchase_timestamp"],
        "item_count": count[o["order_id"]],
        "order_amount": round(amount[o["order_id"]], 2),
    } for o in live]


def load_state(path, reset):
    if reset or not os.path.exists(path):
        return 0
    with open(path) as f:
        return int(json.load(f).get("next_index", 0))


def save_state(path, next_index):
    os.makedirs(os.path.dirname(path), exist_ok=True)
    with open(path, "w") as f:
        json.dump({"next_index": next_index,
                   "updated": datetime.now(timezone.utc).isoformat()}, f)


def main():
    p = argparse.ArgumentParser()
    p.add_argument("--bootstrap", default=DEFAULT_BOOTSTRAP)
    p.add_argument("--topic", default="ecom.orders")
    p.add_argument("--cutoff", default="2018-08-01", help="first live date (batch = before it)")
    p.add_argument("--rate", type=float, default=2.0, help="messages per second")
    p.add_argument("--max-messages", type=int, default=100)
    p.add_argument("--raw-root", default=DEFAULT_RAW)
    p.add_argument("--state-file", default=DEFAULT_STATE)
    p.add_argument("--reset", action="store_true", help="start again from the first live order")
    a = p.parse_args()

    orders = load_live_orders(a.raw_root, a.cutoff)
    start = load_state(a.state_file, a.reset)
    batch = orders[start:start + a.max_messages]
    print("[producer] {} live orders since {}; sending {} starting at #{} at {}/s".format(
        len(orders), a.cutoff, len(batch), start, a.rate), flush=True)

    producer = Producer({
        "bootstrap.servers": a.bootstrap,
        "acks": "all",                 # wait for all in-sync replicas
        "enable.idempotence": True,    # no duplicates if the producer retries
        "linger.ms": 5,
    })

    stats = {"ok": 0, "failed": 0}

    def on_delivery(err, msg):        # delivery callback
        if err is not None:
            stats["failed"] += 1
            print("[producer] FAILED key={} : {}".format(msg.key(), err), flush=True)
        else:
            stats["ok"] += 1
            if stats["ok"] % 10 == 0 or stats["ok"] <= 3:
                print("[producer] delivered #{} -> partition {} offset {}".format(
                    stats["ok"], msg.partition(), msg.offset()), flush=True)

    pause = 1.0 / a.rate if a.rate > 0 else 0
    for rec in batch:
        rec["sent_at"] = datetime.now(timezone.utc).isoformat()
        producer.produce(a.topic, key=rec["customer_id"],
                         value=json.dumps(rec), on_delivery=on_delivery)
        producer.poll(0)              # serve delivery callbacks
        time.sleep(pause)

    remaining = producer.flush(30)    # wait until every message is delivered
    save_state(a.state_file, start + stats["ok"])
    print("[producer] done: delivered={} failed={} not_flushed={} next_start=#{}".format(
        stats["ok"], stats["failed"], remaining, start + stats["ok"]), flush=True)
    if stats["failed"] or remaining:
        sys.exit(1)


if __name__ == "__main__":
    main()
