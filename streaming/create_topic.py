#!/usr/bin/env python3
"""
create_topic.py  (KFK-1)
Creates the topic ecom.orders with 3 partitions and replication factor 3.
Safe to run again: an existing topic is left as it is.
Uses confluent_kafka's AdminClient, so it runs on master (no Kafka CLI needed).
"""
import argparse
import sys

from confluent_kafka.admin import AdminClient, NewTopic

DEFAULT_BOOTSTRAP = "kafka-broker-1:9092,kafka-broker-2:9092,kafka-broker-3:9092"


def main():
    p = argparse.ArgumentParser()
    p.add_argument("--bootstrap", default=DEFAULT_BOOTSTRAP)
    p.add_argument("--topic", default="ecom.orders")
    p.add_argument("--partitions", type=int, default=3)
    p.add_argument("--replication", type=int, default=3)
    a = p.parse_args()

    admin = AdminClient({"bootstrap.servers": a.bootstrap})
    existing = admin.list_topics(timeout=15).topics

    if a.topic in existing:
        print("[create_topic] '{}' already exists".format(a.topic))
    else:
        fut = admin.create_topics([NewTopic(a.topic, num_partitions=a.partitions,
                                            replication_factor=a.replication)])
        fut[a.topic].result(timeout=30)
        print("[create_topic] created '{}'".format(a.topic))

    md = admin.list_topics(topic=a.topic, timeout=15).topics[a.topic]
    for pid, part in sorted(md.partitions.items()):
        print("  partition {}  leader={}  replicas={}  isr={}".format(
            pid, part.leader, part.replicas, part.isrs))


if __name__ == "__main__":
    try:
        main()
    except Exception as e:
        print("[create_topic] ERROR: {}".format(e))
        sys.exit(1)
