#!/usr/bin/env python3
"""
api_extract.py  (ING-2)

Calls the Frankfurter API for one business date and saves the response
to HDFS raw as JSON Lines:

    /data/ecom/raw/api/frankfurter/ingest_date=<date>/rates.jsonl

- Timeout on every call, and a retry with backoff if the call fails.
- Uses only the Python standard library (Python 3.8 on the nodes).
- The API is never called from inside Spark: Spark later reads this file.
- Rerun-safe: running it again for the same date overwrites the same file.

Usage:
    python3 api_extract.py --date 2017-03-01
"""

import argparse
import json
import os
import subprocess
import sys
import time
import urllib.error
import urllib.request
from datetime import datetime, timezone

API_NAME = "frankfurter"
BASE_URL = "https://api.frankfurter.dev/v1"
BASE_CCY = "BRL"
TARGET_CCY = "USD"

TIMEOUT_SECONDS = 10
MAX_RETRIES = 3
BACKOFF_SECONDS = 5  # wait 5s, then 10s, then 15s

DEFAULT_HDFS_ROOT = "/data/ecom"


def log(msg):
    print("[api_extract] {}".format(msg), flush=True)


def call_api(business_date):
    """Call Frankfurter for one date, with timeout and retry. Returns a dict."""
    url = "{}/{}?base={}&symbols={}".format(BASE_URL, business_date, BASE_CCY, TARGET_CCY)
    last_error = None

    for attempt in range(1, MAX_RETRIES + 1):
        try:
            log("GET {} (attempt {}/{})".format(url, attempt, MAX_RETRIES))
            req = urllib.request.Request(url, headers={"User-Agent": "ecom-platform/1.0"})
            with urllib.request.urlopen(req, timeout=TIMEOUT_SECONDS) as resp:
                body = resp.read().decode("utf-8")
                return json.loads(body)
        except (urllib.error.URLError, urllib.error.HTTPError, TimeoutError, ValueError) as e:
            last_error = e
            log("call failed: {}".format(e))
            if attempt < MAX_RETRIES:
                wait = BACKOFF_SECONDS * attempt
                log("retrying in {}s ...".format(wait))
                time.sleep(wait)

    raise RuntimeError("API failed after {} attempts: {}".format(MAX_RETRIES, last_error))


def to_record(business_date, response):
    """Keep the raw response and add a few fields that make it easy to join later."""
    return {
        "requested_date": business_date,          # the business date we asked for
        "rate_date": response.get("date"),        # weekends/holidays -> last working day
        "base": response.get("base"),
        "target": TARGET_CCY,
        "rate": response.get("rates", {}).get(TARGET_CCY),
        "ingest_ts": datetime.now(timezone.utc).isoformat(),
        "source": API_NAME,
        "raw_response": response,
    }


def write_to_hdfs(record, business_date, hdfs_root):
    """Write one JSON line to a local temp file, then hdfs dfs -put -f."""
    local_file = "/tmp/{}_{}.jsonl".format(API_NAME, business_date)
    with open(local_file, "w", encoding="utf-8") as f:
        f.write(json.dumps(record, ensure_ascii=False) + "\n")

    hdfs_dir = "{}/raw/api/{}/ingest_date={}".format(hdfs_root, API_NAME, business_date)
    hdfs_file = hdfs_dir + "/rates.jsonl"

    subprocess.run(["hdfs", "dfs", "-mkdir", "-p", hdfs_dir], check=True)
    subprocess.run(["hdfs", "dfs", "-put", "-f", local_file, hdfs_file], check=True)
    os.remove(local_file)
    return hdfs_file


def main():
    parser = argparse.ArgumentParser(description="Extract BRL->USD rate from Frankfurter to HDFS raw")
    parser.add_argument("--date", required=True, help="business date, YYYY-MM-DD")
    parser.add_argument("--hdfs-root", default=DEFAULT_HDFS_ROOT, help="HDFS root (default /data/ecom)")
    args = parser.parse_args()

    # validate the date format early
    datetime.strptime(args.date, "%Y-%m-%d")

    response = call_api(args.date)
    record = to_record(args.date, response)
    if record["rate"] is None:
        raise RuntimeError("No {} rate in response: {}".format(TARGET_CCY, response))

    path = write_to_hdfs(record, args.date, args.hdfs_root)
    log("rate {}->{} for {} = {} (rate_date {})".format(
        BASE_CCY, TARGET_CCY, args.date, record["rate"], record["rate_date"]))
    log("written to hdfs://{}".format(path))
    # last line = small value for Airflow XCom (AF-9)
    print(path)


if __name__ == "__main__":
    try:
        main()
    except Exception as e:
        log("ERROR: {}".format(e))
        sys.exit(1)
