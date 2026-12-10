#!/usr/bin/env python3
"""
download_dataset.py  (ING-1)

Gets the Olist dataset and (with --upload) puts the files we use into HDFS raw:
    /data/ecom/raw/files/<entity>/<file>.csv     (files exactly as downloaded)

Two ways to get the zip:
  1. Kaggle API  : needs ~/.kaggle/kaggle.json (free Kaggle account -> Settings -> API -> Create token)
  2. --zip PATH  : a zip you downloaded yourself from
                   https://www.kaggle.com/datasets/olistbr/brazilian-ecommerce

Safe to run again: the folder is extracted again and 'hdfs dfs -put -f' overwrites.
Python 3.8, standard library only.

Examples (on master):
  python3 download_dataset.py --zip /tmp/archive.zip --upload
  python3 download_dataset.py --upload            # uses the Kaggle API
"""
import argparse
import glob
import os
import subprocess
import sys
import zipfile

KAGGLE_DATASET = "olistbr/brazilian-ecommerce"

# entity folder on HDFS -> file name inside the Kaggle zip
ENTITIES = {
    "customers": "olist_customers_dataset.csv",
    "products": "olist_products_dataset.csv",
    "orders": "olist_orders_dataset.csv",
    "order_items": "olist_order_items_dataset.csv",
    "category_translation": "product_category_name_translation.csv",
}


def log(msg):
    print("[download_dataset] " + msg, flush=True)


def download_with_kaggle(work_dir):
    """Download the zip with the Kaggle CLI (needs kaggle.json)."""
    token = os.path.expanduser("~/.kaggle/kaggle.json")
    if not os.path.exists(token):
        raise RuntimeError("No Kaggle token at {}. Use --zip with a downloaded file instead.".format(token))
    subprocess.run([sys.executable, "-m", "pip", "install", "-q", "kaggle==1.6.17"], check=True)
    subprocess.run(["kaggle", "datasets", "download", "-d", KAGGLE_DATASET, "-p", work_dir],
                   check=True)
    zips = glob.glob(os.path.join(work_dir, "*.zip"))
    if not zips:
        raise RuntimeError("Kaggle download finished but no zip was found in " + work_dir)
    return zips[0]


def extract(zip_path, out_dir):
    os.makedirs(out_dir, exist_ok=True)
    with zipfile.ZipFile(zip_path) as z:
        z.extractall(out_dir)
    missing = [f for f in ENTITIES.values() if not os.path.exists(os.path.join(out_dir, f))]
    if missing:
        raise RuntimeError("Files missing after extract: {}".format(missing))
    log("extracted {} to {}".format(zip_path, out_dir))


def upload(out_dir, hdfs_root):
    for entity, file_name in ENTITIES.items():
        target = "{}/raw/files/{}".format(hdfs_root, entity)
        subprocess.run(["hdfs", "dfs", "-mkdir", "-p", target], check=True)
        subprocess.run(["hdfs", "dfs", "-put", "-f", os.path.join(out_dir, file_name), target + "/"],
                       check=True)
        log("uploaded {} -> {}/".format(file_name, target))


def main():
    p = argparse.ArgumentParser()
    p.add_argument("--zip", help="path of an already downloaded Kaggle zip")
    p.add_argument("--work-dir", default="/tmp/olist_download")
    p.add_argument("--upload", action="store_true", help="put the files into HDFS raw")
    p.add_argument("--hdfs-root", default="/data/ecom")
    a = p.parse_args()

    os.makedirs(a.work_dir, exist_ok=True)
    zip_path = a.zip or download_with_kaggle(a.work_dir)
    out_dir = os.path.join(a.work_dir, "extracted")
    extract(zip_path, out_dir)
    if a.upload:
        upload(out_dir, a.hdfs_root)
    log("done")


if __name__ == "__main__":
    try:
        main()
    except Exception as e:
        log("ERROR: {}".format(e))
        sys.exit(1)
