# download_faers.py
# The purpose of this python file is to download openFDA drug-event zip files for the chosen quarters,
# then stream each into gzipped JSON Lines (one report per line), and
# then upload to S3 as the bronze layer. Several files run at the same
# time to use the node's CPU cores. Files already in S3 are skipped,
# so the script can be restarted safely after a failure.
# We are running this on the EMR primary node using this method:
#   pip3 install --user ijson requests pandas boto3
#   python3 download_faers.py
# Input:  faers_manifest.csv (from check_faers_manifest.py)
# Output: s3://BUCKET/bronze/faers/year=YYYY/quarter=Qn/<file>.jsonl.gz
# bronze_counts_<time>.csv (listed vs written records per file), also copied to s3://BUCKET/logs/

import os
import time
import gzip
import json
import zipfile
from multiprocessing import Pool

import boto3
import ijson
import requests
import pandas as pd

BUCKET = "isom671-faers-suhail"
FIRST_QUARTER = "2016q1"
LAST_QUARTER = "2025q4"
WORKERS = 3        # m5.xlarge primary has 4 cores; leave one free
LIMIT_FILES = None
TMP = "/mnt/tmp/faers"


def s3_key(row):
    name = row["file"].split("/")[-1].replace(".json.zip", "")
    q = row["quarter"]
    return "bronze/faers/year=%s/quarter=%s/%s.jsonl.gz" % (q[:4], q[4:].upper(), name)


def process_file(row):
    key = s3_key(row)
    name = key.split("/")[-1].replace(".jsonl.gz", "")
    zip_path = os.path.join(TMP, name + ".json.zip")
    out_path = os.path.join(TMP, name + ".jsonl.gz")
    start = time.time()

    with requests.get(row["file"], stream=True, timeout=600) as r:
        r.raise_for_status()
        with open(zip_path, "wb") as f:
            for chunk in r.iter_content(chunk_size=1024 * 1024):
                f.write(chunk)

    count = 0
    with zipfile.ZipFile(zip_path) as z:
        with z.open(z.namelist()[0]) as src, gzip.open(out_path, "wt", encoding="utf-8") as out:
            for report in ijson.items(src, "results.item", use_float=True):
                out.write(json.dumps(report) + "\n")
                count += 1

    boto3.client("s3").upload_file(out_path, BUCKET, key)
    os.remove(zip_path)
    os.remove(out_path)
    secs = round(time.time() - start)
    print("[INFO] %s %s: %d reports in %d s" % (row["quarter"], name, count, secs), flush=True)
    return {"quarter": row["quarter"], "file": row["file"], "listed": row["records"],
            "written": count, "seconds": secs, "s3_key": key}


if __name__ == "__main__":
    os.makedirs(TMP, exist_ok=True)
    manifest = pd.read_csv("faers_manifest.csv")
    todo = manifest[(manifest["quarter"] >= FIRST_QUARTER) & (manifest["quarter"] <= LAST_QUARTER)]
    if LIMIT_FILES:
        todo = todo.head(LIMIT_FILES)

    s3 = boto3.client("s3")
    done = set()
    for page in s3.get_paginator("list_objects_v2").paginate(Bucket=BUCKET, Prefix="bronze/faers/"):
        for obj in page.get("Contents", []):
            done.add(obj["Key"])
    rows = [r for r in todo.to_dict("records") if s3_key(r) not in done]
    print("[INFO] Files to process:", len(rows), "| already in S3:", len(todo) - len(rows), "| workers:", WORKERS)

    start = time.time()
    with Pool(WORKERS) as pool:
        results = pool.map(process_file, rows)

    counts = pd.DataFrame(results)
    log_name = "bronze_counts_%d.csv" % int(time.time())
    counts.to_csv(log_name, index=False)
    s3.upload_file(log_name, BUCKET, "logs/" + log_name)
    print("[INFO] Finished %d files, %d reports in %.1f minutes"
          % (len(counts), counts["written"].sum(), (time.time() - start) / 60))
    print("[INFO] Files where written != listed:", (counts["written"] != counts["listed"]).sum())