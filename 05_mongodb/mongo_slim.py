# mongo_slim.py
# Purpose: Make a smaller copy of the MongoDB staging extract (option 2 agreed
#          with Jerry). Every report keeps all of its fields, but inside each drug
#          the openfda block keeps only the names (generic, brand, manufacturer,
#          substance). The long code lists (NDC numbers, SPL ids, UNII, RxCUI, ...)
#          are removed.
# Run on the EMR primary node:
#   python3 mongo_slim.py
# Input:  s3://BUCKET/mongo_staging/faers_raw_scope/part-*.txt.gz
# Output: s3://BUCKET/mongo_staging/faers_raw_scope_slim/part-*.jsonl.gz
#         slim_counts_<time>.csv (reports and MB before/after per file), also copied to s3://BUCKET/logs/

import os
import time
import gzip
import json
from multiprocessing import Pool

import boto3
import pandas as pd

BUCKET = "isom671-faers-suhail"
IN_PREFIX = "mongo_staging/faers_raw_scope/"
OUT_PREFIX = "mongo_staging/faers_raw_scope_slim/"
KEEP = ["generic_name", "brand_name", "manufacturer_name", "substance_name"]
WORKERS = 2        # the Spark driver may be running on this node at the same time
TMP = "/mnt/tmp/faers"


def slim_file(key):
    name = key.split("/")[-1]
    in_path = os.path.join(TMP, name)
    out_name = name.replace(".txt.gz", ".jsonl.gz")
    out_path = os.path.join(TMP, out_name)
    start = time.time()

    s3 = boto3.client("s3")
    s3.download_file(BUCKET, key, in_path)

    count = 0
    mb_before = 0.0
    mb_after = 0.0
    with gzip.open(in_path, "rt", encoding="utf-8") as src, gzip.open(out_path, "wt", encoding="utf-8") as out:
        for line in src:
            line = line.rstrip("\n")
            report = json.loads(line)
            for drug in report.get("patient", {}).get("drug", []):
                if "openfda" in drug:
                    names = {k: v for k, v in drug["openfda"].items() if k in KEEP}
                    if names:
                        drug["openfda"] = names
                    else:
                        del drug["openfda"]
            new_line = json.dumps(report)
            out.write(new_line + "\n")
            count += 1
            mb_before += len(line) / 1e6
            mb_after += len(new_line) / 1e6

    s3.upload_file(out_path, BUCKET, OUT_PREFIX + out_name)
    os.remove(in_path)
    os.remove(out_path)
    secs = round(time.time() - start)
    print("[INFO] %s: %d reports, %.0f MB -> %.0f MB of JSON in %d s"
          % (out_name, count, mb_before, mb_after, secs), flush=True)
    return {"file": out_name, "reports": count, "mb_before": round(mb_before),
            "mb_after": round(mb_after), "seconds": secs}


if __name__ == "__main__":
    os.makedirs(TMP, exist_ok=True)
    s3 = boto3.client("s3")
    keys = []
    for page in s3.get_paginator("list_objects_v2").paginate(Bucket=BUCKET, Prefix=IN_PREFIX):
        for obj in page.get("Contents", []):
            if obj["Key"].endswith(".gz"):
                keys.append(obj["Key"])
    print("[INFO] Files to slim:", len(keys), "| workers:", WORKERS)

    start = time.time()
    with Pool(WORKERS) as pool:
        results = pool.map(slim_file, keys)

    counts = pd.DataFrame(results)
    log_name = "slim_counts_%d.csv" % int(time.time())
    counts.to_csv(log_name, index=False)
    s3.upload_file(log_name, BUCKET, "logs/" + log_name)
    before = counts["mb_before"].sum()
    after = counts["mb_after"].sum()
    print("[INFO] Finished %d files, %d reports: %.0f MB -> %.0f MB of JSON (%.0f%% smaller) in %.1f minutes"
          % (len(counts), counts["reports"].sum(), before, after,
             100 * (1 - after / before), (time.time() - start) / 60))
