# Purpose: Load scoped FAERS JSON Lines reports from S3 into MongoDB.
# Input: Gzipped JSON Lines in the shared S3 staging prefix.
# Output: pfizer_safety.faers_reports and measured import counts.
# Run: python -u load_mongo.py (with AWS role and MongoDB app credentials).

import gzip
import json
import os
from getpass import getpass
from time import time

import boto3
from pymongo import MongoClient, ReplaceOne

bucket = os.getenv("FAERS_BUCKET", "isom671-faers-suhail")
prefix = os.getenv("FAERS_PREFIX", "mongo_staging/faers_raw_scope/")
expected = int(os.getenv("FAERS_EXPECTED_COUNT", "139061"))
username = os.getenv("MONGO_USER", "pfizer_app")
password = os.getenv("MONGO_PASSWORD") or getpass("MongoDB password: ")

client = MongoClient(
    host=os.getenv("MONGO_HOST", "127.0.0.1"),
    port=int(os.getenv("MONGO_PORT", "27017")),
    username=username,
    password=password,
    authSource="pfizer_safety"
)
collection = client["pfizer_safety"]["faers_reports"]
print("Documents before import:", collection.count_documents({}))

s3 = boto3.client("s3")
pages = s3.get_paginator("list_objects_v2")
keys = []
for page in pages.paginate(Bucket=bucket, Prefix=prefix):
    for obj in page.get("Contents", []):
        if obj["Key"].endswith(".gz"):
            keys.append(obj["Key"])

if not keys:
    raise RuntimeError("No gzip files found in the S3 prefix")

start = time()
total = 0
report_ids = set()

for number, key in enumerate(sorted(keys), 1):
    print(f"[INFO] File {number}/{len(keys)}: {key}")
    body = s3.get_object(Bucket=bucket, Key=key)["Body"]
    batch = []
    file_count = 0

    # Read and decompress incrementally without saving the full dataset to disk.
    try:
        with gzip.GzipFile(fileobj=body, mode="rb") as reports:
            for line in reports:
                if not line.strip():
                    continue
                report = json.loads(line)
                report_id = report.get("safetyreportid")
                if report_id is None or not str(report_id).strip():
                    raise ValueError(f"Missing safetyreportid in {key}, record {file_count + 1}")

                # The source contains latest versions only; use a stable document ID.
                report_id = str(report_id).strip()
                report["_id"] = report_id
                batch.append(ReplaceOne({"_id": report_id}, report, upsert=True))
                report_ids.add(report_id)
                file_count += 1

                if len(batch) >= 250:
                    collection.bulk_write(batch, ordered=True)
                    batch = []

            if batch:
                collection.bulk_write(batch, ordered=True)
    finally:
        body.close()

    total += file_count
    print(f"[INFO] File records: {file_count:,}; total processed: {total:,}")

stored = collection.count_documents({})
print("Files processed:", len(keys))
print("Source records:", total)
print("Distinct source report IDs:", len(report_ids))
print("MongoDB document count:", stored)
print("Expected report count:", expected)
print("Elapsed seconds:", round(time() - start, 2))
client.close()

if total != len(report_ids) or stored != len(report_ids) or total != expected:
    raise RuntimeError("Counts do not reconcile; inspect the source and collection before proceeding")

print("[INFO] Import counts match.")
