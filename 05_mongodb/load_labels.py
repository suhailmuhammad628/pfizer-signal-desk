"""Load Inaya's normalized FDA label snapshot into Member B's databases.

Default: dry run, no database changes. Use --apply to write after validation.
Runs on the database EC2 with MongoDB local and MySQL via reverse SSH tunnel.
"""
import argparse
import hashlib
import json
import os
from collections import Counter
from datetime import datetime
from getpass import getpass
from pathlib import Path
from urllib.parse import urlsplit

BUCKET = "isom671-faers-inaya-414061810288"
KEY = "d/label-rag/retrieval/20261203T195329Z-0a13ae9c/source_labels.jsonl"

def read_labels(file):
    if file:
        with Path(file).expanduser().open("r", encoding="utf-8-sig") as stream:
            yield from (json.loads(line) for line in stream if line.strip())
    else:
        import boto3
        body = boto3.client("s3").get_object(Bucket=BUCKET, Key=KEY)["Body"]
        try:
            for line in body.iter_lines():
                if line.strip():
                    yield json.loads(line)
        finally:
            body.close()

def normalized(value):
    return str(value).strip().casefold()

def prepare(records, products):
    by_brand = {normalized(p["brand_name"]): p for p in products}
    entries, sql_keys = {}, {}
    errors = []
    count = 0
    for count, doc in enumerate(records, 1):
        try:
            if not isinstance(doc, dict):
                raise ValueError("record must be a JSON object")
            for field in ("scope_brand", "label_id", "label_set_id", "effective_time"):
                if not isinstance(doc.get(field), str) or not doc[field].strip():
                    raise ValueError(f"missing or invalid {field}")
            brand = normalized(doc["scope_brand"])
            if brand not in by_brand:
                raise ValueError(f"unmatched brand {doc['scope_brand']!r}")
            product = by_brand[brand]
            source_id = doc["label_id"].strip()
            set_id = doc["label_set_id"].strip()
            if len(set_id) > 100:
                raise ValueError("label_set_id exceeds MySQL length")
            raw_date = doc["effective_time"].strip()
            if len(raw_date) != 8 or not raw_date.isdigit():
                raise ValueError(f"invalid effective_time {raw_date!r}")
            date = datetime.strptime(raw_date, "%Y%m%d").date()
            if not isinstance(doc.get("sections"), dict) or not doc["sections"]:
                raise ValueError("sections must be a nonempty object")
            url = doc.get("source_label_url") or doc.get("source_api_url")
            if not isinstance(url, str) or len(url) > 500 or urlsplit(url).scheme not in ("http", "https") or not urlsplit(url).netloc:
                raise ValueError("invalid or oversized source URL")
            if "_id" in doc or "mysql_label_id" in doc or "mysql_product_id" in doc:
                raise ValueError("source contains reserved integration fields")
            mongo_id = hashlib.sha256(f"{brand}|{source_id}".encode()).hexdigest()
            key = (product["product_id"], set_id, date)
            if mongo_id in entries:
                if entries[mongo_id]["doc"] != doc:
                    raise ValueError("conflicting documents with same brand and source label_id")
                continue
            if key in sql_keys:
                raise ValueError("multiple source IDs share one MySQL label_version key")
            sql_keys[key] = mongo_id
            entries[mongo_id] = dict(doc=doc, key=key, url=url, mongo_id=mongo_id)
        except (TypeError, ValueError) as e:
            errors.append(f"row {count}: {e}")
    if not count:
        errors.append("No source records")
    if errors:
        raise ValueError("Validation failed; no database writes:\n" + "\n".join(errors))
    return count, list(entries.values())

def find_version(cursor, entry):
    cursor.execute(
        "SELECT label_id, source_url FROM label_version WHERE product_id=%s AND set_id=%s AND effective_date=%s",
        entry["key"],
    )
    row = cursor.fetchone()
    if row and row["source_url"] not in (None, "", entry["url"]):
        raise ValueError(f"Existing MySQL URL conflicts for key {entry['key']}")
    return row

def main():
    p = argparse.ArgumentParser(description=__doc__)
    p.add_argument("--file", help="Local copy of source_labels.jsonl instead of S3")
    p.add_argument("--apply", action="store_true", help="Write both databases")
    p.add_argument("--mysql-host", default=os.getenv("MYSQL_HOST", "127.0.0.1"))
    p.add_argument("--mysql-port", type=int, default=int(os.getenv("MYSQL_PORT", "13306")))
    p.add_argument("--mysql-user", default=os.getenv("MYSQL_USER", "pfizer_loader"))
    p.add_argument("--mongo-host", default=os.getenv("MONGO_HOST", "127.0.0.1"))
    p.add_argument("--mongo-port", type=int, default=int(os.getenv("MONGO_PORT", "27017")))
    p.add_argument("--mongo-user", default=os.getenv("MONGO_USER", "pfizer_app"))
    args = p.parse_args()
    import mysql.connector
    from pymongo import MongoClient
    from bson import BSON

    records = list(read_labels(args.file))
    print(f"Read {len(records)} source records from {args.file or 's3://' + BUCKET + '/' + KEY}")
    sql = mysql.connector.connect(
        host=args.mysql_host, port=args.mysql_port, user=args.mysql_user,
        password=os.getenv("MYSQL_PASSWORD") or getpass("MySQL password: "),
        database="pfizer_safety", connection_timeout=10,
    )
    mongo = None
    cursor = sql.cursor(dictionary=True, buffered=True)
    sql_committed = False
    try:
        cursor.execute("SELECT product_id, brand_name, generic_name FROM product")
        products = cursor.fetchall()
        count, entries = prepare(records, products)
        coverage = Counter(e["doc"]["scope_brand"] for e in entries)
        for e in entries:
            e["existing"] = find_version(cursor, e)
            # Check BSON compatibility and limit before any writes.
            candidate = dict(e["doc"], _id=e["mongo_id"], mysql_label_id=2147483647,
                             mysql_product_id=e["key"][0])
            if len(BSON.encode(candidate)) > 16 * 1024 * 1024:
                raise ValueError("Label document exceeds MongoDB's 16 MiB limit")
        mongo = MongoClient(host=args.mongo_host, port=args.mongo_port,
                            username=args.mongo_user,
                            password=os.getenv("MONGO_PASSWORD") or getpass("MongoDB password: "),
                            authSource="pfizer_safety", serverSelectionTimeoutMS=10000)
        mongo.admin.command("ping")
        coll = mongo["pfizer_safety"]["drug_labels"]
        print(f"MySQL products: {len(products)}")
        print(f"Source rows: {count}; unique labels: {len(entries)}")
        print(f"Products matched: {len(coverage)}")
        for brand, n in sorted(coverage.items()):
            print(f"  {brand}: {n}")
        unmatched = sorted(p["brand_name"] for p in products if normalized(p["brand_name"]) not in {normalized(b) for b in coverage})
        print("Products without a source label:", ", ".join(unmatched) or "none")
        print("Existing MySQL labels in this snapshot:", sum(e["existing"] is not None for e in entries))
        print("Current MongoDB drug_labels total:", coll.count_documents({}))
        for e in entries:
            existing = coll.find_one({"_id": e["mongo_id"]}, {"label_id": 1, "scope_brand": 1})
            if existing and (existing.get("label_id") != e["doc"]["label_id"] or normalized(existing.get("scope_brand")) != normalized(e["doc"]["scope_brand"])):
                raise ValueError("Existing MongoDB document identity conflicts")
        if not args.apply:
            print("DRY RUN PASSED. No database writes. Re-run with --apply to load.")
            return
        for e in entries:
            cursor.execute(
                """INSERT INTO label_version (product_id, set_id, effective_date, source_url)
                   VALUES (%s,%s,%s,%s)
                   ON DUPLICATE KEY UPDATE source_url=COALESCE(NULLIF(source_url,''),VALUES(source_url))""",
                (*e["key"], e["url"]),
            )
            row = find_version(cursor, e)
            e["mysql_id"] = row["label_id"]
        sql.commit()
        sql_committed = True
        for e in entries:
            doc = dict(e["doc"], _id=e["mongo_id"], mysql_label_id=e["mysql_id"], mysql_product_id=e["key"][0])
            coll.replace_one({"_id": e["mongo_id"]}, doc, upsert=True)
        verified = sum(coll.count_documents({"_id": e["mongo_id"], "mysql_label_id": e["mysql_id"], "mysql_product_id": e["key"][0]}) for e in entries)
        if verified != len(entries):
            raise RuntimeError("MongoDB verification did not reconcile")
        print(f"MySQL snapshot labels: {len(entries)}")
        print(f"MongoDB matching linked labels: {verified}")
        print(f"MongoDB drug_labels total: {coll.count_documents({})}")
        print("LOAD VERIFIED. Existing unrelated rows and signal statuses were not changed.")
    except Exception:
        if sql_committed:
            print("MySQL committed; MongoDB may be incomplete. Fix the error and rerun --apply safely.")
        else:
            sql.rollback()
        raise
    finally:
        cursor.close()
        sql.close()
        if mongo is not None:
            mongo.close()

if __name__ == "__main__":
    main()
