# tables_benchmark.py
# This Python file registers the silver_full tables in Spark SQL (database faers), measures
# how much space each layer takes in S3, and times the same query on the bronze JSON and on
# the silver Parquet (all 10 years, then one quarter) to show what Parquet and partitioning save.
# The table definitions live in the cluster's metastore, so run it again on each new cluster.
# Run on the EMR primary node using this command: spark-submit tables_benchmark.py

import time
import boto3
from pyspark.sql import SparkSession

BUCKET = "isom671-faers-suhail"
BASE = "s3://" + BUCKET
SILVER = BASE + "/silver_full/"
TABLES = ["report", "report_drug", "report_reaction", "report_drug_scope"]

spark = SparkSession.builder.appName("faers-tables-benchmark").enableHiveSupport().getOrCreate()
s3 = boto3.client("s3")
results = []


def s3_size_gib(prefix):
    total = 0
    for page in s3.get_paginator("list_objects_v2").paginate(Bucket=BUCKET, Prefix=prefix):
        for obj in page.get("Contents", []):
            total += obj["Size"]
    return total / 1024 ** 3


# 1. Size of each layer in S3
for name, prefix in [("bronze (2016-2025)", "bronze/faers/"),
                     ("silver_full/report", "silver_full/report/"),
                     ("silver_full/report_drug", "silver_full/report_drug/"),
                     ("silver_full/report_reaction", "silver_full/report_reaction/"),
                     ("silver_full/report_drug_scope", "silver_full/report_drug_scope/"),
                     ("mongo_staging raw (2024-2025)", "mongo_staging/faers_raw_scope/"),
                     ("mongo_staging slim (2024-2025)", "mongo_staging/faers_raw_scope_slim/")]:
    gib = s3_size_gib(prefix)
    print("[INFO] size %-32s %8.2f GiB" % (name, gib))
    results.append(("size_gib", name, round(gib, 3), 0.0))

# 2. Register the silver_full tables (external tables: dropping them never deletes the files)
spark.sql("CREATE DATABASE IF NOT EXISTS faers")
for t in TABLES:
    spark.sql("DROP TABLE IF EXISTS faers." + t)
    spark.sql("CREATE TABLE faers.%s USING parquet LOCATION '%s%s'" % (t, SILVER, t))
    spark.sql("MSCK REPAIR TABLE faers." + t)
    parts = spark.sql("SHOW PARTITIONS faers." + t).count()
    print("[INFO] table faers.%s registered with %d partitions" % (t, parts))
spark.sql("SHOW TABLES IN faers").show()

# 3. The same question on bronze JSON and on silver Parquet:
#    how many reports, and how many with death as an outcome, per year
spark.read.schema("safetyreportid STRING, seriousnessdeath STRING") \
     .json(BASE + "/bronze/faers/").createOrReplaceTempView("bronze_json")

queries = {
    "all 10 years": ("", ""),
    "one quarter (2025 Q4)": ("WHERE year = 2025 AND quarter = 'Q4'", "WHERE year = 2025 AND quarter = 'Q4'"),
}
for label, (json_where, pq_where) in queries.items():
    json_sql = """SELECT year, COUNT(*) AS reports, SUM(IF(seriousnessdeath = '1', 1, 0)) AS deaths
                  FROM bronze_json %s GROUP BY year ORDER BY year""" % json_where
    pq_sql = """SELECT year, COUNT(*) AS reports, SUM(seriousness_death) AS deaths
                FROM faers.report %s GROUP BY year ORDER BY year""" % pq_where

    t = time.time()
    json_rows = [tuple(r) for r in spark.sql(json_sql).collect()]
    json_secs = time.time() - t

    t = time.time()
    pq_rows = [tuple(r) for r in spark.sql(pq_sql).collect()]
    pq_secs = time.time() - t

    print("[INFO] %s: bronze JSON %.1f s | silver Parquet %.1f s | %.1fx faster | same answer: %s"
          % (label, json_secs, pq_secs, json_secs / pq_secs, json_rows == pq_rows))
    for row in pq_rows:
        print("[INFO]    year %s: %d reports, %d with death" % row)
    results.append(("query_seconds", "bronze JSON, " + label, round(json_secs, 1), 0.0))
    results.append(("query_seconds", "silver Parquet, " + label, round(pq_secs, 1), 0.0))
    results.append(("same_answer", label, 1.0 if json_rows == pq_rows else 0.0, 0.0))

# 4. Partition pruning: the plan of the one-quarter query only lists the 2025 Q4 folder
plan = spark.sql("""EXPLAIN FORMATTED SELECT COUNT(*) FROM faers.report
                    WHERE year = 2025 AND quarter = 'Q4'""").collect()[0][0]
for line in plan.split("\n"):
    if "PartitionFilters" in line or "Location" in line:
        print("[INFO] plan:", line.strip()[:200])

(spark.createDataFrame(results, ["metric", "item", "value", "unused"]).drop("unused")
      .coalesce(1).write.mode("overwrite").option("header", True)
      .csv(BASE + "/logs/benchmark"))
spark.stop()
