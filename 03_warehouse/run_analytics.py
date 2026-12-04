# run_analytics.py
# Purpose: run every query in analytics_queries.sql and save each result as a CSV file,
#          so every insight number in the report traces back to a saved output
# Input:   analytics_queries.sql (statements separated by semicolons), tables in pfizer_dw
# Output:  results/Q1.csv ... results/Q10.csv; each result is also printed to the log
# Run:     spark-submit run_analytics.py    (EMR, after ddl_star_schema.sql has been run)

import csv
import os
from pyspark.sql import SparkSession

spark = SparkSession.builder.appName("run_analytics").enableHiveSupport().getOrCreate()
os.makedirs("results", exist_ok=True)

# drop whole-line comments first (one of them contains a semicolon), then split on semicolons
lines = [line for line in open("analytics_queries.sql") if not line.strip().startswith("--")]
statements = [s.strip() for s in "".join(lines).split(";") if s.strip()]
print("[INFO] statements found:", len(statements))

label = ""
for stmt in statements:
    if stmt.upper().startswith("USE "):
        spark.sql(stmt)
    elif stmt.startswith("SELECT '=="):           # a label row such as '== Q4: ...'
        label = spark.sql(stmt).first()[0]
        print()
        print("[INFO]", label)
    else:
        df = spark.sql(stmt)
        rows = df.collect()
        name = label.split(":")[0].replace("==", "").strip()   # e.g. "Q4"
        with open("results/" + name + ".csv", "w", newline="") as f:
            writer = csv.writer(f)
            writer.writerow(df.columns)
            for r in rows:
                writer.writerow(list(r))
        print("\t".join(df.columns))
        for r in rows:
            print("\t".join(str(v) for v in r))
        print("[INFO]", name, "rows:", len(rows), "-> results/" + name + ".csv")