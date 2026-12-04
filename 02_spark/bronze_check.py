# bronze_check.py
# This python file counts reports per quarter in bronze and compares with the manifest counts
# (only reads, nothing is changed). One can run it next to faers_manifest.csv using this command:
#   spark-submit bronze_check.py

import pandas as pd
from pyspark.sql import SparkSession

BASE = "s3://isom671-faers-suhail"

spark = SparkSession.builder.appName("faers-bronze-check").getOrCreate()

# expected counts from the manifest
manifest = pd.read_csv("faers_manifest.csv")
expected = manifest.groupby("quarter").agg(files_listed=("file", "count"),
                                           listed=("records", "sum")).reset_index()
expected["year"] = expected["quarter"].str[:4].astype(int)
expected["quarter"] = expected["quarter"].str[4:].str.upper()
spark.createDataFrame(expected).createOrReplaceTempView("expected")

# actual counts (1 line = 1 report)
spark.read.text(BASE + "/bronze/faers/").createOrReplaceTempView("bronze_text")
check = spark.sql("""
    SELECT e.year, e.quarter, e.files_listed, e.listed,
           COALESCE(b.written, 0)                AS written,
           COALESCE(b.written, 0) - e.listed     AS difference
    FROM expected e
    LEFT JOIN (SELECT year, quarter, COUNT(*) AS written
               FROM bronze_text GROUP BY year, quarter) b
      ON e.year = b.year AND e.quarter = b.quarter
    ORDER BY e.year, e.quarter
""")
check.cache()
check.show(50)

totals = check.selectExpr("SUM(listed) AS listed", "SUM(written) AS written",
                          "SUM(IF(difference <> 0, 1, 0)) AS quarters_off").collect()[0]
print("[INFO] Manifest reports: %d | bronze reports: %d | quarters that differ: %d"
      % (totals["listed"], totals["written"], totals["quarters_off"]))

(check.coalesce(1).write.mode("overwrite").option("header", True)
      .csv(BASE + "/logs/bronze_check"))
spark.stop()

# stop the Airflow run (non-zero exit) if any quarter does not match the manifest
if totals["quarters_off"] > 0:
    raise SystemExit("[ERROR] bronze does not match the manifest in %d quarters" % totals["quarters_off"])
