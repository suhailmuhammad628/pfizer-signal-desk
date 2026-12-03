# bronze_check.py
# Purpose: Reconcile the bronze layer against the openFDA manifest. Counts the
#          reports (lines) in every year/quarter folder of bronze and compares
#          them with the record counts openFDA lists for that quarter.
#          Read-only: it does not change bronze or silver.
# Run on the EMR primary node, in the folder that holds faers_manifest.csv:
#   spark-submit bronze_check.py
# Output: a quarter-by-quarter table on screen and s3://BUCKET/logs/bronze_check/

import pandas as pd
from pyspark.sql import SparkSession

BASE = "s3://isom671-faers-suhail"

spark = SparkSession.builder.appName("faers-bronze-check").getOrCreate()

# Expected counts per quarter from the manifest (small file, read with pandas).
manifest = pd.read_csv("faers_manifest.csv")
expected = manifest.groupby("quarter").agg(files_listed=("file", "count"),
                                           listed=("records", "sum")).reset_index()
expected["year"] = expected["quarter"].str[:4].astype(int)
expected["quarter"] = expected["quarter"].str[4:].str.upper()
spark.createDataFrame(expected).createOrReplaceTempView("expected")

# Actual counts: one line in bronze = one report.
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