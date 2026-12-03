# scope_extract.py
# This python file tags the drug rows for our 15 drugs (report_drug_scope), counts reports per drug,
# and if RAW_EXTRACT is True also pulls the raw JSON of those reports for MongoDB
# This needs to be run after silver_flatten.py using this command:
#   aws s3 cp scope_drugs.csv s3://isom671-faers-suhail/config/scope_drugs.csv
#   spark-submit scope_extract.py

import time
from pyspark.sql import SparkSession

BASE = "s3://isom671-faers-suhail"
SILVER = BASE + "/silver_full/" # silver/ = 2024-2025, silver_full/ = 2016-2025
RAW_EXTRACT = False # True also writes the raw JSON for MongoDB

spark = SparkSession.builder.appName("faers-scope-extract").getOrCreate()
run_start = time.time()

# Our 15 drugs, match_term is searched in substance / generic / product name
scope = spark.read.option("header", True).csv(BASE + "/config/scope_drugs.csv")
scope.createOrReplaceTempView("scope")
spark.read.parquet(SILVER + "report_drug").createOrReplaceTempView("report_drug")
spark.read.parquet(SILVER + "report").createOrReplaceTempView("report")

# Tag drug rows (scope table is tiny so broadcast it)
drug_scope = spark.sql("""
    SELECT /*+ BROADCAST(s) */
           d.safetyreportid, d.safetyreportversion, d.drug_seq, d.drug_role, d.product_name,
           d.active_substance, s.ingredient, s.brand, s.drug_class,
           CAST(s.is_pfizer AS INT) AS is_pfizer,
           d.year, d.quarter
    FROM report_drug d
    JOIN scope s
      ON instr(concat_ws(' ', d.active_substance, d.generic_name, d.product_name),
               s.match_term) > 0
    WHERE d.is_latest_version
""")
drug_scope.cache()
drug_scope.createOrReplaceTempView("drug_scope")

t = time.time()
(drug_scope.repartition("year", "quarter")
   .write.mode("overwrite")
   .partitionBy("year", "quarter")
   .parquet(SILVER + "report_drug_scope"))
print("[INFO] report_drug_scope: %d rows written in %d s"
      % (drug_scope.count(), round(time.time() - t)))

# Reports per drug (distinct, a drug can be listed twice on one report)
counts = spark.sql("""
    SELECT s.drug_class, s.brand, s.ingredient, s.is_pfizer,
           COUNT(DISTINCT s.safetyreportid)                               AS any_role_reports,
           COUNT(DISTINCT IF(s.drug_role = 1, s.safetyreportid, NULL))    AS suspect_reports,
           COUNT(DISTINCT IF(s.drug_role = 1 AND r.serious = 1, s.safetyreportid, NULL)) AS suspect_serious,
           COUNT(DISTINCT IF(s.drug_role = 1 AND r.seriousness_death = 1, s.safetyreportid, NULL)) AS suspect_death
    FROM drug_scope s
    JOIN report r ON r.safetyreportid = s.safetyreportid
    GROUP BY s.drug_class, s.brand, s.ingredient, s.is_pfizer
    ORDER BY s.drug_class, s.is_pfizer DESC, suspect_reports DESC
""")
counts.show(20, truncate=False)
(counts.coalesce(1).write.mode("overwrite").option("header", True)
       .csv(BASE + "/logs/scope_counts_full"))

# Raw JSON for Mongo: reports where one of our drugs is a suspect
# (bronze read as text so the JSON stays as is, join on id + version)
if RAW_EXTRACT:
    spark.sql("""
        SELECT DISTINCT safetyreportid, safetyreportversion FROM drug_scope WHERE drug_role = 1
    """).createOrReplaceTempView("scope_ids")
    spark.read.text(BASE + "/bronze/faers/").createOrReplaceTempView("bronze_text")

    raw_scope = spark.sql("""
        SELECT /*+ BROADCAST(i) */ b.value
        FROM bronze_text b
        JOIN scope_ids i
          ON get_json_object(b.value, '$.safetyreportid') = i.safetyreportid
         AND CAST(get_json_object(b.value, '$.safetyreportversion') AS INT) = i.safetyreportversion
    """)
    raw_scope.cache()
    t = time.time()
    (raw_scope.coalesce(8)
       .write.mode("overwrite")
       .option("compression", "gzip")
       .text(BASE + "/mongo_staging/faers_raw_scope"))
    size = raw_scope.selectExpr("COUNT(*) AS n", "SUM(length(value)) AS chars").collect()[0]
    print("[INFO] mongo_staging/faers_raw_scope: %d reports, %.0f MB of raw JSON, written in %d s"
          % (size["n"], size["chars"] / 1e6, round(time.time() - t)))

print("[INFO] Scope extract finished in %.1f minutes" % ((time.time() - run_start) / 60))
spark.stop()
